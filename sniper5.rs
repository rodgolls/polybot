use std::fs::OpenOptions;
use std::io::Write as IoWrite;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{sleep, Duration};

use crate::client::ClobClient;
use crate::oracle::AssetTicker;
use crate::prices::{get_ask_bid, get_bid};
use crate::types::{Market, PriceMap};

// ── Session ID ──────────────────────────────────────────────────────────────
static SESSION_ID: OnceLock<String> = OnceLock::new();

fn session_id() -> &'static str {
    SESSION_ID.get_or_init(|| {
        let pid = std::process::id();
        let ts = Utc::now().timestamp() as u32;
        format!("{:04x}{:04x}", pid & 0xFFFF, ts & 0xFFFF)
    })
}

fn log_s5(event: &str, asset: &str, side: &str, fields: &[(&str, String)]) {
    let ts = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let sid = session_id();
    let mut parts: Vec<String> = vec![
        format!("\"ts\":\"{}\"", ts),
        format!("\"sid\":\"{}\"", sid),
        format!("\"ev\":\"{}\"", event),
        format!("\"asset\":\"{}\"", asset),
        format!("\"side\":\"{}\"", side),
    ];
    for (k, v) in fields {
        parts.push(format!("\"{}\":{}", k, v));
    }
    let line = format!("{{{}}}", parts.join(","));
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open("sniper5_log.jsonl") {
        let _ = writeln!(f, "{}", line);
    }
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn now_fmt() -> String {
    Utc::now().format("%H:%M:%S").to_string()
}

// ── ANSI colors ─────────────────────────────────────────────────────────────
const C_RST: &str = "\x1b[0m";
const C_DIM: &str = "\x1b[2m";
const C_RED: &str = "\x1b[31m";
const C_YEL: &str = "\x1b[33m";
const C_MAG: &str = "\x1b[35m";
const C_BGRN: &str = "\x1b[1;32m";
const C_BRED: &str = "\x1b[1;31m";

// ── Config ──────────────────────────────────────────────────────────────────
pub struct Sniper5Config {
    pub enabled: bool,
    pub stake_usd: Decimal,
    pub max_entry_price: Decimal,
    pub entry_window_secs: u64,
    pub min_time_remaining_secs: u64,
    pub min_move_pct: Decimal,
    pub max_move_pct: Decimal,
    pub max_spread: Decimal,
    pub circuit_breaker_losses: u32,
    pub circuit_breaker_pause_min: u64,
    pub bankroll: Decimal,
}

impl Default for Sniper5Config {
    fn default() -> Self {
        Self {
            enabled: true,
            stake_usd: dec!(5),
            max_entry_price: dec!(0.30),
            entry_window_secs: 75,
            min_time_remaining_secs: 5,
            min_move_pct: dec!(0.15),
            max_move_pct: dec!(0.80),
            max_spread: dec!(0.08),
            circuit_breaker_losses: 5,
            circuit_breaker_pause_min: 15,
            bankroll: Decimal::ZERO,
        }
    }
}

// ── Asset ───────────────────────────────────────────────────────────────────
pub struct Sniper5Asset {
    pub name: String,
    pub ticker: Arc<AssetTicker>,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

// ── Trade records ───────────────────────────────────────────────────────────
#[derive(Clone)]
struct TradeRecord {
    asset: String,
    time: String,
    side: String,
    stake: Decimal,
    entry_price: Decimal,
    shares: Decimal,
    remaining_secs: i64,
    btc_move_pct: Decimal,
    result: String,
}

struct TradeInfo {
    idx: usize,
    up_token: String,
    down_token: String,
    side: String,
    shares: Decimal,
    total_spent: Decimal,
}

// ── Stats ───────────────────────────────────────────────────────────────────
#[derive(Default)]
pub struct Sniper5Stats {
    trades: u32,
    wins: u32,
    losses: u32,
    pending: u32,
    skipped_no_cheap: u32,
    skipped_move_filter: u32,
    skipped_spread: u32,
    skipped_circuit_breaker: u32,
    total_spent: Decimal,
    total_pnl: Decimal,
    current_streak: i32,
    best_streak: i32,
    worst_streak: i32,
    history: Vec<TradeRecord>,
}

// ── Circuit Breaker ─────────────────────────────────────────────────────────
struct CircuitBreaker {
    consecutive_losses: u32,
    paused_until: i64,
}

impl CircuitBreaker {
    fn new() -> Self {
        Self { consecutive_losses: 0, paused_until: 0 }
    }

    fn record_win(&mut self) {
        self.consecutive_losses = 0;
    }

    fn record_loss(&mut self, threshold: u32, pause_min: u64) -> bool {
        self.consecutive_losses += 1;
        if self.consecutive_losses >= threshold {
            self.paused_until = now_ms() + (pause_min as i64) * 60_000;
            self.consecutive_losses = 0;
            true
        } else {
            false
        }
    }

    fn is_paused(&self) -> bool {
        self.paused_until > 0 && now_ms() < self.paused_until
    }

    fn pause_remaining_secs(&self) -> i64 {
        if self.is_paused() {
            (self.paused_until - now_ms()) / 1000
        } else {
            0
        }
    }
}

// ── Main Struct ─────────────────────────────────────────────────────────────
pub struct Sniper5 {
    pub config: RwLock<Sniper5Config>,
    stats: RwLock<Sniper5Stats>,
    running: RwLock<bool>,
    bankroll: RwLock<Decimal>,
    bankroll_initial: RwLock<Decimal>,
    circuit_breaker: RwLock<CircuitBreaker>,
}

impl Sniper5 {
    pub fn new(config: Sniper5Config) -> Arc<Self> {
        let bank = config.bankroll;
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(Sniper5Stats::default()),
            running: RwLock::new(false),
            bankroll: RwLock::new(bank),
            bankroll_initial: RwLock::new(bank),
            circuit_breaker: RwLock::new(CircuitBreaker::new()),
        })
    }

    pub async fn reset_bankroll(&self) {
        let bank = self.config.read().await.bankroll;
        *self.bankroll.write().await = bank;
        *self.bankroll_initial.write().await = bank;
    }

    fn has_bankroll(&self) -> bool {
        self.bankroll_initial.try_read().map(|b| *b > Decimal::ZERO).unwrap_or(false)
    }

    async fn bank_debit(&self, amount: Decimal) -> Decimal {
        if !self.has_bankroll() { return amount; }
        let mut bal = self.bankroll.write().await;
        let available = amount.min(*bal).max(Decimal::ZERO);
        *bal -= available;
        available
    }

    async fn bank_credit(&self, amount: Decimal) {
        if !self.has_bankroll() { return; }
        let mut bal = self.bankroll.write().await;
        *bal += amount;
    }

    pub async fn get_bankroll(&self) -> Decimal {
        *self.bankroll.read().await
    }

    pub async fn is_running(&self) -> bool {
        *self.running.read().await
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;
        println!("{}[S5]{} Stop requested", C_MAG, C_RST);
    }

    // ── Status ──────────────────────────────────────────────────────────────
    pub async fn status(&self) -> String {
        let s = self.stats.read().await;
        let c = self.config.read().await;
        let cb = self.circuit_breaker.read().await;
        let running = self.is_running().await;
        let resolved = s.wins + s.losses;
        let win_rate = if resolved > 0 {
            format!("{:.1}%", (s.wins as f64 / resolved as f64) * 100.0)
        } else {
            "-".to_string()
        };
        let avg_pnl = if resolved > 0 {
            s.total_pnl / Decimal::from(resolved)
        } else {
            Decimal::ZERO
        };
        let bank_tag = if self.has_bankroll() {
            format!(" | Bankroll ${:.2}", self.get_bankroll().await)
        } else {
            String::new()
        };
        let cb_tag = if cb.is_paused() {
            format!(" | {}CB PAUSED {}s{}", C_RED, cb.pause_remaining_secs(), C_RST)
        } else {
            format!(" | CB {}/{}", cb.consecutive_losses, c.circuit_breaker_losses)
        };

        let mut report = format!(
            "\n----------------------------------------------------------\n\
             [SNIPER5 REVERSAL] {} | Stake ${} | Max price ${}\n\
             Window {}s | Safety {}s | Move {:.2}%-{:.2}% | Spread <={}\n\
             Circuit breaker: {} losses -> {}min pause{}\n\
             ----------------------------------------------------------\n\
             Trades {} | Wins {} | Losses {} | Pending {}\n\
             WR {} | Streak {} | Best {} | Worst {}\n\
             Spent ${:.2} | PnL ${:.2} | Avg ${:.2}/trade{}\n\
             Skipped: {} no-cheap | {} move-filter | {} spread | {} CB\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.stake_usd,
            c.max_entry_price,
            c.entry_window_secs,
            c.min_time_remaining_secs,
            c.min_move_pct,
            c.max_move_pct,
            c.max_spread,
            c.circuit_breaker_losses,
            c.circuit_breaker_pause_min,
            cb_tag,
            s.trades,
            s.wins,
            s.losses,
            s.pending,
            win_rate,
            s.current_streak,
            s.best_streak,
            s.worst_streak,
            s.total_spent,
            s.total_pnl,
            avg_pnl,
            bank_tag,
            s.skipped_no_cheap,
            s.skipped_move_filter,
            s.skipped_spread,
            s.skipped_circuit_breaker,
        );

        // Last 20 trades
        let history_len = s.history.len();
        if history_len > 0 {
            let start = if history_len > 20 { history_len - 20 } else { 0 };
            for (i, t) in s.history[start..].iter().enumerate() {
                report.push_str(&format!(
                    "\n  #{:<3} {} {:>3} | {} ${:.2}@{:.3} | {:.0}sh | move {:.2}% | {}s | {}",
                    start + i + 1,
                    t.time,
                    t.asset,
                    t.side,
                    t.stake,
                    t.entry_price,
                    t.shares,
                    t.btc_move_pct,
                    t.remaining_secs,
                    t.result,
                ));
            }
            report.push_str("\n----------------------------------------------------------");
        }
        report
    }

    // ── Resolve trade ───────────────────────────────────────────────────────
    async fn resolve_trade(&self, t: &TradeInfo, market: &Market, prices: &PriceMap) {
        // Wait until market closes + 1.5s
        let wait_until = market.end_time_ms + 1_500;
        let wait_ms = wait_until - now_ms();
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms as u64)).await;
        }

        // Poll bids to determine winner
        let mut winner_up: Option<bool> = None;
        for _ in 0..60 {
            let up_bid = get_bid(prices, &t.up_token).await;
            let down_bid = get_bid(prices, &t.down_token).await;
            match (up_bid, down_bid) {
                (Some(u), Some(d)) => {
                    if u > dec!(0.85) && d < dec!(0.15) { winner_up = Some(true); break; }
                    if d > dec!(0.85) && u < dec!(0.15) { winner_up = Some(false); break; }
                    if u > dec!(0.70) && u > d { winner_up = Some(true); break; }
                    if d > dec!(0.70) && d > u { winner_up = Some(false); break; }
                }
                (Some(u), None) => {
                    if u > dec!(0.85) { winner_up = Some(true); break; }
                    if u < dec!(0.15) { winner_up = Some(false); break; }
                }
                (None, Some(d)) => {
                    if d > dec!(0.85) { winner_up = Some(false); break; }
                    if d < dec!(0.15) { winner_up = Some(true); break; }
                }
                _ => {}
            }
            sleep(Duration::from_secs(1)).await;
        }

        let mut s = self.stats.write().await;
        if t.idx >= s.history.len() { return; }

        let winner_side = match winner_up {
            Some(true) => "UP",
            Some(false) => "DOWN",
            None => {
                s.pending = s.pending.saturating_sub(1);
                s.history[t.idx].result = "UNKNOWN".to_string();
                println!("{}[S5]{} {} {} #{} {}UNKNOWN{}", C_MAG, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1, C_YEL, C_RST);
                log_s5("UNKNOWN", &s.history[t.idx].asset, &t.side, &[
                    ("spent", format!("{:.2}", t.total_spent)),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
                return;
            }
        };

        let won = winner_side == t.side;
        let payout = if won { t.shares } else { Decimal::ZERO };
        let pnl = payout - t.total_spent;

        s.pending = s.pending.saturating_sub(1);
        s.total_pnl += pnl;
        self.bank_credit(payout).await;

        // Update circuit breaker
        {
            let cfg = self.config.read().await;
            let mut cb = self.circuit_breaker.write().await;
            if won {
                s.wins += 1;
                if s.current_streak > 0 { s.current_streak += 1; } else { s.current_streak = 1; }
                if s.current_streak > s.best_streak { s.best_streak = s.current_streak; }
                cb.record_win();
            } else {
                s.losses += 1;
                if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }
                if cb.record_loss(cfg.circuit_breaker_losses, cfg.circuit_breaker_pause_min) {
                    println!("{}[S5]{} {} {}CIRCUIT BREAKER{} ativado — pausando {}min",
                        C_MAG, C_RST, now_fmt(), C_RED, C_RST, cfg.circuit_breaker_pause_min);
                }
            }
        }

        let bank_tag = if self.has_bankroll() {
            format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
        } else {
            String::new()
        };

        let (tag_c, tag) = if won { (C_BGRN, "WIN") } else { (C_BRED, "LOSS") };
        s.history[t.idx].result = format!("{} {} ${:.2}", tag, winner_side, pnl);
        println!("{}[S5]{} {} {} #{} {}{}{} {} ${:+.2}{}{}",
            C_MAG, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1,
            tag_c, tag, C_RST, winner_side, pnl, bank_tag, C_RST);

        log_s5(if won { "WIN" } else { "LOSS" }, &s.history[t.idx].asset, &t.side, &[
            ("spent", format!("{:.2}", t.total_spent)),
            ("pnl", format!("{:.2}", pnl)),
            ("shares", format!("{:.2}", t.shares)),
            ("winner", format!("\"{}\"", winner_side)),
            ("slug", format!("\"{}\"", market.slug)),
        ]);
    }

    // ── Snipe one market ────────────────────────────────────────────────────
    async fn snipe_market(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        ticker: &AssetTicker,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<Option<TradeInfo>> {
        let cfg = self.config.read().await;
        let stake_usd = cfg.stake_usd;
        let max_entry = cfg.max_entry_price;
        let entry_window = cfg.entry_window_secs;
        let min_remaining = cfg.min_time_remaining_secs;
        let min_move = cfg.min_move_pct;
        let max_move = cfg.max_move_pct;
        let max_spread = cfg.max_spread;
        drop(cfg);

        // Check circuit breaker
        {
            let cb = self.circuit_breaker.read().await;
            if cb.is_paused() {
                self.stats.write().await.skipped_circuit_breaker += 1;
                return Ok(None);
            }
        }

        let remaining = market.end_time_ms - now_ms();
        let entry_start = (entry_window as i64) * 1000;

        // Wait until entry window opens
        if remaining > entry_start {
            let wait = remaining - entry_start;
            // Sleep in chunks so we can be stopped
            let mut left = wait;
            while left > 0 && self.is_running().await {
                let chunk = left.min(2_000);
                sleep(Duration::from_millis(chunk as u64)).await;
                left -= chunk;
            }
            if !self.is_running().await { return Ok(None); }
        }

        // Pre-warm metadata
        {
            let mut c = client.lock().await;
            c.warm_order_metadata_pair(&market.up_token_id, &market.down_token_id).await;
        }

        let candle_open_ts = market.end_time_ms - 5 * 60 * 1000;
        let deadline = market.end_time_ms - (min_remaining as i64) * 1000;

        // Log scan start
        log_s5("SCAN", asset_name, "-", &[
            ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
            ("slug", format!("\"{}\"", market.slug)),
        ]);

        let mut logged_skip_move = false;
        let mut logged_skip_cheap = false;
        let mut logged_skip_spread = false;

        // Monitor loop — look for cheap side
        loop {
            if !self.is_running().await { return Ok(None); }
            let now = now_ms();
            if now >= deadline { break; }

            // Check circuit breaker (could have been triggered by another asset)
            {
                let cb = self.circuit_breaker.read().await;
                if cb.is_paused() {
                    self.stats.write().await.skipped_circuit_breaker += 1;
                    return Ok(None);
                }
            }

            // Get BTC move %
            let move_pct = match ticker.pct_change_since(candle_open_ts) {
                Some(v) => v,
                None => { sleep(Duration::from_millis(200)).await; continue; }
            };
            let abs_move = move_pct.abs();

            // Filter: move too small or too large
            if abs_move < min_move || abs_move > max_move {
                self.stats.write().await.skipped_move_filter += 1;
                if !logged_skip_move {
                    logged_skip_move = true;
                    let reason = if abs_move < min_move { "too_small" } else { "too_large" };
                    log_s5("SKIP_MOVE", asset_name, "-", &[
                        ("move_pct", format!("{:.3}", move_pct)),
                        ("reason", format!("\"{}\"", reason)),
                        ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
                    ]);
                }
                sleep(Duration::from_millis(200)).await;
                continue;
            }

            // Get prices
            let (up_ask, up_bid_opt) = get_ask_bid(prices, &market.up_token_id).await;
            let (dn_ask, dn_bid_opt) = get_ask_bid(prices, &market.down_token_id).await;

            // Find cheapest side
            let (buy_token, buy_ask, buy_bid, side) = match (up_ask, dn_ask) {
                (Some(ua), Some(da)) => {
                    if ua <= da && ua <= max_entry && !ua.is_zero() {
                        (market.up_token_id.clone(), ua, up_bid_opt, "UP")
                    } else if da <= max_entry && !da.is_zero() {
                        (market.down_token_id.clone(), da, dn_bid_opt, "DOWN")
                    } else {
                        self.stats.write().await.skipped_no_cheap += 1;
                        if !logged_skip_cheap {
                            logged_skip_cheap = true;
                            log_s5("SKIP_PRICE", asset_name, "-", &[
                                ("up_ask", format!("{:.3}", ua)),
                                ("dn_ask", format!("{:.3}", da)),
                                ("max_entry", format!("{:.2}", max_entry)),
                                ("move_pct", format!("{:.3}", move_pct)),
                                ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
                            ]);
                        }
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
                (Some(ua), None) if ua <= max_entry && !ua.is_zero() => {
                    (market.up_token_id.clone(), ua, up_bid_opt, "UP")
                }
                (None, Some(da)) if da <= max_entry && !da.is_zero() => {
                    (market.down_token_id.clone(), da, dn_bid_opt, "DOWN")
                }
                _ => {
                    self.stats.write().await.skipped_no_cheap += 1;
                    if !logged_skip_cheap {
                        logged_skip_cheap = true;
                        log_s5("SKIP_PRICE", asset_name, "-", &[
                            ("up_ask", up_ask.map_or("-".into(), |v| format!("{:.3}", v))),
                            ("dn_ask", dn_ask.map_or("-".into(), |v| format!("{:.3}", v))),
                            ("max_entry", format!("{:.2}", max_entry)),
                            ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
                        ]);
                    }
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };

            // Check spread (liquidity filter)
            if let Some(bid) = buy_bid {
                let spread = buy_ask - bid;
                if spread > max_spread {
                    self.stats.write().await.skipped_spread += 1;
                    if !logged_skip_spread {
                        logged_skip_spread = true;
                        log_s5("SKIP_SPREAD", asset_name, side, &[
                            ("ask", format!("{:.3}", buy_ask)),
                            ("bid", format!("{:.3}", bid)),
                            ("spread", format!("{:.3}", spread)),
                            ("max_spread", format!("{:.2}", max_spread)),
                            ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
                        ]);
                    }
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
            }

            // Bankroll debit
            let stake = self.bank_debit(stake_usd).await;
            if stake < dec!(1) {
                self.bank_credit(stake).await;
                sleep(Duration::from_millis(500)).await;
                continue;
            }

            let remaining_secs = (market.end_time_ms - now_ms()) / 1000;

            // BUY
            let result = {
                let mut c = client.lock().await;
                c.market_buy_fast_capped(&buy_token, stake, Some(buy_ask), Some(max_entry)).await
            };

            match result {
                Ok(resp) => {
                    let fill = resp.fill_price.unwrap_or(buy_ask);
                    let executed = resp.filled_usdc.unwrap_or(stake).min(stake).max(Decimal::ZERO);
                    let shares = resp.filled_shares.unwrap_or_else(|| {
                        if fill > Decimal::ZERO { (executed / fill).round_dp(2) } else { Decimal::ZERO }
                    });

                    if executed.is_zero() || shares.is_zero() {
                        self.bank_credit(stake).await;
                        println!("{}[S5]{} {} {} NOFILL ${:.2}@{:.3} | {}s left",
                            C_MAG, C_RST, now_fmt(), asset_name, stake, buy_ask, remaining_secs);
                        break; // Don't retry — one attempt per market
                    }

                    // Refund unexecuted portion
                    if executed < stake {
                        self.bank_credit(stake - executed).await;
                    }

                    let bank_tag = if self.has_bankroll() {
                        format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
                    } else {
                        String::new()
                    };

                    println!("{}[S5]{} {} {} BUY {} ${:.2}@{:.3} = {:.0}sh | move {:.2}% | {}s left{}",
                        C_MAG, C_RST, now_fmt(), asset_name, side, executed, fill, shares,
                        move_pct, remaining_secs, bank_tag);

                    log_s5("BUY", asset_name, side, &[
                        ("stake", format!("{:.2}", executed)),
                        ("price", format!("{:.4}", fill)),
                        ("shares", format!("{:.2}", shares)),
                        ("move_pct", format!("{:.3}", move_pct)),
                        ("remaining_s", format!("{}", remaining_secs)),
                        ("slug", format!("\"{}\"", market.slug)),
                    ]);

                    let idx;
                    {
                        let mut s = self.stats.write().await;
                        s.trades += 1;
                        s.pending += 1;
                        s.total_spent += executed;
                        idx = s.history.len();
                        s.history.push(TradeRecord {
                            asset: asset_name.to_string(),
                            time: now_fmt(),
                            side: side.to_string(),
                            stake: executed,
                            entry_price: fill,
                            shares,
                            remaining_secs,
                            btc_move_pct: move_pct,
                            result: "PENDING".to_string(),
                        });
                    }

                    return Ok(Some(TradeInfo {
                        idx,
                        up_token: market.up_token_id.clone(),
                        down_token: market.down_token_id.clone(),
                        side: side.to_string(),
                        shares,
                        total_spent: executed,
                    }));
                }
                Err(e) => {
                    self.bank_credit(stake).await;
                    println!("{}[S5]{} {} {} BUY FAIL {} @{:.3} | {} | {}s left",
                        C_MAG, C_RST, now_fmt(), asset_name, side, buy_ask, e, remaining_secs);
                    log_s5("BUY_FAIL", asset_name, side, &[
                        ("err", format!("\"{}\"", e)),
                        ("remaining_s", format!("{}", remaining_secs)),
                    ]);
                    break; // Don't retry — one attempt per market
                }
            }
        }

        Ok(None)
    }

    // ── Run ─────────────────────────────────────────────────────────────────
    pub async fn run(self: &Arc<Self>, assets: Vec<Sniper5Asset>, client: Arc<Mutex<ClobClient>>, prices: PriceMap) {
        *self.running.write().await = true;
        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("{}[S5]{} Started -- watching {}", C_MAG, C_RST, names.join(", "));

        let mut handles = Vec::new();
        for asset in assets {
            let sn = Arc::clone(self);
            let asset_client = {
                let c = client.lock().await;
                match c.clone_fresh() {
                    Ok(fresh) => Arc::new(Mutex::new(fresh)),
                    Err(e) => {
                        println!("{}[S5]{} {} {}clone_fresh failed{}: {}", C_MAG, C_RST, asset.name, C_RED, C_RST, e);
                        Arc::clone(&client)
                    }
                }
            };
            let pr = Arc::clone(&prices);
            handles.push(tokio::spawn(async move { sn.run_asset_loop(&asset, &asset_client, &pr).await; }));
        }
        for h in handles { let _ = h.await; }
        println!("{}", self.status().await);
    }

    async fn run_asset_loop(self: &Arc<Self>, asset: &Sniper5Asset, client: &Arc<Mutex<ClobClient>>, prices: &PriceMap) {
        let mut last_condition_id = String::new();
        let mut last_log_ms: i64 = 0;

        loop {
            if !self.is_running().await { break; }
            if !self.config.read().await.enabled {
                sleep(Duration::from_secs(5)).await;
                continue;
            }

            let market = { asset.market_slot.lock().await.clone() };
            let market = match market {
                Some(m) if m.timeframe == "5m" => m,
                _ => {
                    let now = now_ms();
                    if now - last_log_ms >= 120_000 {
                        println!("{}[S5] {} aguardando mercado 5m{}", C_DIM, asset.name, C_RST);
                        last_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            if now_ms() >= market.end_time_ms {
                sleep(Duration::from_secs(2)).await;
                continue;
            }

            if market.condition_id == last_condition_id {
                let remaining = market.end_time_ms - now_ms();
                sleep(Duration::from_millis(remaining.max(1000).min(5000) as u64)).await;
                continue;
            }
            last_condition_id = market.condition_id.clone();

            // Execute snipe
            let trade_info = match self.snipe_market(&asset.name, &market, &asset.ticker, client, prices).await {
                Ok(info) => info,
                Err(e) => {
                    println!("{}[S5]{} {} {}error{}: {:#}", C_MAG, C_RST, asset.name, C_RED, C_RST, e);
                    None
                }
            };

            // Resolve
            if let Some(t) = &trade_info {
                self.resolve_trade(t, &market, prices).await;
            }

            // Wait until market ends
            let remaining = market.end_time_ms - now_ms();
            if remaining > 0 {
                let mut left = remaining;
                while left > 0 && self.is_running().await {
                    let chunk = left.min(2_000);
                    sleep(Duration::from_millis(chunk as u64)).await;
                    left -= chunk;
                }
            }
        }
    }
}
