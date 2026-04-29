use std::fs::OpenOptions;
use std::io::Write as IoWrite;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use chrono::{Timelike, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{sleep, Duration};

use crate::client::ClobClient;
use crate::oracle::AssetTicker;
use crate::prices::{get_ask_bid, get_bid};
use crate::types::{Market, PriceMap};

/// Unique session ID — PID + startup timestamp (hex).
/// Allows filtering logs from concurrent bot instances.
static SESSION_ID: OnceLock<String> = OnceLock::new();

fn session_id() -> &'static str {
    SESSION_ID.get_or_init(|| {
        let pid = std::process::id();
        let ts = Utc::now().timestamp() as u32;
        format!("{:04x}{:04x}", pid & 0xFFFF, ts & 0xFFFF)
    })
}

/// Append one JSON line to sniper4_log.jsonl
fn log_s4(event: &str, asset: &str, side: &str, fields: &[(&str, String)]) {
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
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open("sniper4_log.jsonl") {
        let _ = writeln!(f, "{}", line);
    }
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn now_fmt() -> String {
    Utc::now().format("%H:%M:%S").to_string()
}

// ANSI color helpers for cleaner terminal output
const C_RST: &str = "\x1b[0m";
const C_DIM: &str = "\x1b[2m";
const C_GRN: &str = "\x1b[32m";
const C_RED: &str = "\x1b[31m";
const C_YEL: &str = "\x1b[33m";
const C_CYN: &str = "\x1b[36m";
const C_BGRN: &str = "\x1b[1;32m";
const C_BRED: &str = "\x1b[1;31m";

pub struct Sniper4Config {
    pub budget_per_side_usd: Decimal,
    pub threshold_min: Decimal,
    pub threshold_max: Decimal,
    pub max_entry_price: Decimal,
    pub min_order_usd: Decimal,
    pub cooldown_secs: u64,
    pub cooldown_delta_pct: Decimal,     // min BTC move since last buy to allow next DCA
    pub wait_window_secs: u64,
    pub final_freeze_secs: u64,
    pub volume_window_secs: u64,
    pub min_trades_in_volume_window: usize,
    pub trend_window_secs: u64,
    pub trend_min_pct: Decimal,
    pub skip_hours_est: Vec<u32>,
    pub resolve_after_close: bool,
    pub hedge_exit_threshold: Decimal,   // bid do lado vencedor que dispara venda do perdedor (0 = desativado)
    pub uncapped: bool,                  // se true, DCA continua escalando alem do budget
    pub bankroll: Decimal,               // banca inicial paper (0 = ilimitado)
    pub max_spread: Decimal,             // max ask-bid spread to allow buy (0 = disabled)
    pub take_profit_price: Decimal,      // sell winning side if bid >= this in last seconds (0 = disabled)
    pub take_profit_secs: u64,           // window before close to check take profit
    pub enabled: bool,
}

impl Default for Sniper4Config {
    fn default() -> Self {
        Self {
            budget_per_side_usd: dec!(50),
            threshold_min: dec!(0.04),
            threshold_max: dec!(0.15),
            max_entry_price: dec!(0.55),
            min_order_usd: dec!(5),
            cooldown_secs: 3,
            cooldown_delta_pct: dec!(0.03),  // +0.03% BTC move required between DCA buys
            wait_window_secs: 180,
            final_freeze_secs: 2,
            volume_window_secs: 3,
            min_trades_in_volume_window: 30,
            trend_window_secs: 0,
            trend_min_pct: dec!(0.00),
            skip_hours_est: vec![7, 8, 9, 10, 11, 12],
            resolve_after_close: true,
            hedge_exit_threshold: dec!(0.60),
            uncapped: false,
            bankroll: Decimal::ZERO,
            max_spread: dec!(0.08),          // skip buy if spread > 8c
            take_profit_price: dec!(0.95),   // sell at 0.95 in last seconds
            take_profit_secs: 15,            // check TP in last 15s
            enabled: true,
        }
    }
}

pub struct Sniper4Asset {
    pub name: String,
    pub ticker: Arc<AssetTicker>,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

#[derive(Clone)]
struct TradeRecord {
    asset: String,
    time: String,
    up_spent: Decimal,
    down_spent: Decimal,
    up_shares: Decimal,
    down_shares: Decimal,
    up_bought_shares: Decimal,         // total de shares compradas (nunca zerado pelo hedge)
    down_bought_shares: Decimal,       // total de shares compradas (nunca zerado pelo hedge)
    total_spent: Decimal,
    hedge_sold_side: Option<String>,   // "UP" ou "DOWN" — lado que foi vendido
    hedge_recovered: Decimal,          // quanto recuperou vendendo o lado perdedor
    result: String,
}

pub struct Sniper4Stats {
    trades: u32,
    wins: u32,
    losses: u32,
    pending: u32,
    skipped_no_signal: u32,
    skipped_low_volume: u32,
    skipped_hour_filter: u32,
    total_spent: Decimal,
    total_pnl: Decimal,
    total_buys: u32,
    history: Vec<TradeRecord>,
    current_streak: i32,
    best_streak: i32,
    worst_streak: i32,
}

impl Default for Sniper4Stats {
    fn default() -> Self {
        Self {
            trades: 0,
            wins: 0,
            losses: 0,
            pending: 0,
            skipped_no_signal: 0,
            skipped_low_volume: 0,
            skipped_hour_filter: 0,
            total_spent: Decimal::ZERO,
            total_pnl: Decimal::ZERO,
            total_buys: 0,
            history: Vec::new(),
            current_streak: 0,
            best_streak: 0,
            worst_streak: 0,
        }
    }
}

struct TradeInfo {
    idx: usize,
    up_token: String,
    down_token: String,
    up_shares: Decimal,
    down_shares: Decimal,
    total_spent: Decimal,
    hedge_recovered: Decimal,          // receita da venda do lado perdedor
    hedge_sold_side: Option<String>,   // qual lado foi vendido
    tp_sold: bool,                     // take profit executed
    tp_payout: Decimal,                // how much received from TP sell
}

pub struct Sniper4 {
    pub config: RwLock<Sniper4Config>,
    pub stats: RwLock<Sniper4Stats>,
    running: RwLock<bool>,
    bankroll: RwLock<Decimal>,           // saldo disponivel (0 = ilimitado)
    bankroll_initial: RwLock<Decimal>,   // banca inicial pra calculo de ROI
}

impl Sniper4 {
    pub fn new(config: Sniper4Config) -> Arc<Self> {
        let bank = config.bankroll;
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(Sniper4Stats::default()),
            running: RwLock::new(false),
            bankroll: RwLock::new(bank),
            bankroll_initial: RwLock::new(bank),
        })
    }

    /// Sincroniza a banca com o valor atual do config (chamar antes de run).
    pub async fn reset_bankroll(&self) {
        let bank = self.config.read().await.bankroll;
        *self.bankroll.write().await = bank;
        *self.bankroll_initial.write().await = bank;
    }

    fn has_bankroll(&self) -> bool {
        self.bankroll_initial.try_read().map(|b| *b > Decimal::ZERO).unwrap_or(false)
    }

    /// Tenta debitar `amount` da banca. Retorna quanto realmente pode debitar (pode ser menos se saldo insuficiente).
    async fn bank_debit(&self, amount: Decimal) -> Decimal {
        if !self.has_bankroll() { return amount; }
        let mut bal = self.bankroll.write().await;
        let available = amount.min(*bal).max(Decimal::ZERO);
        *bal -= available;
        available
    }

    /// Credita `amount` na banca (payout, hedge recovery).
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
        println!("{}[S4]{} Stop requested", C_CYN, C_RST);
    }

    pub async fn status(&self) -> String {
        let s = self.stats.read().await;
        let c = self.config.read().await;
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

        let initial = *self.bankroll_initial.read().await;
        let bank_line = if initial > Decimal::ZERO {
            let bal = self.get_bankroll().await;
            let roi = ((bal - initial) / initial * dec!(100)).round_dp(2);
            format!(
                "\n             Bankroll ${:.2} / ${:.2} | ROI {:+.2}%",
                bal, initial, roi
            )
        } else {
            String::new()
        };
        let mut report = format!(
            "\n----------------------------------------------------------\n\
             [SNIPER4 DUAL DCA] {} | Side budget ${} | Total max ${}\n\
             Range {}%-{}% | Max price ${} | Min order ${}\n\
             Window {}s | Freeze {}s | Cooldown {}s/+{}% | Resolve {} | {}\n\
             Spread max ${} | TP @${} last {}s\n\
             Volume {} trades/{}s | Skip EST {:?}\n\
             ----------------------------------------------------------\n\
             Trades {} | Wins {} | Losses {} | Pending {}\n\
             WR {} | Streak {} | Best {} | Worst {}\n\
             Buys {} total | Spent ${:.2} | PnL ${:.2} | Avg ${:.2}/trade{}\n\
             Skipped {} no-signal | {} low-vol | {} hour-filter\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.budget_per_side_usd,
            c.budget_per_side_usd * dec!(2),
            c.threshold_min,
            c.threshold_max,
            c.max_entry_price,
            c.min_order_usd,
            c.wait_window_secs,
            c.final_freeze_secs,
            c.cooldown_secs,
            c.cooldown_delta_pct,
            if c.resolve_after_close { "close" } else { "proxy" },
            if c.uncapped { "NOMAX" } else { "capped" },
            c.max_spread,
            c.take_profit_price,
            c.take_profit_secs,
            c.min_trades_in_volume_window,
            c.volume_window_secs,
            c.skip_hours_est,
            s.trades,
            s.wins,
            s.losses,
            s.pending,
            win_rate,
            s.current_streak,
            s.best_streak,
            s.worst_streak,
            s.total_buys,
            s.total_spent,
            s.total_pnl,
            avg_pnl,
            bank_line,
            s.skipped_no_signal,
            s.skipped_low_volume,
            s.skipped_hour_filter
        );

        if !s.history.is_empty() {
            report.push_str("\n  HISTORICO:");
            let start = s.history.len().saturating_sub(20);
            for (i, t) in s.history[start..].iter().enumerate() {
                let up_avg = if t.up_bought_shares.is_zero() { Decimal::ZERO } else { (t.up_spent / t.up_bought_shares).round_dp(2) };
                let down_avg = if t.down_bought_shares.is_zero() { Decimal::ZERO } else { (t.down_spent / t.down_bought_shares).round_dp(2) };
                // Sides display: only show sides that had buys
                let sides = if !t.up_spent.is_zero() && !t.down_spent.is_zero() {
                    format!("UP ${:.2}@{:.2} DN ${:.2}@{:.2}", t.up_spent, up_avg, t.down_spent, down_avg)
                } else if !t.up_spent.is_zero() {
                    format!("UP ${:.2}@{:.2}", t.up_spent, up_avg)
                } else {
                    format!("DN ${:.2}@{:.2}", t.down_spent, down_avg)
                };
                report.push_str(&format!(
                    "\n  #{:<3} {} {:>3} | {} | ${:.2} | {}",
                    start + i + 1,
                    t.time,
                    t.asset,
                    sides,
                    t.total_spent,
                    t.result,
                ));
            }
            report.push_str("\n----------------------------------------------------------");
        }
        report
    }

    fn target_spend(budget: Decimal, move_pct: Decimal, thr_min: Decimal, thr_max: Decimal, uncapped: bool) -> Decimal {
        if move_pct < thr_min {
            return Decimal::ZERO;
        }
        let range = thr_max - thr_min;
        if range <= Decimal::ZERO {
            return budget;
        }
        let x = if uncapped {
            ((move_pct - thr_min) / range).max(Decimal::ZERO)
        } else {
            ((move_pct - thr_min) / range).max(Decimal::ZERO).min(Decimal::ONE)
        };
        (budget * x).round_dp(2)
    }

    async fn resolve_trade(&self, t: &TradeInfo, market: &Market, prices: &PriceMap) {
        // If take-profit already sold, resolve immediately
        if t.tp_sold {
            let pnl = t.tp_payout - t.total_spent;
            let mut s = self.stats.write().await;
            if t.idx >= s.history.len() { return; }
            s.pending = s.pending.saturating_sub(1);
            s.total_pnl += pnl;
            if pnl >= Decimal::ZERO {
                s.wins += 1;
                if s.current_streak > 0 { s.current_streak += 1; } else { s.current_streak = 1; }
                if s.current_streak > s.best_streak { s.best_streak = s.current_streak; }
            } else {
                s.losses += 1;
                if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }
            }
            let bank_tag = if self.has_bankroll() { format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST) } else { String::new() };
            s.history[t.idx].result = format!("{} TP ${:.2}", if pnl >= Decimal::ZERO { "WIN" } else { "LOSS" }, pnl);
            let (tag_c, tag) = if pnl >= Decimal::ZERO { (C_BGRN, "WIN-TP") } else { (C_BRED, "LOSS-TP") };
            println!("{}[S4]{} {} {} #{} {}{}{} ${:+.2}{}{}", C_CYN, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1, tag_c, tag, C_RST, pnl, bank_tag, C_RST);
            log_s4(if pnl >= Decimal::ZERO { "WIN_TP" } else { "LOSS_TP" }, &s.history[t.idx].asset, "TP", &[
                ("spent", format!("{:.2}", t.total_spent)),
                ("received", format!("{:.2}", t.tp_payout)),
                ("pnl", format!("{:.2}", pnl)),
                ("slug", format!("\"{}\"", market.slug)),
            ]);
            return;
        }

        let resolve_after_close = self.config.read().await.resolve_after_close;
        let wait_until = if resolve_after_close {
            market.end_time_ms + 1_500
        } else {
            market.end_time_ms - 10_000
        };
        let wait_ms = wait_until - now_ms();
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms as u64)).await;
        }

        let attempts = if resolve_after_close { 60 } else { 30 };
        let mut winner_up: Option<bool> = None;
        for _ in 0..attempts {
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
        if t.idx >= s.history.len() {
            return;
        }

        match winner_up {
            Some(is_up) => {
                let winner = if is_up { "UP" } else { "DOWN" };
                let payout = if is_up { t.up_shares } else { t.down_shares };
                // PnL = shares do vencedor (valem $1 cada) - total gasto
                let pnl = payout - t.total_spent;
                s.pending = s.pending.saturating_sub(1);
                s.total_pnl += pnl;

                // Bankroll: creditar payout das shares vencedoras (valem $1 cada)
                self.bank_credit(payout).await;

                if pnl >= Decimal::ZERO {
                    s.wins += 1;
                    if s.current_streak > 0 { s.current_streak += 1; } else { s.current_streak = 1; }
                    if s.current_streak > s.best_streak { s.best_streak = s.current_streak; }
                } else {
                    s.losses += 1;
                    if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                    if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }
                }
                let bank_tag = if self.has_bankroll() { format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST) } else { String::new() };
                s.history[t.idx].result = format!("{} {} ${:.2}", if pnl >= Decimal::ZERO { "WIN" } else { "LOSS" }, winner, pnl);
                let (tag_c, tag) = if pnl >= Decimal::ZERO { (C_BGRN, "WIN") } else { (C_BRED, "LOSS") };
                println!("{}[S4]{} {} {} #{} {}{} {} ${:+.2}{}{}", C_CYN, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1, tag_c, tag, winner, pnl, bank_tag, C_RST);
                log_s4(if pnl >= Decimal::ZERO { "WIN" } else { "LOSS" }, &s.history[t.idx].asset, winner, &[
                    ("spent", format!("{:.2}", t.total_spent)),
                    ("pnl", format!("{:.2}", pnl)),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
            }
            None => {
                s.pending = s.pending.saturating_sub(1);
                s.history[t.idx].result = "UNKNOWN".to_string();
                println!("{}[S4]{} {} {} #{} {}UNKNOWN{}", C_CYN, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1, C_YEL, C_RST);
                log_s4("UNKNOWN", &s.history[t.idx].asset, "DUAL", &[
                    ("spent", format!("{:.2}", t.total_spent)),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
            }
        }
    }

    async fn snipe_market_dual(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        ticker: &AssetTicker,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<Option<TradeInfo>> {
        let cfg = self.config.read().await;
        let budget = cfg.budget_per_side_usd;
        let thr_min = cfg.threshold_min;
        let thr_max = cfg.threshold_max;
        let pmax = cfg.max_entry_price;
        let min_order = cfg.min_order_usd;
        let cooldown = cfg.cooldown_secs;
        let cooldown_delta = cfg.cooldown_delta_pct;
        let wait_window = cfg.wait_window_secs;
        let freeze_secs = cfg.final_freeze_secs;
        let vwin = cfg.volume_window_secs;
        let vmin = cfg.min_trades_in_volume_window;
        let skip_hours = cfg.skip_hours_est.clone();
        let trend_win = cfg.trend_window_secs;
        let trend_min = cfg.trend_min_pct;
        let uncapped = cfg.uncapped;
        let max_spread = cfg.max_spread;
        let tp_price = cfg.take_profit_price;
        let tp_secs = cfg.take_profit_secs;
        drop(cfg);

        if !skip_hours.is_empty() {
            let utc_hour = Utc::now().hour();
            let est_hour = (utc_hour + 24 - 5) % 24;
            if skip_hours.contains(&est_hour) {
                let mut s = self.stats.write().await;
                s.skipped_hour_filter += 1;
                return Ok(None);
            }
        }

        // Use the actual candle open time (end - 5min) instead of now,
        // so pct_change aligns with what Polymarket is pricing.
        let candle_duration_ms: i64 = 5 * 60 * 1000;
        let candle_open_ts = market.end_time_ms - candle_duration_ms;
        // If we're late, open_ts = candle open; pct will reflect full candle move.
        // If ticker doesn't have data from that far back, pct_change_since returns None
        // and we wait for new data.
        let open_ts = candle_open_ts;
        let open_price = match ticker.latest() { Some(p) => p, None => return Ok(None) };
        let trend = if trend_win > 0 { ticker.trend(trend_win).unwrap_or(Decimal::ZERO) } else { Decimal::ZERO };
        let trend_label = if trend > trend_min { "BULL" } else if trend < -trend_min { "BEAR" } else { "NEUT" };
        let elapsed_at_start = (now_ms() - candle_open_ts).max(0);
        println!(
            "{}[S4]{} {} {} {}{}{} ${:.0} {:+.2}% {:.0}s",
            C_CYN, C_RST, now_fmt(), asset_name, C_DIM, trend_label, C_RST, open_price, trend, elapsed_at_start as f64 / 1000.0,
        );

        // Pre-warm fee/tick metadata so first order doesn't pay HTTP latency
        {
            let mut c = client.lock().await;
            c.warm_order_metadata_pair(&market.up_token_id, &market.down_token_id).await;
        }

        let signal_deadline = candle_open_ts + (wait_window as i64) * 1000;
        let freeze_deadline = market.end_time_ms - (freeze_secs as i64) * 1000;

        let mut up_spent = Decimal::ZERO;
        let mut down_spent = Decimal::ZERO;
        let mut up_shares = Decimal::ZERO;
        let mut down_shares = Decimal::ZERO;
        let mut up_bought_shares = Decimal::ZERO;
        let mut down_bought_shares = Decimal::ZERO;
        let mut last_up = 0_i64;
        let mut last_down = 0_i64;
        let mut last_up_pct = Decimal::ZERO;   // BTC move% at last UP buy
        let mut last_down_pct = Decimal::ZERO; // BTC move% at last DN buy
        let mut max_abs = Decimal::ZERO;
        let mut buys = 0_u32;
        let mut volume_checked = false;
        // hedge disabled
        let mut events: Vec<String> = Vec::new();

        loop {
            if !self.is_running().await { break; }
            let now = now_ms();
            if now >= freeze_deadline { break; }
            if !uncapped && up_spent >= budget && down_spent >= budget {
                break;
            }

            let pct = match ticker.pct_change_since(open_ts) {
                Some(v) => v,
                None => { sleep(Duration::from_millis(100)).await; continue; }
            };
            let abs = pct.abs();
            if abs > max_abs { max_abs = abs; }

            if !volume_checked && abs >= thr_min {
                let trades_recent = ticker.trade_count_last_secs(vwin).unwrap_or(0);
                if trades_recent < vmin {
                    let mut s = self.stats.write().await;
                    s.skipped_low_volume += 1;
                    return Ok(None);
                }
                volume_checked = true;
            }

            let can_open_up = now < signal_deadline || up_spent > Decimal::ZERO;
            let can_open_down = now < signal_deadline || down_spent > Decimal::ZERO;

            // ── UP side ──
            if pct >= thr_min && can_open_up && (uncapped || up_spent < budget)
                && (last_up == 0 || (now - last_up >= (cooldown as i64) * 1000
                    && (cooldown_delta.is_zero() || pct - last_up_pct >= cooldown_delta)))
            {
                let target = Self::target_spend(budget, pct, thr_min, thr_max, uncapped);
                let to_buy = target - up_spent;
                if to_buy >= min_order {
                    let (up_ask, up_bid) = get_ask_bid(prices, &market.up_token_id).await;
                    // Spread filter
                    if let (Some(a), Some(b)) = (up_ask, up_bid) {
                        if !max_spread.is_zero() && a - b > max_spread {
                            sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    }
                    if let Some(ask) = up_ask {
                        if ask <= pmax && !ask.is_zero() {
                            let mut stake = if uncapped { to_buy.round_dp(2) } else { to_buy.min(budget - up_spent).round_dp(2) };
                            // Bankroll: limitar ao saldo disponível
                            stake = self.bank_debit(stake).await;
                            if stake >= dec!(1) {
                                let result = {
                                    let mut c = client.lock().await;
                                    c.market_buy_fast_capped(&market.up_token_id, stake, Some(ask), Some(pmax)).await
                                };
                                match result {
                                    Ok(resp) => {
                                        let fill = resp.fill_price.unwrap_or(ask);
                                        let executed = resp.filled_usdc.unwrap_or(stake).min(stake).max(Decimal::ZERO);
                                        if executed.is_zero() {
                                            // Nada executado: devolve stake integral.
                                            self.bank_credit(stake).await;
                                            println!("{}[S4]{} {} {} {}BUY UP NOFILL{} ${:.2}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, stake);
                                            continue;
                                        }
                                        if executed < stake {
                                            // Execucao parcial: devolve sobra reservada da banca.
                                            self.bank_credit(stake - executed).await;
                                        }
                                        let shares = resp.filled_shares.unwrap_or_else(|| {
                                            if fill > Decimal::ZERO { executed / fill } else { Decimal::ZERO }
                                        });
                                        up_spent += executed;
                                        up_shares += shares;
                                        up_bought_shares += shares;
                                        last_up = now;
                                        last_up_pct = pct;
                                        buys += 1;
                                        let bank_tag = if self.has_bankroll() { format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST) } else { String::new() };
                                        let ev = format!(
                                            "  {} {}BUY UP{} ${:.2} @{:.3} {:.0}sh [{:.0}/{:.0}] {:+.2}%{}",
                                            now_fmt(), C_GRN, C_RST, executed, fill, shares, up_spent, budget, pct, bank_tag,
                                        );
                                        println!("{}[S4]{}{}", C_CYN, C_RST, ev);
                                        events.push(ev);
                                        log_s4("BUY", asset_name, "UP", &[("mv", format!("{:.3}", pct)), ("fill", format!("{:.3}", fill)), ("stake", format!("{:.2}", executed)), ("total", format!("{:.2}", up_spent + down_spent))]);
                                    }
                                    Err(e) => {
                                        // Compra falhou — devolver stake à banca
                                        self.bank_credit(stake).await;
                                        println!("{}[S4]{} {} {} {}BUY UP FAIL{} ${:.2} @{:.3} {}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, stake, ask, e);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // ── DOWN side ──
            if pct <= -thr_min && can_open_down && (uncapped || down_spent < budget)
                && (last_down == 0 || (now - last_down >= (cooldown as i64) * 1000
                    && (cooldown_delta.is_zero() || (-pct) - (-last_down_pct) >= cooldown_delta)))
            {
                let move_down = -pct;
                let target = Self::target_spend(budget, move_down, thr_min, thr_max, uncapped);
                let to_buy = target - down_spent;
                if to_buy >= min_order {
                    let (dn_ask, dn_bid) = get_ask_bid(prices, &market.down_token_id).await;
                    // Spread filter
                    if let (Some(a), Some(b)) = (dn_ask, dn_bid) {
                        if !max_spread.is_zero() && a - b > max_spread {
                            sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    }
                    if let Some(ask) = dn_ask {
                        if ask <= pmax && !ask.is_zero() {
                            let mut stake = if uncapped { to_buy.round_dp(2) } else { to_buy.min(budget - down_spent).round_dp(2) };
                            // Bankroll: limitar ao saldo disponível
                            stake = self.bank_debit(stake).await;
                            if stake >= dec!(1) {
                                let result = {
                                    let mut c = client.lock().await;
                                    c.market_buy_fast_capped(&market.down_token_id, stake, Some(ask), Some(pmax)).await
                                };
                                match result {
                                    Ok(resp) => {
                                        let fill = resp.fill_price.unwrap_or(ask);
                                        let executed = resp.filled_usdc.unwrap_or(stake).min(stake).max(Decimal::ZERO);
                                        if executed.is_zero() {
                                            // Nada executado: devolve stake integral.
                                            self.bank_credit(stake).await;
                                            println!("{}[S4]{} {} {} {}BUY DN NOFILL{} ${:.2}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, stake);
                                            continue;
                                        }
                                        if executed < stake {
                                            // Execucao parcial: devolve sobra reservada da banca.
                                            self.bank_credit(stake - executed).await;
                                        }
                                        let shares = resp.filled_shares.unwrap_or_else(|| {
                                            if fill > Decimal::ZERO { executed / fill } else { Decimal::ZERO }
                                        });
                                        down_spent += executed;
                                        down_shares += shares;
                                        down_bought_shares += shares;
                                        last_down = now;
                                        last_down_pct = pct;
                                        buys += 1;
                                        let bank_tag = if self.has_bankroll() { format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST) } else { String::new() };
                                        let ev = format!(
                                            "  {} {}BUY DN{} ${:.2} @{:.3} {:.0}sh [{:.0}/{:.0}] {:+.2}%{}",
                                            now_fmt(), C_RED, C_RST, executed, fill, shares, down_spent, budget, pct, bank_tag,
                                        );
                                        println!("{}[S4]{}{}", C_CYN, C_RST, ev);
                                        events.push(ev);
                                        log_s4("BUY", asset_name, "DN", &[("mv", format!("{:.3}", pct)), ("fill", format!("{:.3}", fill)), ("stake", format!("{:.2}", executed)), ("total", format!("{:.2}", up_spent + down_spent))]);
                                    }
                                    Err(e) => {
                                        // Compra falhou — devolver stake à banca
                                        self.bank_credit(stake).await;
                                        println!("{}[S4]{} {} {} {}BUY DN FAIL{} ${:.2} @{:.3} {}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, stake, ask, e);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if now >= signal_deadline && up_spent.is_zero() && down_spent.is_zero() { break; }
            sleep(Duration::from_millis(50)).await;
        }

        if up_spent.is_zero() && down_spent.is_zero() {
            let mut s = self.stats.write().await;
            s.skipped_no_signal += 1;
            log_s4("SKIP", asset_name, "-", &[("reason", "\"no_signal\"".to_string()), ("max_mv", format!("{:.3}", max_abs))]);
            return Ok(None);
        }

        // ── Take Profit: sell winning side if bid >= tp_price in last tp_secs ──
        let mut tp_sold = false;
        let mut tp_payout = Decimal::ZERO;
        if !tp_price.is_zero() && tp_secs > 0 && (up_shares > Decimal::ZERO || down_shares > Decimal::ZERO) {
            let tp_start = market.end_time_ms - (tp_secs as i64) * 1000;
            let wait_tp = tp_start - now_ms();
            if wait_tp > 0 {
                sleep(Duration::from_millis(wait_tp as u64)).await;
            }
            // Monitor bids until market close - 2s
            let tp_deadline = market.end_time_ms - 2000;
            while now_ms() < tp_deadline && self.is_running().await && !tp_sold {
                let up_bid = get_bid(prices, &market.up_token_id).await;
                let dn_bid = get_bid(prices, &market.down_token_id).await;

                // Check UP side TP
                if up_shares > Decimal::ZERO {
                    if let Some(bid) = up_bid {
                        if bid >= tp_price {
                            let result = {
                                let mut c = client.lock().await;
                                c.market_sell_fast(&market.up_token_id, up_shares, Some(bid)).await
                            };
                            match result {
                                Ok(resp) => {
                                    let sell_price = resp.fill_price.unwrap_or(bid);
                                    let received = resp.filled_usdc.unwrap_or(up_shares * sell_price);
                                    tp_payout = received;
                                    tp_sold = true;
                                    self.bank_credit(received).await;
                                    println!("{}[S4]{} {} {} {}TP SELL UP{} {:.0}sh @{:.3} → ${:.2}",
                                        C_CYN, C_RST, now_fmt(), asset_name, C_BGRN, C_RST, up_shares, sell_price, received);
                                    log_s4("TP_SELL", asset_name, "UP", &[
                                        ("shares", format!("{:.0}", up_shares)),
                                        ("price", format!("{:.3}", sell_price)),
                                        ("received", format!("{:.2}", received)),
                                    ]);
                                }
                                Err(e) => {
                                    println!("{}[S4]{} {} {} {}TP SELL UP FAIL{} {}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, e);
                                }
                            }
                        }
                    }
                }
                // Check DN side TP
                if !tp_sold && down_shares > Decimal::ZERO {
                    if let Some(bid) = dn_bid {
                        if bid >= tp_price {
                            let result = {
                                let mut c = client.lock().await;
                                c.market_sell_fast(&market.down_token_id, down_shares, Some(bid)).await
                            };
                            match result {
                                Ok(resp) => {
                                    let sell_price = resp.fill_price.unwrap_or(bid);
                                    let received = resp.filled_usdc.unwrap_or(down_shares * sell_price);
                                    tp_payout = received;
                                    tp_sold = true;
                                    self.bank_credit(received).await;
                                    println!("{}[S4]{} {} {} {}TP SELL DN{} {:.0}sh @{:.3} → ${:.2}",
                                        C_CYN, C_RST, now_fmt(), asset_name, C_BGRN, C_RST, down_shares, sell_price, received);
                                    log_s4("TP_SELL", asset_name, "DN", &[
                                        ("shares", format!("{:.0}", down_shares)),
                                        ("price", format!("{:.3}", sell_price)),
                                        ("received", format!("{:.2}", received)),
                                    ]);
                                }
                                Err(e) => {
                                    println!("{}[S4]{} {} {} {}TP SELL DN FAIL{} {}", C_CYN, C_RST, now_fmt(), asset_name, C_RED, C_RST, e);
                                }
                            }
                        }
                    }
                }
                if !tp_sold {
                    sleep(Duration::from_millis(200)).await;
                }
            }
        }

        let total_spent = up_spent + down_spent;
        let idx;
        {
            let mut s = self.stats.write().await;
            s.trades += 1;
            s.pending += 1;
            s.total_spent += total_spent;
            s.total_buys += buys;
            idx = s.history.len();
            s.history.push(TradeRecord {
                asset: asset_name.to_string(),
                time: now_fmt(),
                up_spent,
                down_spent,
                up_shares,
                down_shares,
                up_bought_shares,
                down_bought_shares,
                total_spent,
                hedge_sold_side: None,
                hedge_recovered: Decimal::ZERO,
                result: "PENDING".to_string(),
            });
        }
        // ── Summary box ──
        let up_avg = if up_bought_shares.is_zero() { Decimal::ZERO } else { (up_spent / up_bought_shares).round_dp(3) };
        let down_avg = if down_bought_shares.is_zero() { Decimal::ZERO } else { (down_spent / down_bought_shares).round_dp(3) };
        println!("{}=== {} {} {} buys ================================{}", C_CYN, asset_name, now_fmt(), buys, C_RST);
        for ev in &events {
            println!("{}", ev);
        }
        println!("{}  -----------------------------------------{}", C_DIM, C_RST);
        let up_info = if !up_spent.is_zero() {
            format!("{}UP{} ${:.2} ({:.0}sh @{:.3})", C_GRN, C_RST, up_spent, up_bought_shares, up_avg)
        } else { String::new() };
        let dn_info = if !down_spent.is_zero() {
            format!("{}DN{} ${:.2} ({:.0}sh @{:.3})", C_RED, C_RST, down_spent, down_bought_shares, down_avg)
        } else { String::new() };
        let sep = if !up_spent.is_zero() && !down_spent.is_zero() { " | " } else { "" };
        println!("  {}{}{}", up_info, sep, dn_info);
        println!("  Total ${:.2}", total_spent);
        println!("{}============================================={}", C_CYN, C_RST);
        log_s4("DONE", asset_name, "DUAL", &[("up", format!("{:.2}", up_spent)), ("dn", format!("{:.2}", down_spent)), ("total", format!("{:.2}", total_spent))]);

        Ok(Some(TradeInfo {
            idx,
            up_token: market.up_token_id.clone(),
            down_token: market.down_token_id.clone(),
            up_shares,
            down_shares,
            total_spent,
            hedge_recovered: Decimal::ZERO,
            hedge_sold_side: None,
            tp_sold,
            tp_payout,
        }))
    }

    pub async fn run(self: &Arc<Self>, assets: Vec<Sniper4Asset>, client: Arc<Mutex<ClobClient>>, prices: PriceMap) {
        *self.running.write().await = true;
        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("{}[S4]{} Started -- watching {}", C_CYN, C_RST, names.join(", "));

        let mut handles = Vec::new();
        for asset in assets {
            let sn = Arc::clone(self);
            // Each asset gets its own ClobClient clone — independent HTTP pool,
            // no mutex contention between assets placing orders concurrently.
            let asset_client = {
                let c = client.lock().await;
                match c.clone_fresh() {
                    Ok(fresh) => Arc::new(Mutex::new(fresh)),
                    Err(e) => {
                        println!("{}[S4]{} {} {}clone_fresh failed{}: {}", C_CYN, C_RST, asset.name, C_RED, C_RST, e);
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

    async fn run_asset_loop(self: &Arc<Self>, asset: &Sniper4Asset, client: &Arc<Mutex<ClobClient>>, prices: &PriceMap) {
        let mut last_condition_id = String::new();
        let mut last_missing_log_ms: i64 = 0;
        let mut last_expired_log_ms: i64 = 0;

        loop {
            if !self.is_running().await { break; }
            if !self.config.read().await.enabled {
                sleep(Duration::from_secs(5)).await;
                continue;
            }

            let market = { asset.market_slot.lock().await.clone() };
            let market = match market {
                Some(m) if m.timeframe == "5m" => m,
                Some(m) => {
                    let now = now_ms();
                    if now - last_missing_log_ms >= 120_000 {
                        println!("{}[S4] {} aguardando mercado valido (tf: {}){}", C_DIM, asset.name, m.timeframe, C_RST);
                        last_missing_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
                None => {
                    let now = now_ms();
                    if now - last_missing_log_ms >= 120_000 {
                        println!("{}[S4] {} aguardando discovery{}", C_DIM, asset.name, C_RST);
                        last_missing_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            if now_ms() >= market.end_time_ms {
                let now = now_ms();
                if now - last_expired_log_ms >= 120_000 {
                    println!("{}[S4] {} aguardando refresh{}", C_DIM, asset.name, C_RST);
                    last_expired_log_ms = now;
                }
                sleep(Duration::from_secs(2)).await;
                continue;
            }

            if market.condition_id == last_condition_id {
                let remaining = market.end_time_ms - now_ms();
                sleep(Duration::from_millis(remaining.max(1000).min(5000) as u64)).await;
                continue;
            }

            // Wait until candle actually opens (end_time - 5min) before entering
            let candle_open = market.end_time_ms - 5 * 60 * 1000;
            let wait_for_open = candle_open - now_ms();
            if wait_for_open > 0 {
                let mut left = wait_for_open;
                while left > 0 && self.is_running().await {
                    let remaining_s = (market.end_time_ms - now_ms()) / 1000;
                    print!("\r{}[S4]{} {} aguardando abertura... {}s   ", C_CYN, C_RST, asset.name, remaining_s);
                    IoWrite::flush(&mut std::io::stdout()).ok();
                    let chunk = left.min(1_000);
                    sleep(Duration::from_millis(chunk as u64)).await;
                    left = candle_open - now_ms();
                }
                println!();
                if !self.is_running().await { break; }
            }

            last_condition_id = market.condition_id.clone();

            let trade_info = match self.snipe_market_dual(&asset.name, &market, &asset.ticker, client, prices).await {
                Ok(info) => info,
                Err(e) => {
                    println!("{}[S4]{} {} {}error{}: {:#}", C_CYN, C_RST, asset.name, C_RED, C_RST, e);
                    None
                }
            };
            if let Some(t) = &trade_info {
                self.resolve_trade(t, &market, prices).await;
            } else {
                // No position — still wait and show live prices until market closes
                let wait_until = market.end_time_ms + 2_000;
                while now_ms() < wait_until && self.is_running().await {
                    let remaining_s = (market.end_time_ms - now_ms()).max(0) / 1000;
                    let up_bid = get_bid(prices, &market.up_token_id).await;
                    let dn_bid = get_bid(prices, &market.down_token_id).await;
                    let pct = asset.ticker.pct_change_since(market.end_time_ms - 5 * 60 * 1000)
                        .unwrap_or(Decimal::ZERO);
                    let up_s = up_bid.map_or("-".to_string(), |v| format!("{:.2}", v));
                    let dn_s = dn_bid.map_or("-".to_string(), |v| format!("{:.2}", v));
                    print!("\r{}[S4]{} {} {}UP{} {} | {}DN{} {} | mv {:+.3}% | {}s   ",
                        C_CYN, C_RST, asset.name, C_GRN, C_RST, up_s, C_RED, C_RST, dn_s, pct, remaining_s);
                    IoWrite::flush(&mut std::io::stdout()).ok();
                    sleep(Duration::from_secs(1)).await;
                }
                println!(); // newline after carriage-return display
            }

            // Guarantee we never move to next market before this one ends
            let final_wait = market.end_time_ms + 2_000 - now_ms();
            if final_wait > 0 {
                sleep(Duration::from_millis(final_wait as u64)).await;
            }
        }
    }
}
