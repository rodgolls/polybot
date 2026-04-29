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
use crate::prices::{get_ask, get_bid, get_ask_bid};
use crate::types::{Market, PriceMap};

// ── Session ID ──────────────────────────────────────────────────────────────
static SESSION_ID: OnceLock<String> = OnceLock::new();

fn session_id() -> &'static str {
    SESSION_ID.get_or_init(|| {
        let pid = std::process::id();
        let ts = Utc::now().timestamp() as u32;
        format!("sc{:04x}{:04x}", pid & 0xFFFF, ts & 0xFFFF)
    })
}

fn log_scalp(event: &str, asset: &str, side: &str, fields: &[(&str, String)]) {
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
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open("scalper_log.jsonl") {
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
const C_CYN: &str = "\x1b[36m";
const C_BGRN: &str = "\x1b[1;32m";
const C_BRED: &str = "\x1b[1;31m";
const C_BYEL: &str = "\x1b[1;33m";

const TAG: &str = "[SCALP]";

// ── Config ──────────────────────────────────────────────────────────────────
pub struct ScalperConfig {
    pub budget_per_market: Decimal,  // max $ to spend per market window
    pub order_size: Decimal,         // $ per FOK buy order
    pub max_entry: Decimal,          // max ask to trigger buys (0.26)
    pub min_entry: Decimal,          // min ask (avoid dust, 0.04)
    pub buy_window_secs: u64,        // buy period from market start (75s)
    pub exit_deadline_secs: u64,     // forced exit at this second (120s)
    pub stop_loss_pct: Decimal,      // % loss to cut (-25%)
    pub take_profit_pct: Decimal,    // % gain to take (+20%)
    pub moonbag_threshold: Decimal,  // price multiplier for 2x rule (2.0)
    pub moonbag_stop: Decimal,       // stop for remaining shares after 2x sell (0.40)
    pub cooldown_ms: u64,            // between buy orders
    pub circuit_breaker_losses: u32,
    pub circuit_breaker_pause_min: u64,
    pub bankroll: Decimal,           // total budget (0 = unlimited)
}

impl Default for ScalperConfig {
    fn default() -> Self {
        Self {
            budget_per_market: dec!(30),
            order_size: dec!(5),
            max_entry: dec!(0.26),
            min_entry: dec!(0.04),
            buy_window_secs: 75,
            exit_deadline_secs: 120,
            stop_loss_pct: dec!(0.25),     // -25%
            take_profit_pct: dec!(0.20),   // +20%
            moonbag_threshold: dec!(2.0),  // 2x
            moonbag_stop: dec!(0.40),
            cooldown_ms: 300,
            circuit_breaker_losses: 5,
            circuit_breaker_pause_min: 15,
            bankroll: Decimal::ZERO,
        }
    }
}

// ── Asset descriptor ────────────────────────────────────────────────────────
pub struct ScalperAsset {
    pub name: String,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

// ── Position tracking ───────────────────────────────────────────────────────
struct ScalpPosition {
    token_id: String,
    side: String,
    total_shares: Decimal,
    total_cost: Decimal,
    avg_entry: Decimal,
    order_count: u32,
}

// ── Trade record ────────────────────────────────────────────────────────────
#[derive(Clone)]
struct ScalpRecord {
    asset: String,
    time: String,
    side: String,
    cost: Decimal,
    entry_avg: Decimal,
    shares: Decimal,
    exit_price: Decimal,
    pnl: Decimal,
    hold_secs: u64,
    reason: String,
}

// ── Stats ───────────────────────────────────────────────────────────────────
#[derive(Default)]
pub struct ScalperStats {
    trades: u32,
    wins: u32,
    losses: u32,
    total_pnl: Decimal,
    total_invested: Decimal,
    total_revenue: Decimal,
    skipped_no_otm: u32,
    skipped_circuit_breaker: u32,
    moonbags: u32,
    history: Vec<ScalpRecord>,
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
pub struct Scalper {
    pub config: RwLock<ScalperConfig>,
    stats: RwLock<ScalperStats>,
    running: RwLock<bool>,
    bankroll_balance: RwLock<Decimal>,
    bankroll_initial: RwLock<Decimal>,
    circuit_breaker: RwLock<CircuitBreaker>,
}

impl Scalper {
    pub fn new(config: ScalperConfig) -> Arc<Self> {
        let bank = config.bankroll;
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(ScalperStats::default()),
            running: RwLock::new(false),
            bankroll_balance: RwLock::new(bank),
            bankroll_initial: RwLock::new(bank),
            circuit_breaker: RwLock::new(CircuitBreaker::new()),
        })
    }

    pub async fn reset_bankroll(&self) {
        let bank = self.config.read().await.bankroll;
        *self.bankroll_balance.write().await = bank;
        *self.bankroll_initial.write().await = bank;
    }

    fn has_bankroll(&self) -> bool {
        self.bankroll_initial.try_read().map(|b| *b > Decimal::ZERO).unwrap_or(false)
    }

    async fn bank_debit(&self, amount: Decimal) -> Decimal {
        if !self.has_bankroll() { return amount; }
        let mut bal = self.bankroll_balance.write().await;
        let available = amount.min(*bal).max(Decimal::ZERO);
        *bal -= available;
        available
    }

    async fn bank_credit(&self, amount: Decimal) {
        if !self.has_bankroll() { return; }
        let mut bal = self.bankroll_balance.write().await;
        *bal += amount;
    }

    pub async fn get_bankroll(&self) -> Decimal {
        *self.bankroll_balance.read().await
    }

    pub async fn is_running(&self) -> bool {
        *self.running.read().await
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;
        println!("{}{}{} Stop requested", C_CYN, TAG, C_RST);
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
             [SCALPER OTM] {} | Budget ${}/mkt | Order ${}\n\
             Entry {:.2}-{:.2} | Buy window {}s | Exit deadline {}s\n\
             Stop -{}% | TP +{}% | 2x sell entry, hold rest (stop @{})\n\
             Circuit breaker: {} losses -> {}min pause{}\n\
             ----------------------------------------------------------\n\
             Trades {} | Wins {} | Losses {} | WR {} | Moonbags {}\n\
             Invested ${:.2} | Revenue ${:.2} | PnL ${:.2} | Avg ${:.2}/trade{}\n\
             Skipped: {} no-OTM | {} CB\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.budget_per_market,
            c.order_size,
            c.min_entry,
            c.max_entry,
            c.buy_window_secs,
            c.exit_deadline_secs,
            c.stop_loss_pct * dec!(100),
            c.take_profit_pct * dec!(100),
            c.moonbag_stop,
            c.circuit_breaker_losses,
            c.circuit_breaker_pause_min,
            cb_tag,
            s.trades,
            s.wins,
            s.losses,
            win_rate,
            s.moonbags,
            s.total_invested,
            s.total_revenue,
            s.total_pnl,
            avg_pnl,
            bank_tag,
            s.skipped_no_otm,
            s.skipped_circuit_breaker,
        );

        let len = s.history.len();
        if len > 0 {
            let start = if len > 20 { len - 20 } else { 0 };
            for (i, t) in s.history[start..].iter().enumerate() {
                let tag_c = if t.pnl > Decimal::ZERO { C_BGRN } else { C_BRED };
                report.push_str(&format!(
                    "\n  #{:<3} {} {:>3} {} | ${:.2}@{:.3} -> @{:.3} | {:.0}sh | {}s | {} | {}${:+.2}{}",
                    start + i + 1,
                    t.time,
                    t.asset,
                    t.side,
                    t.cost,
                    t.entry_avg,
                    t.exit_price,
                    t.shares,
                    t.hold_secs,
                    t.reason,
                    tag_c,
                    t.pnl,
                    C_RST,
                ));
            }
            report.push_str("\n----------------------------------------------------------");
        }
        report
    }

    // ── Helper: sell shares — uses market_sell_fast (reliable) ─────────
    async fn sell_shares(
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
        token_id: &str,
        shares: Decimal,
        asset_name: &str,
        side: &str,
    ) -> (Decimal, Decimal) {
        let delays = [0u64, 300, 600, 1000];

        for (attempt, delay) in delays.iter().enumerate() {
            if *delay > 0 {
                sleep(Duration::from_millis(*delay)).await;
            }

            // Fresh bid from WS (instant) — pass as hint to market_sell_fast
            let bid_hint = get_bid(prices, token_id).await;
            let result = {
                let mut c = client.lock().await;
                c.market_sell_fast(token_id, shares, bid_hint).await
            };

            match result {
                Ok(resp) => {
                    let fill = resp.fill_price.unwrap_or(bid_hint.unwrap_or(Decimal::ZERO));
                    let usdc = resp.filled_usdc.unwrap_or_else(|| (shares * fill).round_dp(2));
                    if attempt > 0 {
                        println!("{}{}{} {} {} SELL OK attempt {} @{:.3}",
                            C_CYN, TAG, C_RST, now_fmt(), asset_name, attempt + 1, fill);
                    }
                    return (usdc, fill);
                }
                Err(e) => {
                    let err_str = e.to_string().to_ascii_lowercase();
                    let fatal = err_str.contains("not enough balance")
                        || err_str.contains("insufficient")
                        || err_str.contains("allowance");
                    let tag = if fatal || attempt + 1 == delays.len() { C_BRED } else { C_RED };
                    println!("{}{}{} {} {} {}SELL FAIL #{}{}: {}",
                        C_CYN, TAG, C_RST, now_fmt(), asset_name, tag, attempt + 1, C_RST, e);
                    log_scalp("SELL_FAIL", asset_name, side, &[
                        ("err", format!("\"{}\"", e)),
                        ("shares", format!("{:.2}", shares)),
                        ("attempt", format!("{}", attempt + 1)),
                        ("bid", bid_hint.map_or("null".into(), |b| format!("{:.3}", b))),
                    ]);
                    if fatal {
                        break; // No shares or no allowance — stop
                    }
                }
            }
        }

        // All attempts failed — estimate revenue from last known bid
        let est_bid = get_bid(prices, token_id).await.unwrap_or(Decimal::ZERO);
        println!("{}{}{} {} {} {}ALL SELL ATTEMPTS FAILED{} — estimating revenue @{:.3}",
            C_CYN, TAG, C_RST, now_fmt(), asset_name, C_BRED, C_RST, est_bid);
        ((shares * est_bid).round_dp(2), est_bid)
    }

    // ── Scalp one market ────────────────────────────────────────────────────
    async fn scalp_market(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<()> {
        let cfg = self.config.read().await;
        let budget_per_market = cfg.budget_per_market;
        let order_size = cfg.order_size;
        let max_entry = cfg.max_entry;
        let min_entry = cfg.min_entry;
        let buy_window_secs = cfg.buy_window_secs;
        let exit_deadline_secs = cfg.exit_deadline_secs;
        let stop_loss_pct = cfg.stop_loss_pct;
        let take_profit_pct = cfg.take_profit_pct;
        let moonbag_threshold = cfg.moonbag_threshold;
        let moonbag_stop = cfg.moonbag_stop;
        let cooldown_ms = cfg.cooldown_ms;
        drop(cfg);

        // Check circuit breaker
        {
            let cb = self.circuit_breaker.read().await;
            if cb.is_paused() {
                self.stats.write().await.skipped_circuit_breaker += 1;
                println!("{}{}{} {} {} SKIP — circuit breaker paused ({}s left)",
                    C_DIM, TAG, C_RST, now_fmt(), asset_name, cb.pause_remaining_secs());
                return Ok(());
            }
        }

        let market_start_ms = market.end_time_ms - 5 * 60 * 1000;
        let market_age_ms = now_ms() - market_start_ms;

        // Skip if market already past buy window
        if market_age_ms > (buy_window_secs as i64) * 1000 {
            println!("{}{}{} {} {} SKIP — market {}s old (buy window {}s)",
                C_DIM, TAG, C_RST, now_fmt(), asset_name,
                market_age_ms / 1000, buy_window_secs);
            return Ok(());
        }

        // Pre-warm metadata (parallel fetch for both tokens)
        {
            let mut c = client.lock().await;
            c.warm_order_metadata_pair(&market.up_token_id, &market.down_token_id).await;
        }

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 1: BUY (first 75 seconds, when ask <= 0.26)
        // Poll BOTH sides continuously until we find OTM in range, then buy
        // ═══════════════════════════════════════════════════════════════════

        let mut buy_token = String::new();
        let mut side = "";

        // Keep polling for OTM side within the entire buy window
        loop {
            if !self.is_running().await { return Ok(()); }
            let age = now_ms() - market_start_ms;
            if age > (buy_window_secs as i64) * 1000 {
                // Buy window expired without finding OTM
                self.stats.write().await.skipped_no_otm += 1;
                println!("{}{}{} {} {} SKIP — buy window expired, no OTM found ≤{:.2}",
                    C_DIM, TAG, C_RST, now_fmt(), asset_name, max_entry);
                log_scalp("SKIP_NO_ENTRY", asset_name, "-", &[
                    ("reason", "\"buy_window_expired\"".to_string()),
                ]);
                return Ok(());
            }

            let (up_ask, _) = get_ask_bid(prices, &market.up_token_id).await;
            let (dn_ask, _) = get_ask_bid(prices, &market.down_token_id).await;

            // Pick OTM side that's in range [min_entry, max_entry]
            let candidate = match (up_ask, dn_ask) {
                (Some(ua), Some(da)) => {
                    if ua <= da && ua >= min_entry && ua <= max_entry {
                        Some((market.up_token_id.clone(), "UP"))
                    } else if da >= min_entry && da <= max_entry {
                        Some((market.down_token_id.clone(), "DOWN"))
                    } else if ua >= min_entry && ua <= max_entry {
                        Some((market.up_token_id.clone(), "UP"))
                    } else {
                        None // Both out of range, keep polling
                    }
                }
                (Some(ua), None) if ua >= min_entry && ua <= max_entry => {
                    Some((market.up_token_id.clone(), "UP"))
                }
                (None, Some(da)) if da >= min_entry && da <= max_entry => {
                    Some((market.down_token_id.clone(), "DOWN"))
                }
                _ => None, // No prices yet, keep polling
            };

            if let Some((token, s)) = candidate {
                buy_token = token;
                side = s;
                log_scalp("SCAN", asset_name, side, &[
                    ("up_ask", up_ask.map_or("null".into(), |v| format!("{:.3}", v))),
                    ("dn_ask", dn_ask.map_or("null".into(), |v| format!("{:.3}", v))),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
                break;
            }

            sleep(Duration::from_millis(200)).await;
        }

        // Build position — buy until budget_per_market is spent or buy window ends
        let mut position = ScalpPosition {
            token_id: buy_token.clone(),
            side: side.to_string(),
            total_shares: Decimal::ZERO,
            total_cost: Decimal::ZERO,
            avg_entry: Decimal::ZERO,
            order_count: 0,
        };

        let entry_start = std::time::Instant::now();

        loop {
            if !self.is_running().await { return Ok(()); }

            // Check buy window
            let age = now_ms() - market_start_ms;
            if age > (buy_window_secs as i64) * 1000 {
                break;
            }

            // Check budget
            if position.total_cost >= budget_per_market {
                break;
            }

            let remaining_budget = budget_per_market - position.total_cost;
            let this_order = order_size.min(remaining_budget);
            if this_order < dec!(1) {
                break;
            }

            // Check ask price — if out of range, keep polling (don't give up)
            let ask_price = match get_ask(prices, &buy_token).await {
                Some(a) if a >= min_entry && a <= max_entry => a,
                _ => {
                    sleep(Duration::from_millis(200)).await;
                    continue; // Price out of range, keep trying within window
                }
            };

            // Bankroll debit
            let stake = self.bank_debit(this_order).await;
            if stake < dec!(1) {
                self.bank_credit(stake).await;
                break;
            }

            // FOK buy
            let result = {
                let mut c = client.lock().await;
                c.market_buy_fast_capped(&buy_token, stake, Some(ask_price), Some(max_entry)).await
            };

            match result {
                Ok(resp) => {
                    let fill = resp.fill_price.unwrap_or(ask_price);
                    let executed = resp.filled_usdc.unwrap_or(stake).min(stake).max(Decimal::ZERO);
                    let shares = resp.filled_shares.unwrap_or_else(|| {
                        if fill > Decimal::ZERO { (executed / fill).round_dp(2) } else { Decimal::ZERO }
                    });

                    if executed.is_zero() || shares.is_zero() {
                        self.bank_credit(stake).await;
                        println!("{}{}{} {} {} NOFILL @{:.3}", C_CYN, TAG, C_RST, now_fmt(), asset_name, ask_price);
                        sleep(Duration::from_millis(cooldown_ms)).await;
                        continue; // Try again within window
                    }

                    if executed < stake {
                        self.bank_credit(stake - executed).await;
                    }

                    position.total_shares += shares;
                    position.total_cost += executed;
                    position.avg_entry = position.total_cost / position.total_shares;
                    position.order_count += 1;

                    let bank_tag = if self.has_bankroll() {
                        format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
                    } else {
                        String::new()
                    };

                    println!("{}{}{} {} {} BUY {} #{} ${:.2}@{:.3} = {:.0}sh (total {:.0}sh @{:.3} = ${:.2}){}",
                        C_CYN, TAG, C_RST, now_fmt(), asset_name, side,
                        position.order_count, executed, fill, shares,
                        position.total_shares, position.avg_entry, position.total_cost, bank_tag);

                    log_scalp("BUY", asset_name, side, &[
                        ("cost", format!("{:.2}", executed)),
                        ("price", format!("{:.4}", fill)),
                        ("shares", format!("{:.2}", shares)),
                        ("total_cost", format!("{:.2}", position.total_cost)),
                        ("avg_entry", format!("{:.4}", position.avg_entry)),
                    ]);
                }
                Err(e) => {
                    self.bank_credit(stake).await;
                    let err_str = e.to_string().to_ascii_lowercase();
                    let fatal = err_str.contains("not enough balance")
                        || err_str.contains("insufficient")
                        || err_str.contains("allowance")
                        || err_str.contains("unauthorized")
                        || err_str.contains("403");
                    if fatal {
                        println!("{}{}{} {} {} {}BUY STOPPED{} — {}", C_CYN, TAG, C_RST, now_fmt(), asset_name, C_BRED, C_RST, e);
                        break; // Permanent error, no point retrying
                    }
                    println!("{}{}{} {} {} BUY FAIL @{:.3}: {}", C_CYN, TAG, C_RST, now_fmt(), asset_name, ask_price, e);
                    log_scalp("BUY_FAIL", asset_name, side, &[("err", format!("\"{}\"", e))]);
                    sleep(Duration::from_millis(cooldown_ms)).await;
                    continue; // Transient error, keep trying
                }
            }

            sleep(Duration::from_millis(cooldown_ms)).await;
        }

        // No position built
        if position.total_shares.is_zero() {
            println!("{}{}{} {} {} NO FILL — no position built during buy window",
                C_DIM, TAG, C_RST, now_fmt(), asset_name);
            return Ok(());
        }

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 2: MONITOR (from buy until second 120)
        //   - bid drops 25% below entry → sell all (stop loss)
        //   - bid rises 20% above entry → sell all (take profit)
        //   - at second 120 → sell all UNLESS 2x
        // ═══════════════════════════════════════════════════════════════════

        let stop_price = (position.avg_entry * (Decimal::ONE - stop_loss_pct)).max(dec!(0.01));
        let tp_price = position.avg_entry * (Decimal::ONE + take_profit_pct);
        let double_price = position.avg_entry * moonbag_threshold;
        let deadline_ms = market_start_ms + (exit_deadline_secs as i64) * 1000;

        println!("{}{}{} {} {} POSITION: {:.0}sh @{:.3} ${:.2} | SL @{:.3}(-{}%) | TP @{:.3}(+{}%) | 2x @{:.3} | deadline {}s",
            C_CYN, TAG, C_RST, now_fmt(), asset_name,
            position.total_shares, position.avg_entry, position.total_cost,
            stop_price, stop_loss_pct * dec!(100),
            tp_price, take_profit_pct * dec!(100),
            double_price, exit_deadline_secs);

        let mut exit_reason;
        let mut exit_price = Decimal::ZERO;
        let mut is_moonbag = false;

        loop {
            if !self.is_running().await {
                exit_reason = "manual_stop".to_string();
                exit_price = get_bid(prices, &position.token_id).await.unwrap_or(Decimal::ZERO);
                break;
            }

            let now = now_ms();

            if let Some(bid) = get_bid(prices, &position.token_id).await {
                exit_price = bid;

                // Stop loss: -25%
                if bid <= stop_price {
                    exit_reason = "stop_loss".to_string();
                    break;
                }

                // Take profit: +20%
                if bid >= tp_price {
                    exit_reason = "take_profit".to_string();
                    break;
                }
            }

            // Deadline: second 120
            if now >= deadline_ms {
                // Check if 2x — moonbag logic
                let current_bid = get_bid(prices, &position.token_id).await.unwrap_or(Decimal::ZERO);
                exit_price = current_bid;

                if current_bid >= double_price {
                    // 2x! Sell only the entry cost, hold the rest
                    is_moonbag = true;
                    exit_reason = "moonbag_2x".to_string();
                } else {
                    exit_reason = "deadline".to_string();
                }
                break;
            }

            sleep(Duration::from_millis(200)).await;
        }

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 3: EXIT
        // ═══════════════════════════════════════════════════════════════════

        let hold_secs = entry_start.elapsed().as_secs();

        if is_moonbag {
            // ── MOONBAG: sell only enough to recover cost, hold rest ────
            // shares_to_sell = cost / current_bid
            let shares_to_sell = if exit_price > Decimal::ZERO {
                (position.total_cost / exit_price).round_dp(2).min(position.total_shares)
            } else {
                position.total_shares
            };
            let shares_to_hold = position.total_shares - shares_to_sell;

            println!("{}{}{} {} {} {}2x MOONBAG{} @{:.3} (entry @{:.3}) | selling {:.0}sh to recover ${:.2}, holding {:.0}sh",
                C_CYN, TAG, C_RST, now_fmt(), asset_name,
                C_BYEL, C_RST, exit_price, position.avg_entry,
                shares_to_sell, position.total_cost, shares_to_hold);

            // Sell the entry portion
            let (revenue1, actual_exit1) = Self::sell_shares(
                client, prices, &position.token_id, shares_to_sell, asset_name, side,
            ).await;

            self.bank_credit(revenue1).await;

            log_scalp("MOONBAG_SELL", asset_name, side, &[
                ("sold_shares", format!("{:.2}", shares_to_sell)),
                ("revenue", format!("{:.2}", revenue1)),
                ("remaining_shares", format!("{:.2}", shares_to_hold)),
                ("exit_price", format!("{:.4}", actual_exit1)),
            ]);

            // Now hold the rest with stop at moonbag_stop
            if shares_to_hold > Decimal::ZERO {
                println!("{}{}{} {} {} HOLDING {:.0}sh moonbag | stop @{:.2}",
                    C_CYN, TAG, C_RST, now_fmt(), asset_name, shares_to_hold, moonbag_stop);

                let mut moonbag_exit_price = Decimal::ZERO;
                let mut moonbag_reason = "market_end".to_string();

                loop {
                    if !self.is_running().await {
                        moonbag_reason = "manual_stop".to_string();
                        moonbag_exit_price = get_bid(prices, &position.token_id).await.unwrap_or(Decimal::ZERO);
                        break;
                    }

                    let remaining = market.end_time_ms - now_ms();
                    if remaining <= 30_000 {
                        // 30s before market end, sell remaining
                        moonbag_exit_price = get_bid(prices, &position.token_id).await.unwrap_or(Decimal::ZERO);
                        moonbag_reason = "market_end".to_string();
                        break;
                    }

                    if let Some(bid) = get_bid(prices, &position.token_id).await {
                        moonbag_exit_price = bid;
                        if bid <= moonbag_stop {
                            moonbag_reason = "moonbag_stop".to_string();
                            break;
                        }
                    }

                    sleep(Duration::from_millis(500)).await;
                }

                // Sell remaining
                let (revenue2, actual_exit2) = Self::sell_shares(
                    client, prices, &position.token_id, shares_to_hold, asset_name, side,
                ).await;

                self.bank_credit(revenue2).await;

                let total_revenue = revenue1 + revenue2;
                let pnl = total_revenue - position.total_cost;

                println!("{}{}{} {} {} MOONBAG EXIT {} @{:.3} | {:.0}sh | total revenue ${:.2} | PnL ${:+.2}",
                    C_CYN, TAG, C_RST, now_fmt(), asset_name, moonbag_reason,
                    actual_exit2, shares_to_hold, total_revenue, pnl);

                log_scalp("MOONBAG_EXIT", asset_name, side, &[
                    ("revenue2", format!("{:.2}", revenue2)),
                    ("total_revenue", format!("{:.2}", total_revenue)),
                    ("pnl", format!("{:.2}", pnl)),
                    ("reason", format!("\"{}\"", moonbag_reason)),
                    ("exit_price", format!("{:.4}", actual_exit2)),
                ]);

                // Record stats
                self.record_trade(asset_name, side, &position, actual_exit2,
                    total_revenue, pnl, hold_secs, "moonbag".to_string(), true, &market.slug).await;
                return Ok(());
            }

            // No shares to hold (all sold to recover cost)
            let pnl = revenue1 - position.total_cost;
            self.record_trade(asset_name, side, &position, actual_exit1,
                revenue1, pnl, hold_secs, exit_reason, false, &market.slug).await;
            return Ok(());
        }

        // ── Normal exit: sell everything ────────────────────────────────
        let (revenue, actual_exit) = Self::sell_shares(
            client, prices, &position.token_id, position.total_shares, asset_name, side,
        ).await;

        self.bank_credit(revenue).await;
        let pnl = revenue - position.total_cost;

        self.record_trade(asset_name, side, &position, actual_exit,
            revenue, pnl, hold_secs, exit_reason, false, &market.slug).await;

        Ok(())
    }

    // ── Record trade result ─────────────────────────────────────────────
    async fn record_trade(
        &self,
        asset_name: &str,
        side: &str,
        position: &ScalpPosition,
        actual_exit: Decimal,
        revenue: Decimal,
        pnl: Decimal,
        hold_secs: u64,
        exit_reason: String,
        is_moonbag: bool,
        slug: &str,
    ) {
        let is_win = pnl > Decimal::ZERO;

        {
            let mut s = self.stats.write().await;
            s.trades += 1;
            s.total_invested += position.total_cost;
            s.total_revenue += revenue;
            s.total_pnl += pnl;
            if is_moonbag { s.moonbags += 1; }
            if is_win { s.wins += 1; } else { s.losses += 1; }

            s.history.push(ScalpRecord {
                asset: asset_name.to_string(),
                time: now_fmt(),
                side: side.to_string(),
                cost: position.total_cost,
                entry_avg: position.avg_entry,
                shares: position.total_shares,
                exit_price: actual_exit,
                pnl,
                hold_secs,
                reason: exit_reason.clone(),
            });
        }

        // Circuit breaker
        {
            let cfg = self.config.read().await;
            let mut cb = self.circuit_breaker.write().await;
            if is_win {
                cb.record_win();
            } else if cb.record_loss(cfg.circuit_breaker_losses, cfg.circuit_breaker_pause_min) {
                println!("{}{}{} {} {}CIRCUIT BREAKER{} — pausando {}min",
                    C_CYN, TAG, C_RST, now_fmt(), C_RED, C_RST, cfg.circuit_breaker_pause_min);
            }
        }

        let bank_tag = if self.has_bankroll() {
            format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
        } else {
            String::new()
        };

        let (tag_c, result_tag) = if is_win { (C_BGRN, "WIN") } else { (C_BRED, "LOSS") };
        let mb = if is_moonbag { " [MOONBAG]" } else { "" };
        println!("{}{}{} {} {} {}{}{} {} | ${:.2}@{:.3} -> @{:.3} | {:.0}sh | {}s | {}{} | ${:+.2}{}",
            C_CYN, TAG, C_RST, now_fmt(), asset_name,
            tag_c, result_tag, C_RST, side,
            position.total_cost, position.avg_entry, actual_exit,
            position.total_shares, hold_secs, exit_reason, mb, pnl, bank_tag);

        log_scalp(if is_win { "WIN" } else { "LOSS" }, asset_name, side, &[
            ("cost", format!("{:.2}", position.total_cost)),
            ("entry_avg", format!("{:.4}", position.avg_entry)),
            ("exit_price", format!("{:.4}", actual_exit)),
            ("shares", format!("{:.2}", position.total_shares)),
            ("revenue", format!("{:.2}", revenue)),
            ("pnl", format!("{:.2}", pnl)),
            ("hold_secs", format!("{}", hold_secs)),
            ("reason", format!("\"{}\"", exit_reason)),
            ("moonbag", format!("{}", is_moonbag)),
            ("slug", format!("\"{}\"", slug)),
        ]);
    }

    // ── Run ─────────────────────────────────────────────────────────────────
    pub async fn run(self: &Arc<Self>, assets: Vec<ScalperAsset>, client: Arc<Mutex<ClobClient>>, prices: PriceMap) {
        *self.running.write().await = true;
        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("{}{}{} Started — watching {}", C_CYN, TAG, C_RST, names.join(", "));

        let mut handles = Vec::new();
        for asset in assets {
            let sn = Arc::clone(self);
            let asset_client = {
                let c = client.lock().await;
                match c.clone_fresh() {
                    Ok(fresh) => Arc::new(Mutex::new(fresh)),
                    Err(e) => {
                        println!("{}{}{} {} {}clone_fresh failed{}: {}", C_CYN, TAG, C_RST, asset.name, C_RED, C_RST, e);
                        Arc::clone(&client)
                    }
                }
            };
            let pr = Arc::clone(&prices);
            handles.push(tokio::spawn(async move {
                sn.run_asset_loop(&asset, &asset_client, &pr).await;
            }));
        }
        for h in handles { let _ = h.await; }
        println!("{}", self.status().await);
    }

    async fn run_asset_loop(self: &Arc<Self>, asset: &ScalperAsset, client: &Arc<Mutex<ClobClient>>, prices: &PriceMap) {
        let mut last_condition_id = String::new();
        let mut last_log_ms: i64 = 0;

        loop {
            if !self.is_running().await { break; }

            let market = { asset.market_slot.lock().await.clone() };
            let market = match market {
                Some(m) if m.timeframe == "5m" => m,
                _ => {
                    let now = now_ms();
                    if now - last_log_ms >= 120_000 {
                        println!("{}{}  {} aguardando mercado 5m{}", C_DIM, TAG, asset.name, C_RST);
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

            // Execute scalp
            match self.scalp_market(&asset.name, &market, client, prices).await {
                Ok(()) => {}
                Err(e) => {
                    println!("{}{}{} {} {}error{}: {:#}", C_CYN, TAG, C_RST, asset.name, C_RED, C_RST, e);
                }
            }

            // Wait until market ends OR a new market appears in the slot
            // (poll every 2s so we catch the next market as soon as it arrives)
            loop {
                if !self.is_running().await { break; }
                if now_ms() >= market.end_time_ms { break; }

                // Check if slot already has a DIFFERENT market (next window)
                if let Some(next) = asset.market_slot.lock().await.as_ref() {
                    if next.condition_id != market.condition_id && next.timeframe == "5m" {
                        break; // New market is ready, go trade it
                    }
                }

                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}
