use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use anyhow::Result;
use chrono::{Timelike, Utc};
use chrono_tz::America::New_York;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::Mutex;

use crate::client::ClobClient;
use crate::logger::{FillRecord, log_fill};
use crate::oracle::BtcOracle;
use crate::streak::{get_btc_streak, Streak, StreakSide};
use crate::types::{Market, OrderType, PriceMap, Side};

// ---------------------------------------------------------------------------
// Public config
// ---------------------------------------------------------------------------

pub struct BotConfig {
    pub stake_usdc: Decimal,
    pub direction_threshold: Decimal,
}

// ---------------------------------------------------------------------------
// Internal pending-order record
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PendingOrder {
    order_id: String,
    token_id: String,
    token_side: String,          // "UP" or "DOWN" — the CHEAP side we bought
    bid_price: Decimal,
    shares: Decimal,
    stake_usdc: Decimal,
    btc_price: f64,
    timeframe: String,
    market_condition_id: String,
    cancel_requested: bool,
}

// ---------------------------------------------------------------------------
// Filled position — tracked for post-fill management
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct FilledPosition {
    token_id: String,
    token_side: String,
    entry_price: Decimal,
    shares: Decimal,
    stake_usdc: Decimal,
    btc_price: f64,
    timeframe: String,
    market_condition_id: String,
    order_id: String,
    market_end_time_ms: i64,
    filled_at_ms: i64,          // when the fill was detected
}

// ---------------------------------------------------------------------------
// Fill rate tracker + hourly breakdown
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct FillStats {
    planted: u32,
    filled: u32,
    partial: u32,
    no_fill: u32,
    /// Per-hour (ET) planted counts for regime analysis
    hourly_planted: HashMap<u32, u32>,
    hourly_filled: HashMap<u32, u32>,
}

impl FillStats {
    fn fill_rate_pct(&self) -> f64 {
        if self.planted == 0 { return 0.0; }
        let fills = self.filled + self.partial;
        (fills as f64 / self.planted as f64) * 100.0
    }

    fn record_planted(&mut self) {
        self.planted += 1;
        let hour = Utc::now().with_timezone(&New_York).hour();
        *self.hourly_planted.entry(hour).or_insert(0) += 1;
    }

    fn record_filled(&mut self) {
        self.filled += 1;
        let hour = Utc::now().with_timezone(&New_York).hour();
        *self.hourly_filled.entry(hour).or_insert(0) += 1;
    }

    fn record_partial(&mut self) {
        self.partial += 1;
        let hour = Utc::now().with_timezone(&New_York).hour();
        *self.hourly_filled.entry(hour).or_insert(0) += 1;
    }

    fn record_no_fill(&mut self) {
        self.no_fill += 1;
    }

    fn print_summary(&self) {
        println!(
            "[STATS] planted={} filled={} partial={} no_fill={} fill_rate={:.1}%",
            self.planted, self.filled, self.partial, self.no_fill,
            self.fill_rate_pct()
        );

        // Print hourly breakdown if we have data
        if !self.hourly_planted.is_empty() {
            let mut hours: Vec<u32> = self.hourly_planted.keys().copied().collect();
            hours.sort();
            let mut parts = Vec::new();
            for h in hours {
                let p = self.hourly_planted.get(&h).copied().unwrap_or(0);
                let f = self.hourly_filled.get(&h).copied().unwrap_or(0);
                let rate = if p > 0 { (f as f64 / p as f64) * 100.0 } else { 0.0 };
                parts.push(format!("{:02}h:{}/{} ({:.0}%)", h, f, p, rate));
            }
            println!("[STATS] hourly (ET): {}", parts.join("  "));
        }
    }
}

#[derive(Debug)]
struct SkipStats {
    counts: HashMap<String, u64>,
    verbose: bool,
}

impl SkipStats {
    fn new() -> Self {
        let verbose = std::env::var("BOT_SKIP_VERBOSE")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
            .unwrap_or(false);

        Self {
            counts: HashMap::new(),
            verbose,
        }
    }

    fn record(&mut self, timeframe: &str, reason: &str) {
        let key = format!("{}:{}", timeframe, reason);
        *self.counts.entry(key).or_insert(0) += 1;
        if self.verbose {
            println!("[BOT][{}] skip: {}", timeframe, reason);
        }
    }

    fn print_and_reset(&mut self) {
        if self.counts.is_empty() {
            return;
        }

        let mut items: Vec<(String, u64)> = self
            .counts
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        items.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let summary = items
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("  ");

        println!("[SKIP] {}", summary);
        self.counts.clear();
    }
}

// ---------------------------------------------------------------------------
// Stake scaler — separated win/loss from no_fill
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum TradeResult {
    Win,        // profit-take or favorable resolution
    Loss,       // stop-loss or unfavorable resolution
}

#[derive(Debug)]
struct StakeScaler {
    base_stake: Decimal,
    /// Only real directional wins/losses — NOT no_fill
    results: Vec<TradeResult>,
    max_history: usize,
    /// Tracks no_fill count separately — used to adjust bid aggressiveness
    no_fill_streak: u32,
}

impl StakeScaler {
    fn new(base_stake: Decimal) -> Self {
        Self {
            base_stake,
            results: Vec::new(),
            max_history: 20,
            no_fill_streak: 0,
        }
    }

    fn record_result(&mut self, result: TradeResult) {
        self.results.push(result);
        if self.results.len() > self.max_history {
            self.results.remove(0);
        }
    }

    fn record_fill(&mut self) {
        // First fill after a dry streak -> reset bid aggression.
        self.no_fill_streak = 0;
    }

    fn record_no_fill(&mut self) {
        self.no_fill_streak += 1;
        // no_fill does NOT affect stake — only bid aggressiveness
    }

    /// Bid aggressiveness boost: after consecutive no_fills, increase
    /// bid multiplier to improve fill rate.
    /// Returns a multiplier >= 1.0 to apply on top of the base bid_multiplier.
    fn bid_aggression_boost(&self) -> Decimal {
        // Each consecutive no_fill adds 10% aggressiveness, up to 50%
        let boost = (self.no_fill_streak as u32).min(5);
        Decimal::ONE + Decimal::from(boost) * dec!(0.10)
    }

    /// Returns adjusted stake based on directional win/loss only.
    fn current_stake(&self) -> Decimal {
        if self.results.is_empty() {
            return self.base_stake;
        }

        let wins = self.results.iter().filter(|&&r| r == TradeResult::Win).count();
        let total = self.results.len();
        let win_rate = wins as f64 / total as f64;

        // Scale: 0% wins → 0.5×, 50% wins → 1.0×, 100% wins → 2.0×
        let multiplier = 0.5 + (win_rate * 1.5);
        let scaled = self.base_stake * Decimal::from_f64_retain(multiplier)
            .unwrap_or(Decimal::ONE);

        let min = self.base_stake * dec!(0.5);
        let max = self.base_stake * dec!(2.0);
        scaled.max(min).min(max).round_dp(2)
    }
}

// ---------------------------------------------------------------------------
// Per-timeframe parameters
// ---------------------------------------------------------------------------

struct TfParams {
    timeframe: &'static str,
    plant_window_lo: i64,
    plant_window_hi: i64,
    cancel_before_secs: i64,
    min_streak: u32,
    /// Base multiplier for dynamic bid: bid = cheap_side_ask × bid_multiplier
    bid_multiplier: Decimal,
    bid_floor: Decimal,
    bid_ceiling: Decimal,
    min_volume: f64,
}

const TF_PARAMS: [TfParams; 2] = [
    TfParams {
        timeframe: "5m",
        plant_window_lo: 60,
        plant_window_hi: 90,
        cancel_before_secs: 20,
        min_streak: 4,
        bid_multiplier: dec!(0.50),
        bid_floor: dec!(0.02),
        bid_ceiling: dec!(0.10),
        min_volume: 105_000.0,
    },
    TfParams {
        timeframe: "15m",
        plant_window_lo: 240,
        plant_window_hi: 300,
        cancel_before_secs: 45,
        min_streak: 3,
        bid_multiplier: dec!(0.50),
        bid_floor: dec!(0.015),
        bid_ceiling: dec!(0.08),
        min_volume: 120_000.0,
    },
];

// ---------------------------------------------------------------------------
// Post-fill thresholds
// ---------------------------------------------------------------------------

/// Profit-take: sell when price ≥ entry × PROFIT_MULTIPLIER
const PROFIT_MULTIPLIER: Decimal = dec!(3.0);

/// Stop-loss: sell when price ≤ entry × STOP_LOSS_MULTIPLIER
/// e.g. bought at 0.06, stop at 0.06 × 0.40 = 0.024
const STOP_LOSS_MULTIPLIER: Decimal = dec!(0.40);

/// Time-stop: if position hasn't moved after TIME_STOP_SECS, sell flat
/// (avoids holding through a dead market into resolution)
const TIME_STOP_SECS: i64 = 120;

/// Price must move at least this much from entry to NOT trigger time-stop
/// e.g. if entry=0.06 and price is 0.065, that's +8% — enough to hold
const TIME_STOP_MIN_MOVE: Decimal = dec!(0.05); // 5% minimum move

/// Don't sell in the last N seconds before resolution
const MIN_SECS_FOR_SELL: i64 = 30;

/// Max accepted age for price snapshots used in decisions.
const MAX_PRICE_STALE_MS: i64 = 1_500;

// ---------------------------------------------------------------------------
// Volume helper
// ---------------------------------------------------------------------------

async fn fetch_volume(http: &reqwest::Client, token_id: &str) -> Option<f64> {
    let url = format!(
        "https://gamma-api.polymarket.com/markets?clob_token_ids={}",
        token_id
    );
    let resp = http.get(&url).send().await.ok()?;
    let json: serde_json::Value = resp.json().await.ok()?;

    let entry = json.get(0)?;
    let volume_val = entry.get("volume")?;

    if let Some(n) = volume_val.as_f64() {
        return Some(n);
    }
    if let Some(s) = volume_val.as_str() {
        return s.parse::<f64>().ok();
    }
    None
}

// ---------------------------------------------------------------------------
// Order status helpers
// ---------------------------------------------------------------------------

async fn check_order_status(
    client: &Arc<Mutex<ClobClient>>,
    order_id: &str,
) -> Option<(String, Decimal)> {
    let mut c = client.lock().await;
    let resp = c.get_order(order_id).await.ok()?;

    let status = resp.get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("UNKNOWN")
        .to_string();

    let size_matched = resp.get("size_matched")
        .or_else(|| resp.get("sizeMatched"))
        .and_then(|v| {
            v.as_str()
                .and_then(|s| s.parse::<Decimal>().ok())
                .or_else(|| v.as_f64().map(|f| Decimal::from_f64_retain(f).unwrap_or_default()))
        })
        .unwrap_or_default();

    Some((status, size_matched))
}

// ---------------------------------------------------------------------------
// Dynamic bid calculator
// ---------------------------------------------------------------------------

/// Compute dynamic bid price:
/// bid = cheap_ask × (bid_multiplier × aggression_boost), clamped to [floor, ceiling].
fn compute_dynamic_bid(
    cheap_side_ask: Decimal,
    params: &TfParams,
    aggression_boost: Decimal,
) -> Decimal {
    let effective_mult = (params.bid_multiplier * aggression_boost).min(dec!(0.95));
    let raw_bid = (cheap_side_ask * effective_mult).round_dp(2);
    raw_bid.max(params.bid_floor).min(params.bid_ceiling)
}

fn is_fresh_price(updated_at_ms: u64, now_ms: i64) -> bool {
    let age = now_ms - updated_at_ms as i64;
    age >= 0 && age <= MAX_PRICE_STALE_MS
}

fn maybe_alert_streak(
    timeframe: &str,
    streak: &Streak,
    state: &mut HashMap<String, (StreakSide, u32)>,
) {
    let prev = state.get(timeframe).copied();
    let side_changed = prev.map(|(s, _)| s != streak.side).unwrap_or(true);
    let crossed_threshold = prev.map(|(_, c)| c < 3).unwrap_or(true) && streak.count >= 3;

    if streak.count >= 3 && (crossed_threshold || side_changed) {
        println!(
            "[BOT][{}] ALERTA de streak: {}x seguidas no lado {}",
            timeframe, streak.count, streak.side
        );
    }

    state.insert(timeframe.to_string(), (streak.side, streak.count));
}

// ---------------------------------------------------------------------------
// Main bot loop
// ---------------------------------------------------------------------------

pub async fn run_bot(
    client: Arc<Mutex<ClobClient>>,
    http: reqwest::Client,
    btc5m: Arc<Mutex<Option<Market>>>,
    btc15m: Arc<Mutex<Option<Market>>>,
    prices: PriceMap,
    oracle: Arc<BtcOracle>,
    config: BotConfig,
    running: Arc<AtomicBool>,
) -> Result<()> {
    let mut pending_orders: HashMap<String, PendingOrder> = HashMap::new();
    let mut filled_positions: Vec<FilledPosition> = Vec::new();
    let mut stats = FillStats::default();
    let mut skip_stats = SkipStats::new();
    let mut scaler = StakeScaler::new(config.stake_usdc);
    let mut streak_alert_state: HashMap<String, (StreakSide, u32)> = HashMap::new();
    let mut cycle_count: u64 = 0;

    println!("[BOT] Strategy v2 started — 24h operation, no fixed window.");
    println!("[BOT] Entry: buy CHEAP side (mean-reversion on expensive streak).");
    println!("[BOT] Dynamic bid: cheap_ask × multiplier (auto-adjusts on no_fills).");
    println!("[BOT] Post-fill: take-profit ≥ {}×, stop-loss ≤ {}×, time-stop {}s.",
        PROFIT_MULTIPLIER, STOP_LOSS_MULTIPLIER, TIME_STOP_SECS);
    println!("[BOT] Base stake: {} USDC (scaled by win/loss, NOT by no_fill).", config.stake_usdc);
    println!("[BOT] Skip diagnostics: aggregated every ~5 min (set BOT_SKIP_VERBOSE=1 for per-skip logs).");
    println!("[BOT] Alerta de streak: avisa quando detectar 3+ resultados consecutivos (UP/DOWN).");

    loop {
        if !running.load(Ordering::Relaxed) {
            println!("[BOT] Shutdown signal received.");
            stats.print_summary();
            skip_stats.print_and_reset();
            break;
        }

        cycle_count += 1;

        // Print stats every 100 cycles (~5 minutes)
        if cycle_count % 100 == 0 {
            stats.print_summary();
            skip_stats.print_and_reset();
            println!(
                "[BOT] stake={} USDC (base={}) | bid_aggression={}× | no_fill_streak={}",
                scaler.current_stake(), scaler.base_stake,
                scaler.bid_aggression_boost(), scaler.no_fill_streak
            );
        }

        // -----------------------------------------------------------------------
        // 1. Check pending orders for fills
        // -----------------------------------------------------------------------
        let pending_ids: Vec<(String, PendingOrder)> = pending_orders
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        for (condition_id, pending) in &pending_ids {
            if let Some((status, size_matched)) = check_order_status(&client, &pending.order_id).await {
                let status_upper = status.to_uppercase();

                match status_upper.as_str() {
                    "MATCHED" => {
                        let filled_shares = if size_matched > Decimal::ZERO {
                            size_matched
                        } else {
                            pending.shares
                        };

                        println!(
                            "[BOT][{}] FILLED {} @ {} × {} shares — id={}",
                            pending.timeframe, pending.token_side, pending.bid_price,
                            filled_shares, pending.order_id
                        );
                        log_fill(&FillRecord {
                            market_id: pending.market_condition_id.clone(),
                            timeframe: pending.timeframe.clone(),
                            token_side: pending.token_side.clone(),
                            bid_price: pending.bid_price,
                            shares: filled_shares,
                            stake_usdc: pending.stake_usdc,
                            btc_price: pending.btc_price,
                            order_id: pending.order_id.clone(),
                            timestamp_utc: Utc::now().to_rfc3339(),
                            event: "FILLED".to_string(),
                            size_matched: filled_shares,
                        });
                        stats.record_filled();
                        scaler.record_fill();

                        let end_time_ms = {
                            let tf = pending.timeframe.as_str();
                            let guard = if tf == "5m" {
                                btc5m.lock().await
                            } else {
                                btc15m.lock().await
                            };
                            guard.as_ref()
                                .filter(|m| m.condition_id == pending.market_condition_id)
                                .map(|m| m.end_time_ms)
                                .unwrap_or(0)
                        };

                        filled_positions.push(FilledPosition {
                            token_id: pending.token_id.clone(),
                            token_side: pending.token_side.clone(),
                            entry_price: pending.bid_price,
                            shares: filled_shares,
                            stake_usdc: pending.stake_usdc,
                            btc_price: pending.btc_price,
                            timeframe: pending.timeframe.clone(),
                            market_condition_id: pending.market_condition_id.clone(),
                            order_id: pending.order_id.clone(),
                            market_end_time_ms: end_time_ms,
                            filled_at_ms: Utc::now().timestamp_millis(),
                        });

                        pending_orders.remove(condition_id);
                    }
                    "CANCELLED" | "EXPIRED" => {
                        if size_matched > Decimal::ZERO {
                            println!(
                                "[BOT][{}] PARTIAL {} — matched {} of {} — id={}",
                                pending.timeframe, pending.token_side,
                                size_matched, pending.shares, pending.order_id
                            );
                            log_fill(&FillRecord {
                                market_id: pending.market_condition_id.clone(),
                                timeframe: pending.timeframe.clone(),
                                token_side: pending.token_side.clone(),
                                bid_price: pending.bid_price,
                                shares: pending.shares,
                                stake_usdc: pending.stake_usdc,
                                btc_price: pending.btc_price,
                                order_id: pending.order_id.clone(),
                                timestamp_utc: Utc::now().to_rfc3339(),
                                event: "PARTIAL".to_string(),
                                size_matched,
                            });
                            stats.record_partial();
                            scaler.record_fill();

                            let end_time_ms = {
                                let tf = pending.timeframe.as_str();
                                let guard = if tf == "5m" {
                                    btc5m.lock().await
                                } else {
                                    btc15m.lock().await
                                };
                                guard.as_ref()
                                    .filter(|m| m.condition_id == pending.market_condition_id)
                                    .map(|m| m.end_time_ms)
                                    .unwrap_or(0)
                            };

                            filled_positions.push(FilledPosition {
                                token_id: pending.token_id.clone(),
                                token_side: pending.token_side.clone(),
                                entry_price: pending.bid_price,
                                shares: size_matched,
                                stake_usdc: pending.bid_price * size_matched,
                                btc_price: pending.btc_price,
                                timeframe: pending.timeframe.clone(),
                                market_condition_id: pending.market_condition_id.clone(),
                                order_id: pending.order_id.clone(),
                                market_end_time_ms: end_time_ms,
                                filled_at_ms: Utc::now().timestamp_millis(),
                            });
                        } else {
                            println!(
                                "[BOT][{}] {} order {} — no fill",
                                pending.timeframe, status_upper, pending.order_id
                            );
                            stats.record_no_fill();
                            scaler.record_no_fill(); // adjusts bid, NOT stake
                        }
                        pending_orders.remove(condition_id);
                    }
                    "LIVE" => {}
                    _ => {
                        tracing::debug!(
                            "[BOT] Unknown order status '{}' for {}",
                            status, pending.order_id
                        );
                    }
                }
            }
        }

        // -----------------------------------------------------------------------
        // 2. Post-fill management: take-profit, stop-loss, time-stop
        // -----------------------------------------------------------------------
        let now_ms = Utc::now().timestamp_millis();
        let mut positions_to_remove: Vec<usize> = Vec::new();

        for (i, pos) in filled_positions.iter().enumerate() {
            let time_to_end = (pos.market_end_time_ms - now_ms) / 1000;

            // Market expired → position resolved, can't sell
            if time_to_end <= 0 {
                println!(
                    "[BOT][{}] Position {} expired — market resolved",
                    pos.timeframe, pos.order_id
                );
                // We don't know the resolution outcome — neutral for scaler
                positions_to_remove.push(i);
                continue;
            }

            // Too close to expiry to sell
            if time_to_end < MIN_SECS_FOR_SELL {
                continue;
            }

            // Check current price of our token
            let current_bid = {
                let map = prices.read().await;
                map.get(&pos.token_id)
                    .filter(|p| is_fresh_price(p.updated_at, now_ms))
                    .map(|p| p.bid)
            };

            let current_bid = match current_bid {
                Some(p) if p > Decimal::ZERO => p,
                _ => continue,
            };

            // ── Decide: take-profit, stop-loss, time-stop, or hold ──

            let profit_target = pos.entry_price * PROFIT_MULTIPLIER;
            let stop_price = pos.entry_price * STOP_LOSS_MULTIPLIER;
            let secs_since_fill = (now_ms - pos.filled_at_ms) / 1000;
            let price_move_pct = if pos.entry_price > Decimal::ZERO {
                ((current_bid - pos.entry_price) / pos.entry_price).abs()
            } else {
                Decimal::ZERO
            };

            let (should_sell, reason) = if current_bid >= profit_target {
                (true, "PROFIT_TAKE")
            } else if current_bid <= stop_price {
                (true, "STOP_LOSS")
            } else if secs_since_fill >= TIME_STOP_SECS && price_move_pct < TIME_STOP_MIN_MOVE {
                (true, "TIME_STOP")
            } else {
                (false, "")
            };

            if !should_sell {
                continue;
            }

            let pnl_per_share = current_bid - pos.entry_price;
            let total_pnl = pnl_per_share * pos.shares;
            let is_win = pnl_per_share > Decimal::ZERO;

            println!(
                "[BOT][{}] {} {} — entry={} now={} ({}×) — selling {} shares — PnL=${:.4}",
                pos.timeframe, reason, pos.token_side,
                pos.entry_price, current_bid,
                if pos.entry_price > Decimal::ZERO {
                    (current_bid / pos.entry_price).round_dp(1)
                } else { Decimal::ZERO },
                pos.shares, total_pnl
            );

            let sell_result = {
                let mut c = client.lock().await;
                c.market_sell(&pos.token_id, pos.shares).await
            };

            match sell_result {
                Ok(resp) => {
                    let sell_id = resp.order_id.unwrap_or_else(|| "?".to_string());
                    println!(
                        "[BOT][{}] SOLD {} shares — sell_id={} — PnL=${:.4} ({})",
                        pos.timeframe, pos.shares, sell_id, total_pnl, reason
                    );
                    log_fill(&FillRecord {
                        market_id: pos.market_condition_id.clone(),
                        timeframe: pos.timeframe.clone(),
                        token_side: pos.token_side.clone(),
                        bid_price: current_bid,
                        shares: pos.shares,
                        stake_usdc: current_bid * pos.shares,
                        btc_price: oracle.current_price().await.unwrap_or(0.0),
                        order_id: sell_id,
                        timestamp_utc: Utc::now().to_rfc3339(),
                        event: reason.to_string(),
                        size_matched: pos.shares,
                    });

                    // Record result for stake scaling
                    scaler.record_result(if is_win {
                        TradeResult::Win
                    } else {
                        TradeResult::Loss
                    });

                    positions_to_remove.push(i);
                }
                Err(e) => {
                    println!(
                        "[BOT][{}] {} sell failed: {}",
                        pos.timeframe, reason, e
                    );
                }
            }
        }

        // Remove sold/expired positions (reverse order to preserve indices)
        positions_to_remove.sort_unstable();
        for i in positions_to_remove.into_iter().rev() {
            filled_positions.remove(i);
        }

        // -----------------------------------------------------------------------
        // 3. Evaluate each timeframe — 24h, no fixed window
        //    (hourly stats logged for later regime analysis)
        // -----------------------------------------------------------------------
        let now_ms = Utc::now().timestamp_millis();

        for params in &TF_PARAMS {
            // ------------------------------------------------------------------
            // 3a. Fetch current market
            // ------------------------------------------------------------------
            let market_opt = {
                let guard = if params.timeframe == "5m" {
                    btc5m.lock().await
                } else {
                    btc15m.lock().await
                };
                guard.clone()
            };

            let market = match market_opt {
                Some(m) => m,
                None => {
                    skip_stats.record(params.timeframe, "no_market_available");
                    tracing::debug!("[BOT][{}] No market available yet; skipping.", params.timeframe);
                    continue;
                }
            };

            // ------------------------------------------------------------------
            // 3b. Skip expired
            // ------------------------------------------------------------------
            if market.end_time_ms <= now_ms {
                skip_stats.record(params.timeframe, "market_expired");
                continue;
            }

            let time_to_end_secs = (market.end_time_ms - now_ms) / 1000;

            // ------------------------------------------------------------------
            // 3c. Cancel window
            // ------------------------------------------------------------------
            if let Some(pending) = pending_orders.get(&market.condition_id) {
                if time_to_end_secs < params.cancel_before_secs {
                    if pending.cancel_requested {
                        continue;
                    }

                    let order_id = pending.order_id.clone();
                    println!(
                        "[BOT][{}] Cancel: T-{}s, cancelando ordem {}",
                        params.timeframe, time_to_end_secs, order_id
                    );

                    let cancel_ok = {
                        let mut c = client.lock().await;
                        c.cancel_order(&order_id).await.is_ok()
                    };

                    if cancel_ok {
                        if let Some(p) = pending_orders.get_mut(&market.condition_id) {
                            p.cancel_requested = true;
                        }
                    }
                    continue;
                }
            }

            // ------------------------------------------------------------------
            // 3d. Plant window
            // ------------------------------------------------------------------
            let in_plant_window = time_to_end_secs >= params.plant_window_lo
                && time_to_end_secs <= params.plant_window_hi;

            if !in_plant_window {
                skip_stats.record(params.timeframe, "outside_plant_window");
                continue;
            }

            if pending_orders.contains_key(&market.condition_id) {
                skip_stats.record(params.timeframe, "pending_order_exists");
                continue;
            }

            // ------------------------------------------------------------------
            // 3e. Streak filter
            // ------------------------------------------------------------------
            let streak = match get_btc_streak(&http, params.timeframe, 1).await {
                Some(s) => s,
                None => {
                    skip_stats.record(params.timeframe, "streak_unavailable_or_below_min");
                    continue;
                }
            };
            maybe_alert_streak(params.timeframe, &streak, &mut streak_alert_state);
            if streak.count < params.min_streak {
                skip_stats.record(params.timeframe, "streak_unavailable_or_below_min");
                continue;
            }

            // ------------------------------------------------------------------
            // 3f. Direction: identify expensive/cheap side
            //     BUY THE CHEAP SIDE (betting on reversal)
            // ------------------------------------------------------------------
            let (cheap_side, cheap_token_id, cheap_ask, expensive_side) = {
                let map = prices.read().await;

                let up_ask = map.get(&market.up_token_id)
                    .filter(|p| is_fresh_price(p.updated_at, now_ms))
                    .map(|p| p.ask);
                let down_ask = map.get(&market.down_token_id)
                    .filter(|p| is_fresh_price(p.updated_at, now_ms))
                    .map(|p| p.ask);

                if up_ask.is_none() || down_ask.is_none() {
                    skip_stats.record(params.timeframe, "price_stale_or_missing");
                    tracing::debug!(
                        "[BOT][{}] Missing/stale prices; skipping.",
                        params.timeframe
                    );
                    continue;
                }

                let ua_pre = up_ask.unwrap_or_default();
                let da_pre = down_ask.unwrap_or_default();
                if ua_pre <= config.direction_threshold && da_pre <= config.direction_threshold {
                    skip_stats.record(params.timeframe, "direction_not_extreme");
                    tracing::debug!(
                        "[BOT][{}] Market too balanced; skipping.",
                        params.timeframe
                    );
                    continue;
                }

                match (up_ask, down_ask) {
                    (Some(ua), Some(da)) if ua > config.direction_threshold => {
                        // UP is expensive → buy CHEAP side = DOWN
                        ("DOWN".to_string(), market.down_token_id.clone(), da, "UP".to_string())
                    }
                    (Some(ua), Some(da)) if da > config.direction_threshold => {
                        // DOWN is expensive → buy CHEAP side = UP
                        ("UP".to_string(), market.up_token_id.clone(), ua, "DOWN".to_string())
                    }
                    _ => {
                        tracing::debug!(
                            "[BOT][{}] Market too balanced; skipping.",
                            params.timeframe
                        );
                        continue;
                    }
                }
            };

            // Streak coherence: streak direction should match EXPENSIVE side
            // (streak of UPs → UP is expensive → we buy DOWN as reversal bet)
            {
                use crate::streak::StreakSide;
                let streak_side_str = match streak.side {
                    StreakSide::Up => "UP",
                    StreakSide::Down => "DOWN",
                };
                if streak_side_str != expensive_side {
                    skip_stats.record(params.timeframe, "streak_direction_mismatch");
                    tracing::debug!(
                        "[BOT][{}] Streak ({}) doesn't match expensive side ({}); skipping.",
                        params.timeframe, streak_side_str, expensive_side
                    );
                    continue;
                }
            }

            // ------------------------------------------------------------------
            // 3g. Oracle stability
            // ------------------------------------------------------------------
            if !oracle.is_stable(0.3).await {
                skip_stats.record(params.timeframe, "oracle_unstable");
                println!("[BOT][{}] Oracle abort: BTC instável!", params.timeframe);
                continue;
            }

            // ------------------------------------------------------------------
            // 3h. Volume — fail-closed
            // ------------------------------------------------------------------
            match fetch_volume(&http, &cheap_token_id).await {
                Some(vol) if vol < params.min_volume => {
                    skip_stats.record(params.timeframe, "volume_too_low");
                    println!(
                        "[BOT][{}] Volume too low: ${:.0} < ${:.0}; skipping.",
                        params.timeframe, vol, params.min_volume
                    );
                    continue;
                }
                None => {
                    skip_stats.record(params.timeframe, "volume_check_failed");
                    println!(
                        "[BOT][{}] Volume check failed; skipping (fail-closed).",
                        params.timeframe
                    );
                    continue;
                }
                _ => {}
            }

            // ------------------------------------------------------------------
            // 3i. Dynamic bid (with no_fill aggression boost)
            // ------------------------------------------------------------------
            let aggression = scaler.bid_aggression_boost();
            let bid_price = compute_dynamic_bid(cheap_ask, params, aggression);

            // ------------------------------------------------------------------
            // 3j. Stake (scaled by directional win/loss only)
            // ------------------------------------------------------------------
            let current_stake = scaler.current_stake();
            let shares = (current_stake / bid_price).round_dp(2);
            let stake_usdc = bid_price * shares;

            let btc_price_now = oracle.current_price().await.unwrap_or(0.0);
            let hour_et = Utc::now().with_timezone(&New_York).hour();

            println!(
                "[BOT][{}] BUY {} @ {} (cheap_ask={}, aggr={}×) × {} shares \
                (stake={} USDC, BTC=${:.2}, {:02}h ET)",
                params.timeframe, cheap_side, bid_price, cheap_ask,
                aggression, shares, stake_usdc, btc_price_now, hour_et
            );

            let order_result = {
                let mut c = client.lock().await;
                c.limit_order(
                    &cheap_token_id,
                    Side::Buy,
                    bid_price,
                    shares,
                    OrderType::Gtc,
                )
                .await
            };

            match order_result {
                Ok(resp) => {
                    let order_id = resp.order_id.clone().unwrap_or_else(|| "(no-id)".to_string());

                    pending_orders.insert(
                        market.condition_id.clone(),
                        PendingOrder {
                            order_id: order_id.clone(),
                            token_id: cheap_token_id.clone(),
                            token_side: cheap_side.clone(),
                            bid_price,
                            shares,
                            stake_usdc,
                            btc_price: btc_price_now,
                            timeframe: params.timeframe.to_string(),
                            market_condition_id: market.condition_id.clone(),
                            cancel_requested: false,
                        },
                    );

                    log_fill(&FillRecord {
                        market_id: market.condition_id.clone(),
                        timeframe: params.timeframe.to_string(),
                        token_side: cheap_side.clone(),
                        bid_price,
                        shares,
                        stake_usdc,
                        btc_price: btc_price_now,
                        order_id: order_id.clone(),
                        timestamp_utc: Utc::now().to_rfc3339(),
                        event: "PLANTED".to_string(),
                        size_matched: Decimal::ZERO,
                    });
                    stats.record_planted();

                    println!(
                        "[BOT][{}] PLANTED {} @ {} × {} shares — id={}",
                        params.timeframe, cheap_side, bid_price, shares, order_id
                    );
                }
                Err(e) => {
                    println!(
                        "[BOT][{}] limit_order failed: {}",
                        params.timeframe, e
                    );
                }
            }
        } // end for each timeframe

        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    println!("[BOT] Strategy loop exited cleanly.");
    Ok(())
}
