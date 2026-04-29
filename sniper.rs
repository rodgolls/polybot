//! Multi-asset Sniper — momentum strategy for Polymarket 5-minute markets.
//! Supports BTC, ETH, SOL, XRP (or any asset with a Binance ticker + Polymarket 5m market).

use std::sync::Arc;

use anyhow::Result;
use chrono::{Utc, Timelike};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{sleep, Duration};

use crate::client::ClobClient;
use crate::oracle::AssetTicker;
use crate::prices::{get_ask, get_bid};
use crate::types::{Market, PriceMap};

/// One asset to snipe: its name, price ticker, and current market slot.
pub struct SniperAsset {
    pub name: String,
    pub ticker: Arc<AssetTicker>,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

// ─── Helpers ──────────────────────────────────────────────────────────────

fn now_ms() -> i64 { Utc::now().timestamp_millis() }
fn now_fmt() -> String { Utc::now().format("%H:%M:%S").to_string() }

// ─── Configuration ────────────────────────────────────────────────────────

pub struct SniperConfig {
    /// UP threshold (% move from open).
    pub threshold_pct: Decimal,
    /// DOWN threshold (% move from open). Usually higher than UP.
    pub down_threshold_pct: Decimal,
    /// If false, DOWN entries are ignored (UP-only mode).
    pub enable_down_trades: bool,
    pub max_entry_price: Decimal,
    pub stake_usd: Decimal,
    pub wait_window_secs: u64,
    pub enabled: bool,
    pub trend_window_secs: u64,
    pub trend_min_pct: Decimal,
    /// Seconds to wait after threshold cross to confirm the move holds.
    /// Set to 0 to disable confirmation.
    pub confirm_secs: u64,
    /// Bad hours (EST) to skip trading. Empty = trade all hours.
    pub skip_hours_est: Vec<u32>,
    /// Volume check window on Binance trades.
    pub volume_window_secs: u64,
    /// Minimum Binance trades in the volume window to allow entry.
    pub min_trades_in_volume_window: usize,
}

impl Default for SniperConfig {
    fn default() -> Self {
        Self {
            threshold_pct: dec!(0.08),
            down_threshold_pct: dec!(0.15),
            enable_down_trades: false,
            max_entry_price: dec!(0.62),
            stake_usd: dec!(10),
            wait_window_secs: 120,
            enabled: true,
            trend_window_secs: 900,
            trend_min_pct: dec!(0.05),
            confirm_secs: 3,
            // Skip 07h-12h EST (worst hours from backtest data: ~50% WR)
            skip_hours_est: vec![7, 8, 9, 10, 11, 12],
            volume_window_secs: 3,
            min_trades_in_volume_window: 30,
        }
    }
}

// ─── Trade record ─────────────────────────────────────────────────────────

#[derive(Clone)]
struct TradeRecord {
    asset: String,
    time: String,
    side: String,
    entry_price: Decimal,
    stake: Decimal,
    move_pct: Decimal,
    trigger_secs: i64,
    volume_trades: usize,
    trend: String,
    confidence: String,
    result: TradeResult,
}

#[derive(Clone)]
enum TradeResult {
    Pending,
    Win { profit: Decimal },
    Loss,
}

// ─── Stats ────────────────────────────────────────────────────────────────

pub struct SniperStats {
    trades: u32,
    wins: u32,
    losses: u32,
    pending: u32,
    skipped_price_too_high: u32,
    skipped_no_signal: u32,
    skipped_against_trend: u32,
    skipped_low_confidence: u32,
    skipped_low_volume: u32,
    total_spent: Decimal,
    total_pnl: Decimal,
    history: Vec<TradeRecord>,
    current_streak: i32,
    best_streak: i32,
    worst_streak: i32,
}

impl Default for SniperStats {
    fn default() -> Self {
        Self {
            trades: 0, wins: 0, losses: 0, pending: 0,
            skipped_price_too_high: 0, skipped_no_signal: 0,
            skipped_against_trend: 0, skipped_low_confidence: 0,
            skipped_low_volume: 0,
            total_spent: Decimal::ZERO, total_pnl: Decimal::ZERO,
            history: Vec::new(),
            current_streak: 0, best_streak: 0, worst_streak: 0,
        }
    }
}

// ─── Trade info ───────────────────────────────────────────────────────────

struct TradeInfo {
    idx: usize,
    bought_token: String,
    other_token: String,
    entry_price: Decimal,
    stake: Decimal,
}

// ─── Confidence scoring ──────────────────────────────────────────────────

#[derive(Clone, Copy)]
enum Confidence {
    High,   // trend aligned + fast trigger + strong move
    Medium, // some factors aligned
    Low,    // against trend or slow trigger
}

impl Confidence {
    fn label(&self) -> &'static str {
        match self {
            Confidence::High => "HIGH",
            Confidence::Medium => "MED",
            Confidence::Low => "LOW",
        }
    }
}

/// Score the confidence of a signal based on multiple factors.
fn score_confidence(
    btc_pct: Decimal,         // BTC % change that triggered
    elapsed_secs: i64,        // seconds to trigger
    trend_pct: Option<Decimal>, // macro trend %
    trend_min: Decimal,       // min trend to consider
    signal_up: bool,          // true if signal is UP
) -> Confidence {
    let mut score: i32 = 0;

    // Factor 1: Speed of trigger (fast = better)
    if elapsed_secs <= 15 { score += 3; }       // very fast
    else if elapsed_secs <= 30 { score += 2; }   // fast
    else if elapsed_secs <= 60 { score += 1; }   // ok
    // >60s: no bonus (slow triggers are less reliable)

    // Factor 2: Strength of BTC move
    let abs_pct = btc_pct.abs();
    if abs_pct >= dec!(0.15) { score += 3; }
    else if abs_pct >= dec!(0.12) { score += 2; }
    else if abs_pct >= dec!(0.10) { score += 1; }
    // <0.10: no bonus

    // Factor 3: Trend alignment
    if let Some(trend) = trend_pct {
        let trend_abs = trend.abs();
        if trend_abs > trend_min {
            let aligned = (signal_up && trend > Decimal::ZERO)
                || (!signal_up && trend < Decimal::ZERO);
            if aligned {
                score += 2; // signal agrees with trend
                if trend_abs > dec!(0.10) { score += 1; } // strong trend
            } else {
                score -= 3; // signal against trend = big penalty
            }
        }
        // neutral trend: no bonus/penalty
    }

    if score >= 5 { Confidence::High }
    else if score >= 2 { Confidence::Medium }
    else { Confidence::Low }
}

// ─── Sniper ───────────────────────────────────────────────────────────────

pub struct Sniper {
    pub config: RwLock<SniperConfig>,
    pub stats: RwLock<SniperStats>,
    running: RwLock<bool>,
}

impl Sniper {
    pub fn new(config: SniperConfig) -> Arc<Self> {
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(SniperStats::default()),
            running: RwLock::new(false),
        })
    }

    pub async fn is_running(&self) -> bool {
        *self.running.read().await
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;
        println!("[SNIPER] Stop requested");
    }

    // ── Status report ────────────────────────────────────────────────────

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

        let mut report = format!(
            "\n----------------------------------------------------------\n\
             [SNIPER] {} | UP {}% | DOWN {}% ({}) | Max: ${} | Stake: ${}\n\
             Trend: {}s window | min {}% | Volume: {} trades/{}s\n\
             ----------------------------------------------------------\n\
             Trades: {}  |  Wins: {}  |  Losses: {}  |  Pending: {}\n\
             Win Rate: {}  |  Streak: {}  |  Best: {}  |  Worst: {}\n\
             Spent: ${:.2}  |  PnL: ${:.2}  |  Avg: ${:.2}/trade\n\
             Skipped: {} no signal | {} against trend | {} low conf | {} low vol | {} price high\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.threshold_pct,
            c.down_threshold_pct,
            if c.enable_down_trades { "down:on" } else { "down:off" },
            c.max_entry_price,
            c.stake_usd,
            c.trend_window_secs, c.trend_min_pct,
            c.min_trades_in_volume_window, c.volume_window_secs,
            s.trades, s.wins, s.losses, s.pending,
            win_rate, s.current_streak, s.best_streak, s.worst_streak,
            s.total_spent, s.total_pnl, avg_pnl,
            s.skipped_no_signal, s.skipped_against_trend,
            s.skipped_low_confidence, s.skipped_low_volume, s.skipped_price_too_high,
        );

        if !s.history.is_empty() {
            report.push_str("\n  HISTORICO:");
            let start = s.history.len().saturating_sub(20);
            for (i, t) in s.history[start..].iter().enumerate() {
                let result_str = match &t.result {
                    TradeResult::Pending => " PENDING".to_string(),
                    TradeResult::Win { profit } => format!(" WIN  +${:.2}", profit),
                    TradeResult::Loss => format!(" LOSS -${:.2}", t.stake),
                };
                report.push_str(&format!(
                    "\n  #{:<3} {} | {} {} @ ${:.2} | {:+.3}% {}s | vol:{} | {} {} |{}",
                    start + i + 1, t.time, t.asset, t.side, t.entry_price,
                    t.move_pct, t.trigger_secs, t.volume_trades, t.trend, t.confidence, result_str,
                ));
            }
            report.push_str("\n----------------------------------------------------------");
        }

        report
    }

    // ── Determine result ─────────────────────────────────────────────────

    async fn determine_result(
        &self,
        trade: &TradeInfo,
        market: &Market,
        prices: &PriceMap,
    ) {
        let wait_until = market.end_time_ms - 10_000;
        let wait_ms = wait_until - now_ms();
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms as u64)).await;
        }

        let mut won: Option<bool> = None;

        for _ in 0..30 {
            let my_bid = get_bid(prices, &trade.bought_token).await;
            let other_bid = get_bid(prices, &trade.other_token).await;

            match (my_bid, other_bid) {
                (Some(my), Some(other)) => {
                    if my > dec!(0.85) && other < dec!(0.15) {
                        won = Some(true); break;
                    }
                    if other > dec!(0.85) && my < dec!(0.15) {
                        won = Some(false); break;
                    }
                    if my > dec!(0.70) && my > other {
                        won = Some(true); break;
                    }
                    if other > dec!(0.70) && other > my {
                        won = Some(false); break;
                    }
                }
                (Some(my), None) => {
                    if my > dec!(0.85) { won = Some(true); break; }
                    if my < dec!(0.15) { won = Some(false); break; }
                }
                (None, Some(other)) => {
                    if other > dec!(0.85) { won = Some(false); break; }
                    if other < dec!(0.15) { won = Some(true); break; }
                }
                _ => {}
            }

            sleep(Duration::from_secs(1)).await;
        }

        let mut s = self.stats.write().await;
        if trade.idx >= s.history.len() { return; }

        match won {
            Some(true) => {
                let shares = trade.stake / trade.entry_price;
                let profit = shares - trade.stake;
                s.history[trade.idx].result = TradeResult::Win { profit };
                s.wins += 1;
                s.pending = s.pending.saturating_sub(1);
                s.total_pnl += profit;

                if s.current_streak > 0 { s.current_streak += 1; } else { s.current_streak = 1; }
                if s.current_streak > s.best_streak { s.best_streak = s.current_streak; }

                println!(
                    "\n[SNIPER] {} | WIN  #{} | {} @ ${:.2} -> +${:.2} | PnL: ${:.2} | WR: {:.1}%",
                    now_fmt(), trade.idx + 1, s.history[trade.idx].side, trade.entry_price,
                    profit, s.total_pnl,
                    (s.wins as f64 / (s.wins + s.losses) as f64) * 100.0,
                );
            }
            Some(false) => {
                s.history[trade.idx].result = TradeResult::Loss;
                s.losses += 1;
                s.pending = s.pending.saturating_sub(1);
                s.total_pnl -= trade.stake;

                if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }

                println!(
                    "\n[SNIPER] {} | LOSS #{} | {} @ ${:.2} -> -${:.2} | PnL: ${:.2} | WR: {:.1}%",
                    now_fmt(), trade.idx + 1, s.history[trade.idx].side, trade.entry_price,
                    trade.stake, s.total_pnl,
                    (s.wins as f64 / (s.wins + s.losses) as f64) * 100.0,
                );
            }
            None => {
                s.pending = s.pending.saturating_sub(1);
                println!(
                    "\n[SNIPER] {} | #{} result UNKNOWN",
                    now_fmt(), trade.idx + 1,
                );
            }
        }
    }

    // ── Snipe a single market ────────────────────────────────────────────

    async fn snipe_market(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        ticker: &AssetTicker,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<Option<TradeInfo>> {
        let (up_threshold, down_threshold, enable_down_trades, max_entry, stake, window_secs,
             trend_window, trend_min, confirm_secs, skip_hours, volume_window_secs, min_trades) = {
            let c = self.config.read().await;
            (
                c.threshold_pct,
                c.down_threshold_pct,
                c.enable_down_trades,
                c.max_entry_price,
                c.stake_usd,
                c.wait_window_secs,
                c.trend_window_secs,
                c.trend_min_pct,
                c.confirm_secs,
                c.skip_hours_est.clone(),
                c.volume_window_secs,
                c.min_trades_in_volume_window,
            )
        };

        // ── Hour filter (EST = UTC-5) ──
        if !skip_hours.is_empty() {
            let utc_hour = Utc::now().hour();
            let est_hour = (utc_hour + 24 - 5) % 24; // UTC to EST
            if skip_hours.contains(&est_hour) {
                println!(
                    "[SNIPER] {} | SKIP hour filter ({}h EST in {:?}) | {}",
                    now_fmt(), est_hour, skip_hours, market.slug,
                );
                return Ok(None);
            }
        }

        let open_ts = now_ms();
        let open_price = match ticker.latest() {
            Some(p) => p,
            None => {
                println!("[SNIPER] No {} price — skipping {}", asset_name, market.slug);
                return Ok(None);
            }
        };

        // Check trend at market open
        let trend_at_open = if trend_window > 0 {
            ticker.trend(trend_window)
        } else {
            None
        };
        let trend_label = match trend_at_open {
            Some(t) if t > trend_min => "BULL",
            Some(t) if t < -trend_min => "BEAR",
            _ => "NEUT",
        };
        println!(
            "\n[SNIPER] {} | {} {} | {} ${:.2} | trend: {} ({:+.3}%) | watching up:{}% down:{}% ({})",
            now_fmt(), asset_name, market.timeframe, market.slug, open_price, trend_label,
            trend_at_open.unwrap_or(Decimal::ZERO),
            up_threshold,
            down_threshold,
            if enable_down_trades { "down:on" } else { "down:off" },
        );

        let deadline_ms = open_ts + (window_secs as i64) * 1000;
        let mut max_abs_move = Decimal::ZERO;

        loop {
            if !self.is_running().await {
                println!("[SNIPER] Stopped during watch");
                return Ok(None);
            }

            if now_ms() >= deadline_ms {
                let mut s = self.stats.write().await;
                s.skipped_no_signal += 1;
                println!(
                    "[SNIPER] {} | No signal in {}s (max: {:.4}%) | {}",
                    now_fmt(), window_secs, max_abs_move, market.slug,
                );
                return Ok(None);
            }

            let mut pct = match ticker.pct_change_since(open_ts) {
                Some(p) => p,
                None => { sleep(Duration::from_millis(100)).await; continue; }
            };
            let signal_up = pct > Decimal::ZERO;
            if !signal_up && !enable_down_trades {
                // UP-only mode: ignore DOWN triggers.
                sleep(Duration::from_millis(100)).await;
                continue;
            }

            let side_threshold = if signal_up { up_threshold } else { down_threshold };
            let abs_pct = pct.abs();
            if abs_pct > max_abs_move { max_abs_move = abs_pct; }
            if abs_pct < side_threshold { sleep(Duration::from_millis(100)).await; continue; }

            // ── Confirmation: wait N seconds and verify move still holds ──
            if confirm_secs > 0 {
                let direction_label = if signal_up { "UP" } else { "DOWN" };
                sleep(Duration::from_secs(confirm_secs)).await;
                // Re-read BTC price after confirmation window
                let pct_after = match ticker.pct_change_since(open_ts) {
                    Some(p) => p,
                    None => { continue; }
                };
                // Check if move still holds in the same direction above threshold
                let still_valid = if signal_up {
                    pct_after > Decimal::ZERO && pct_after.abs() >= side_threshold
                } else {
                    pct_after < Decimal::ZERO && pct_after.abs() >= side_threshold
                };
                if !still_valid {
                    let mut s = self.stats.write().await;
                    s.skipped_low_confidence += 1;
                    println!(
                        "[SNIPER] {} | SKIP {} | move reversed after {}s confirm ({:+.3}% -> {:+.3}%)",
                        now_fmt(), direction_label, confirm_secs, pct, pct_after,
                    );
                    return Ok(None);
                }
                // Use the confirmed pct for scoring
                pct = pct_after;
            }

            let elapsed_ms = now_ms() - open_ts;
            let elapsed_secs = elapsed_ms / 1000;
            let (side_label, buy_token, other_token) = if signal_up {
                ("UP", &market.up_token_id, &market.down_token_id)
            } else {
                ("DOWN", &market.down_token_id, &market.up_token_id)
            };

            // Volume-intensity filter using Binance trade count.
            let trades_recent = ticker
                .trade_count_last_secs(volume_window_secs)
                .unwrap_or(0);
            if trades_recent < min_trades {
                let mut s = self.stats.write().await;
                s.skipped_low_volume += 1;
                println!(
                    "[SNIPER] {} | {} SKIP {} | low volume {}<{} in {}s | {:+.3}% {}s",
                    now_fmt(), asset_name, side_label,
                    trades_recent, min_trades, volume_window_secs, pct, elapsed_secs,
                );
                return Ok(None);
            }

            // Re-check trend at trigger time (dynamic, not stale)
            let trend_now = if trend_window > 0 {
                ticker.trend(trend_window)
            } else {
                None
            };
            let trend_now_label = match trend_now {
                Some(t) if t > trend_min => "BULL",
                Some(t) if t < -trend_min => "BEAR",
                _ => "NEUT",
            };

            // ── Confidence scoring ──
            let conf = score_confidence(pct, elapsed_secs, trend_now, trend_min, signal_up);

            // Skip LOW confidence signals
            match conf {
                Confidence::Low => {
                    let mut s = self.stats.write().await;
                    // Determine if it's specifically against trend or just weak
                    let against_trend = if let Some(t) = trend_now {
                        let aligned = (signal_up && t > Decimal::ZERO)
                            || (!signal_up && t < Decimal::ZERO);
                        t.abs() > trend_min && !aligned
                    } else {
                        false
                    };
                    if against_trend {
                        s.skipped_against_trend += 1;
                        println!(
                            "[SNIPER] {} | SKIP {} vs trend {} ({:+.3}%) | {:+.3}% {}s | conf: LOW",
                            now_fmt(), side_label, trend_now_label,
                            trend_now.unwrap_or(Decimal::ZERO), pct, elapsed_secs,
                        );
                    } else {
                        s.skipped_low_confidence += 1;
                        println!(
                            "[SNIPER] {} | SKIP {} | {:+.3}% {}s | conf: LOW (weak signal)",
                            now_fmt(), side_label, pct, elapsed_secs,
                        );
                    }
                    return Ok(None);
                }
                _ => {} // Medium and High: proceed
            }

            // ── Check share price ──
            let ask_price = match get_ask(prices, buy_token).await {
                Some(p) if !p.is_zero() => p,
                _ => {
                    println!("[SNIPER] No ask for {} — retrying", side_label);
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };

            if ask_price > max_entry {
                let mut s = self.stats.write().await;
                s.skipped_price_too_high += 1;
                println!(
                    "[SNIPER] {} | {} SKIP ${:.2} > max ${:.2} | {:+.3}% {}s",
                    now_fmt(), asset_name, ask_price, max_entry, pct, elapsed_secs,
                );
                return Ok(None);
            }

            // ── Execute ──
            println!(
                "[SNIPER] {} | {} TRIGGER {} | {:+.3}% in {}s | @ ${:.2} | ${} | trend:{} conf:{} | vol:{}",
                now_fmt(), asset_name, side_label, pct, elapsed_secs, ask_price, stake,
                trend_now_label, conf.label(), trades_recent,
            );

            let result = {
                let mut c = client.lock().await;
                c.market_buy_fast(buy_token, stake, Some(ask_price)).await
            };

            match result {
                Ok(resp) => {
                    println!(
                        "[SNIPER] {} | Order OK: {} | {}",
                        now_fmt(),
                        resp.order_id.as_deref().unwrap_or("?"),
                        resp.status.as_deref().unwrap_or("?"),
                    );

                    let trade_idx;
                    {
                        let mut s = self.stats.write().await;
                        s.trades += 1;
                        s.pending += 1;
                        s.total_spent += stake;
                        trade_idx = s.history.len();
                        s.history.push(TradeRecord {
                            asset: asset_name.to_string(),
                            time: now_fmt(),
                            side: side_label.to_string(),
                            entry_price: ask_price,
                            stake,
                            move_pct: pct,
                            trigger_secs: elapsed_secs,
                            volume_trades: trades_recent,
                            trend: trend_now_label.to_string(),
                            confidence: conf.label().to_string(),
                            result: TradeResult::Pending,
                        });
                    }

                    return Ok(Some(TradeInfo {
                        idx: trade_idx,
                        bought_token: buy_token.clone(),
                        other_token: other_token.clone(),
                        entry_price: ask_price,
                        stake,
                    }));
                }
                Err(e) => {
                    println!("[SNIPER] {} | Order FAILED: {:#}", now_fmt(), e);
                    return Ok(None);
                }
            }
        }
    }

    // ── Run multi-asset ─────────────────────────────────────────────────

    /// Spawn one task per asset, all sharing the same Sniper (config + stats).
    pub async fn run(
        self: &Arc<Self>,
        assets: Vec<SniperAsset>,
        client: Arc<Mutex<ClobClient>>,
        prices: PriceMap,
    ) {
        *self.running.write().await = true;

        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("[SNIPER] Started — watching {} markets", names.join(", "));

        let mut handles = Vec::new();
        for asset in assets {
            let sniper = Arc::clone(self);
            let client = Arc::clone(&client);
            let prices = Arc::clone(&prices);
            let handle = tokio::spawn(async move {
                sniper.run_asset_loop(&asset, &client, &prices).await;
            });
            handles.push(handle);
        }

        // Wait until all tasks finish (they exit when is_running becomes false)
        for h in handles {
            let _ = h.await;
        }

        println!("{}", self.status().await);
    }

    /// Single-asset loop: watches one market slot and snipes when signal found.
    async fn run_asset_loop(
        self: &Arc<Self>,
        asset: &SniperAsset,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) {
        let mut last_condition_id = String::new();
        let mut last_missing_log_ms: i64 = 0;
        let mut last_expired_log_ms: i64 = 0;

        loop {
            if !self.is_running().await {
                println!("[SNIPER] {} loop exiting (stopped)", asset.name);
                break;
            }

            {
                let c = self.config.read().await;
                if !c.enabled { sleep(Duration::from_secs(5)).await; continue; }
            }

            let market = {
                let guard = asset.market_slot.lock().await;
                guard.clone()
            };
            let market = match market {
                Some(m) if m.timeframe == "5m" || m.timeframe == "15m" => m,
                Some(m) => {
                    let now = now_ms();
                    if now - last_missing_log_ms >= 30_000 {
                        println!(
                            "[SNIPER] {} aguardando mercado valido (timeframe atual: {})",
                            asset.name, m.timeframe
                        );
                        last_missing_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
                None => {
                    let now = now_ms();
                    if now - last_missing_log_ms >= 30_000 {
                        println!(
                            "[SNIPER] {} sem mercado carregado (aguardando discovery/refresh)",
                            asset.name
                        );
                        last_missing_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            if now_ms() >= market.end_time_ms {
                let now = now_ms();
                if now - last_expired_log_ms >= 30_000 {
                    println!(
                        "[SNIPER] {} aguardando refresh do proximo mercado (atual expirado: {})",
                        asset.name, market.slug
                    );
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

            last_condition_id = market.condition_id.clone();

            let trade_info = match self.snipe_market(&asset.name, &market, &asset.ticker, client, prices).await {
                Ok(info) => info,
                Err(e) => { println!("[SNIPER] {} error: {:#}", asset.name, e); None }
            };

            if let Some(trade) = &trade_info {
                println!("[SNIPER] {} waiting for resolution...", asset.name);
                self.determine_result(trade, &market, prices).await;
            }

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
