//! Sniper3 — Continuous linear DCA strategy for Polymarket 5-minute markets.
//! Instead of fixed steps, it uses a linear formula to scale position size
//! proportionally to the BTC move strength. Bigger move = more invested.
//!
//! Formula: target_spent = budget * (move% - min_threshold) / (max_threshold - min_threshold)
//!          buy_now = target_spent - already_spent  (only if >= min_order)

use std::sync::Arc;

use anyhow::Result;
use chrono::{Utc, Timelike};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{sleep, Duration};

use crate::client::ClobClient;
use crate::logger::log_sniper_event;
use crate::oracle::AssetTicker;
use crate::prices::{get_ask, get_bid};
use crate::types::{Market, PriceMap};

// ── Helpers ──────────────────────────────────────────────────────────────

fn now_ms() -> i64 { Utc::now().timestamp_millis() }
fn now_fmt() -> String { Utc::now().format("%H:%M:%S").to_string() }

// ── Configuration ────────────────────────────────────────────────────────

pub struct Sniper3Config {
    /// Total budget per candle (e.g. $100).
    pub budget_usd: Decimal,
    /// Minimum BTC % move to start buying (e.g. 0.06).
    pub threshold_min: Decimal,
    /// BTC % move at which 100% of budget should be deployed (e.g. 0.20).
    pub threshold_max: Decimal,
    /// First buy always gets at least this fraction of budget (e.g. 0.15 = 15%).
    pub first_buy_min_frac: Decimal,
    /// Minimum order size in USD (don't place tiny orders).
    pub min_order_usd: Decimal,
    /// Maximum share price to buy.
    pub max_entry_price: Decimal,
    /// Seconds to wait for signals within the candle.
    pub wait_window_secs: u64,
    /// Enabled flag.
    pub enabled: bool,
    /// Trend filter window (seconds). 0 = disabled.
    pub trend_window_secs: u64,
    /// Minimum trend % to consider it bullish/bearish.
    pub trend_min_pct: Decimal,
    /// Bad hours (EST) to skip.
    pub skip_hours_est: Vec<u32>,
    /// Volume check window (seconds).
    pub volume_window_secs: u64,
    /// Minimum Binance trades in volume window for the first buy.
    pub min_trades_in_volume_window: usize,
    /// Minimum seconds between buys (cooldown).
    pub cooldown_secs: u64,
    /// If false, only UP direction.
    pub enable_down_trades: bool,
    /// Start of final-minute flip logic since candle open (seconds).
    pub final_flip_start_secs: u64,
    /// Do not place new orders in the last N seconds of the candle.
    pub final_freeze_secs: u64,
    /// Reversal must persist this many seconds before flipping.
    pub reverse_confirm_secs: u64,
    /// Minimum cooldown since last buy before allowing a flip.
    pub reverse_cooldown_secs: u64,
    /// Reversal side must exceed the initial side peak by at least this %.
    pub reverse_extra_pct: Decimal,
    /// If true, waits for official close before resolving result.
    /// If false, uses pre-close book proxy (faster, less reliable).
    pub resolve_after_close: bool,
    /// Paper trading bankroll (0 = unlimited).
    pub bankroll: Decimal,
}

impl Default for Sniper3Config {
    fn default() -> Self {
        Self {
            budget_usd: dec!(100),
            threshold_min: dec!(0.06),
            threshold_max: dec!(0.20),
            first_buy_min_frac: dec!(0.15),
            min_order_usd: dec!(10),
            max_entry_price: dec!(0.62),
            wait_window_secs: 120,
            enabled: true,
            trend_window_secs: 900,
            trend_min_pct: dec!(0.05),
            skip_hours_est: vec![7, 8, 9, 10, 11, 12],
            volume_window_secs: 3,
            min_trades_in_volume_window: 30,
            cooldown_secs: 5,
            enable_down_trades: false,
            final_flip_start_secs: 9999,
            final_freeze_secs: 12,
            reverse_confirm_secs: 6,
            reverse_cooldown_secs: 15,
            reverse_extra_pct: dec!(0.00),
            resolve_after_close: true,
            bankroll: Decimal::ZERO,
        }
    }
}

// ── One asset to snipe ───────────────────────────────────────────────────

pub struct Sniper3Asset {
    pub name: String,
    pub ticker: Arc<AssetTicker>,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

// ── Trade records ────────────────────────────────────────────────────────

#[derive(Clone)]
struct BuyRecord {
    time: String,
    price: Decimal,
    stake: Decimal,
    move_pct: Decimal,
}

#[derive(Clone)]
struct TradeRecord {
    asset: String,
    time: String,
    side: String,
    buys: Vec<BuyRecord>,
    total_stake: Decimal,
    avg_price: Decimal,
    result: TradeResult,
}

#[derive(Clone)]
enum TradeResult {
    Pending,
    Win { profit: Decimal },
    Loss,
}

// ── Stats ────────────────────────────────────────────────────────────────

pub struct Sniper3Stats {
    trades: u32,
    wins: u32,
    losses: u32,
    pending: u32,
    skipped_no_signal: u32,
    skipped_against_trend: u32,
    skipped_low_volume: u32,
    skipped_hour_filter: u32,
    flips: u32,
    total_spent: Decimal,
    total_pnl: Decimal,
    total_buys: u32,
    history: Vec<TradeRecord>,
    current_streak: i32,
    best_streak: i32,
    worst_streak: i32,
}

impl Default for Sniper3Stats {
    fn default() -> Self {
        Self {
            trades: 0, wins: 0, losses: 0, pending: 0,
            skipped_no_signal: 0, skipped_against_trend: 0,
            skipped_low_volume: 0, skipped_hour_filter: 0,
            flips: 0,
            total_spent: Decimal::ZERO, total_pnl: Decimal::ZERO,
            total_buys: 0,
            history: Vec::new(),
            current_streak: 0, best_streak: 0, worst_streak: 0,
        }
    }
}

// ── Trade info (for result detection) ────────────────────────────────────

struct TradeInfo {
    idx: usize,
    bought_token: String,
    other_token: String,
    avg_price: Decimal,
    active_stake: Decimal,
    abandoned_stake: Decimal,
}

// ── Sniper3 ──────────────────────────────────────────────────────────────

pub struct Sniper3 {
    pub config: RwLock<Sniper3Config>,
    pub stats: RwLock<Sniper3Stats>,
    running: RwLock<bool>,
    bankroll: RwLock<Decimal>,
    bankroll_initial: RwLock<Decimal>,
}

impl Sniper3 {
    pub fn new(config: Sniper3Config) -> Arc<Self> {
        let bank = config.bankroll;
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(Sniper3Stats::default()),
            running: RwLock::new(false),
            bankroll: RwLock::new(bank),
            bankroll_initial: RwLock::new(bank),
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
        println!("[SNIPER3] Stop requested");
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
             [SNIPER3 LINEAR DCA+FLIP] {} | Budget: ${} | {} | Max: ${}\n\
             Range: {}%-{}% | First buy: {}% min | Min order: ${} | Cooldown: {}s\n\
             Flip: start {}s | freeze {}s | confirm {}s | rev-cd {}s | extra {}%\n\
             Trend: {}s | min {}% | Volume: {} trades/{}s | Resolve: {}\n\
             ----------------------------------------------------------\n\
             Trades: {}  |  Wins: {}  |  Losses: {}  |  Pending: {}\n\
             Win Rate: {}  |  Streak: {}  |  Best: {}  |  Worst: {}\n\
             Buys: {} total  |  Flips: {}  |  Avg: {:.1}/trade\n\
             Spent: ${:.2}  |  PnL: ${:.2}  |  Avg: ${:.2}/trade{}\n\
             Skipped: {} no signal | {} against trend | {} low vol | {} hour filter\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.budget_usd,
            if c.enable_down_trades { "UP+DOWN" } else { "UP only" },
            c.max_entry_price,
            c.threshold_min, c.threshold_max,
            (c.first_buy_min_frac * dec!(100)).round(),
            c.min_order_usd, c.cooldown_secs,
            c.final_flip_start_secs, c.final_freeze_secs, c.reverse_confirm_secs, c.reverse_cooldown_secs, c.reverse_extra_pct,
            c.trend_window_secs, c.trend_min_pct,
            c.min_trades_in_volume_window, c.volume_window_secs,
            if c.resolve_after_close { "close" } else { "proxy" },
            s.trades, s.wins, s.losses, s.pending,
            win_rate, s.current_streak, s.best_streak, s.worst_streak,
            s.total_buys,
            s.flips,
            if s.trades > 0 { s.total_buys as f64 / s.trades as f64 } else { 0.0 },
            s.total_spent, s.total_pnl, avg_pnl, bank_line,
            s.skipped_no_signal, s.skipped_against_trend,
            s.skipped_low_volume, s.skipped_hour_filter,
        );

        if !s.history.is_empty() {
            report.push_str("\n  HISTORICO:");
            let start = s.history.len().saturating_sub(20);
            for (i, t) in s.history[start..].iter().enumerate() {
                let result_str = match &t.result {
                    TradeResult::Pending => " PENDING".to_string(),
                    TradeResult::Win { profit } => format!(" WIN  +${:.2}", profit),
                    TradeResult::Loss => format!(" LOSS -${:.2}", t.total_stake),
                };
                let buys_str = t.buys.iter()
                    .map(|b| format!("${:.0}@{:.2}", b.stake, b.price))
                    .collect::<Vec<_>>()
                    .join("+");
                report.push_str(&format!(
                    "\n  #{:<3} {} | {} {} | {} | avg ${:.2} | total ${:.2} |{}",
                    start + i + 1, t.time, t.asset, t.side,
                    buys_str, t.avg_price, t.total_stake, result_str,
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
        let resolve_after_close = {
            let c = self.config.read().await;
            c.resolve_after_close
        };
        let wait_until = if resolve_after_close {
            market.end_time_ms + 1_500
        } else {
            market.end_time_ms - 10_000
        };
        let wait_ms = wait_until - now_ms();
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms as u64)).await;
        }

        let mut won: Option<bool> = None;
        let probe_attempts = if resolve_after_close { 60 } else { 30 };
        for _ in 0..probe_attempts {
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
        let asset = s.history[trade.idx].asset.clone();
        let side = s.history[trade.idx].side.clone();

        let full_stake = trade.active_stake + trade.abandoned_stake;

        match won {
            Some(true) => {
                let payout = if trade.avg_price.is_zero() {
                    Decimal::ZERO
                } else {
                    trade.active_stake / trade.avg_price
                };
                let profit = payout - full_stake;
                s.pending = s.pending.saturating_sub(1);
                s.total_pnl += profit;

                // Credit payout from the winning side (shares settle at $1).
                self.bank_credit(payout).await;

                if profit >= Decimal::ZERO {
                    s.history[trade.idx].result = TradeResult::Win { profit };
                    s.wins += 1;
                    if s.current_streak > 0 { s.current_streak += 1; } else { s.current_streak = 1; }
                    if s.current_streak > s.best_streak { s.best_streak = s.current_streak; }
                    println!(
                        "\n[SNIPER3] {} | WIN  #{} | {} avg ${:.2} | +${:.2} | PnL: ${:.2} | WR: {:.1}%",
                        now_fmt(), trade.idx + 1, s.history[trade.idx].side, trade.avg_price,
                        profit, s.total_pnl,
                        (s.wins as f64 / (s.wins + s.losses) as f64) * 100.0,
                    );
                    log_sniper_event(
                        "sniper3",
                        "RESULT_WIN",
                        &asset,
                        &market.slug,
                        &market.timeframe,
                        &side,
                        None,
                        Some(trade.avg_price),
                        None,
                        Some(full_stake),
                        Some(profit),
                        "resolved",
                    );
                } else {
                    s.history[trade.idx].result = TradeResult::Loss;
                    s.losses += 1;
                    if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                    if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }
                    println!(
                        "\n[SNIPER3] {} | LOSS #{} | winner side insufficient | ${:.2} | PnL: ${:.2} | WR: {:.1}%",
                        now_fmt(), trade.idx + 1, profit,
                        s.total_pnl,
                        (s.wins as f64 / (s.wins + s.losses) as f64) * 100.0,
                    );
                    log_sniper_event(
                        "sniper3",
                        "RESULT_LOSS",
                        &asset,
                        &market.slug,
                        &market.timeframe,
                        &side,
                        None,
                        Some(trade.avg_price),
                        None,
                        Some(full_stake),
                        Some(profit),
                        "winner_side_insufficient",
                    );
                }
            }
            Some(false) => {
                s.history[trade.idx].result = TradeResult::Loss;
                s.losses += 1;
                s.pending = s.pending.saturating_sub(1);
                s.total_pnl -= full_stake;

                if s.current_streak < 0 { s.current_streak -= 1; } else { s.current_streak = -1; }
                if s.current_streak < s.worst_streak { s.worst_streak = s.current_streak; }

                println!(
                    "\n[SNIPER3] {} | LOSS #{} | {} avg ${:.2} | -${:.2} | PnL: ${:.2} | WR: {:.1}%",
                    now_fmt(), trade.idx + 1, s.history[trade.idx].side, trade.avg_price,
                    full_stake, s.total_pnl,
                    (s.wins as f64 / (s.wins + s.losses) as f64) * 100.0,
                );
                log_sniper_event(
                    "sniper3",
                    "RESULT_LOSS",
                    &asset,
                    &market.slug,
                    &market.timeframe,
                    &side,
                    None,
                    Some(trade.avg_price),
                    None,
                    Some(full_stake),
                    Some(-full_stake),
                    "resolved",
                );
            }
            None => {
                s.pending = s.pending.saturating_sub(1);
                println!(
                    "\n[SNIPER3] {} | #{} result UNKNOWN",
                    now_fmt(), trade.idx + 1,
                );
                log_sniper_event(
                    "sniper3",
                    "RESULT_UNKNOWN",
                    &asset,
                    &market.slug,
                    &market.timeframe,
                    &side,
                    None,
                    Some(trade.avg_price),
                    None,
                    Some(full_stake),
                    None,
                    if resolve_after_close {
                        "close_resolution_inconclusive"
                    } else {
                        "book_proxy_inconclusive"
                    },
                );
            }
        }
    }

    // ── Linear DCA: calculate target spend for a given move ──────────────

    fn target_spend(budget: Decimal, move_pct: Decimal,
                    thr_min: Decimal, thr_max: Decimal,
                    first_buy_min_frac: Decimal) -> Decimal {
        if move_pct < thr_min {
            return Decimal::ZERO;
        }
        // Linear interpolation: 0% at thr_min, 100% at thr_max
        let range = thr_max - thr_min;
        if range.is_zero() {
            return budget;
        }
        let ratio = (move_pct - thr_min) / range;
        // Clamp to [first_buy_min_frac, 1.0]
        let clamped = ratio.min(Decimal::ONE).max(first_buy_min_frac);
        (budget * clamped).round_dp(2)
    }

    // ── DCA snipe a single market ────────────────────────────────────────

    async fn snipe_market_dca(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        ticker: &AssetTicker,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<Option<TradeInfo>> {
        let (
            budget,
            thr_min,
            thr_max,
            first_buy_frac,
            min_order,
            max_price,
            window_secs,
            trend_window,
            trend_min,
            skip_hours,
            volume_window_secs,
            min_trades,
            cooldown_secs,
            enable_down,
            final_flip_start_secs,
            final_freeze_secs,
            reverse_confirm_secs,
            reverse_cooldown_secs,
            reverse_extra_pct,
        ) = {
            let c = self.config.read().await;
            (
                c.budget_usd,
                c.threshold_min,
                c.threshold_max,
                c.first_buy_min_frac,
                c.min_order_usd,
                c.max_entry_price,
                c.wait_window_secs,
                c.trend_window_secs,
                c.trend_min_pct,
                c.skip_hours_est.clone(),
                c.volume_window_secs,
                c.min_trades_in_volume_window,
                c.cooldown_secs,
                c.enable_down_trades,
                c.final_flip_start_secs,
                c.final_freeze_secs,
                c.reverse_confirm_secs,
                c.reverse_cooldown_secs,
                c.reverse_extra_pct,
            )
        };

        if !skip_hours.is_empty() {
            let utc_hour = Utc::now().hour();
            let est_hour = (utc_hour + 24 - 5) % 24;
            if skip_hours.contains(&est_hour) {
                let mut s = self.stats.write().await;
                s.skipped_hour_filter += 1;
                println!(
                    "[SNIPER3] {} | SKIP hour filter ({}h EST) | {}",
                    now_fmt(), est_hour, market.slug,
                );
                log_sniper_event(
                    "sniper3",
                    "SKIP_HOUR",
                    asset_name,
                    &market.slug,
                    &market.timeframe,
                    "-",
                    None,
                    None,
                    None,
                    None,
                    None,
                    &format!("est_hour={}", est_hour),
                );
                return Ok(None);
            }
        }

        let open_ts = now_ms();
        let open_price = match ticker.latest() {
            Some(p) => p,
            None => {
                println!("[SNIPER3] No {} price -- skipping {}", asset_name, market.slug);
                log_sniper_event(
                    "sniper3",
                    "SKIP_NO_PRICE",
                    asset_name,
                    &market.slug,
                    &market.timeframe,
                    "-",
                    None,
                    None,
                    None,
                    None,
                    None,
                    "no_oracle_price",
                );
                return Ok(None);
            }
        };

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
            "\n[SNIPER3] {} | {} {} | {} ${:.2} | trend: {} ({:+.3}%) | DCA {:.2}%-{:.2}% | budget ${}",
            now_fmt(),
            asset_name,
            market.timeframe,
            market.slug,
            open_price,
            trend_label,
            trend_at_open.unwrap_or(Decimal::ZERO),
            thr_min,
            thr_max,
            budget,
        );
        log_sniper_event(
            "sniper3",
            "CANDLE_START",
            asset_name,
            &market.slug,
            &market.timeframe,
            "-",
            None,
            Some(open_price),
            None,
            Some(budget),
            None,
            &format!(
                "trend={:+.3}% label={} min={} max={}",
                trend_at_open.unwrap_or(Decimal::ZERO),
                trend_label,
                thr_min,
                thr_max
            ),
        );

        let deadline_ms = open_ts + (window_secs as i64) * 1000;

        let mut locked_direction: Option<bool> = None;
        let mut initial_direction: Option<bool> = None;
        let mut initial_peak_abs = Decimal::ZERO;
        let mut flipped = false;
        let mut flip_confirm_since: Option<i64> = None;

        let mut buys: Vec<BuyRecord> = Vec::new();
        let mut active_spent = Decimal::ZERO;
        let mut active_shares = Decimal::ZERO;
        let mut sunk_spent = Decimal::ZERO;

        let mut last_buy_ms: i64 = 0;
        let mut buy_token = String::new();
        let mut other_token = String::new();
        let mut side_label = "UP";
        let mut max_abs_move = Decimal::ZERO;

        loop {
            if !self.is_running().await {
                println!("[SNIPER3] Stopped during watch");
                break;
            }

            let now = now_ms();
            let elapsed_secs = ((now - open_ts) / 1000).max(0) as u64;
            let remaining_secs = ((market.end_time_ms - now).max(0) / 1000) as u64;
            let total_exposure = sunk_spent + active_spent;

            if remaining_secs <= final_freeze_secs {
                break;
            }

            if total_exposure >= budget {
                println!(
                    "[SNIPER3] {} | {} Budget fully deployed ${:.2}",
                    now_fmt(), asset_name, total_exposure,
                );
                break;
            }

            if now >= deadline_ms {
                if buys.is_empty() {
                    let mut s = self.stats.write().await;
                    s.skipped_no_signal += 1;
                    println!(
                        "[SNIPER3] {} | No signal in {}s (max: {:.4}%) | {}",
                        now_fmt(), window_secs, max_abs_move, market.slug,
                    );
                    log_sniper_event(
                        "sniper3",
                        "SKIP_NO_SIGNAL",
                        asset_name,
                        &market.slug,
                        &market.timeframe,
                        "-",
                        Some(max_abs_move),
                        None,
                        None,
                        None,
                        None,
                        &format!("window_secs={}", window_secs),
                    );
                    return Ok(None);
                }
                break;
            }

            let pct = match ticker.pct_change_since(open_ts) {
                Some(p) => p,
                None => {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };

            let abs_pct = pct.abs();
            if abs_pct > max_abs_move {
                max_abs_move = abs_pct;
            }
            let signal_up = pct > Decimal::ZERO;
            let in_flip_phase = elapsed_secs >= final_flip_start_secs;

            if locked_direction.is_none() {
                if !signal_up && !enable_down {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
                if abs_pct < thr_min {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }

                let trades_recent = ticker
                    .trade_count_last_secs(volume_window_secs)
                    .unwrap_or(0);
                if trades_recent < min_trades {
                    let mut s = self.stats.write().await;
                    s.skipped_low_volume += 1;
                    println!(
                        "[SNIPER3] {} | {} SKIP | low volume {}<{} in {}s | {:+.3}%",
                        now_fmt(), asset_name, trades_recent, min_trades, volume_window_secs, pct,
                    );
                    log_sniper_event(
                        "sniper3",
                        "SKIP_LOW_VOLUME",
                        asset_name,
                        &market.slug,
                        &market.timeframe,
                        if signal_up { "UP" } else { "DOWN" },
                        Some(pct),
                        None,
                        None,
                        None,
                        None,
                        &format!("trades_recent={} min={}", trades_recent, min_trades),
                    );
                    return Ok(None);
                }

                if let Some(trend) = trend_at_open {
                    let trend_abs = trend.abs();
                    if trend_abs > trend_min {
                        let aligned =
                            (signal_up && trend > Decimal::ZERO) || (!signal_up && trend < Decimal::ZERO);
                        if !aligned {
                            let mut s = self.stats.write().await;
                            s.skipped_against_trend += 1;
                            println!(
                                "[SNIPER3] {} | {} SKIP {} vs trend {} ({:+.3}%)",
                                now_fmt(),
                                asset_name,
                                if signal_up { "UP" } else { "DOWN" },
                                trend_label,
                                trend,
                            );
                            log_sniper_event(
                                "sniper3",
                                "SKIP_AGAINST_TREND",
                                asset_name,
                                &market.slug,
                                &market.timeframe,
                                if signal_up { "UP" } else { "DOWN" },
                                Some(pct),
                                None,
                                None,
                                None,
                                None,
                                &format!("trend={:+.3}% label={}", trend, trend_label),
                            );
                            return Ok(None);
                        }
                    }
                }

                locked_direction = Some(signal_up);
                initial_direction = Some(signal_up);
                initial_peak_abs = abs_pct;

                if signal_up {
                    side_label = "UP";
                    buy_token = market.up_token_id.clone();
                    other_token = market.down_token_id.clone();
                } else {
                    side_label = "DOWN";
                    buy_token = market.down_token_id.clone();
                    other_token = market.up_token_id.clone();
                }
            } else {
                let active_dir = locked_direction.unwrap_or(true);

                if !flipped && initial_direction == Some(active_dir) && signal_up == active_dir && abs_pct > initial_peak_abs {
                    initial_peak_abs = abs_pct;
                }

                if signal_up != active_dir {
                    if in_flip_phase && !flipped {
                        let base_side = initial_direction.unwrap_or(active_dir);
                        let crossed_zero = signal_up != base_side;
                        let stronger_reverse = abs_pct >= (initial_peak_abs + reverse_extra_pct);
                        let cooldown_ok =
                            last_buy_ms == 0 || (now - last_buy_ms) >= (reverse_cooldown_secs as i64 * 1000);

                        let remaining_total = budget - (sunk_spent + active_spent);
                        let flip_target =
                            Self::target_spend(budget, abs_pct, thr_min, thr_max, first_buy_frac);
                        let can_fund_flip = remaining_total >= min_order && flip_target >= min_order;

                        if crossed_zero
                            && abs_pct >= thr_min
                            && stronger_reverse
                            && cooldown_ok
                            && can_fund_flip
                        {
                            if let Some(since_ms) = flip_confirm_since {
                                let held_for = ((now - since_ms) / 1000).max(0) as u64;
                                if held_for >= reverse_confirm_secs {
                                    let old_side = if base_side { "UP" } else { "DOWN" };
                                    let new_side = if signal_up { "UP" } else { "DOWN" };
                                    let active_before_flip = active_spent;
                                    let sunk_after_flip = sunk_spent + active_before_flip;
                                    println!(
                                        "[SNIPER3][FLIP] {} | {} | {} -> {} | move {:+.3}% | peak {}% | active ${:.2} -> sunk ${:.2}",
                                        now_fmt(),
                                        asset_name,
                                        old_side,
                                        new_side,
                                        pct,
                                        initial_peak_abs,
                                        active_before_flip,
                                        sunk_after_flip,
                                    );
                                    log_sniper_event(
                                        "sniper3",
                                        "FLIP_EXECUTED",
                                        asset_name,
                                        &market.slug,
                                        &market.timeframe,
                                        new_side,
                                        Some(pct),
                                        None,
                                        Some(active_before_flip),
                                        Some(sunk_after_flip),
                                        None,
                                        &format!(
                                            "from={} held_for={}s peak={} reverse_extra={}",
                                            old_side, held_for, initial_peak_abs, reverse_extra_pct
                                        ),
                                    );

                                    flipped = true;
                                    flip_confirm_since = None;
                                    {
                                        let mut s = self.stats.write().await;
                                        s.flips += 1;
                                    }

                                    sunk_spent += active_spent;
                                    active_spent = Decimal::ZERO;
                                    active_shares = Decimal::ZERO;
                                    locked_direction = Some(signal_up);

                                    if signal_up {
                                        side_label = "UP";
                                        buy_token = market.up_token_id.clone();
                                        other_token = market.down_token_id.clone();
                                    } else {
                                        side_label = "DOWN";
                                        buy_token = market.down_token_id.clone();
                                        other_token = market.up_token_id.clone();
                                    }

                                    last_buy_ms = now - (cooldown_secs as i64 * 1000);
                                } else {
                                    sleep(Duration::from_millis(100)).await;
                                    continue;
                                }
                            } else {
                                flip_confirm_since = Some(now);
                                log_sniper_event(
                                    "sniper3",
                                    "FLIP_ARMED",
                                    asset_name,
                                    &market.slug,
                                    &market.timeframe,
                                    if signal_up { "UP" } else { "DOWN" },
                                    Some(pct),
                                    None,
                                    None,
                                    Some(sunk_spent + active_spent),
                                    None,
                                    &format!(
                                        "base_side={} peak={}",
                                        if base_side { "UP" } else { "DOWN" },
                                        initial_peak_abs
                                    ),
                                );
                                sleep(Duration::from_millis(100)).await;
                                continue;
                            }
                        } else {
                            flip_confirm_since = None;
                            sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    } else {
                        flip_confirm_since = None;
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                } else {
                    flip_confirm_since = None;
                    if in_flip_phase && !flipped {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    if abs_pct < thr_min {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }

            if last_buy_ms > 0 && (now - last_buy_ms) < (cooldown_secs as i64 * 1000) {
                sleep(Duration::from_millis(100)).await;
                continue;
            }

            let ask_price = match get_ask(prices, &buy_token).await {
                Some(p) if !p.is_zero() => p,
                _ => {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };

            if ask_price > max_price {
                sleep(Duration::from_millis(200)).await;
                continue;
            }

            let target = Self::target_spend(budget, abs_pct, thr_min, thr_max, first_buy_frac);
            let to_buy = target - active_spent;
            if to_buy < min_order {
                sleep(Duration::from_millis(100)).await;
                continue;
            }

            let remaining = budget - (sunk_spent + active_spent);
            let mut actual_buy = to_buy.min(remaining).round_dp(2);
            actual_buy = self.bank_debit(actual_buy).await;
            if actual_buy < dec!(1) {
                sleep(Duration::from_millis(100)).await;
                continue;
            }

            let buy_num = buys.len() + 1;
            let bank_tag = if self.has_bankroll() {
                format!(" | bal ${:.2}", self.get_bankroll().await)
            } else {
                String::new()
            };
            println!(
                "[SNIPER3] {} | {} BUY #{} {} | {:+.3}% in {}s | @ ${:.2} | ${:.2} (target ${:.2}/{:.2}){}",
                now_fmt(),
                asset_name,
                buy_num,
                side_label,
                pct,
                elapsed_secs,
                ask_price,
                actual_buy,
                target,
                budget,
                bank_tag,
            );

            let result = {
                let mut c = client.lock().await;
                c.market_buy_fast_capped(&buy_token, actual_buy, Some(ask_price), Some(max_price)).await
            };

            match result {
                Ok(resp) => {
                    println!(
                        "[SNIPER3] {} | Buy #{} OK: {} | {}",
                        now_fmt(),
                        buy_num,
                        resp.order_id.as_deref().unwrap_or("?"),
                        resp.status.as_deref().unwrap_or("?"),
                    );

                    let shares_bought = actual_buy / ask_price;
                    active_spent += actual_buy;
                    active_shares += shares_bought;
                    last_buy_ms = now;

                    buys.push(BuyRecord {
                        time: now_fmt(),
                        price: ask_price,
                        stake: actual_buy,
                        move_pct: pct,
                    });
                    log_sniper_event(
                        "sniper3",
                        "BUY_FILLED",
                        asset_name,
                        &market.slug,
                        &market.timeframe,
                        side_label,
                        Some(pct),
                        Some(ask_price),
                        Some(actual_buy),
                        Some(sunk_spent + active_spent),
                        None,
                        &format!("buy_num={} order_id={}", buy_num, resp.order_id.as_deref().unwrap_or("?")),
                    );
                }
                Err(e) => {
                    self.bank_credit(actual_buy).await;
                    println!("[SNIPER3] {} | Buy #{} FAILED: {:#}", now_fmt(), buy_num, e);
                    log_sniper_event(
                        "sniper3",
                        "BUY_FAILED",
                        asset_name,
                        &market.slug,
                        &market.timeframe,
                        side_label,
                        Some(pct),
                        Some(ask_price),
                        Some(actual_buy),
                        Some(sunk_spent + active_spent),
                        None,
                        &format!("buy_num={} err={}", buy_num, e),
                    );
                    sleep(Duration::from_secs(2)).await;
                }
            }

            sleep(Duration::from_millis(200)).await;
        }

        if buys.is_empty() {
            return Ok(None);
        }

        let total_exposure = sunk_spent + active_spent;

        if active_spent.is_zero() && sunk_spent > Decimal::ZERO {
            let mut s = self.stats.write().await;
            s.trades += 1;
            s.losses += 1;
            s.total_buys += buys.len() as u32;
            s.total_spent += total_exposure;
            s.total_pnl -= total_exposure;
            let idx = s.history.len();
            s.history.push(TradeRecord {
                asset: asset_name.to_string(),
                time: buys.first().map(|b| b.time.clone()).unwrap_or_default(),
                side: "FLIP-NOBUY".to_string(),
                buys,
                total_stake: total_exposure,
                avg_price: Decimal::ZERO,
                result: TradeResult::Loss,
            });
            if s.current_streak < 0 {
                s.current_streak -= 1;
            } else {
                s.current_streak = -1;
            }
            if s.current_streak < s.worst_streak {
                s.worst_streak = s.current_streak;
            }
            println!(
                "[SNIPER3] {} | LOSS #{} | flip sem reentrada | -${:.2}",
                now_fmt(),
                idx + 1,
                total_exposure,
            );
            log_sniper_event(
                "sniper3",
                "RESULT_LOSS",
                asset_name,
                &market.slug,
                &market.timeframe,
                "FLIP-NOBUY",
                None,
                None,
                None,
                Some(total_exposure),
                Some(-total_exposure),
                "flip_without_reentry",
            );
            return Ok(None);
        }

        let avg_price = if !active_shares.is_zero() {
            active_spent / active_shares
        } else {
            Decimal::ZERO
        };

        let trade_idx;
        {
            let mut s = self.stats.write().await;
            s.trades += 1;
            s.pending += 1;
            s.total_spent += total_exposure;
            s.total_buys += buys.len() as u32;
            trade_idx = s.history.len();
            s.history.push(TradeRecord {
                asset: asset_name.to_string(),
                time: buys.first().map(|b| b.time.clone()).unwrap_or_default(),
                side: side_label.to_string(),
                buys,
                total_stake: total_exposure,
                avg_price,
                result: TradeResult::Pending,
            });
        }

        println!(
            "[SNIPER3] {} | {} POSITION BUILT {} | {} buys | avg ${:.2} | total ${:.2} (sunk ${:.2})",
            now_fmt(),
            asset_name,
            side_label,
            self.stats.read().await.history[trade_idx].buys.len(),
            avg_price,
            total_exposure,
            sunk_spent,
        );
        log_sniper_event(
            "sniper3",
            "POSITION_BUILT",
            asset_name,
            &market.slug,
            &market.timeframe,
            side_label,
            None,
            Some(avg_price),
            None,
            Some(total_exposure),
            None,
            &format!("buys={} sunk={}", self.stats.read().await.history[trade_idx].buys.len(), sunk_spent),
        );

        Ok(Some(TradeInfo {
            idx: trade_idx,
            bought_token: buy_token,
            other_token,
            avg_price,
            active_stake: active_spent,
            abandoned_stake: sunk_spent,
        }))
    }

    pub async fn run(
        self: &Arc<Self>,
        assets: Vec<Sniper3Asset>,
        client: Arc<Mutex<ClobClient>>,
        prices: PriceMap,
    ) {
        *self.running.write().await = true;

        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("[SNIPER3] Started Linear DCA+Flip -- watching {} markets", names.join(", "));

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

        for h in handles {
            let _ = h.await;
        }

        println!("{}", self.status().await);
    }

    /// Single-asset loop.
    async fn run_asset_loop(
        self: &Arc<Self>,
        asset: &Sniper3Asset,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) {
        let mut last_condition_id = String::new();
        let mut last_missing_log_ms: i64 = 0;
        let mut last_expired_log_ms: i64 = 0;

        loop {
            if !self.is_running().await {
                println!("[SNIPER3] {} loop exiting (stopped)", asset.name);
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
                Some(m) if m.timeframe == "5m" => m,
                Some(m) => {
                    let now = now_ms();
                    if now - last_missing_log_ms >= 30_000 {
                        println!(
                            "[SNIPER3] {} aguardando mercado valido (timeframe atual: {})",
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
                            "[SNIPER3] {} sem mercado carregado (aguardando discovery/refresh)",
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
                        "[SNIPER3] {} aguardando refresh do proximo mercado (atual expirado: {})",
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

            let trade_info = match self.snipe_market_dca(&asset.name, &market, &asset.ticker, client, prices).await {
                Ok(info) => info,
                Err(e) => { println!("[SNIPER3] {} error: {:#}", asset.name, e); None }
            };

            if let Some(trade) = &trade_info {
                println!("[SNIPER3] {} waiting for resolution...", asset.name);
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
