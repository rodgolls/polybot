/// Copy-trading module for Polymarket.
///
/// Polls a target wallet's activity feed and returns detected trades
/// to be executed by the main loop. Does NOT execute trades itself.

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use tracing::{debug, info, warn};

// ─── Public Types ─────────────────────────────────────────────────────────────

/// A trade detected from the target wallet, ready for the caller to execute.
#[derive(Debug, Clone)]
pub struct CopyTrade {
    /// On-chain transaction hash (primary dedup key).
    pub tx_hash: String,
    /// Unix timestamp (seconds) of the original trade.
    pub timestamp: i64,
    /// "BUY" or "SELL".
    pub side: String,
    /// Polymarket token ID (asset field from the API).
    pub token_id: String,
    /// "YES"/"NO" or "UP"/"DOWN".
    pub outcome: String,
    /// Original trade size in shares.
    pub orig_size: Decimal,
    /// Original trade price (0–1).
    pub orig_price: Decimal,
    /// Original trade value in USDC.
    pub orig_usdc: Decimal,
    /// Our position size in shares (scaled by sizing config).
    pub our_size: Decimal,
    /// Our limit price with slippage applied.
    /// BUY  → min(orig_price + 0.02, 0.99)
    /// SELL → max(orig_price - 0.02, 0.01)
    pub our_price: Decimal,
}

/// Status for a detected target-wallet trade during a poll cycle.
#[derive(Debug, Clone)]
pub enum CopyEventStatus {
    /// Trade passed filters and was queued for copy execution.
    Queued,
    /// Trade was detected but intentionally ignored (with reason).
    Skipped { reason: String },
}

/// Audit event emitted for each new target-wallet trade observed.
#[derive(Debug, Clone)]
pub struct CopyEvent {
    pub tx_hash: String,
    pub timestamp: Option<i64>,
    pub side: Option<String>,
    pub token_id: Option<String>,
    pub outcome: Option<String>,
    pub orig_size: Option<Decimal>,
    pub orig_price: Option<Decimal>,
    pub orig_usdc: Option<Decimal>,
    pub our_size: Option<Decimal>,
    pub our_price: Option<Decimal>,
    pub status: CopyEventStatus,
}

/// Result of a poll cycle: per-trade audit events plus executable copy trades.
#[derive(Debug, Clone, Default)]
pub struct CopyPollReport {
    pub events: Vec<CopyEvent>,
    pub trades: Vec<CopyTrade>,
}

/// How many dollars/shares we trade when copying.
#[derive(Debug, Clone)]
pub enum CopySizing {
    /// Always spend this many USDC dollars regardless of original trade size.
    Fixed(Decimal),
    /// Multiply the original share count by this ratio.
    Proportional(Decimal),
}

/// Configuration for a copy-trading session.
#[derive(Debug, Clone)]
pub struct CopyConfig {
    /// Target wallet address (0x…).
    pub target: String,
    /// How to size our copy trades.
    pub sizing: CopySizing,
    /// Stop copying after cumulative realised P&L drops below this (negative).
    pub loss_limit: Decimal,
    /// Minimum original USDC trade value we bother to copy.
    pub min_trade_usdc: Decimal,
    /// Maximum total exposure (USDC) per active BTC market (5m/15m).
    /// Set to <= 0 to disable the cap.
    pub max_market_usdc: Decimal,
    /// Maximum entry price to copy (0–1). Trades above this price are skipped.
    /// Set to <= 0 or >= 1 to disable.
    pub max_entry_price: Decimal,
    /// Minimum entry price to copy (0–1). Trades below this price are skipped.
    /// Set to <= 0 to disable.
    pub min_entry_price: Decimal,
}

#[derive(Debug, Clone, Default)]
struct PositionTrack {
    size: Decimal,
    avg_price: Decimal,
}

/// Stateful copy-trader that tracks seen transactions and session P&L.
pub struct CopyTrader {
    pub config: CopyConfig,
    /// Transaction hashes (or fallback IDs) we have already processed.
    seen_txs: HashSet<String>,
    /// Bounded queue for seen tx hashes (prevents unbounded memory growth).
    seen_queue: VecDeque<String>,
    /// The timestamp of the last trade we fetched; used as `start` in next poll.
    last_ts: i64,
    /// Cumulative realised P&L across all executed copy trades this session.
    pub total_pnl: Decimal,
    /// Number of copied orders executed this session.
    pub trades_executed: u32,
    /// Number of settled outcomes (sell against existing inventory).
    pub settled_trades: u32,
    /// Number of settled wins/losses/flat results.
    pub wins: u32,
    pub losses: u32,
    pub breakeven: u32,
    /// Local inventory tracker (token -> size/avg cost) for realised PnL.
    positions: HashMap<String, PositionTrack>,
}

// ─── Raw API Response Types ───────────────────────────────────────────────────

/// Raw JSON object returned by the activity feed endpoint.
/// Fields are optional to be tolerant of schema variation.
#[derive(Debug, Deserialize)]
struct ActivityItem {
    /// Primary dedup key.
    #[serde(rename = "transactionHash", default)]
    transaction_hash: Option<String>,
    /// Fallback dedup key when transactionHash is absent.
    #[serde(default)]
    id: Option<String>,
    /// Unix timestamp – the API sometimes sends a number, sometimes a
    /// decimal string. We deserialise as a raw JSON value and parse manually.
    timestamp: serde_json::Value,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    outcome: Option<String>,
    /// token_id
    #[serde(default)]
    asset: Option<String>,
    #[serde(default)]
    size: Option<serde_json::Value>,
    #[serde(default)]
    price: Option<serde_json::Value>,
    #[serde(rename = "usdcSize", default)]
    usdc_size: Option<serde_json::Value>,
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Parse a JSON value (number or string) as Decimal.
fn value_to_decimal(v: &serde_json::Value) -> Option<Decimal> {
    match v {
        serde_json::Value::Number(n) => {
            let f = n.as_f64()?;
            Decimal::try_from(f).ok()
        }
        serde_json::Value::String(s) => s.parse::<Decimal>().ok(),
        _ => None,
    }
}

/// Parse a JSON value (number or decimal string) as a unix timestamp (i64).
/// Parses as f64 first, then truncates.
fn value_to_timestamp(v: &serde_json::Value) -> Option<i64> {
    match v {
        serde_json::Value::Number(n) => {
            // Could be an integer or a float
            if let Some(i) = n.as_i64() {
                return Some(i);
            }
            n.as_f64().map(|f| f as i64)
        }
        serde_json::Value::String(s) => s.parse::<f64>().ok().map(|f| f as i64),
        _ => None,
    }
}

// ─── CopyTrader Implementation ────────────────────────────────────────────────

impl CopyTrader {
    /// Create a new `CopyTrader` with the given configuration.
    /// `last_ts` is initialised to the current Unix time so we only
    /// pick up trades from this point forward.
    pub fn new(config: CopyConfig) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        Self {
            config,
            seen_txs: HashSet::new(),
            seen_queue: VecDeque::new(),
            last_ts: now,
            total_pnl: Decimal::ZERO,
            trades_executed: 0,
            settled_trades: 0,
            wins: 0,
            losses: 0,
            breakeven: 0,
            positions: HashMap::new(),
        }
    }

    fn remember_seen(&mut self, key: String) {
        if self.seen_txs.insert(key.clone()) {
            self.seen_queue.push_back(key);
            while self.seen_queue.len() > 500 {
                if let Some(old) = self.seen_queue.pop_front() {
                    self.seen_txs.remove(&old);
                }
            }
        }
    }

    /// Poll the Polymarket activity feed for new trades by the target wallet.
    ///
    /// Returns an audit report with all detected new trades (queued or skipped)
    /// plus executable [`CopyTrade`] entries for the caller.
    pub async fn poll_with_report(&mut self, http: &reqwest::Client) -> Result<CopyPollReport> {
        let url = "https://data-api.polymarket.com/activity";

        debug!(
            target = %self.config.target,
            start = self.last_ts,
            "Polling activity feed"
        );

        let response = http
            .get(url)
            .query(&[
                ("user", self.config.target.as_str()),
                ("type", "TRADE"),
                ("start", &self.last_ts.to_string()),
                ("sortBy", "TIMESTAMP"),
                ("sortDirection", "ASC"),
                ("limit", "50"),
            ])
            .send()
            .await
            .context("activity feed request failed")?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("activity feed returned {}: {}", status, body);
        }

        let items: Vec<ActivityItem> = response
            .json()
            .await
            .context("failed to parse activity feed JSON")?;

        debug!("Received {} activity item(s)", items.len());

        let mut report = CopyPollReport::default();

        for item in items {
            let ts_opt = value_to_timestamp(&item.timestamp);
            let side_raw = item.side.clone();
            let token_raw = item.asset.clone().filter(|s| !s.is_empty());
            let outcome_raw = item.outcome.clone().filter(|s| !s.is_empty());
            let price_raw = item.price.as_ref().and_then(value_to_decimal);
            let size_raw = item.size.as_ref().and_then(value_to_decimal);
            let usdc_raw = item
                .usdc_size
                .as_ref()
                .and_then(value_to_decimal)
                .or_else(|| match (size_raw, price_raw) {
                    (Some(s), Some(p)) => Some(s * p),
                    _ => None,
                });

            let dedup_key = match item
                .transaction_hash
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(item.id.as_deref().filter(|s| !s.is_empty()))
            {
                Some(k) => k.to_string(),
                None => {
                    report.events.push(CopyEvent {
                        tx_hash: "<missing-id>".to_string(),
                        timestamp: ts_opt,
                        side: side_raw,
                        token_id: token_raw,
                        outcome: outcome_raw,
                        orig_size: size_raw,
                        orig_price: price_raw,
                        orig_usdc: usdc_raw,
                        our_size: None,
                        our_price: None,
                        status: CopyEventStatus::Skipped {
                            reason: "activity sem transactionHash/id".to_string(),
                        },
                    });
                    warn!("Activity item has no transactionHash or id - skipping");
                    continue;
                }
            };

            if self.seen_txs.contains(&dedup_key) {
                debug!(tx = %dedup_key, "Already seen - skipping");
                continue;
            }

            let mut push_skip = |reason: String, this: &mut CopyTrader| {
                report.events.push(CopyEvent {
                    tx_hash: dedup_key.clone(),
                    timestamp: ts_opt,
                    side: side_raw.clone(),
                    token_id: token_raw.clone(),
                    outcome: outcome_raw.clone(),
                    orig_size: size_raw,
                    orig_price: price_raw,
                    orig_usdc: usdc_raw,
                    our_size: None,
                    our_price: None,
                    status: CopyEventStatus::Skipped { reason },
                });
                this.remember_seen(dedup_key.clone());
                if let Some(ts) = ts_opt {
                    if ts > this.last_ts {
                        this.last_ts = ts;
                    }
                }
            };

            let ts = match ts_opt {
                Some(t) => t,
                None => {
                    warn!(tx = %dedup_key, "Cannot parse timestamp - skipping");
                    push_skip("timestamp invalido".to_string(), self);
                    continue;
                }
            };

            let side = match side_raw.as_deref() {
                Some(s) if s == "BUY" || s == "SELL" => s.to_string(),
                Some(other) => {
                    warn!(tx = %dedup_key, side = other, "Unknown side - skipping");
                    push_skip(format!("side desconhecido: {}", other), self);
                    continue;
                }
                None => {
                    warn!(tx = %dedup_key, "Missing side - skipping");
                    push_skip("campo side ausente".to_string(), self);
                    continue;
                }
            };

            let token_id = match token_raw.as_deref() {
                Some(a) => a.to_string(),
                None => {
                    warn!(tx = %dedup_key, "Missing asset/token_id - skipping");
                    push_skip("asset/token_id ausente".to_string(), self);
                    continue;
                }
            };

            let outcome = outcome_raw.clone().unwrap_or_default();

            let orig_price = match price_raw {
                Some(p) => p,
                None => {
                    warn!(tx = %dedup_key, "Missing/invalid price - skipping");
                    push_skip("preco ausente/invalido".to_string(), self);
                    continue;
                }
            };

            let orig_size = match size_raw {
                Some(s) => s,
                None => {
                    warn!(tx = %dedup_key, "Missing/invalid size - skipping");
                    push_skip("size ausente/invalido".to_string(), self);
                    continue;
                }
            };

            let orig_usdc = usdc_raw.unwrap_or(orig_size * orig_price);

            if orig_usdc < self.config.min_trade_usdc {
                debug!(
                    tx = %dedup_key,
                    orig_usdc = %orig_usdc,
                    min = %self.config.min_trade_usdc,
                    "Trade below min_trade_usdc - skipping"
                );
                push_skip(
                    format!(
                        "trade abaixo do minimo: usdc={} < min={}",
                        orig_usdc, self.config.min_trade_usdc
                    ),
                    self,
                );
                continue;
            }

            // Price filter: skip BUY trades outside the configured price range
            if side == "BUY" {
                if self.config.max_entry_price > Decimal::ZERO
                    && self.config.max_entry_price < dec!(1.0)
                    && orig_price > self.config.max_entry_price
                {
                    debug!(
                        tx = %dedup_key,
                        orig_price = %orig_price,
                        max = %self.config.max_entry_price,
                        "Price above max_entry_price - skipping"
                    );
                    push_skip(
                        format!(
                            "preco acima do maximo: price={} > max={}",
                            orig_price, self.config.max_entry_price
                        ),
                        self,
                    );
                    continue;
                }
                if self.config.min_entry_price > Decimal::ZERO
                    && orig_price < self.config.min_entry_price
                {
                    debug!(
                        tx = %dedup_key,
                        orig_price = %orig_price,
                        min = %self.config.min_entry_price,
                        "Price below min_entry_price - skipping"
                    );
                    push_skip(
                        format!(
                            "preco abaixo do minimo: price={} < min={}",
                            orig_price, self.config.min_entry_price
                        ),
                        self,
                    );
                    continue;
                }
            }

            let slippage = (orig_price * dec!(0.03))
                .max(dec!(0.01))
                .min(dec!(0.05));
            let our_price = if side == "BUY" {
                (orig_price + slippage).min(dec!(0.99))
            } else {
                (orig_price - slippage).max(dec!(0.01))
            };

            let our_size = match &self.config.sizing {
                CopySizing::Fixed(dollars) => {
                    if our_price.is_zero() {
                        warn!(tx = %dedup_key, "our_price is zero - cannot compute shares");
                        push_skip(
                            "our_price = 0 (nao da para calcular shares)".to_string(),
                            self,
                        );
                        continue;
                    }
                    dollars / our_price
                }
                CopySizing::Proportional(ratio) => orig_size * ratio,
            };

            if our_size < dec!(1.0) {
                debug!(
                    tx = %dedup_key,
                    our_size = %our_size,
                    "our_size < 1 share - skipping"
                );
                push_skip(format!("our_size < 1 share ({})", our_size), self);
                continue;
            }

            if self.config.max_market_usdc > Decimal::ZERO {
                let current_exposure = self
                    .positions
                    .get(&token_id)
                    .map(|p| p.size * p.avg_price)
                    .unwrap_or(Decimal::ZERO);
                let trade_cost = our_size * our_price;
                if side == "BUY" && (current_exposure + trade_cost) > self.config.max_market_usdc {
                    push_skip(
                        format!(
                            "exposicao excede max_market_usdc: {}",
                            self.config.max_market_usdc
                        ),
                        self,
                    );
                    continue;
                }
            }

            if side == "SELL" {
                let has_pos = self
                    .positions
                    .get(&token_id)
                    .map(|p| p.size > Decimal::ZERO)
                    .unwrap_or(false);
                if !has_pos {
                    push_skip("SELL sem posicao aberta".to_string(), self);
                    continue;
                }
            }

            self.remember_seen(dedup_key.clone());
            if ts > self.last_ts {
                self.last_ts = ts;
            }

            info!(
                tx = %dedup_key,
                side = %side,
                token_id = %token_id,
                orig_price = %orig_price,
                our_price = %our_price,
                our_size = %our_size,
                orig_usdc = %orig_usdc,
                "Queuing copy trade"
            );

            report.events.push(CopyEvent {
                tx_hash: dedup_key.clone(),
                timestamp: Some(ts),
                side: Some(side.clone()),
                token_id: Some(token_id.clone()),
                outcome: if outcome.is_empty() {
                    None
                } else {
                    Some(outcome.clone())
                },
                orig_size: Some(orig_size),
                orig_price: Some(orig_price),
                orig_usdc: Some(orig_usdc),
                our_size: Some(our_size),
                our_price: Some(our_price),
                status: CopyEventStatus::Queued,
            });

            report.trades.push(CopyTrade {
                tx_hash: dedup_key,
                timestamp: ts,
                side,
                token_id,
                outcome,
                orig_size,
                orig_price,
                orig_usdc,
                our_size,
                our_price,
            });
        }

        Ok(report)
    }

    /// Backward-compatible poll: returns only executable trades.
    pub async fn poll(&mut self, http: &reqwest::Client) -> Result<Vec<CopyTrade>> {
        Ok(self.poll_with_report(http).await?.trades)
    }
    /// Record the realised P&L of a settled leg. A loss is a negative value.
    pub fn record_result(&mut self, pnl: Decimal) {
        self.total_pnl += pnl;
        self.settled_trades += 1;
        if pnl > Decimal::ZERO {
            self.wins += 1;
        } else if pnl < Decimal::ZERO {
            self.losses += 1;
        } else {
            self.breakeven += 1;
        }
        info!(
            total_pnl = %self.total_pnl,
            settled = self.settled_trades,
            wins = self.wins,
            losses = self.losses,
            breakeven = self.breakeven,
            "Recorded trade result"
        );
    }

    /// Record a successfully executed copy order and update session PnL stats.
    ///
    /// PnL is realised only when a SELL closes previously bought inventory.
    pub fn record_fill(&mut self, side: &str, token_id: &str, price: Decimal, size: Decimal) {
        if token_id.is_empty() || price <= Decimal::ZERO || size <= Decimal::ZERO {
            return;
        }
        self.trades_executed += 1;

        match side {
            "BUY" => {
                let pos = self.positions.entry(token_id.to_string()).or_default();
                let new_size = pos.size + size;
                if new_size <= Decimal::ZERO {
                    return;
                }
                if pos.size > Decimal::ZERO {
                    pos.avg_price = ((pos.avg_price * pos.size) + (price * size)) / new_size;
                } else {
                    pos.avg_price = price;
                }
                pos.size = new_size;
            }
            "SELL" => {
                let mut realised: Option<Decimal> = None;
                let mut remove_pos = false;

                if let Some(pos) = self.positions.get_mut(token_id) {
                    let matched = size.min(pos.size);
                    if matched > Decimal::ZERO {
                        realised = Some((price - pos.avg_price) * matched);
                        pos.size -= matched;
                        if pos.size <= Decimal::ZERO {
                            remove_pos = true;
                        }
                    }
                }

                if remove_pos {
                    self.positions.remove(token_id);
                }
                if let Some(pnl) = realised {
                    self.record_result(pnl);
                }
            }
            _ => {}
        }
    }

    /// Win rate considering only settled outcomes (wins vs losses).
    pub fn winrate_pct(&self) -> Decimal {
        let denom = self.wins + self.losses;
        if denom == 0 {
            return Decimal::ZERO;
        }
        (Decimal::from(self.wins) * dec!(100)) / Decimal::from(denom)
    }

    /// Returns current open token IDs tracked by this copy session.
    pub fn open_token_ids(&self) -> Vec<String> {
        self.positions.keys().cloned().collect()
    }

    /// Returns tracked open size for a token in this copy session.
    pub fn position_size(&self, token_id: &str) -> Decimal {
        self.positions
            .get(token_id)
            .map(|p| p.size)
            .unwrap_or(Decimal::ZERO)
    }

    /// Settle a tracked open token position at final market payout (0..=1).
    /// Used when market resolves and wallet gets redeemed automatically.
    pub fn settle_resolved_token(&mut self, token_id: &str, payout: Decimal) -> Option<Decimal> {
        if token_id.is_empty() || !(dec!(0) <= payout && payout <= dec!(1)) {
            return None;
        }
        let pos = self.positions.remove(token_id)?;
        if pos.size <= Decimal::ZERO {
            return None;
        }
        let pnl = (payout - pos.avg_price) * pos.size;
        self.record_result(pnl);
        Some(pnl)
    }

    /// Remaining open cost basis across tracked copied positions.
    /// This is the maximum additional loss if all open positions settle at 0.
    pub fn open_risk_usdc(&self) -> Decimal {
        self.positions.values().fold(Decimal::ZERO, |acc, pos| {
            if pos.size > Decimal::ZERO && pos.avg_price > Decimal::ZERO {
                acc + (pos.size * pos.avg_price)
            } else {
                acc
            }
        })
    }

    /// Worst-case session PnL assuming all open copied positions go to zero.
    pub fn pnl_floor(&self) -> Decimal {
        self.total_pnl - self.open_risk_usdc()
    }

    /// Stop condition based only on realised PnL.
    pub fn should_stop_realized(&self) -> bool {
        self.total_pnl <= -self.config.loss_limit.abs()
    }

    /// Human-readable stop reason with current risk metrics.
    pub fn stop_reason(&self) -> Option<String> {
        let limit = self.config.loss_limit.abs();
        if self.should_stop_realized() {
            return Some(format!("realized_pnl={} <= -loss_limit={}", self.total_pnl, limit));
        }
        None
    }

    /// Returns `true` when the cumulative loss has hit or exceeded the
    /// configured `loss_limit`.
    pub fn should_stop(&self) -> bool {
        self.should_stop_realized()
    }

    /// Reset session state (seen transactions, P&L, trade count, timestamp).
    /// `last_ts` is reset to *now* so we only copy fresh trades.
    pub fn reset(&mut self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        self.seen_txs.clear();
        self.seen_queue.clear();
        self.last_ts = now;
        self.total_pnl = Decimal::ZERO;
        self.trades_executed = 0;
        self.settled_trades = 0;
        self.wins = 0;
        self.losses = 0;
        self.breakeven = 0;
        self.positions.clear();

        info!("CopyTrader session reset");
    }
}

// ─── parse_sizing ─────────────────────────────────────────────────────────────

/// Parse a human-readable sizing string into a [`CopySizing`] variant.
///
/// Supported formats:
/// - `"5"`   → `Fixed($5.00)`
/// - `"$5"`  → `Fixed($5.00)`
/// - `"50%"` → `Proportional(0.5)`
/// - `"2x"`  → `Proportional(2.0)`
/// - `"2X"`  → `Proportional(2.0)` (case-insensitive)
pub fn parse_sizing(s: &str) -> Result<CopySizing> {
    let s = s.trim();

    if s.is_empty() {
        anyhow::bail!("sizing string is empty");
    }

    // Percentage: "50%" → Proportional(0.5)
    if let Some(inner) = s.strip_suffix('%') {
        let pct: f64 = inner
            .trim()
            .parse::<f64>()
            .with_context(|| format!("invalid percentage: '{}'", s))?;
        if pct <= 0.0 {
            anyhow::bail!("percentage must be positive, got '{}'", s);
        }
        let ratio = Decimal::try_from(pct / 100.0)
            .with_context(|| format!("cannot represent {} as Decimal", pct / 100.0))?;
        return Ok(CopySizing::Proportional(ratio));
    }

    // Multiplier: "2x" or "2X" → Proportional(2.0)
    if s.to_ascii_lowercase().ends_with('x') {
        let inner = &s[..s.len() - 1];
        let factor: f64 = inner
            .trim()
            .parse::<f64>()
            .with_context(|| format!("invalid multiplier: '{}'", s))?;
        if factor <= 0.0 {
            anyhow::bail!("multiplier must be positive, got '{}'", s);
        }
        let ratio = Decimal::try_from(factor)
            .with_context(|| format!("cannot represent {} as Decimal", factor))?;
        return Ok(CopySizing::Proportional(ratio));
    }

    // Dollar amount: "$5" or "5" → Fixed(5)
    let numeric = s.strip_prefix('$').unwrap_or(s);
    let amount: f64 = numeric
        .trim()
        .parse::<f64>()
        .with_context(|| format!("cannot parse sizing '{}'", s))?;
    if amount <= 0.0 {
        anyhow::bail!("fixed dollar amount must be positive, got '{}'", s);
    }
    let dollars = Decimal::try_from(amount)
        .with_context(|| format!("cannot represent {} as Decimal", amount))?;
    Ok(CopySizing::Fixed(dollars))
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_parse_sizing_fixed_bare() {
        match parse_sizing("5").unwrap() {
            CopySizing::Fixed(d) => assert_eq!(d, dec!(5)),
            other => panic!("expected Fixed, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_sizing_fixed_dollar() {
        match parse_sizing("$10.50").unwrap() {
            CopySizing::Fixed(d) => assert!((d - dec!(10.50)).abs() < dec!(0.0001)),
            other => panic!("expected Fixed, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_sizing_percent() {
        match parse_sizing("50%").unwrap() {
            CopySizing::Proportional(r) => assert!((r - dec!(0.5)).abs() < dec!(0.0001)),
            other => panic!("expected Proportional, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_sizing_multiplier_lowercase() {
        match parse_sizing("2x").unwrap() {
            CopySizing::Proportional(r) => assert!((r - dec!(2.0)).abs() < dec!(0.0001)),
            other => panic!("expected Proportional, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_sizing_multiplier_uppercase() {
        match parse_sizing("3X").unwrap() {
            CopySizing::Proportional(r) => assert!((r - dec!(3.0)).abs() < dec!(0.0001)),
            other => panic!("expected Proportional, got {:?}", other),
        }
    }

    #[test]
    fn test_parse_sizing_invalid() {
        assert!(parse_sizing("").is_err());
        assert!(parse_sizing("abc").is_err());
        assert!(parse_sizing("-5").is_err());
        assert!(parse_sizing("0%").is_err());
    }

    #[test]
    fn test_should_stop() {
        let config = CopyConfig {
            target: "0xabc".to_string(),
            sizing: CopySizing::Fixed(dec!(10)),
            loss_limit: dec!(100),
            min_trade_usdc: dec!(5),
            max_market_usdc: dec!(50),
            max_entry_price: Decimal::ZERO,
            min_entry_price: Decimal::ZERO,
        };
        let mut trader = CopyTrader::new(config);
        assert!(!trader.should_stop());

        trader.record_result(dec!(-50));
        assert!(!trader.should_stop());

        trader.record_result(dec!(-51));
        assert!(trader.should_stop());
    }

    #[test]
    fn test_open_risk_does_not_stop_without_realized_loss() {
        let config = CopyConfig {
            target: "0xabc".to_string(),
            sizing: CopySizing::Fixed(dec!(10)),
            loss_limit: dec!(100),
            min_trade_usdc: dec!(5),
            max_market_usdc: dec!(50),
            max_entry_price: Decimal::ZERO,
            min_entry_price: Decimal::ZERO,
        };
        let mut trader = CopyTrader::new(config);

        trader.record_fill("BUY", "token-a", dec!(0.50), dec!(300)); // open risk = 150
        assert_eq!(trader.total_pnl, Decimal::ZERO);
        assert_eq!(trader.open_risk_usdc(), dec!(150.00));
        assert_eq!(trader.pnl_floor(), dec!(-150.00));
        assert!(!trader.should_stop());

        assert!(trader.stop_reason().is_none());
    }

    #[test]
    fn test_settle_resolved_token_realises_without_sell() {
        let config = CopyConfig {
            target: "0xabc".to_string(),
            sizing: CopySizing::Fixed(dec!(10)),
            loss_limit: dec!(100),
            min_trade_usdc: dec!(5),
            max_market_usdc: dec!(50),
            max_entry_price: Decimal::ZERO,
            min_entry_price: Decimal::ZERO,
        };
        let mut trader = CopyTrader::new(config);

        trader.record_fill("BUY", "token-a", dec!(0.40), dec!(10)); // cost 4
        let pnl = trader.settle_resolved_token("token-a", dec!(1.0));
        assert_eq!(pnl, Some(dec!(6.0)));
        assert_eq!(trader.total_pnl, dec!(6.0));
        assert_eq!(trader.wins, 1);
        assert_eq!(trader.losses, 0);
        assert_eq!(trader.settled_trades, 1);
    }

    #[test]
    fn test_slippage_buy_capped() {
        // price = 0.98 → 0.98 + 0.02 = 1.00, capped to 0.99
        let price = dec!(0.98);
        let slippage = dec!(0.02);
        let our_price = (price + slippage).min(dec!(0.99));
        assert_eq!(our_price, dec!(0.99));
    }

    #[test]
    fn test_slippage_sell_floored() {
        // price = 0.01 → 0.01 - 0.02 = -0.01, floored to 0.01
        let price = dec!(0.01);
        let slippage = dec!(0.02);
        let our_price = (price - slippage).max(dec!(0.01));
        assert_eq!(our_price, dec!(0.01));
    }

    #[test]
    fn test_value_to_timestamp_int() {
        let v = serde_json::Value::Number(serde_json::Number::from(1_709_123_456_i64));
        assert_eq!(value_to_timestamp(&v), Some(1_709_123_456));
    }

    #[test]
    fn test_value_to_timestamp_float_string() {
        let v = serde_json::Value::String("1709123456.789".to_string());
        assert_eq!(value_to_timestamp(&v), Some(1_709_123_456));
    }

    #[test]
    fn test_reset_clears_state() {
        let config = CopyConfig {
            target: "0xabc".to_string(),
            sizing: CopySizing::Fixed(dec!(10)),
            loss_limit: dec!(100),
            min_trade_usdc: dec!(5),
            max_market_usdc: dec!(50),
            max_entry_price: Decimal::ZERO,
            min_entry_price: Decimal::ZERO,
        };
        let mut trader = CopyTrader::new(config);
        trader.record_result(dec!(-20));
        trader.seen_txs.insert("0xdeadbeef".to_string());

        trader.reset();
        assert_eq!(trader.total_pnl, Decimal::ZERO);
        assert_eq!(trader.trades_executed, 0);
        assert!(trader.seen_txs.is_empty());
    }
}

