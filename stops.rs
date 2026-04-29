/// Stop-loss / Take-profit / Trailing-stop manager
///
/// Runs in a background task, polling the price cache every tick.
/// When a trigger is hit, it sends a sell order via the CLOB client.

use rust_decimal::Decimal;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{interval, Duration};
use tracing::{info, warn};

use crate::prices::get_mid;
use crate::types::{PriceMap, StopEntry, StopKind};

static STOP_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_id() -> u64 {
    STOP_ID_COUNTER.fetch_add(1, Ordering::Relaxed)
}

// ─── Stop Manager ─────────────────────────────────────────────────────────

pub type StopList = Arc<Mutex<Vec<StopEntry>>>;

pub fn new_stop_list() -> StopList {
    Arc::new(Mutex::new(Vec::new()))
}

/// A triggered stop: we need to sell `size` shares of `token_id`.
#[derive(Debug)]
pub struct TriggeredStop {
    pub stop_id: u64,
    pub token_id: String,
    pub outcome: String,
    pub size: Decimal,
    pub reason: String,
    pub trigger_price: Decimal,
}

/// Start the stop manager background task.
/// Returns a sender to receive triggered stops for execution.
pub async fn start_stop_manager(
    stops: StopList,
    prices: PriceMap,
    tick_ms: u64,
) -> mpsc::Receiver<TriggeredStop> {
    let (tx, rx) = mpsc::channel::<TriggeredStop>(64);

    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_millis(tick_ms));
        loop {
            ticker.tick().await;
            check_stops(&stops, &prices, &tx).await;
        }
    });

    rx
}

async fn check_stops(stops: &StopList, prices: &PriceMap, tx: &mpsc::Sender<TriggeredStop>) {
    let mut list = stops.lock().await;
    let mut to_remove: Vec<usize> = Vec::new();

    for (idx, stop) in list.iter_mut().enumerate() {
        // Get current price (use mid for stop checks)
        let current = match get_mid(prices, &stop.token_id).await {
            Some(p) => p,
            None => continue,
        };

        match &mut stop.kind {
            StopKind::StopLoss => {
                if current <= stop.trigger {
                    info!(
                        "[STOP-LOSS] {} {} triggered: price {} ≤ trigger {}",
                        stop.outcome, stop.token_id, current, stop.trigger
                    );
                    tx.try_send(TriggeredStop {
                        stop_id: stop.id,
                        token_id: stop.token_id.clone(),
                        outcome: stop.outcome.clone(),
                        size: stop.size,
                        reason: format!("stop-loss @ {}", stop.trigger),
                        trigger_price: current,
                    })
                    .ok();
                    to_remove.push(idx);
                }
            }

            StopKind::TakeProfit => {
                if current >= stop.trigger {
                    info!(
                        "[TAKE-PROFIT] {} {} triggered: price {} ≥ target {}",
                        stop.outcome, stop.token_id, current, stop.trigger
                    );
                    tx.try_send(TriggeredStop {
                        stop_id: stop.id,
                        token_id: stop.token_id.clone(),
                        outcome: stop.outcome.clone(),
                        size: stop.size,
                        reason: format!("take-profit @ {}", stop.trigger),
                        trigger_price: current,
                    })
                    .ok();
                    to_remove.push(idx);
                }
            }

            StopKind::TrailingStop { trail_amount, ref mut peak } => {
                // Update peak if price moves higher
                if current > *peak {
                    *peak = current;
                    // Move the trigger price up with the peak
                    stop.trigger = *peak - *trail_amount;
                    debug_assert!(stop.trigger >= Decimal::ZERO);
                }

                // Trigger if price drops below trailing stop
                if current <= stop.trigger {
                    info!(
                        "[TRAILING-STOP] {} {} triggered: price {} ≤ trail-stop {} (peak {})",
                        stop.outcome,
                        stop.token_id,
                        current,
                        stop.trigger,
                        peak
                    );
                    tx.try_send(TriggeredStop {
                        stop_id: stop.id,
                        token_id: stop.token_id.clone(),
                        outcome: stop.outcome.clone(),
                        size: stop.size,
                        reason: format!("trailing-stop @ {}", stop.trigger),
                        trigger_price: current,
                    })
                    .ok();
                    to_remove.push(idx);
                }
            }
        }
    }

    // Remove triggered stops (in reverse order to preserve indices)
    for idx in to_remove.into_iter().rev() {
        list.remove(idx);
    }
}

// ─── Public API for adding stops ──────────────────────────────────────────

/// Add a stop-loss: sell when price falls to `stop_price`.
pub async fn add_stop_loss(
    stops: &StopList,
    token_id: &str,
    outcome: &str,
    size: Decimal,
    stop_price: Decimal,
) -> u64 {
    let id = next_id();
    let entry = StopEntry {
        id,
        kind: StopKind::StopLoss,
        token_id: token_id.to_string(),
        asset: String::new(),
        outcome: outcome.to_string(),
        size,
        trigger: stop_price,
    };
    stops.lock().await.push(entry);
    info!(
        "Stop-loss #{} added: {} {} stop @ {}",
        id, outcome, token_id, stop_price
    );
    id
}

/// Add a take-profit: sell when price rises to `target_price`.
pub async fn add_take_profit(
    stops: &StopList,
    token_id: &str,
    outcome: &str,
    size: Decimal,
    target_price: Decimal,
) -> u64 {
    let id = next_id();
    let entry = StopEntry {
        id,
        kind: StopKind::TakeProfit,
        token_id: token_id.to_string(),
        asset: String::new(),
        outcome: outcome.to_string(),
        size,
        trigger: target_price,
    };
    stops.lock().await.push(entry);
    info!(
        "Take-profit #{} added: {} {} target @ {}",
        id, outcome, token_id, target_price
    );
    id
}

/// Add a trailing stop: trigger drops `trail_amount` below the peak price.
pub async fn add_trailing_stop(
    stops: &StopList,
    token_id: &str,
    outcome: &str,
    size: Decimal,
    trail_amount: Decimal,
    current_price: Decimal,
) -> u64 {
    let id = next_id();
    let trigger = current_price - trail_amount;
    let entry = StopEntry {
        id,
        kind: StopKind::TrailingStop {
            trail_amount,
            peak: current_price,
        },
        token_id: token_id.to_string(),
        asset: String::new(),
        outcome: outcome.to_string(),
        size,
        trigger,
    };
    stops.lock().await.push(entry);
    info!(
        "Trailing-stop #{} added: {} {} trail={} current={}",
        id, outcome, token_id, trail_amount, current_price
    );
    id
}

/// Cancel a stop by ID.
pub async fn cancel_stop(stops: &StopList, id: u64) -> bool {
    let mut list = stops.lock().await;
    if let Some(pos) = list.iter().position(|s| s.id == id) {
        list.remove(pos);
        info!("Stop #{} cancelled", id);
        true
    } else {
        warn!("Stop #{} not found", id);
        false
    }
}

/// Cancel all stops for a given token.
pub async fn cancel_stops_for_token(stops: &StopList, token_id: &str) {
    let mut list = stops.lock().await;
    let before = list.len();
    list.retain(|s| s.token_id != token_id);
    let removed = before - list.len();
    if removed > 0 {
        info!("Cancelled {} stop(s) for token {}", removed, token_id);
    }
}

/// List all active stops.
pub async fn list_stops(stops: &StopList) -> Vec<StopSummary> {
    let list = stops.lock().await;
    list.iter().map(|s| StopSummary::from(s)).collect()
}

#[derive(Debug)]
pub struct StopSummary {
    pub id: u64,
    pub kind: &'static str,
    pub token_id: String,
    pub outcome: String,
    pub size: Decimal,
    pub trigger: Decimal,
}

impl From<&StopEntry> for StopSummary {
    fn from(s: &StopEntry) -> Self {
        StopSummary {
            id: s.id,
            kind: match &s.kind {
                StopKind::StopLoss => "SL",
                StopKind::TakeProfit => "TP",
                StopKind::TrailingStop { .. } => "TSL",
            },
            token_id: s.token_id.clone(),
            outcome: s.outcome.clone(),
            size: s.size,
            trigger: s.trigger,
        }
    }
}
