/// Historical streak detector for BTC UP/DOWN markets.
///
/// Queries the Gamma API for recently closed BTC markets and determines
/// whether the last N consecutive results were the same side (UP or DOWN).
/// This is "Trigger 2" from the strategy spec.

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, warn};

const GAMMA_BASE: &str = "https://gamma-api.polymarket.com";
const TAG_BTC_5M: &str = "102892";
const TAG_BTC_15M: &str = "102467";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreakSide {
    Up,
    Down,
}

impl std::fmt::Display for StreakSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreakSide::Up => write!(f, "UP"),
            StreakSide::Down => write!(f, "DOWN"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Streak {
    pub side: StreakSide,
    pub count: u32,
}

// ─── Raw Gamma types ───────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct GammaEvent {
    #[serde(rename = "endDate", default)]
    end_date: String,
    #[serde(default)]
    markets: Vec<GammaMarket>,
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(default)]
    closed: bool,
    #[serde(default)]
    question: String,
    #[serde(default)]
    slug: String,
    #[serde(rename = "endDate", default)]
    end_date: String,
    #[serde(rename = "outcomePrices", default)]
    outcome_prices: Value,
    #[serde(default)]
    outcomes: Value,
}

// ─── Helpers ───────────────────────────────────────────────────────────────

fn parse_json_str_or_array(v: &Value) -> Vec<String> {
    match v {
        Value::Array(arr) => arr.iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect(),
        Value::String(s) => serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        _ => vec![],
    }
}

fn is_btc_updown_market(question: &str, slug: &str, timeframe: &str) -> bool {
    let t = format!("{} {}", question, slug).to_lowercase();
    let is_btc = t.contains("bitcoin") || t.contains("btc");
    let is_updown = t.contains("up or down") || t.contains("updown");
    let matches_tf = match timeframe {
        "5m" => t.contains("updown-5m") || t.contains(" 5m") || t.contains("-5m"),
        "15m" => t.contains("updown-15m") || t.contains(" 15m") || t.contains("-15m"),
        _ => true,
    };
    is_btc && is_updown && matches_tf
}

/// Given outcomePrices and outcomes for a market, return Some(StreakSide) for the winner.
fn resolve_winner(outcome_prices: &Value, outcomes: &Value) -> Option<StreakSide> {
    let prices = parse_json_str_or_array(outcome_prices);
    let names  = parse_json_str_or_array(outcomes);

    if prices.len() < 2 {
        return None;
    }

    // Find which index corresponds to UP
    let up_labels   = ["up", "yes", "higher", "above"];
    let down_labels = ["down", "no", "lower", "below"];

    let (up_idx, down_idx) = if names.len() >= 2 {
        let n0 = names[0].to_lowercase();
        let n1 = names[1].to_lowercase();
        if up_labels.iter().any(|&l| n0.contains(l)) {
            (0usize, 1usize)
        } else if up_labels.iter().any(|&l| n1.contains(l)) {
            (1usize, 0usize)
        } else {
            (0usize, 1usize) // default: index 0 = UP
        }
    } else {
        (0usize, 1usize)
    };

    let up_price: f64 = prices.get(up_idx)?.parse().ok()?;

    if up_price > 0.5 {
        Some(StreakSide::Up)
    } else {
        Some(StreakSide::Down)
    }
}

// ─── Public API ────────────────────────────────────────────────────────────

/// Fetch the last `limit` closed BTC markets for the given timeframe,
/// ordered by end date descending. Returns results newest-first.
async fn fetch_closed_results(
    http: &reqwest::Client,
    timeframe: &str,
    limit: u32,
) -> Result<Vec<StreakSide>> {
    let tag_id = match timeframe {
        "5m"  => TAG_BTC_5M,
        "15m" => TAG_BTC_15M,
        other => anyhow::bail!("unknown timeframe {}", other),
    };

    // Tag endpoints can include multiple assets (BTC/ETH/XRP/SOL...).
    // Request a wider window and filter locally to BTC Up/Down only.
    let query_limit = limit.max(10).saturating_mul(10).min(200);
    let url = format!(
        "{}/events?tag_id={}&closed=true&limit={}",
        GAMMA_BASE, tag_id, query_limit
    );
    debug!("streak: GET {}", url);

    let raw: Value = http.get(&url)
        .send().await.context("streak fetch")?
        .json().await.context("streak parse")?;

    let arr = if raw.is_array() {
        raw.as_array().unwrap().clone()
    } else if let Some(d) = raw.get("data").and_then(|d| d.as_array()) {
        d.clone()
    } else {
        vec![]
    };

    let mut events: Vec<GammaEvent> = arr.into_iter()
        .filter_map(|v| serde_json::from_value(v).ok())
        .collect();

    // Sort newest end_date first
    events.sort_by(|a, b| b.end_date.cmp(&a.end_date));

    let mut rows: Vec<(String, StreakSide)> = Vec::new();

    for event in &events {
        for market in &event.markets {
            if !market.closed { continue; }
            if !is_btc_updown_market(&market.question, &market.slug, timeframe) { continue; }
            if let Some(winner) = resolve_winner(&market.outcome_prices, &market.outcomes) {
                let end_key = if market.end_date.is_empty() {
                    event.end_date.clone()
                } else {
                    market.end_date.clone()
                };
                rows.push((end_key, winner));
            }
        }
    }

    // Sort by market endDate descending and keep only requested result count.
    rows.sort_by(|a, b| b.0.cmp(&a.0));
    let results: Vec<StreakSide> = rows.into_iter().map(|(_, side)| side).take(limit as usize).collect();

    debug!("streak: found {} resolved markets for {}m", results.len(), timeframe);
    Ok(results)
}

/// Return the current streak if at least `min_count` consecutive identical
/// results exist at the head of the history. Returns None otherwise.
pub async fn get_btc_streak(
    http: &reqwest::Client,
    timeframe: &str,
    min_count: u32,
) -> Option<Streak> {
    let results = fetch_closed_results(http, timeframe, 10).await
        .map_err(|e| warn!("streak error: {}", e))
        .ok()?;

    if results.is_empty() {
        return None;
    }

    let first = results[0];
    let count = results.iter().take_while(|&&s| s == first).count() as u32;

    debug!("streak: {} {} consecutive", first, count);

    if count >= min_count {
        Some(Streak { side: first, count })
    } else {
        None
    }
}
