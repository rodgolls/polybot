//! Market discovery for Polymarket UP/DOWN binary markets.
//!
//! Uses the Gamma /events endpoint with series tag IDs — the same approach
//! as the Python bot (client.py SERIES_PROFILES).
//!
//! Supports multiple assets (BTC, ETH, SOL, XRP) across 5m, 15m, 1h, and 4h timeframes.

use anyhow::{bail, Context, Result};
use chrono::DateTime;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashSet;
use tracing::{debug, info, warn};

use crate::types::Market;

const GAMMA_BASE: &str = "https://gamma-api.polymarket.com";

// ─── Asset profiles ──────────────────────────────────────────────────────────

/// Describes an asset's series slugs and optional tag IDs for market discovery.
pub struct AssetProfile {
    pub name: &'static str,       // "BTC", "ETH", etc.
    pub symbol: &'static str,     // "btcusdt", "ethusdt", etc. (Binance)
    pub series_5m: &'static str,  // "btc-up-or-down-5m"
    pub series_15m: &'static str, // "btc-up-or-down-15m"
    pub series_1h: &'static str,  // "btc-up-or-down-hourly"
    pub series_4h: &'static str,  // "btc-up-or-down-4h"
    pub tag_5m: Option<&'static str>,  // Usually Some("102892") for UP/DOWN 5m series
    pub tag_15m: Option<&'static str>, // Some("102467")
    pub tag_1h: Option<&'static str>,  // Some("102175")
    pub tag_4h: Option<&'static str>,  // Some("102531")
}

pub const ASSETS: &[AssetProfile] = &[
    AssetProfile { name: "BTC", symbol: "btcusdt",
        series_5m: "btc-up-or-down-5m", series_15m: "btc-up-or-down-15m",
        series_1h: "btc-up-or-down-hourly", series_4h: "btc-up-or-down-4h",
        tag_5m: Some("102892"), tag_15m: Some("102467"),
        tag_1h: Some("102175"), tag_4h: Some("102531") },
    AssetProfile { name: "ETH", symbol: "ethusdt",
        series_5m: "eth-up-or-down-5m", series_15m: "eth-up-or-down-15m",
        series_1h: "eth-up-or-down-hourly", series_4h: "eth-up-or-down-4h",
        tag_5m: Some("102892"), tag_15m: Some("102467"),
        tag_1h: Some("102175"), tag_4h: Some("102531") },
    AssetProfile { name: "SOL", symbol: "solusdt",
        series_5m: "sol-up-or-down-5m", series_15m: "sol-up-or-down-15m",
        series_1h: "solana-up-or-down-hourly", series_4h: "sol-up-or-down-4h",
        tag_5m: Some("102892"), tag_15m: Some("102467"),
        tag_1h: Some("102175"), tag_4h: Some("102531") },
    AssetProfile { name: "XRP", symbol: "xrpusdt",
        series_5m: "xrp-up-or-down-5m", series_15m: "xrp-up-or-down-15m",
        series_1h: "xrp-up-or-down-hourly", series_4h: "xrp-up-or-down-4h",
        tag_5m: Some("102892"), tag_15m: Some("102467"),
        tag_1h: Some("102175"), tag_4h: Some("102531") },
];

/// Look up an asset profile by name (case-insensitive).
pub fn asset_by_name(name: &str) -> Option<&'static AssetProfile> {
    let upper = name.to_uppercase();
    ASSETS.iter().find(|a| a.name == upper)
}

// ─── Raw API types ─────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct GammaSeries {
    #[serde(default)]
    slug: String,
}

#[derive(Debug, Deserialize)]
struct GammaEvent {
    #[serde(rename = "seriesSlug", default)]
    series_slug: String,

    #[serde(default)]
    slug: String,

    #[serde(rename = "endDate", default)]
    end_date: String,

    #[serde(rename = "startTime", default)]
    start_time: String,

    #[serde(rename = "startDate", default)]
    start_date: String,

    #[serde(default)]
    series: Vec<GammaSeries>,

    #[serde(default)]
    markets: Vec<GammaMarket>,
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(rename = "conditionId", default)]
    condition_id: String,

    #[serde(default)]
    question: String,

    #[serde(rename = "clobTokenIds", default)]
    clob_token_ids: Value, // can be JSON string or array

    #[serde(default)]
    outcomes: Value, // can be JSON string or array

    #[serde(rename = "endDate", default)]
    end_date: String,

    #[serde(rename = "eventStartTime", default)]
    event_start_time: String,

    #[serde(rename = "startDate", default)]
    start_date: String,

    #[serde(default)]
    closed: Value,

    #[serde(rename = "acceptingOrders", default)]
    accepting_orders: Value,

    #[serde(default)]
    active: Value,
}

// ─── Helpers ───────────────────────────────────────────────────────────────

/// Parse a field that may be a JSON string ("["a","b"]") or a JSON array.
fn parse_json_string_or_array(v: &Value) -> Vec<String> {
    fn value_to_string(v: &Value) -> Option<String> {
        match v {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        }
    }

    match v {
        Value::Array(arr) => arr
            .iter()
            .filter_map(value_to_string)
            .collect(),
        Value::String(s) => {
            if let Ok(parsed) = serde_json::from_str::<Vec<Value>>(s) {
                parsed.iter().filter_map(value_to_string).collect()
            } else {
                vec![]
            }
        }
        _ => vec![],
    }
}

fn parse_datetime_ms(raw: &str) -> Option<i64> {
    let txt = raw.trim();
    if txt.is_empty() {
        return None;
    }
    DateTime::parse_from_rfc3339(txt)
        .map(|dt| dt.timestamp_millis())
        .ok()
}

fn parse_first_datetime_ms(values: &[&str]) -> Option<i64> {
    values.iter().find_map(|v| parse_datetime_ms(v))
}

fn parse_bool_like(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i != 0)
            } else {
                n.as_f64().map(|f| f != 0.0)
            }
        }
        Value::String(s) => {
            let val = s.trim().to_ascii_lowercase();
            match val.as_str() {
                "1" | "true" | "yes" | "y" => Some(true),
                "0" | "false" | "no" | "n" => Some(false),
                _ => None,
            }
        }
        _ => None,
    }
}

fn event_series_slug(event: &GammaEvent) -> String {
    let direct = event.series_slug.trim();
    if !direct.is_empty() {
        return direct.to_ascii_lowercase();
    }
    event
        .series
        .first()
        .map(|s| s.slug.trim().to_ascii_lowercase())
        .unwrap_or_default()
}

fn timeframe_duration_ms(timeframe: &str) -> i64 {
    match timeframe {
        "15m" => 15 * 60 * 1000,
        "1h"  => 60 * 60 * 1000,
        "4h"  => 4 * 60 * 60 * 1000,
        _     => 5 * 60 * 1000,
    }
}

fn asset_slug_keys(series_slug: &str) -> Vec<String> {
    let prefix = series_slug
        .split('-')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let mut out = vec![prefix.clone()];
    match prefix.as_str() {
        "btc" => out.push("bitcoin".to_string()),
        "eth" => out.push("ethereum".to_string()),
        "sol" => out.push("solana".to_string()),
        "xrp" => out.push("ripple".to_string()),
        _ => {}
    }
    out.sort();
    out.dedup();
    out
}

/// Determine which token index is UP and which is DOWN from the outcomes list.
fn assign_tokens(token_ids: &[String], outcomes: &[String]) -> Result<(String, String)> {
    if token_ids.len() < 2 {
        bail!("expected ≥2 token IDs, got {}", token_ids.len());
    }
    if outcomes.len() < 2 {
        // fallback: assume index 0 = UP
        return Ok((token_ids[0].clone(), token_ids[1].clone()));
    }

    let up_labels = ["yes", "up", "higher", "above"];
    let down_labels = ["no", "down", "lower", "below"];

    let o0 = outcomes[0].to_lowercase();
    let o1 = outcomes[1].to_lowercase();

    let (up_idx, down_idx) =
        if up_labels.iter().any(|&l| o0.contains(l)) && down_labels.iter().any(|&l| o1.contains(l)) {
            (0usize, 1usize)
        } else if up_labels.iter().any(|&l| o1.contains(l)) && down_labels.iter().any(|&l| o0.contains(l)) {
            (1usize, 0usize)
        } else {
            debug!("unrecognised outcomes {:?}, using positional", outcomes);
            (0usize, 1usize)
        };

    Ok((token_ids[up_idx].clone(), token_ids[down_idx].clone()))
}

// ─── API fetch ─────────────────────────────────────────────────────────────

fn parse_events_response(raw: Value) -> Result<Vec<GammaEvent>> {
    let arr = if raw.is_array() {
        raw.as_array().unwrap().clone()
    } else if let Some(data) = raw.get("data").and_then(|d| d.as_array()) {
        data.clone()
    } else {
        bail!("unexpected events response shape");
    };

    let mut events: Vec<GammaEvent> = Vec::new();
    let mut dropped = 0usize;
    for v in arr {
        match serde_json::from_value::<GammaEvent>(v) {
            Ok(ev) => events.push(ev),
            Err(e) => {
                dropped += 1;
                debug!("dropping event due parse error: {}", e);
            }
        }
    }
    if dropped > 0 {
        warn!("Gamma events parser dropped {} malformed item(s)", dropped);
    }
    Ok(events)
}

fn series_slug_variants(series_slug: &str) -> Vec<String> {
    let base = series_slug.to_lowercase();
    let mut variants = vec![base.clone()];
    if base.contains("up-or-down") {
        variants.push(base.replace("up-or-down", "updown"));
    }
    if base.contains("updown") {
        variants.push(base.replace("updown", "up-or-down"));
    }
    variants.sort();
    variants.dedup();
    variants
}

async fn fetch_events_with_params(
    http: &reqwest::Client,
    params: &[(&str, String)],
) -> Result<Vec<GammaEvent>> {
    let url = format!("{}/events", GAMMA_BASE);

    // Retry with exponential backoff on 429 (rate limit)
    let mut attempt = 0u32;
    const MAX_RETRIES: u32 = 4;

    loop {
        debug!("GET {} params={:?} (attempt {})", url, params, attempt + 1);

        let resp = http
            .get(&url)
            .query(params)
            .send()
            .await
            .context("fetch events")?;
        let status = resp.status();

        if status.as_u16() == 429 && attempt < MAX_RETRIES {
            let body = resp.text().await.unwrap_or_default();
            let wait_ms = 300u64 * 2u64.pow(attempt); // 300ms, 600ms, 1.2s, 2.4s
            warn!(
                "Gamma 429 rate limit (attempt {}/{}), retrying in {}ms: {}",
                attempt + 1, MAX_RETRIES, wait_ms, body
            );
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
            attempt += 1;
            continue;
        }

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("Gamma API {} params={:?}: {}", status, params, body);
        }

        // The response can be a list or wrapped in {"data": [...]}
        let raw: Value = resp.json().await.context("parse events JSON")?;
        return parse_events_response(raw);
    }
}

async fn fetch_events(http: &reqwest::Client, tag_id: &str) -> Result<Vec<GammaEvent>> {
    let params = vec![
        ("closed", "false".to_string()),
        ("limit", "200".to_string()),
        ("tag_id", tag_id.to_string()),
    ];
    let events = fetch_events_with_params(http, &params).await?;

    debug!("received {} events for tag_id={}", events.len(), tag_id);
    Ok(events)
}

// ─── Market selection ──────────────────────────────────────────────────────

fn select_markets_sorted(
    events: &[GammaEvent],
    series_slug: &str,
    timeframe: &str,
) -> Vec<Market> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut candidates: Vec<(i32, i64, i64, Market)> = Vec::new();
    let series_variants = series_slug_variants(series_slug);
    let asset_keys = asset_slug_keys(series_slug);
    let tf_ms = timeframe_duration_ms(timeframe);

    for event in events {
        // Match by seriesSlug/series[0].slug or fall back to slug contains asset+timeframe.
        let series = event_series_slug(event);
        let slug = event.slug.to_ascii_lowercase();
        let series_match = series_variants
            .iter()
            .any(|v| series == *v || slug.contains(v));
        let fallback_match = asset_keys.iter().any(|k| !k.is_empty() && slug.contains(k))
            && slug.contains(timeframe);
        let matches = series_match || fallback_match;

        if !matches {
            continue;
        }

        for m in &event.markets {
            // Keep this aligned with the Python client scanner: only discard explicitly closed.
            // Some valid markets may carry `active=false` in intermediate states.
            let closed = parse_bool_like(&m.closed).unwrap_or(false);
            if closed {
                continue;
            }

            let end_ms = parse_first_datetime_ms(&[&event.end_date, &m.end_date]).or_else(|| {
                parse_first_datetime_ms(&[
                    &event.start_time,
                    &event.start_date,
                    &m.event_start_time,
                    &m.start_date,
                ])
                .map(|start_ms| start_ms + tf_ms)
            });
            let Some(end_ms) = end_ms else {
                debug!("skipping market {} without parsable end time", m.condition_id);
                continue;
            };
            if end_ms <= now_ms {
                debug!("skipping expired event slug={}", event.slug);
                continue;
            }

            let start_ms = parse_first_datetime_ms(&[
                &event.start_time,
                &event.start_date,
                &m.event_start_time,
                &m.start_date,
            ]);
            let in_window = start_ms
                .map(|start| start <= now_ms && now_ms < end_ms)
                .unwrap_or(false);
            let is_live = in_window
                || parse_bool_like(&m.active).unwrap_or(false)
                || parse_bool_like(&m.accepting_orders).unwrap_or(false);

            let token_ids = parse_json_string_or_array(&m.clob_token_ids);
            let outcomes = parse_json_string_or_array(&m.outcomes);

            if token_ids.len() < 2 {
                debug!("market {} has <2 token IDs, skipping", m.condition_id);
                continue;
            }

            match assign_tokens(&token_ids, &outcomes) {
                Ok((up_token_id, down_token_id)) => {
                    info!(
                        "candidate: series={} slug={} tf={} live={} endMs={} up={} down={}",
                        series_slug,
                        event.slug,
                        timeframe,
                        is_live,
                        end_ms,
                        &up_token_id[..up_token_id.len().min(12)],
                        &down_token_id[..down_token_id.len().min(12)],
                    );
                    let question = if m.question.is_empty() {
                        event.slug.clone()
                    } else {
                        m.question.clone()
                    };
                    // Python parity:
                    // - prefer live markets first
                    // - then future markets by nearest start
                    // - keep end time as tiebreaker.
                    let (kind_rank, primary_ms, secondary_ms) = if is_live {
                        (0_i32, end_ms, start_ms.unwrap_or(i64::MAX))
                    } else {
                        (1_i32, start_ms.unwrap_or(end_ms), end_ms)
                    };
                    candidates.push((
                        kind_rank,
                        primary_ms,
                        secondary_ms,
                        Market {
                            condition_id: m.condition_id.clone(),
                            slug: event.slug.clone(),
                            question,
                            up_token_id,
                            down_token_id,
                            end_time_ms: end_ms,
                            timeframe: timeframe.to_string(),
                        },
                    ));
                }
                Err(e) => {
                    warn!("assign_tokens for {}: {}", m.condition_id, e);
                }
            }
        }
    }

    // Keep current/live market first; if none, keep nearest future market first.
    candidates.sort_by_key(|(kind, primary, secondary, _)| (*kind, *primary, *secondary));
    candidates.into_iter().map(|(_, _, _, m)| m).collect()
}

fn select_best_market(
    events: &[GammaEvent],
    series_slug: &str,
    timeframe: &str,
) -> Option<Market> {
    select_markets_sorted(events, series_slug, timeframe)
        .into_iter()
        .next()
}

fn dedup_candidates(mut candidates: Vec<Market>) -> Vec<Market> {
    // Ensure deterministic priority across combined fetch strategies.
    candidates.sort_by_key(|m| m.end_time_ms);
    let mut seen: HashSet<String> = HashSet::new();
    candidates.retain(|m| seen.insert(m.condition_id.clone()));
    candidates
}

async fn fetch_fallback_events(
    http: &reqwest::Client,
    limit: usize,
    offset: usize,
) -> Result<Vec<GammaEvent>> {
    let params = vec![
        ("closed", "false".to_string()),
        ("limit", limit.to_string()),
        ("offset", offset.to_string()),
    ];
    fetch_events_with_params(http, &params).await
}

async fn fetch_events_by_series_slug(
    http: &reqwest::Client,
    series_slug: &str,
    limit: usize,
    offset: usize,
) -> Result<Vec<GammaEvent>> {
    // Gamma has used both key styles in different clients/backends.
    for key in ["seriesSlug", "series_slug"] {
        let params = vec![
            ("closed", "false".to_string()),
            ("limit", limit.to_string()),
            ("offset", offset.to_string()),
            (key, series_slug.to_string()),
        ];
        match fetch_events_with_params(http, &params).await {
            Ok(events) if !events.is_empty() => return Ok(events),
            Ok(_) => {}
            Err(e) => {
                debug!(
                    "fetch by {}={} failed at offset {}: {}",
                    key, series_slug, offset, e
                );
            }
        }
    }
    Ok(vec![])
}

async fn find_asset_candidates(
    http: &reqwest::Client,
    profile: &AssetProfile,
    timeframe: &str,
) -> Result<Vec<Market>> {
    const PAGE_LIMIT: usize = 120;
    const SERIES_MAX_PAGES: usize = 3;
    const BROAD_MAX_PAGES: usize = 3;

    let (series_slug, tag_id) = match timeframe {
        "5m"  => (profile.series_5m, profile.tag_5m),
        "15m" => (profile.series_15m, profile.tag_15m),
        "1h"  => (profile.series_1h, profile.tag_1h),
        "4h"  => (profile.series_4h, profile.tag_4h),
        other => bail!("unsupported timeframe {:?}", other),
    };
    let series_variants = series_slug_variants(series_slug);

    let mut candidates: Vec<Market> = Vec::new();

    // Strategy 1: fetch by tag_id (if available for this asset/timeframe)
    if let Some(tag) = tag_id {
        let events = fetch_events(http, tag).await.unwrap_or_else(|e| {
            warn!("{}: fetch by tag_id={} failed: {:#}", profile.name, tag, e);
            vec![]
        });
        candidates.extend(select_markets_sorted(&events, series_slug, timeframe));
        if !candidates.is_empty() {
            let out = dedup_candidates(candidates);
            info!(
                "find_asset_candidates asset={} tf={} source=tag:{} series={:?} -> {} candidates",
                profile.name, timeframe, tag, series_variants, out.len()
            );
            return Ok(out);
        }
    }

    // Strategy 2: query by series slug with pagination (strongest signal for 5m alt assets).
    for series in &series_variants {
        for page in 0..SERIES_MAX_PAGES {
            let offset = page * PAGE_LIMIT;
            let events = fetch_events_by_series_slug(http, series, PAGE_LIMIT, offset)
                .await
                .unwrap_or_else(|e| {
                    warn!(
                        "{}: fetch by series={} offset={} failed: {:#}",
                        profile.name, series, offset, e
                    );
                    vec![]
                });
            let count = events.len();
            if count > 0 {
                candidates.extend(select_markets_sorted(&events, series_slug, timeframe));
            }
            if count < PAGE_LIMIT {
                break;
            }
        }
        if !candidates.is_empty() {
            let out = dedup_candidates(candidates);
            info!(
                "find_asset_candidates asset={} tf={} source=series:{} series={:?} -> {} candidates",
                profile.name, timeframe, series, series_variants, out.len()
            );
            return Ok(out);
        }
    }

    // Strategy 3: broad search with pagination.
    for page in 0..BROAD_MAX_PAGES {
        let offset = page * PAGE_LIMIT;
        let events2 = fetch_fallback_events(http, PAGE_LIMIT, offset)
            .await
            .unwrap_or_else(|e| {
                warn!(
                    "{}: broad fetch offset={} failed: {:#}",
                    profile.name, offset, e
                );
                vec![]
            });
        let count = events2.len();
        if count > 0 {
            candidates.extend(select_markets_sorted(&events2, series_slug, timeframe));
        }
        if count < PAGE_LIMIT {
            break;
        }
    }

    let candidates = dedup_candidates(candidates);

    info!(
        "find_asset_candidates asset={} tf={} series={:?} -> {} candidates",
        profile.name,
        timeframe,
        series_variants,
        candidates.len()
    );

    Ok(candidates)
}

// ─── Public API ────────────────────────────────────────────────────────────

/// Find the current active market for an asset profile and timeframe ("5m" or "15m").
pub async fn find_asset_market(
    http: &reqwest::Client,
    profile: &AssetProfile,
    timeframe: &str,
) -> Result<Market> {
    info!("find_asset_market: asset={} timeframe={}", profile.name, timeframe);

    let candidates = find_asset_candidates(http, profile, timeframe).await?;
    if let Some(market) = candidates.into_iter().next() {
        info!(
            "found {} {} market: slug={} conditionId={} endMs={}",
            profile.name, timeframe, market.slug, market.condition_id, market.end_time_ms
        );
        return Ok(market);
    }

    bail!("no active {} {} market found", profile.name, timeframe)
}

/// Find the next market for an asset profile and timeframe.
///
/// If there are 2+ future markets, returns the second (next after current).
/// If only one future market is visible, returns that one.
pub async fn find_next_asset_market(
    http: &reqwest::Client,
    profile: &AssetProfile,
    timeframe: &str,
) -> Result<Market> {
    let candidates = find_asset_candidates(http, profile, timeframe).await?;
    match candidates.len() {
        0 => bail!("no future {} {} market found", profile.name, timeframe),
        1 => {
            let m = candidates[0].clone();
            info!(
                "next {} {} market fallback to single candidate: slug={} conditionId={}",
                profile.name, timeframe, m.slug, m.condition_id
            );
            Ok(m)
        }
        _ => {
            let m = candidates[1].clone();
            info!(
                "found next {} {} market: slug={} conditionId={} endMs={}",
                profile.name, timeframe, m.slug, m.condition_id, m.end_time_ms
            );
            Ok(m)
        }
    }
}

/// Discover markets for ALL assets in a single batch (minimizes Gamma API calls).
///
/// Fetches the shared tag_id once and selects each asset's market from the same response.
/// Falls back to per-asset individual lookups for any asset not found in the batch.
pub async fn find_all_asset_markets(
    http: &reqwest::Client,
    timeframe: &str,
) -> Vec<(usize, Result<Market>)> {
    let tag_id = match timeframe {
        "5m"  => ASSETS[0].tag_5m,
        "15m" => ASSETS[0].tag_15m,
        "1h"  => ASSETS[0].tag_1h,
        "4h"  => ASSETS[0].tag_4h,
        _ => None,
    };

    // Batch: fetch shared tag_id once, select each asset's market from it
    let shared_events = if let Some(tag) = tag_id {
        fetch_events(http, tag).await.unwrap_or_else(|e| {
            warn!("batch fetch tag_id={} failed: {:#}", tag, e);
            vec![]
        })
    } else {
        vec![]
    };

    let mut results: Vec<(usize, Result<Market>)> = Vec::new();

    for (i, profile) in ASSETS.iter().enumerate() {
        let series_slug = match timeframe {
            "5m"  => profile.series_5m,
            "15m" => profile.series_15m,
            "1h"  => profile.series_1h,
            "4h"  => profile.series_4h,
            _ => { results.push((i, Err(anyhow::anyhow!("bad timeframe")))); continue; }
        };

        // Try from shared batch first
        if !shared_events.is_empty() {
            let candidates = select_markets_sorted(&shared_events, series_slug, timeframe);
            if let Some(market) = candidates.into_iter().next() {
                info!(
                    "batch found {} {} market: slug={} conditionId={}",
                    profile.name, timeframe, market.slug, market.condition_id
                );
                results.push((i, Ok(market)));
                continue;
            }
        }

        // Fallback: individual lookup (series slug, broad search)
        match find_asset_candidates(http, profile, timeframe).await {
            Ok(candidates) => {
                if let Some(market) = candidates.into_iter().next() {
                    results.push((i, Ok(market)));
                } else {
                    results.push((i, Err(anyhow::anyhow!("no active {} {} market found", profile.name, timeframe))));
                }
            }
            Err(e) => results.push((i, Err(e))),
        }
    }

    results
}

/// Find the current active BTC UP/DOWN market for the given timeframe ("5m" or "15m").
pub async fn find_btc_market(http: &reqwest::Client, timeframe: &str) -> Result<Market> {
    find_asset_market(http, &ASSETS[0], timeframe).await
}

/// Find the next BTC market for a timeframe.
pub async fn find_next_btc_market(http: &reqwest::Client, timeframe: &str) -> Result<Market> {
    find_next_asset_market(http, &ASSETS[0], timeframe).await
}

/// Return true if the market has expired.
pub fn is_expired(market: &Market) -> bool {
    chrono::Utc::now().timestamp_millis() >= market.end_time_ms
}

/// Refresh market if expired or expiring in <30s. Returns true if refreshed.
pub async fn ensure_fresh(http: &reqwest::Client, market: &mut Market) -> Result<bool> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    if market.end_time_ms - now_ms > 30_000 {
        return Ok(false);
    }
    let timeframe = market.timeframe.clone();
    *market = find_btc_market(http, &timeframe).await?;
    Ok(true)
}
