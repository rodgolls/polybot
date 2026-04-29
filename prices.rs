/// Hybrid market price feed:
/// - Primary: Polymarket market WebSocket
/// - Fallback: HTTP /book polling only for stale/missing tokens
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tokio::time::{interval, Duration, MissedTickBehavior};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::types::{MarketPrice, PriceMap};

const CLOB_URL: &str = "https://clob.polymarket.com";
const MARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

// HTTP fallback poll interval config
const DEFAULT_POLL_MS: u64 = 100;
const MIN_POLL_MS: u64 = 25;
const MAX_POLL_MS: u64 = 5_000;

// Price staleness threshold for fallback polls
const DEFAULT_STALE_MS: i64 = 800;
const MIN_STALE_MS: i64 = 100;
const MAX_STALE_MS: i64 = 30_000;

// WS session timings
const WS_HEARTBEAT_SECS: u64 = 10;
const WS_SYNC_MS: u64 = 500;
const WS_RECONNECT_BASE_MS: u64 = 500;
const WS_RECONNECT_MAX_MS: u64 = 10_000;

fn poll_interval_ms() -> u64 {
    std::env::var("PRICE_POLL_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(MIN_POLL_MS, MAX_POLL_MS))
        .unwrap_or(DEFAULT_POLL_MS)
}

fn stale_threshold_ms() -> i64 {
    std::env::var("PRICE_STALE_MS")
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .map(|v| v.clamp(MIN_STALE_MS, MAX_STALE_MS))
        .unwrap_or(DEFAULT_STALE_MS)
}

fn market_ws_url() -> String {
    std::env::var("PRICE_WS_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| MARKET_WS_URL.to_string())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn parse_decimal(s: &str) -> Option<Decimal> {
    Decimal::from_str(s).ok()
}

fn parse_decimal_value(v: &Value) -> Option<Decimal> {
    v.as_str()
        .and_then(parse_decimal)
        .or_else(|| v.as_f64().and_then(Decimal::from_f64_retain))
}

fn parse_timestamp_ms(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|x| if x >= 0 { Some(x as u64) } else { None }))
        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
}

fn best_bid_from_levels(levels: &[Value]) -> Option<Decimal> {
    levels
        .iter()
        .filter_map(|l| l.get("price").and_then(parse_decimal_value))
        .reduce(Decimal::max)
}

fn best_ask_from_levels(levels: &[Value]) -> Option<Decimal> {
    levels
        .iter()
        .filter_map(|l| l.get("price").and_then(parse_decimal_value))
        .reduce(Decimal::min)
}

async fn upsert_price(
    prices: &PriceMap,
    token_id: &str,
    bid: Option<Decimal>,
    ask: Option<Decimal>,
    last_trade: Option<Decimal>,
    ts_ms: u64,
) {
    let mut map = prices.write().await;
    let entry = map.entry(token_id.to_string()).or_insert_with(|| MarketPrice {
        token_id: token_id.to_string(),
        ..Default::default()
    });

    if let Some(b) = bid {
        entry.bid = b;
    }
    if let Some(a) = ask {
        entry.ask = a;
    }
    if let Some(t) = last_trade {
        entry.last_trade = Some(t);
    }

    // Sanitize: bid must be < ask. If crossed, fix using the freshest value.
    if !entry.bid.is_zero() && !entry.ask.is_zero() {
        if entry.bid >= entry.ask {
            // Use whichever was just updated as truth
            if bid.is_some() && ask.is_none() {
                // bid is fresh — adjust ask up
                entry.ask = entry.bid + Decimal::new(1, 2);
            } else if ask.is_some() && bid.is_none() {
                // ask is fresh — adjust bid down
                entry.bid = (entry.ask - Decimal::new(1, 2)).max(Decimal::new(1, 2));
            }
        }
        entry.mid = (entry.bid + entry.ask) / Decimal::from(2);
    }
    entry.updated_at = ts_ms;
}

async fn handle_ws_event(event: &Value, prices: &PriceMap) {
    let event_type = event
        .get("event_type")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let ts_ms = parse_timestamp_ms(event.get("timestamp").unwrap_or(&Value::Null)).unwrap_or_else(now_ms);

    match event_type {
        "book" => {
            let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) else {
                return;
            };
            let bids = event.get("bids").and_then(|v| v.as_array()).cloned().unwrap_or_default();
            let asks = event.get("asks").and_then(|v| v.as_array()).cloned().unwrap_or_default();
            let best_bid = best_bid_from_levels(&bids);
            let best_ask = best_ask_from_levels(&asks);
            if best_bid.is_none() && best_ask.is_none() {
                return;
            }
            upsert_price(prices, asset_id, best_bid, best_ask, None, ts_ms).await;
        }
        "best_bid_ask" => {
            let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) else {
                return;
            };
            let bid = event
                .get("best_bid")
                .and_then(parse_decimal_value)
                .or_else(|| event.get("bid_price").and_then(parse_decimal_value));
            let ask = event
                .get("best_ask")
                .and_then(parse_decimal_value)
                .or_else(|| event.get("ask_price").and_then(parse_decimal_value));
            if bid.is_none() && ask.is_none() {
                return;
            }
            upsert_price(prices, asset_id, bid, ask, None, ts_ms).await;
        }
        "last_trade_price" => {
            let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) else {
                return;
            };
            let last_trade = event.get("price").and_then(parse_decimal_value);
            if last_trade.is_none() {
                return;
            }
            upsert_price(prices, asset_id, None, None, last_trade, ts_ms).await;
        }
        "price_change" => {
            if let Some(changes) = event.get("price_changes").and_then(|v| v.as_array()) {
                for change in changes {
                    let Some(asset_id) = change.get("asset_id").and_then(|v| v.as_str()) else {
                        continue;
                    };

                    let mut bid = change
                        .get("best_bid")
                        .and_then(parse_decimal_value)
                        .or_else(|| change.get("bid_price").and_then(parse_decimal_value));
                    let mut ask = change
                        .get("best_ask")
                        .and_then(parse_decimal_value)
                        .or_else(|| change.get("ask_price").and_then(parse_decimal_value));
                    let last_trade = change.get("price").and_then(parse_decimal_value);

                    if bid.is_none() && ask.is_none() {
                        if let (Some(price), Some(side)) =
                            (last_trade, change.get("side").and_then(|v| v.as_str()))
                        {
                            match side.to_uppercase().as_str() {
                                "BUY" => bid = Some(price),
                                "SELL" => ask = Some(price),
                                _ => {}
                            }
                        }
                    }

                    if bid.is_none() && ask.is_none() && last_trade.is_none() {
                        continue;
                    }
                    upsert_price(prices, asset_id, bid, ask, last_trade, ts_ms).await;
                }
            } else if let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) {
                // Legacy shape fallback
                let mut bid = None;
                let mut ask = None;
                if let Some(changes) = event.get("changes").and_then(|v| v.as_array()) {
                    for ch in changes {
                        let side = ch.get("side").and_then(|v| v.as_str()).unwrap_or_default();
                        let price = ch.get("price").and_then(parse_decimal_value);
                        match (side.to_uppercase().as_str(), price) {
                            ("BUY", Some(p)) => bid = Some(bid.map(|b: Decimal| b.max(p)).unwrap_or(p)),
                            ("SELL", Some(p)) => ask = Some(ask.map(|a: Decimal| a.min(p)).unwrap_or(p)),
                            _ => {}
                        }
                    }
                }
                if bid.is_some() || ask.is_some() {
                    upsert_price(prices, asset_id, bid, ask, None, ts_ms).await;
                }
            }
        }
        _ => {}
    }
}

async fn handle_ws_text(text: &str, prices: &PriceMap) {
    let txt = text.trim();
    if txt.eq_ignore_ascii_case("PONG") {
        return;
    }

    let parsed = match serde_json::from_str::<Value>(txt) {
        Ok(v) => v,
        Err(_) => {
            debug!("market ws: ignoring non-json message");
            return;
        }
    };

    match parsed {
        Value::Array(events) => {
            for ev in &events {
                handle_ws_event(ev, prices).await;
            }
        }
        Value::Object(_) => {
            handle_ws_event(&parsed, prices).await;
        }
        _ => {}
    }
}

async fn send_subscribe_all<S>(ws_write: &mut S, ids: &[String]) -> Result<()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let payload = json!({
        "assets_ids": ids,
        "type": "market",
        "custom_feature_enabled": true
    });
    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .context("send market ws initial subscribe")?;
    Ok(())
}

async fn send_subscribe_op<S>(ws_write: &mut S, op: &str, ids: &[String]) -> Result<()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let payload = json!({
        "assets_ids": ids,
        "type": "market",
        "operation": op,
        "custom_feature_enabled": true
    });
    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .with_context(|| format!("send market ws operation={op}"))?;
    Ok(())
}

async fn wait_for_first_subscription(subscribed: &Arc<Mutex<HashSet<String>>>) -> Vec<String> {
    loop {
        let ids: Vec<String> = subscribed.lock().await.iter().cloned().collect();
        if !ids.is_empty() {
            return ids;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn run_ws_session(subscribed: &Arc<Mutex<HashSet<String>>>, prices: &PriceMap) -> Result<()> {
    let initial_ids = wait_for_first_subscription(subscribed).await;
    let ws_url = market_ws_url();
    let (ws_stream, _) = connect_async(ws_url.as_str())
        .await
        .context("connect market websocket")?;

    info!("market ws connected: {}", ws_url);
    let (mut ws_write, mut ws_read) = ws_stream.split();
    send_subscribe_all(&mut ws_write, &initial_ids).await?;

    let mut active: HashSet<String> = initial_ids.into_iter().collect();
    let mut heartbeat = interval(Duration::from_secs(WS_HEARTBEAT_SECS));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut sync = interval(Duration::from_millis(WS_SYNC_MS));
    sync.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                ws_write
                    .send(Message::Text("PING".into()))
                    .await
                    .context("send market ws heartbeat PING")?;
            }
            _ = sync.tick() => {
                let desired = subscribed.lock().await.clone();
                if desired.is_empty() {
                    let _ = ws_write.send(Message::Close(None)).await;
                    return Ok(());
                }

                let to_add: Vec<String> = desired.difference(&active).cloned().collect();
                if !to_add.is_empty() {
                    send_subscribe_op(&mut ws_write, "subscribe", &to_add).await?;
                }

                let to_remove: Vec<String> = active.difference(&desired).cloned().collect();
                if !to_remove.is_empty() {
                    send_subscribe_op(&mut ws_write, "unsubscribe", &to_remove).await?;
                }

                active = desired;
            }
            msg = ws_read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        handle_ws_text(&text, prices).await;
                    }
                    Some(Ok(Message::Binary(bin))) => {
                        if let Ok(text) = String::from_utf8(bin.to_vec()) {
                            handle_ws_text(&text, prices).await;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        ws_write.send(Message::Pong(payload)).await.context("send ws pong")?;
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) => {
                        return Ok(());
                    }
                    Some(Ok(Message::Frame(_))) => {}
                    Some(Err(e)) => {
                        return Err(e).context("market ws read");
                    }
                    None => {
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn run_ws_loop(subscribed: Arc<Mutex<HashSet<String>>>, prices: PriceMap) {
    let mut backoff = WS_RECONNECT_BASE_MS;
    loop {
        match run_ws_session(&subscribed, &prices).await {
            Ok(_) => {
                debug!("market ws session ended; reconnecting if needed");
                backoff = WS_RECONNECT_BASE_MS;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(e) => {
                warn!("market ws error: {} (reconnect in {}ms)", e, backoff);
                tokio::time::sleep(Duration::from_millis(backoff)).await;
                backoff = (backoff * 2).min(WS_RECONNECT_MAX_MS);
            }
        }
    }
}

/// Poll /book for a single token and update the price cache.
async fn poll_book(http: &reqwest::Client, token_id: &str, prices: &PriceMap) {
    let url = format!("{}/book?token_id={}", CLOB_URL, token_id);
    let resp = match http.get(&url).send().await {
        Ok(r) => r,
        Err(e) => {
            debug!("poll_book {}: {}", &token_id[..token_id.len().min(12)], e);
            return;
        }
    };

    let body: Value = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            debug!("poll_book parse {}: {}", &token_id[..token_id.len().min(12)], e);
            return;
        }
    };

    let bids = body.get("bids").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let asks = body.get("asks").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let best_bid = best_bid_from_levels(&bids);
    let best_ask = best_ask_from_levels(&asks);
    if best_bid.is_none() && best_ask.is_none() {
        return;
    }

    upsert_price(prices, token_id, best_bid, best_ask, None, now_ms()).await;
}

async fn run_http_fallback_loop(
    subscribed: Arc<Mutex<HashSet<String>>>,
    prices: PriceMap,
    http: reqwest::Client,
) {
    let stale_ms = stale_threshold_ms();
    let poll_ms = poll_interval_ms();
    let mut ticker = interval(Duration::from_millis(poll_ms));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    debug!(
        "http fallback polling every {}ms with stale threshold {}ms",
        poll_ms, stale_ms
    );

    loop {
        ticker.tick().await;

        let ids: Vec<String> = subscribed.lock().await.iter().cloned().collect();
        if ids.is_empty() {
            continue;
        }

        let now = now_ms() as i64;
        let stale_ids: Vec<String> = {
            let map = prices.read().await;
            ids.into_iter()
                .filter(|id| {
                    map.get(id)
                        .map(|p| now - p.updated_at as i64 > stale_ms)
                        .unwrap_or(true)
                })
                .collect()
        };

        if stale_ids.is_empty() {
            continue;
        }

        let mut tasks = tokio::task::JoinSet::new();
        for token_id in stale_ids {
            let http = http.clone();
            let prices = prices.clone();
            tasks.spawn(async move {
                poll_book(&http, &token_id, &prices).await;
            });
        }
        while tasks.join_next().await.is_some() {}
    }
}

// Keep same command name for compatibility with main.rs.
pub enum WsCommand {
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
}

/// Start hybrid feed:
/// - WS market stream (primary)
/// - HTTP stale poll fallback (secondary)
pub async fn start_price_feed(
    token_ids: Vec<String>,
    prices: PriceMap,
) -> Result<tokio::sync::mpsc::Sender<WsCommand>> {
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::channel::<WsCommand>(64);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .connect_timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(4)
        .build()
        .context("build http client for price feed")?;

    let subscribed: Arc<Mutex<HashSet<String>>> =
        Arc::new(Mutex::new(token_ids.into_iter().collect()));

    // Command consumer (updates subscribed tokens).
    {
        let subscribed_cmd = Arc::clone(&subscribed);
        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                let mut lock = subscribed_cmd.lock().await;
                match cmd {
                    WsCommand::Subscribe(ids) => {
                        for id in ids {
                            lock.insert(id);
                        }
                    }
                    WsCommand::Unsubscribe(ids) => {
                        for id in ids {
                            lock.remove(&id);
                        }
                    }
                }
            }
        });
    }

    // Primary websocket loop.
    tokio::spawn(run_ws_loop(Arc::clone(&subscribed), prices.clone()));

    // Secondary stale fallback loop.
    tokio::spawn(run_http_fallback_loop(
        Arc::clone(&subscribed),
        prices,
        http,
    ));

    Ok(cmd_tx)
}

// Price map helpers
pub async fn get_bid(prices: &PriceMap, token_id: &str) -> Option<Decimal> {
    let map = prices.read().await;
    map.get(token_id).map(|p| p.bid).filter(|p| !p.is_zero())
}

pub async fn get_ask(prices: &PriceMap, token_id: &str) -> Option<Decimal> {
    let map = prices.read().await;
    map.get(token_id).map(|p| p.ask).filter(|p| !p.is_zero())
}

pub async fn get_bids(prices: &PriceMap, token_a: &str, token_b: &str) -> (Option<Decimal>, Option<Decimal>) {
    let map = prices.read().await;
    let a = map.get(token_a).map(|p| p.bid).filter(|p| !p.is_zero());
    let b = map.get(token_b).map(|p| p.bid).filter(|p| !p.is_zero());
    (a, b)
}

pub async fn get_ask_bid(prices: &PriceMap, token_id: &str) -> (Option<Decimal>, Option<Decimal>) {
    let map = prices.read().await;
    let entry = map.get(token_id);
    let ask = entry.map(|p| p.ask).filter(|p| !p.is_zero());
    let bid = entry.map(|p| p.bid).filter(|p| !p.is_zero());
    (ask, bid)
}

pub async fn get_mid(prices: &PriceMap, token_id: &str) -> Option<Decimal> {
    let map = prices.read().await;
    map.get(token_id).map(|p| p.mid).filter(|p| !p.is_zero())
}

pub async fn get_all(prices: &PriceMap) -> std::collections::HashMap<String, MarketPrice> {
    prices.read().await.clone()
}
