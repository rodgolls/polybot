use anyhow::{Context, Result};
use chrono::Local;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::{Decimal, RoundingStrategy};
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::{json, Map, Value as JsonValue};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use tokio::sync::{Mutex, RwLock};
use tokio::time::{interval, Duration, MissedTickBehavior};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};

use crate::client::{ClobClient, DATA_API_URL};
use crate::types::Market;

const MARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const WS_HEARTBEAT_SECS: u64 = 10;
const WS_SYNC_MS: u64 = 1_000;
const API_CONFIRM_POLL_MS: u64 = 200;          // fallback interval; primary trigger is Notify
const API_CONFIRM_BACKOFF_MAX_MS: u64 = 5_000;
const API_PENDING_TTL_MS: i64 = 10_000;
const API_ERROR_LOG_COOLDOWN_MS: i64 = 2_000;
const TARGET_HISTORY_LIMIT: usize = 30;
const TARGET_SEEN_LIMIT: usize = 512;
const SETTLE_DELAY_MS: i64 = 45_000;          // wait 45s after market end before checking
const SETTLE_CHECK_MS: u64 = 10_000;          // was 5s — less frequent settlement checks
const SETTLE_GIVEUP_MS: i64 = 600_000;        // give up checking after 10min
const SETTLE_MAX_PER_TICK: usize = 3;         // max settlement HTTP checks per tick
const WS_MAX_SESSION_SECS: u64 = 1800;        // force WS reconnect every 30min
const CLEANUP_INTERVAL_MS: u64 = 60_000;      // clean stale data every 60s
const TARGET_POS_EXPIRE_MS: i64 = 600_000;    // remove target_positions after 10min past market end
const CLOB_BASE: &str = "https://clob.polymarket.com";

#[derive(Debug, Clone)]
pub struct CopyLiveConfig {
    pub target_wallet: String,
    pub order_size: Decimal,
    pub max_price: Decimal,
    pub min_price: Decimal,
    pub min_time_left_secs: i64,
    pub slippage: Decimal,
    /// Max USDC exposure per market (token). 0 = unlimited.
    pub max_position_per_market: Decimal,
    /// Proportional copy factor. 0 = use fixed order_size. 0.25 = copy 25% of trader's USDC.
    pub scale: Decimal,
    /// If true, poll the data-api every tick even without a WS signal.
    /// Use for wallets that trade tokens not subscribed in the WS.
    pub poll_always: bool,
}

impl Default for CopyLiveConfig {
    fn default() -> Self {
        Self {
            target_wallet: String::new(),
            order_size: dec!(10),
            max_price: dec!(0.50),
            min_price: dec!(0.01),
            min_time_left_secs: 3,
            slippage: dec!(0.03),
            max_position_per_market: Decimal::ZERO,
            scale: Decimal::ZERO,
            poll_always: false,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct PendingSignal {
    last_seen_ms: i64,
}

#[derive(Debug, Clone)]
struct CopyRecord {
    time: String,
    side: String,
    asset: String,
    outcome: String,
    their_price: Decimal,
    their_size: Decimal,
    our_price: Decimal,
    our_shares: Decimal,
    our_value: Decimal,
    lag_ms: u128,
    note: String,
    result: String,
}

#[derive(Debug, Clone, Default)]
struct CopyLiveStats {
    ws_signals: u64,
    api_checks: u64,
    api_rate_limits: u64,
    api_misses: u64,
    confirmed: u64,
    skipped_price: u64,
    skipped_side: u64,
    skipped_time: u64,
    skipped_max_pos: u64,
    orders_sent: u64,
    orders_filled: u64,
    orders_failed: u64,
    total_bought_usdc: Decimal,
    total_sold_usdc: Decimal,
    realized_pnl: Decimal,
    wins: u64,
    losses: u64,
    breakeven: u64,
    history: Vec<CopyRecord>,
}

#[derive(Debug, Clone, Default)]
struct PositionTrack {
    size: Decimal,
    avg_price: Decimal,
    asset: String,
    outcome: String,
    end_time_ms: i64,
}

#[derive(Debug, Clone)]
struct CopyLiveTarget {
    config: CopyLiveConfig,
    stats: CopyLiveStats,
    pending: HashMap<String, PendingSignal>,
    seen_txs: HashSet<String>,
    seen_queue: VecDeque<String>,
    next_api_allowed_ms: i64,
    api_backoff_ms: u64,
    last_api_error_log_ms: i64,
    last_skip_time_log_ms: i64,
    last_check_ts: i64,
    our_positions: HashMap<String, PositionTrack>,
    target_positions: HashMap<String, Decimal>,
}

#[derive(Debug, Clone, Default)]
struct CopyLiveManagerStats {
    ws_events_total: u64,
    api_checks_total: u64,
    api_rate_limits_total: u64,
    active_tokens: usize,
}

#[derive(Debug, Clone)]
struct ActiveToken {
    asset: String,
    outcome: String,
    token_id: String,
    slug: String,
    timeframe: String,
    end_time_ms: i64,
}

#[derive(Debug, Clone)]
struct TargetTrade {
    tx_hash: String,
    timestamp_sec: i64,
    timestamp_ms: i64,
    side: String,
    token_id: String,
    size: Decimal,
    price: Decimal,
    usdc: Decimal,
}

#[derive(Debug, Clone)]
struct PendingExecution {
    wallet_key: String,
    config: CopyLiveConfig,
    market: ActiveToken,
    trade: TargetTrade,
}

#[derive(Debug, Clone)]
enum ExecutionPlan {
    Buy {
        price_cap: Decimal,
        ask_hint: Decimal,
    },
    Sell {
        shares: Decimal,
        bid_hint: Decimal,
        trader_before: Decimal,
        trader_after: Decimal,
        sell_ratio: Decimal,
        our_before: Decimal,
    },
}

#[derive(Debug, Clone, Copy)]
enum SkipKind {
    Price,
    Side,
    Time,
    MaxPosition,
}

#[derive(Debug, Deserialize)]
struct ActivityItem {
    #[serde(rename = "transactionHash", default)]
    transaction_hash: Option<String>,
    #[serde(default)]
    id: Option<String>,
    timestamp: JsonValue,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    asset: Option<String>,
    #[serde(default)]
    size: Option<JsonValue>,
    #[serde(default)]
    price: Option<JsonValue>,
    #[serde(rename = "usdcSize", default)]
    usdc_size: Option<JsonValue>,
}

pub struct CopyLive {
    targets: RwLock<HashMap<String, CopyLiveTarget>>,
    manager_stats: RwLock<CopyLiveManagerStats>,
    running: RwLock<bool>,
    api_cursor: Mutex<usize>,
    http: reqwest::Client,
    api_notify: tokio::sync::Notify,
}

impl CopyLiveTarget {
    fn new(config: CopyLiveConfig) -> Self {
        Self {
            config,
            stats: CopyLiveStats::default(),
            pending: HashMap::new(),
            seen_txs: HashSet::new(),
            seen_queue: VecDeque::new(),
            next_api_allowed_ms: 0,
            api_backoff_ms: API_CONFIRM_POLL_MS,
            last_api_error_log_ms: 0,
            last_skip_time_log_ms: 0,
            last_check_ts: now_secs(),
            our_positions: HashMap::new(),
            target_positions: HashMap::new(),
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn normalize_wallet(wallet: &str) -> String {
    wallet.trim().to_ascii_lowercase()
}

fn wallet_tag(wallet: &str) -> String {
    let w = normalize_wallet(wallet);
    if w.len() <= 12 {
        return w;
    }
    format!("{}...{}", &w[..8], &w[w.len() - 4..])
}

fn asset_from_slug(slug: &str) -> String {
    slug.split("-updown-")
        .next()
        .unwrap_or(slug)
        .to_ascii_uppercase()
}

fn parse_decimal(v: &JsonValue) -> Option<Decimal> {
    match v {
        JsonValue::Number(n) => Decimal::try_from(n.as_f64()?).ok(),
        JsonValue::String(s) => s.parse::<Decimal>().ok(),
        _ => None,
    }
}

fn parse_timestamp_ms(v: &JsonValue) -> Option<i64> {
    let raw = match v {
        JsonValue::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64))?,
        JsonValue::String(s) => s.parse::<f64>().ok().map(|f| f as i64)?,
        _ => return None,
    };
    if raw > 1_000_000_000_000 {
        Some(raw)
    } else {
        Some(raw * 1_000)
    }
}

fn seconds_left(end_time_ms: i64, now: i64) -> i64 {
    ((end_time_ms - now).max(0)) / 1_000
}

fn avg_latency(history: &[CopyRecord]) -> u128 {
    let mut total = 0_u128;
    let mut count = 0_u128;
    for rec in history {
        if rec.lag_ms > 0 {
            total += rec.lag_ms;
            count += 1;
        }
    }
    if count == 0 { 0 } else { total / count }
}

fn pct_label(ratio: Decimal) -> String {
    format!("{:.0}%", (ratio * dec!(100)).round_dp(0))
}

fn total_open_shares(positions: &HashMap<String, PositionTrack>) -> Decimal {
    positions
        .values()
        .fold(Decimal::ZERO, |acc, pos| acc + pos.size.max(Decimal::ZERO))
}

fn round_shares(v: Decimal) -> Decimal {
    v.round_dp_with_strategy(4, RoundingStrategy::ToZero)
}

fn round_money(v: Decimal) -> Decimal {
    v.round_dp_with_strategy(2, RoundingStrategy::ToZero)
}

fn ansi_enabled() -> bool {
    if !io::stdout().is_terminal() {
        return false;
    }
    std::env::var("NO_COLOR").ok().map(|v| !v.is_empty()).unwrap_or(false) == false
}

fn ansi(text: &str, code: &str) -> String {
    if ansi_enabled() {
        format!("\x1b[{}m{}\x1b[0m", code, text)
    } else {
        text.to_string()
    }
}

fn badge(label: &str, code: &str) -> String {
    ansi(&format!("[{}]", label), code)
}

fn dim(text: &str) -> String {
    ansi(text, "2")
}

fn side_label(side: &str) -> String {
    match side {
        "BUY" => ansi("BUY ", "1;36"),
        "SELL" => ansi("SELL", "1;35"),
        _ => side.to_string(),
    }
}

fn event_badge(event: &str) -> String {
    match event {
        "filled" => badge("OK", "1;32"),
        "failed" => badge("FAIL", "1;31"),
        "skip" | "skip_time" | "skip_price" | "skip_side" | "skip_sell_no_pos" => badge("SKIP", "1;33"),
        "copy_buy" => badge("COPY", "1;36"),
        "copy_sell" => badge("COPY", "1;35"),
        "settle_win" => badge("WON", "1;32"),
        "settle_loss" => badge("LOST", "1;31"),
        "settle_unknown" => badge("???", "1;33"),
        "api_rate_limit" | "api_error" | "sell_sync_warn" => badge("WARN", "1;33"),
        _ => badge("CL", "1;34"),
    }
}

fn pnl_winrate(stats: &CopyLiveStats) -> Decimal {
    let decided = stats.wins + stats.losses;
    if decided == 0 {
        Decimal::ZERO
    } else {
        Decimal::from(stats.wins) * dec!(100) / Decimal::from(decided)
    }
}

fn add_position(
    positions: &mut HashMap<String, PositionTrack>,
    token_id: &str,
    price: Decimal,
    size: Decimal,
    asset: &str,
    outcome: &str,
    end_time_ms: i64,
) {
    if token_id.is_empty() || price <= Decimal::ZERO || size <= Decimal::ZERO {
        return;
    }

    let pos = positions.entry(token_id.to_string()).or_default();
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
    if !asset.is_empty() { pos.asset = asset.to_string(); }
    if !outcome.is_empty() { pos.outcome = outcome.to_string(); }
    if end_time_ms > 0 { pos.end_time_ms = end_time_ms; }
}

fn reduce_position(positions: &mut HashMap<String, PositionTrack>, token_id: &str, shares: Decimal) -> Decimal {
    if token_id.is_empty() || shares <= Decimal::ZERO {
        return Decimal::ZERO;
    }

    let mut sold = Decimal::ZERO;
    let mut remove = false;
    if let Some(pos) = positions.get_mut(token_id) {
        sold = shares.min(pos.size).max(Decimal::ZERO);
        pos.size -= sold;
        if pos.size <= Decimal::ZERO {
            remove = true;
        }
    }
    if remove {
        positions.remove(token_id);
    }
    sold
}

fn realize_sell(
    positions: &mut HashMap<String, PositionTrack>,
    token_id: &str,
    price: Decimal,
    shares: Decimal,
) -> (Decimal, Option<Decimal>) {
    if token_id.is_empty() || price <= Decimal::ZERO || shares <= Decimal::ZERO {
        return (Decimal::ZERO, None);
    }

    let mut sold = Decimal::ZERO;
    let mut pnl = None;
    let mut remove = false;
    if let Some(pos) = positions.get_mut(token_id) {
        sold = shares.min(pos.size).max(Decimal::ZERO);
        if sold > Decimal::ZERO {
            pnl = Some((price - pos.avg_price) * sold);
            pos.size -= sold;
            if pos.size <= Decimal::ZERO {
                remove = true;
            }
        }
    }
    if remove {
        positions.remove(token_id);
    }
    (sold, pnl)
}

fn push_history(stats: &mut CopyLiveStats, rec: CopyRecord) {
    stats.history.push(rec);
    while stats.history.len() > TARGET_HISTORY_LIMIT {
        stats.history.remove(0);
    }
}

fn remember_seen(target: &mut CopyLiveTarget, key: String) {
    if target.seen_txs.insert(key.clone()) {
        target.seen_queue.push_back(key);
        while target.seen_queue.len() > TARGET_SEEN_LIMIT {
            if let Some(old) = target.seen_queue.pop_front() {
                target.seen_txs.remove(&old);
            }
        }
    }
}

fn prune_pending(target: &mut CopyLiveTarget, now: i64) {
    target
        .pending
        .retain(|_, p| now - p.last_seen_ms <= API_PENDING_TTL_MS);
}

fn logger_lock() -> &'static StdMutex<()> {
    static LOCK: OnceLock<StdMutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| StdMutex::new(()))
}

fn append_jsonl(path: &Path, line: &str) {
    let _guard = logger_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(file, "{}", line);
    }
}

fn log_cl(wallet: &str, event: &str, message: &str, extra: JsonValue) {
    let ts = Local::now();
    println!(
        "{} {} {} {} {}",
        ansi("[CL]", "1;34"),
        ts.format("%H:%M:%S"),
        ansi(&wallet_tag(wallet), "2"),
        event_badge(event),
        message,
    );

    let mut payload = Map::new();
    payload.insert("ts".into(), JsonValue::String(ts.format("%Y-%m-%d %H:%M:%S").to_string()));
    payload.insert("event".into(), JsonValue::String(event.to_string()));
    payload.insert("wallet".into(), JsonValue::String(normalize_wallet(wallet)));
    payload.insert("wallet_tag".into(), JsonValue::String(wallet_tag(wallet)));
    payload.insert("msg".into(), JsonValue::String(message.to_string()));
    if let JsonValue::Object(obj) = extra {
        for (k, v) in obj {
            payload.insert(k, v);
        }
    }
    if let Ok(line) = serde_json::to_string(&JsonValue::Object(payload)) {
        append_jsonl(Path::new("copylive_log.jsonl"), &line);
    }
}

impl CopyLive {
    pub fn new(_config: CopyLiveConfig) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(8)
            .build()
            .expect("copylive reqwest client");

        Arc::new(Self {
            targets: RwLock::new(HashMap::new()),
            manager_stats: RwLock::new(CopyLiveManagerStats::default()),
            running: RwLock::new(false),
            api_cursor: Mutex::new(0),
            http,
            api_notify: tokio::sync::Notify::new(),
        })
    }

    pub async fn is_running(&self) -> bool {
        *self.running.read().await
    }

    pub async fn upsert_target(&self, mut config: CopyLiveConfig) -> (bool, usize) {
        config.target_wallet = normalize_wallet(&config.target_wallet);
        let key = config.target_wallet.clone();
        let mut lock = self.targets.write().await;
        let added = match lock.get_mut(&key) {
            Some(target) => {
                target.config = config;
                false
            }
            None => {
                lock.insert(key, CopyLiveTarget::new(config));
                true
            }
        };
        (added, lock.len())
    }

    pub async fn remove_target(&self, wallet: &str) -> Option<usize> {
        let key = normalize_wallet(wallet);
        let mut lock = self.targets.write().await;
        if lock.remove(&key).is_some() {
            let remaining = lock.len();
            drop(lock);
            if remaining == 0 {
                *self.running.write().await = false;
            }
            Some(remaining)
        } else {
            None
        }
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;
        self.targets.write().await.clear();
        *self.manager_stats.write().await = CopyLiveManagerStats::default();
        *self.api_cursor.lock().await = 0;
    }

    pub async fn status(&self) -> String {
        let running = *self.running.read().await;
        let mgr = self.manager_stats.read().await.clone();
        let mut targets: Vec<(String, CopyLiveTarget)> = self
            .targets
            .read()
            .await
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        targets.sort_by(|a, b| a.0.cmp(&b.0));

        if targets.is_empty() {
            return if running {
                format!("{} sem wallets configuradas", ansi("COPYLIVE ON", "1;32"))
            } else {
                ansi("COPYLIVE OFF", "1;31")
            };
        }

        let bar = "=".repeat(76);
        let thin = "-".repeat(76);
        let mut o = String::new();

        // ── Header
        o.push_str(&bar);
        o.push('\n');
        o.push_str(&format!("  {} | wallets {} | tokens {} | ws {} | api {} | 429 {}\n",
            if running { ansi("COPYLIVE ON", "1;32") } else { ansi("COPYLIVE OFF", "1;31") },
            targets.len(), mgr.active_tokens,
            mgr.ws_events_total, mgr.api_checks_total, mgr.api_rate_limits_total));
        o.push_str(&bar);
        o.push('\n');

        for (wallet, target) in &targets {
            let s = &target.stats;
            let c = &target.config;
            let avg_ms = avg_latency(&s.history);
            let open_sh = total_open_shares(&target.our_positions);
            let wr = pnl_winrate(s);

            o.push('\n');
            // ── Wallet
            o.push_str(&format!("  {} {}\n",
                ansi("TARGET", "1;34"), ansi(&wallet_tag(wallet), "1;37")));
            // ── Config
            let poll_flag = if c.poll_always { " | POLL" } else { "" };
            o.push_str(&format!("  Config  | ${}/ord | {:.2}-{:.2} | slip +{:.2} | min {}s{}\n",
                c.order_size, c.min_price, c.max_price, c.slippage, c.min_time_left_secs, poll_flag));
            // ── PnL
            let pnl_val = s.realized_pnl.round_dp(2);
            let pnl_str = if pnl_val >= Decimal::ZERO {
                ansi(&format!("+${}", pnl_val), "1;32")
            } else {
                ansi(&format!("-${}", pnl_val.abs()), "1;31")
            };
            o.push_str(&format!("  PnL     | {} | W:{} L:{} BE:{} | WR {:.0}% | lag ~{}ms\n",
                pnl_str, s.wins, s.losses, s.breakeven, wr, avg_ms));
            // ── Volume
            o.push_str(&format!("  Volume  | compras ${} | vendas ${} | open {}sh | pending {}\n",
                s.total_bought_usdc.round_dp(2), s.total_sold_usdc.round_dp(2),
                open_sh.round_dp(2), target.pending.len()));
            // ── Skip
            o.push_str(&format!("  Filtros | skip price:{} side:{} time:{} maxpos:{} | confirmed {} | missed {}\n",
                s.skipped_price, s.skipped_side, s.skipped_time, s.skipped_max_pos, s.confirmed, s.api_misses));

            // ── History table
            if !s.history.is_empty() {
                let show = 15.min(s.history.len());
                o.push('\n');
                o.push_str(&format!("  {} (ultimos {})\n", ansi("HISTORICO", "1;37"), show));
                o.push_str(&format!("  {}\n", thin));
                o.push_str(&format!("  {:<8} {:<6}  {:<4} {:<5} {:<14} {:<14} {:>7}  {:>6}  {}\n",
                    "HORA", "LADO", "ATIV", "OUT", "DELE", "NOSSO", "VALOR", "LAG", "STATUS"));
                o.push_str(&format!("  {}\n", thin));

                let items: Vec<&CopyRecord> = s.history.iter().rev().take(show).collect::<Vec<_>>()
                    .into_iter().rev().collect();

                for rec in items {
                    let their = format!("{:.3}x{}", rec.their_price, rec.their_size.round_dp(0));
                    let ours = if rec.our_shares > Decimal::ZERO {
                        format!("{:.3}x{}", rec.our_price, rec.our_shares.round_dp(0))
                    } else {
                        "-".to_string()
                    };
                    let value = if rec.our_value > Decimal::ZERO {
                        format!("${:.2}", rec.our_value)
                    } else {
                        "-".to_string()
                    };
                    let lag = if rec.lag_ms > 0 {
                        format!("{}ms", rec.lag_ms)
                    } else {
                        "-".to_string()
                    };

                    // Side with color (pad raw text first so alignment works)
                    let side_raw = format!("{:<6}", rec.side);
                    let side_c = match rec.side.as_str() {
                        "BUY"    => ansi(&side_raw, "1;36"),
                        "SELL"   => ansi(&side_raw, "1;35"),
                        "SETTLE" => ansi(&side_raw, "1;33"),
                        _        => side_raw,
                    };

                    // Result with color
                    let result_c = match rec.result.as_str() {
                        "FILLED" => ansi("OK", "1;32"),
                        "FAILED" => ansi("FAIL", "1;31"),
                        "WON"    => ansi("WON", "1;32"),
                        "LOST"   => ansi("LOST", "1;31"),
                        r if r.starts_with("SKIP") => ansi(r, "33"),
                        r => r.to_string(),
                    };

                    let asset_s = format!("{:<4}", if rec.asset.len() > 4 { &rec.asset[..4] } else { &rec.asset });
                    let out_s = format!("{:<5}", if rec.outcome.len() > 5 { &rec.outcome[..5] } else { &rec.outcome });

                    o.push_str(&format!("  {:<8} {}  {} {:<5} {:<14} {:<14} {:>7}  {:>6}  {}",
                        rec.time, side_c, asset_s, out_s,
                        their, ours, value, lag, result_c));

                    if !rec.note.is_empty() {
                        o.push_str(&format!("  {}", dim(&rec.note)));
                    }
                    o.push('\n');
                }
                o.push_str(&format!("  {}\n", thin));
            }
        }

        o.push_str(&bar);
        o.trim_end().to_string()
    }

    pub async fn run(
        self: Arc<Self>,
        asset_slots: Vec<Arc<Mutex<Option<Market>>>>,
        client: Arc<Mutex<ClobClient>>,
    ) {
        {
            let mut running = self.running.write().await;
            if *running {
                return;
            }
            *running = true;
        }

        let subscribed: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let active_tokens: Arc<RwLock<HashMap<String, ActiveToken>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let index_task = {
            let this = Arc::clone(&self);
            let subscribed = Arc::clone(&subscribed);
            let active_tokens = Arc::clone(&active_tokens);
            tokio::spawn(async move {
                this.run_market_index_loop(asset_slots, subscribed, active_tokens).await;
            })
        };

        let ws_task = {
            let this = Arc::clone(&self);
            let subscribed = Arc::clone(&subscribed);
            let active_tokens = Arc::clone(&active_tokens);
            let client = Arc::clone(&client);
            tokio::spawn(async move {
                this.run_ws_loop(subscribed, active_tokens, client).await;
            })
        };

        while self.is_running().await {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        index_task.abort();
        ws_task.abort();
        let _ = index_task.await;
        let _ = ws_task.await;
    }

    async fn run_market_index_loop(
        self: Arc<Self>,
        asset_slots: Vec<Arc<Mutex<Option<Market>>>>,
        subscribed: Arc<Mutex<HashSet<String>>>,
        active_tokens: Arc<RwLock<HashMap<String, ActiveToken>>>,
    ) {
        let mut tick = interval(Duration::from_millis(250));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tick.tick().await;
            if !self.is_running().await {
                break;
            }

            let mut next_map: HashMap<String, ActiveToken> = HashMap::new();
            let mut next_ids: HashSet<String> = HashSet::new();

            for slot in &asset_slots {
                let market = slot.lock().await.clone();
                let Some(market) = market else {
                    continue;
                };
                let asset = asset_from_slug(&market.slug);

                next_ids.insert(market.up_token_id.clone());
                next_map.insert(
                    market.up_token_id.clone(),
                    ActiveToken {
                        asset: asset.clone(),
                        outcome: "UP".to_string(),
                        token_id: market.up_token_id.clone(),
                        slug: market.slug.clone(),
                        timeframe: market.timeframe.clone(),
                        end_time_ms: market.end_time_ms,
                    },
                );

                next_ids.insert(market.down_token_id.clone());
                next_map.insert(
                    market.down_token_id.clone(),
                    ActiveToken {
                        asset: asset.clone(),
                        outcome: "DOWN".to_string(),
                        token_id: market.down_token_id.clone(),
                        slug: market.slug.clone(),
                        timeframe: market.timeframe.clone(),
                        end_time_ms: market.end_time_ms,
                    },
                );
            }

            *active_tokens.write().await = next_map;
            *subscribed.lock().await = next_ids.clone();
            self.manager_stats.write().await.active_tokens = next_ids.len();
        }
    }

    async fn run_ws_loop(
        self: Arc<Self>,
        subscribed: Arc<Mutex<HashSet<String>>>,
        active_tokens: Arc<RwLock<HashMap<String, ActiveToken>>>,
        client: Arc<Mutex<ClobClient>>,
    ) {
        while self.is_running().await {
            match self
                .run_ws_session(&subscribed, &active_tokens, &client)
                .await
            {
                Ok(_) => {}
                Err(err) => {
                    eprintln!("[copylive] ws reconnect: {}", err);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn run_ws_session(
        self: &Arc<Self>,
        subscribed: &Arc<Mutex<HashSet<String>>>,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
        client: &Arc<Mutex<ClobClient>>,
    ) -> Result<()> {
        let initial_ids = self.wait_for_first_subscription(subscribed).await;
        if initial_ids.is_empty() {
            return Ok(());
        }

        let (ws_stream, _) = connect_async(MARKET_WS_URL)
            .await
            .context("connect copylive market websocket")?;
        let (mut ws_write, mut ws_read) = ws_stream.split();
        send_subscribe_all(&mut ws_write, &initial_ids).await?;

        // Bootstrap target positions from recent history (recover state after restart)
        self.bootstrap_all_targets(active_tokens).await;

        // Spawn dedicated pollers for poll_always wallets — they don't share round-robin
        {
            let poll_wallets: Vec<String> = {
                let targets = self.targets.read().await;
                targets.iter()
                    .filter(|(_, t)| t.config.poll_always)
                    .map(|(w, _)| w.clone())
                    .collect()
            };
            for wallet in poll_wallets {
                let this = Arc::clone(self);
                let at = Arc::clone(active_tokens);
                let cl = Arc::clone(client);
                tokio::spawn(async move {
                    let mut tick = interval(Duration::from_millis(API_CONFIRM_POLL_MS));
                    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
                    loop {
                        tick.tick().await;
                        let now = now_ms();
                        let since_ts = {
                            let targets = this.targets.read().await;
                            let Some(t) = targets.get(&wallet) else { break; };
                            if !t.config.poll_always { break; }
                            if now < t.next_api_allowed_ms { continue; }
                            t.last_check_ts
                        };
                        this.run_api_tick_inner(wallet.clone(), since_ts, &at, &cl).await;
                    }
                });
            }
        }

        let session_start = std::time::Instant::now();
        let mut active: HashSet<String> = initial_ids.into_iter().collect();
        let mut heartbeat = interval(Duration::from_secs(WS_HEARTBEAT_SECS));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut sync = interval(Duration::from_millis(WS_SYNC_MS));
        sync.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut api_tick = interval(Duration::from_millis(API_CONFIRM_POLL_MS));
        api_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut settle_tick = interval(Duration::from_millis(SETTLE_CHECK_MS));
        settle_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut cleanup_tick = interval(Duration::from_millis(CLEANUP_INTERVAL_MS));
        cleanup_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let self_arc = Arc::clone(self);
        loop {
            // Force reconnect after WS_MAX_SESSION_SECS to prevent stale connections
            if session_start.elapsed() >= Duration::from_secs(WS_MAX_SESSION_SECS) {
                eprintln!("[copylive] periodic WS reconnect ({}min session)", WS_MAX_SESSION_SECS / 60);
                let _ = ws_write.send(Message::Close(None)).await;
                return Ok(());
            }

            tokio::select! {
                _ = heartbeat.tick() => {
                    if !self.is_running().await {
                        let _ = ws_write.send(Message::Close(None)).await;
                        return Ok(());
                    }
                    ws_write
                        .send(Message::Text("PING".into()))
                        .await
                        .context("copylive ws heartbeat")?;
                }
                _ = sync.tick() => {
                    if !self.is_running().await {
                        let _ = ws_write.send(Message::Close(None)).await;
                        return Ok(());
                    }

                    let desired = subscribed.lock().await.clone();
                    let to_add: Vec<String> = desired.difference(&active).cloned().collect();
                    let to_remove: Vec<String> = active.difference(&desired).cloned().collect();

                    if !to_add.is_empty() {
                        send_subscribe_op(&mut ws_write, "subscribe", &to_add).await?;
                    }
                    if !to_remove.is_empty() {
                        send_subscribe_op(&mut ws_write, "unsubscribe", &to_remove).await?;
                    }
                    active = desired;
                }
                _ = self.api_notify.notified() => {
                    // Immediate trigger: WS signal created a pending entry
                    self.run_api_tick(active_tokens, client).await;
                }
                _ = api_tick.tick() => {
                    // Fallback polling: catch anything missed by notify
                    if !self.is_running().await {
                        let _ = ws_write.send(Message::Close(None)).await;
                        return Ok(());
                    }
                    self.run_api_tick(active_tokens, client).await;
                }
                _ = settle_tick.tick() => {
                    self.check_settlements().await;
                }
                _ = cleanup_tick.tick() => {
                    self.cleanup_stale_data().await;
                    // Spawn sync in background to avoid blocking the hot path
                    let this = Arc::clone(&self_arc);
                    let at = Arc::clone(active_tokens);
                    tokio::spawn(async move {
                        this.sync_all_target_positions(&at).await;
                    });
                }
                maybe_msg = ws_read.next() => {
                    match maybe_msg {
                        Some(Ok(Message::Text(text))) => {
                            let asset_ids = extract_ws_trades(text.as_ref());
                            if !asset_ids.is_empty() {
                                self.handle_ws_assets(asset_ids, active_tokens).await;
                            }
                        }
                        Some(Ok(Message::Binary(_))) => {}
                        Some(Ok(Message::Ping(payload))) => {
                            ws_write.send(Message::Pong(payload)).await.context("copylive ws pong")?;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) => return Ok(()),
                        Some(Ok(Message::Frame(_))) => {}
                        Some(Err(err)) => return Err(err).context("copylive ws read"),
                        None => return Ok(()),
                    }
                }
            }
        }
    }

    async fn wait_for_first_subscription(
        &self,
        subscribed: &Arc<Mutex<HashSet<String>>>,
    ) -> Vec<String> {
        loop {
            if !self.is_running().await {
                return Vec::new();
            }
            let ids: Vec<String> = subscribed.lock().await.iter().cloned().collect();
            if !ids.is_empty() {
                return ids;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn handle_ws_assets(
        &self,
        asset_ids: Vec<String>,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
    ) {
        let now = now_ms();
        let token_map = active_tokens.read().await.clone();
        if token_map.is_empty() {
            return;
        }

        self.manager_stats.write().await.ws_events_total += asset_ids.len() as u64;

        let mut targets = self.targets.write().await;
        for (wallet, target) in targets.iter_mut() {
            prune_pending(target, now);

            for asset_id in &asset_ids {
                let Some(token) = token_map.get(asset_id) else {
                    continue;
                };

                target.stats.ws_signals += 1;
                let left = seconds_left(token.end_time_ms, now);
                if left < target.config.min_time_left_secs {
                    target.stats.skipped_time += 1;
                    if now - target.last_skip_time_log_ms >= API_ERROR_LOG_COOLDOWN_MS {
                        log_cl(
                            wallet,
                            "skip_time",
                            &format!(
                                "SKIP_TIME {} {} {}s left < {}s",
                                token.asset,
                                token.outcome,
                                left,
                                target.config.min_time_left_secs
                            ),
                            json!({
                                "asset": token.asset,
                                "outcome": token.outcome,
                                "slug": token.slug,
                                "token_id": token.token_id,
                                "seconds_left": left,
                                "min_time_left_secs": target.config.min_time_left_secs,
                            }),
                        );
                        target.last_skip_time_log_ms = now;
                    }
                    continue;
                }

                let entry = target.pending.entry(asset_id.clone()).or_insert(PendingSignal {
                    last_seen_ms: now,
                });
                entry.last_seen_ms = now;
            }
        }
        drop(targets);
        // Wake up API checker immediately — don't wait for next tick
        self.api_notify.notify_one();
    }

    async fn run_api_tick(
        self: &Arc<Self>,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
        client: &Arc<Mutex<ClobClient>>,
    ) {
        let now = now_ms();
        let Some((wallet_key, since_ts)) = self.select_api_target(now).await else {
            return;
        };
        self.run_api_tick_inner(wallet_key, since_ts, active_tokens, client).await;
    }

    async fn run_api_tick_inner(
        self: &Arc<Self>,
        wallet_key: String,
        since_ts: i64,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
        client: &Arc<Mutex<ClobClient>>,
    ) {
        let now = now_ms();

        {
            self.manager_stats.write().await.api_checks_total += 1;
            let mut targets = self.targets.write().await;
            if let Some(target) = targets.get_mut(&wallet_key) {
                target.stats.api_checks += 1;
            } else {
                return;
            }
        }

        match self.check_target_trades(&wallet_key, since_ts).await {
            Ok(trades) => {
                let token_map = active_tokens.read().await.clone();
                let mut execs: Vec<PendingExecution> = Vec::new();

                {
                    let mut targets = self.targets.write().await;
                    let Some(target) = targets.get_mut(&wallet_key) else {
                        return;
                    };

                    prune_pending(target, now);
                    target.api_backoff_ms = API_CONFIRM_POLL_MS;
                    target.next_api_allowed_ms = now + API_CONFIRM_POLL_MS as i64;

                    let poll_always = target.config.poll_always;
                    let mut matched_any = false;
                    for trade in trades {
                        target.last_check_ts = target.last_check_ts.max(trade.timestamp_sec);
                        if target.seen_txs.contains(&trade.tx_hash) {
                            continue;
                        }
                        // In poll_always mode: accept any trade in a known market.
                        // In normal mode: only accept trades that had a WS signal (pending).
                        let in_pending = target.pending.contains_key(&trade.token_id);
                        if !poll_always && !in_pending {
                            continue;
                        }

                        matched_any = true;
                        remember_seen(target, trade.tx_hash.clone());
                        target.stats.confirmed += 1;
                        target.pending.remove(&trade.token_id);

                        if let Some(market) = token_map.get(&trade.token_id) {
                            execs.push(PendingExecution {
                                wallet_key: wallet_key.clone(),
                                config: target.config.clone(),
                                market: market.clone(),
                                trade,
                            });
                        }
                    }

                    if !matched_any && !target.pending.is_empty() {
                        target.stats.api_misses += 1;
                    }
                    target.last_check_ts = target.last_check_ts.max(now_secs());
                }

                for exec in execs {
                    self.execute_copy(exec, client).await;
                }
            }
            Err(err) => {
                let detail = err.to_string();
                let is_429 = detail.contains("429");
                let mut should_log = false;
                let mut backoff = API_CONFIRM_POLL_MS;

                {
                    let mut targets = self.targets.write().await;
                    let Some(target) = targets.get_mut(&wallet_key) else {
                        return;
                    };

                    if is_429 {
                        target.stats.api_rate_limits += 1;
                        self.manager_stats.write().await.api_rate_limits_total += 1;
                        target.api_backoff_ms =
                            (target.api_backoff_ms.saturating_mul(2)).min(API_CONFIRM_BACKOFF_MAX_MS);
                        target.next_api_allowed_ms = now + target.api_backoff_ms as i64;
                        backoff = target.api_backoff_ms;
                        should_log = true;
                    } else {
                        target.next_api_allowed_ms = now + API_CONFIRM_POLL_MS as i64;
                        if now - target.last_api_error_log_ms >= API_ERROR_LOG_COOLDOWN_MS {
                            target.last_api_error_log_ms = now;
                            should_log = true;
                        }
                    }
                }

                if should_log {
                    if is_429 {
                        log_cl(
                            &wallet_key,
                            "api_rate_limit",
                            &format!("API rate limit, backoff {}ms", backoff),
                            json!({ "backoff_ms": backoff }),
                        );
                    } else {
                        log_cl(
                            &wallet_key,
                            "api_error",
                            &format!("API check falhou: {}", detail),
                            json!({ "error": detail }),
                        );
                    }
                }
            }
        }
    }

    async fn select_api_target(&self, now: i64) -> Option<(String, i64)> {
        let snapshot: Vec<(String, i64, i64)> = {
            let targets = self.targets.read().await;
            let mut items: Vec<(String, i64, i64)> = targets
                .iter()
                .filter_map(|(wallet, target)| {
                    let has_fresh_pending = target
                        .pending
                        .values()
                        .any(|p| now - p.last_seen_ms <= API_PENDING_TTL_MS);
                    let should_poll = has_fresh_pending || target.config.poll_always;
                    if should_poll && now >= target.next_api_allowed_ms {
                        Some((wallet.clone(), target.last_check_ts, target.next_api_allowed_ms))
                    } else {
                        None
                    }
                })
                .collect();
            items.sort_by(|a, b| a.0.cmp(&b.0));
            items
        };

        if snapshot.is_empty() {
            return None;
        }

        let mut cursor = self.api_cursor.lock().await;
        let idx = *cursor % snapshot.len();
        let item = snapshot[idx].clone();
        *cursor = (idx + 1) % snapshot.len();
        Some((item.0, item.1))
    }

    async fn check_target_trades(&self, wallet: &str, since_ts: i64) -> Result<Vec<TargetTrade>> {
        let start = since_ts.saturating_sub(30).to_string();
        let response = self
            .http
            .get(format!("{}/activity", DATA_API_URL))
            .query(&[
                ("user", wallet),
                ("type", "TRADE"),
                ("start", start.as_str()),
                ("sortBy", "TIMESTAMP"),
                ("sortDirection", "ASC"),
                ("limit", "50"),
            ])
            .send()
            .await
            .context("data-api request failed")?;

        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("data-api {} {}", status, body.trim());
        }

        let items: Vec<ActivityItem> = response
            .json()
            .await
            .context("decode data-api activity")?;

        let mut trades = Vec::new();
        for item in items {
            let Some(tx_hash) = item
                .transaction_hash
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(item.id.as_deref().filter(|s| !s.is_empty()))
                .map(|s| s.to_string())
            else {
                continue;
            };
            let Some(timestamp_ms) = parse_timestamp_ms(&item.timestamp) else {
                continue;
            };
            let timestamp_sec = timestamp_ms / 1_000;
            let Some(token_id) = item.asset.as_deref().filter(|s| !s.is_empty()).map(|s| s.to_string()) else {
                continue;
            };
            let Some(price) = item.price.as_ref().and_then(parse_decimal) else {
                continue;
            };
            let Some(size) = item.size.as_ref().and_then(parse_decimal) else {
                continue;
            };

            let side = item
                .side
                .unwrap_or_else(|| "BUY".to_string())
                .to_ascii_uppercase();
            let usdc = item
                .usdc_size
                .as_ref()
                .and_then(parse_decimal)
                .unwrap_or(price * size);

            trades.push(TargetTrade {
                tx_hash,
                timestamp_sec,
                timestamp_ms,
                side,
                token_id,
                size,
                price,
                usdc,
            });
        }

        Ok(trades)
    }

    async fn record_skip(
        &self,
        wallet: &str,
        kind: SkipKind,
        side: &str,
        exec: &PendingExecution,
        lag_ms: u128,
        result: &str,
        note: &str,
        message: String,
        extra: JsonValue,
    ) {
        let mut targets = self.targets.write().await;
        let Some(target) = targets.get_mut(wallet) else {
            return;
        };

        match kind {
            SkipKind::Price => target.stats.skipped_price += 1,
            SkipKind::Side => target.stats.skipped_side += 1,
            SkipKind::Time => target.stats.skipped_time += 1,
            SkipKind::MaxPosition => target.stats.skipped_max_pos += 1,
        }

        push_history(
            &mut target.stats,
            CopyRecord {
                time: Local::now().format("%H:%M:%S").to_string(),
                side: side.to_string(),
                asset: exec.market.asset.clone(),
                outcome: exec.market.outcome.clone(),
                their_price: exec.trade.price,
                their_size: exec.trade.size,
                our_price: Decimal::ZERO,
                our_shares: Decimal::ZERO,
                our_value: Decimal::ZERO,
                lag_ms,
                note: note.to_string(),
                result: result.to_string(),
            },
        );
        drop(targets);

        log_cl(wallet, "skip", &message, extra);
    }

    async fn prepare_execution_plan(
        &self,
        exec: &PendingExecution,
        time_left: i64,
        lag_before_ms: u128,
    ) -> Option<(ExecutionPlan, String)> {
        let side = exec.trade.side.as_str();
        let (our_before, known_target_before) = {
            let mut targets = self.targets.write().await;
            let Some(target) = targets.get_mut(&exec.wallet_key) else {
                return None;
            };

            // Pre-increment orders_sent here to avoid a separate lock later
            target.stats.orders_sent += 1;

            if side == "BUY" {
                let entry = target
                    .target_positions
                    .entry(exec.trade.token_id.clone())
                    .or_insert(Decimal::ZERO);
                *entry += exec.trade.size;
            }

            (
                target
                    .our_positions
                    .get(&exec.trade.token_id)
                    .map(|p| p.size)
                    .unwrap_or(Decimal::ZERO),
                target
                    .target_positions
                    .get(&exec.trade.token_id)
                    .copied()
                    .unwrap_or(Decimal::ZERO),
            )
        };

        if side == "BUY" {
            if time_left < exec.config.min_time_left_secs {
                self.record_skip(
                    &exec.wallet_key,
                    SkipKind::Time,
                    side,
                    exec,
                    lag_before_ms,
                    &format!("SKIP_TIME {}s", time_left),
                    "",
                    format!(
                        "SKIP {} {} {}s left < {}s",
                        exec.market.asset,
                        exec.market.outcome,
                        time_left,
                        exec.config.min_time_left_secs
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "seconds_left": time_left,
                        "lag_ms": lag_before_ms,
                    }),
                ).await;
                return None;
            }

            if exec.trade.price < exec.config.min_price || exec.trade.price > exec.config.max_price {
                self.record_skip(
                    &exec.wallet_key,
                    SkipKind::Price,
                    side,
                    exec,
                    lag_before_ms,
                    "SKIP_PRICE",
                    "",
                    format!(
                        "SKIP {} {} trade {:.3} fora {:.3}-{:.3}",
                        exec.market.asset,
                        exec.market.outcome,
                        exec.trade.price,
                        exec.config.min_price,
                        exec.config.max_price
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "trade_price": exec.trade.price.to_string(),
                        "lag_ms": lag_before_ms,
                    }),
                ).await;
                return None;
            }

            // Check max_position_per_market limit
            let max_pos = exec.config.max_position_per_market;
            if max_pos > Decimal::ZERO && our_before + exec.config.order_size > max_pos {
                self.record_skip(
                    &exec.wallet_key,
                    SkipKind::MaxPosition,
                    side,
                    exec,
                    lag_before_ms,
                    "SKIP_MAX_POS",
                    "",
                    format!(
                        "SKIP {} {} posicao ${:.2} atingiu limite ${:.2}",
                        exec.market.asset,
                        exec.market.outcome,
                        our_before + exec.config.order_size,
                        max_pos
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "our_position": our_before.to_string(),
                        "order_size": exec.config.order_size.to_string(),
                        "max_position": max_pos.to_string(),
                        "lag_ms": lag_before_ms,
                    }),
                ).await;
                return None;
            }

            // price_cap = max_price configured by user.
            // ask_hint = trader's price + slippage (hint to market_buy_fast_capped for first attempt).
            // This allows copying even when market moved past trader's entry, up to max_price.
            let price_cap = exec.config.max_price.clamp(dec!(0.01), dec!(0.99));
            let ask_hint = (exec.trade.price + exec.config.slippage)
                .min(price_cap)
                .clamp(dec!(0.01), dec!(0.99));
            return Some((
                ExecutionPlan::Buy {
                    price_cap,
                    ask_hint,
                },
                String::new(),
            ));
        }

        if side != "SELL" {
            self.record_skip(
                &exec.wallet_key,
                SkipKind::Side,
                side,
                exec,
                lag_before_ms,
                "SKIP_SIDE",
                "",
                format!(
                    "SKIP {} {} side {}",
                    exec.market.asset,
                    exec.market.outcome,
                    side
                ),
                json!({
                    "side": side,
                    "asset": exec.market.asset,
                    "outcome": exec.market.outcome,
                    "lag_ms": lag_before_ms,
                }),
            ).await;
            return None;
        }

        let (trader_before, trader_after, sell_ratio) =
            if known_target_before > Decimal::ZERO && known_target_before >= exec.trade.size {
                let after = (known_target_before - exec.trade.size).max(Decimal::ZERO);
                let ratio = (exec.trade.size / known_target_before).clamp(Decimal::ZERO, Decimal::ONE);
                (known_target_before, after, ratio)
            } else {
                // Position unknown — assume full exit (no HTTP to avoid latency)
                (exec.trade.size, Decimal::ZERO, Decimal::ONE)
            };

        {
            let mut targets = self.targets.write().await;
            let Some(target) = targets.get_mut(&exec.wallet_key) else {
                return None;
            };
            target
                .target_positions
                .insert(exec.trade.token_id.clone(), trader_after);
        }

        let note = format!(
            "{} of trader ({}/{})",
            pct_label(sell_ratio),
            exec.trade.size.round_dp(4),
            trader_before.round_dp(4)
        );

        if time_left < exec.config.min_time_left_secs {
            self.record_skip(
                &exec.wallet_key,
                SkipKind::Time,
                side,
                exec,
                lag_before_ms,
                &format!("SKIP_TIME {}s", time_left),
                &note,
                format!(
                    "SKIP SELL {} {} {}s left < {}s",
                    exec.market.asset,
                    exec.market.outcome,
                    time_left,
                    exec.config.min_time_left_secs
                ),
                json!({
                    "side": side,
                    "asset": exec.market.asset,
                    "outcome": exec.market.outcome,
                    "seconds_left": time_left,
                    "sell_ratio": sell_ratio.to_string(),
                    "lag_ms": lag_before_ms,
                }),
            ).await;
            return None;
        }

        if our_before <= Decimal::ZERO {
            self.record_skip(
                &exec.wallet_key,
                SkipKind::Side,
                side,
                exec,
                lag_before_ms,
                "SKIP_NO_POS",
                &note,
                format!(
                    "SKIP SELL {} {} sem posicao local | trader {}",
                    exec.market.asset,
                    exec.market.outcome,
                    pct_label(sell_ratio)
                ),
                json!({
                    "side": side,
                    "asset": exec.market.asset,
                    "outcome": exec.market.outcome,
                    "sell_ratio": sell_ratio.to_string(),
                    "lag_ms": lag_before_ms,
                }),
            ).await;
            return None;
        }

        let shares = if sell_ratio >= dec!(0.9995) {
            round_shares(our_before)
        } else {
            round_shares(our_before * sell_ratio)
        };
        if shares <= Decimal::ZERO {
            self.record_skip(
                &exec.wallet_key,
                SkipKind::Side,
                side,
                exec,
                lag_before_ms,
                "SKIP_TINY",
                &note,
                format!(
                    "SKIP SELL {} {} tamanho muito pequeno",
                    exec.market.asset,
                    exec.market.outcome
                ),
                json!({
                    "side": side,
                    "asset": exec.market.asset,
                    "outcome": exec.market.outcome,
                    "sell_ratio": sell_ratio.to_string(),
                    "lag_ms": lag_before_ms,
                }),
            ).await;
            return None;
        }

        Some((
            ExecutionPlan::Sell {
                shares,
                bid_hint: exec.trade.price.clamp(dec!(0.01), dec!(0.99)),
                trader_before,
                trader_after,
                sell_ratio,
                our_before,
            },
            note,
        ))
    }

    async fn execute_copy(
        &self,
        exec: PendingExecution,
        client: &Arc<Mutex<ClobClient>>,
    ) {
        self.execute_copy_inner(exec, client).await;
    }

    async fn execute_copy_inner(
        &self,
        mut exec: PendingExecution,
        client: &Arc<Mutex<ClobClient>>,
    ) {
        // Apply scale factor: override order_size with trader's USDC * scale
        if exec.config.scale > Decimal::ZERO && exec.trade.usdc > Decimal::ZERO {
            let scaled = (exec.trade.usdc * exec.config.scale)
                .round_dp(2)
                .max(dec!(1));
            exec.config.order_size = scaled;
        }

        let now = now_ms();
        let time_left = seconds_left(exec.market.end_time_ms, now);
        let lag_before_ms = (now - exec.trade.timestamp_ms).max(0) as u128;
        let side = exec.trade.side.clone();

        let Some((plan, note)) = self
            .prepare_execution_plan(&exec, time_left, lag_before_ms)
            .await
        else {
            return;
        };

        match &plan {
            ExecutionPlan::Buy { price_cap, .. } => {
                log_cl(
                    &exec.wallet_key,
                    "copy_buy",
                    &format!(
                        "{} {} {} | dele {:.3}x{} | nosso ${} cap {:.3} | {}ms",
                        ansi("BUY", "1;36"),
                        exec.market.asset,
                        exec.market.outcome,
                        exec.trade.price,
                        exec.trade.size.round_dp(0),
                        exec.config.order_size.round_dp(2),
                        price_cap,
                        lag_before_ms
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "trade_price": exec.trade.price.to_string(),
                        "trade_size": exec.trade.size.to_string(),
                        "order_size": exec.config.order_size.to_string(),
                        "price_cap": price_cap.to_string(),
                        "lag_ms": lag_before_ms,
                    }),
                );
            }
            ExecutionPlan::Sell {
                shares,
                trader_before,
                trader_after,
                sell_ratio,
                ..
            } => {
                log_cl(
                    &exec.wallet_key,
                    "copy_sell",
                    &format!(
                        "{} {} {} | dele {} ({:.3}x{}) | nosso {}sh | {}ms",
                        ansi("SELL", "1;35"),
                        exec.market.asset,
                        exec.market.outcome,
                        pct_label(*sell_ratio),
                        exec.trade.price,
                        exec.trade.size.round_dp(0),
                        shares.round_dp(2),
                        lag_before_ms
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "trade_price": exec.trade.price.to_string(),
                        "trade_size": exec.trade.size.to_string(),
                        "shares": shares.to_string(),
                        "sell_ratio": sell_ratio.to_string(),
                        "trader_before": trader_before.to_string(),
                        "trader_after": trader_after.to_string(),
                        "lag_ms": lag_before_ms,
                    }),
                );
            }
        }

        let response = {
            let mut lock = client.lock().await;
            match &plan {
                ExecutionPlan::Buy {
                    price_cap,
                    ask_hint,
                } => {
                    lock.market_buy_fast_capped(
                        &exec.trade.token_id,
                        exec.config.order_size,
                        Some(*ask_hint),
                        Some(*price_cap),
                    )
                    .await
                }
                ExecutionPlan::Sell {
                    shares,
                    bid_hint,
                    ..
                } => {
                    lock.market_sell_fast(&exec.trade.token_id, *shares, Some(*bid_hint))
                        .await
                }
            }
        };

        let fill_lag_ms = (now_ms() - exec.trade.timestamp_ms).max(0) as u128;
        let now_local = Local::now().format("%H:%M:%S").to_string();
        let mut targets = self.targets.write().await;
        let Some(target) = targets.get_mut(&exec.wallet_key) else {
            return;
        };

        match response {
            Ok(resp) => {
                let our_price = resp.fill_price.unwrap_or(exec.trade.price);
                let our_value = round_money(resp.filled_usdc.unwrap_or(exec.config.order_size));
                let our_shares = round_shares(resp.filled_shares.unwrap_or_else(|| {
                    if let ExecutionPlan::Sell { shares, .. } = &plan {
                        *shares
                    } else if our_price > Decimal::ZERO {
                        our_value / our_price
                    } else {
                        Decimal::ZERO
                    }
                }));

                let mut final_note = note.clone();
                match &plan {
                    ExecutionPlan::Buy { .. } => {
                        target.stats.total_bought_usdc += our_value;
                        add_position(
                            &mut target.our_positions,
                            &exec.trade.token_id,
                            our_price,
                            our_shares,
                            &exec.market.asset,
                            &exec.market.outcome,
                            exec.market.end_time_ms,
                        );
                    }
                    ExecutionPlan::Sell { .. } => {
                        target.stats.total_sold_usdc += our_value;
                        let (_sold, realized) = realize_sell(
                            &mut target.our_positions,
                            &exec.trade.token_id,
                            our_price,
                            our_shares,
                        );
                        if let Some(pnl) = realized {
                            target.stats.realized_pnl += pnl;
                            if pnl > Decimal::ZERO {
                                target.stats.wins += 1;
                            } else if pnl < Decimal::ZERO {
                                target.stats.losses += 1;
                            } else {
                                target.stats.breakeven += 1;
                            }
                            let pnl_note = format!("pnl ${}", pnl.round_dp(2));
                            final_note = if final_note.is_empty() {
                                pnl_note
                            } else {
                                format!("{} | {}", final_note, pnl_note)
                            };
                        }
                    }
                }
                target.stats.orders_filled += 1;

                push_history(
                    &mut target.stats,
                    CopyRecord {
                        time: now_local,
                        side: side.clone(),
                        asset: exec.market.asset.clone(),
                        outcome: exec.market.outcome.clone(),
                        their_price: exec.trade.price,
                        their_size: exec.trade.size,
                        our_price,
                        our_shares,
                        our_value,
                        lag_ms: fill_lag_ms,
                        note: final_note.clone(),
                        result: "FILLED".to_string(),
                    },
                );

                let side_c = match side.as_str() {
                    "BUY"  => ansi("BUY", "1;36"),
                    "SELL" => ansi("SELL", "1;35"),
                    _      => side.clone(),
                };
                let pnl_part = if final_note.is_empty() {
                    String::new()
                } else {
                    format!(" | {}", final_note)
                };
                log_cl(
                    &exec.wallet_key,
                    "filled",
                    &format!(
                        "{} {} {} {:.3}x{} ${} | {}ms{}",
                        ansi("FILLED", "1;32"),
                        side_c,
                        exec.market.asset,
                        our_price,
                        our_shares.round_dp(0),
                        our_value.round_dp(2),
                        fill_lag_ms,
                        pnl_part
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "our_price": our_price.to_string(),
                        "our_shares": our_shares.to_string(),
                        "our_value": our_value.to_string(),
                        "lag_ms": fill_lag_ms,
                        "note": final_note,
                        "status": resp.status,
                        "order_id": resp.order_id,
                    }),
                );
            }
            Err(err) => {
                target.stats.orders_failed += 1;
                let detail = err.to_string();
                push_history(
                    &mut target.stats,
                    CopyRecord {
                        time: now_local,
                        side: side.clone(),
                        asset: exec.market.asset.clone(),
                        outcome: exec.market.outcome.clone(),
                        their_price: exec.trade.price,
                        their_size: exec.trade.size,
                        our_price: Decimal::ZERO,
                        our_shares: Decimal::ZERO,
                        our_value: Decimal::ZERO,
                        lag_ms: fill_lag_ms,
                        note: note.clone(),
                        result: "FAILED".to_string(),
                    },
                );

                let side_c2 = match side.as_str() {
                    "BUY"  => ansi("BUY", "1;36"),
                    "SELL" => ansi("SELL", "1;35"),
                    _      => side.clone(),
                };
                log_cl(
                    &exec.wallet_key,
                    "failed",
                    &format!(
                        "{} {} {} {} | {}ms | {}",
                        ansi("FAILED", "1;31"),
                        side_c2,
                        exec.market.asset,
                        exec.market.outcome,
                        fill_lag_ms,
                        detail
                    ),
                    json!({
                        "side": side,
                        "asset": exec.market.asset,
                        "outcome": exec.market.outcome,
                        "lag_ms": fill_lag_ms,
                        "note": note,
                        "error": detail,
                    }),
                );
            }
        }
    }

    // ── Bootstrap & Sync: reconstruct target_positions from API history ──

    /// Fetch recent trades for a wallet and compute net position per token.
    /// Only includes tokens that are in the active_tokens map (current markets).
    async fn fetch_wallet_positions(
        &self,
        wallet: &str,
        active_token_ids: &HashSet<String>,
    ) -> HashMap<String, Decimal> {
        let mut positions: HashMap<String, Decimal> = HashMap::new();

        let resp = match self
            .http
            .get(format!("{}/activity", DATA_API_URL))
            .query(&[
                ("user", wallet),
                ("type", "TRADE"),
                ("limit", "200"),
                ("sortBy", "TIMESTAMP"),
                ("sortDirection", "DESC"),
            ])
            .send()
            .await
        {
            Ok(r) => r,
            Err(_) => return positions,
        };

        if !resp.status().is_success() {
            return positions;
        }

        let items: Vec<ActivityItem> = match resp.json().await {
            Ok(v) => v,
            Err(_) => return positions,
        };

        for item in items {
            let Some(token_id) = item
                .asset
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
            else {
                continue;
            };

            // Only track tokens in active markets
            if !active_token_ids.contains(&token_id) {
                continue;
            }

            let Some(size) = item.size.as_ref().and_then(parse_decimal) else {
                continue;
            };

            let side = item
                .side
                .as_deref()
                .unwrap_or("BUY")
                .to_ascii_uppercase();

            let entry = positions.entry(token_id).or_insert(Decimal::ZERO);
            match side.as_str() {
                "BUY" => *entry += size,
                "SELL" => *entry -= size,
                _ => {}
            }
        }

        // Only keep positive net positions (trader is holding)
        positions.retain(|_, v| *v > Decimal::ZERO);
        positions
    }

    /// Bootstrap target_positions for all wallets from recent trade history.
    /// Called on WS session start to recover state after restart.
    async fn bootstrap_all_targets(
        &self,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
    ) {
        let token_map = active_tokens.read().await;
        let active_ids: HashSet<String> = token_map.keys().cloned().collect();
        drop(token_map);

        if active_ids.is_empty() {
            return;
        }

        let wallets: Vec<String> = {
            self.targets.read().await.keys().cloned().collect()
        };

        for wallet in &wallets {
            let net_positions = self.fetch_wallet_positions(wallet, &active_ids).await;
            let count = net_positions.len();

            if count > 0 {
                let mut targets = self.targets.write().await;
                if let Some(target) = targets.get_mut(wallet) {
                    for (token_id, shares) in &net_positions {
                        // Only set if we don't already have a tracked position
                        // (avoid overwriting data from live BUYs we already confirmed)
                        target
                            .target_positions
                            .entry(token_id.clone())
                            .or_insert(*shares);
                    }
                }
            }

            log_cl(
                wallet,
                "bootstrap",
                &format!(
                    "bootstrapped {} target position(s) from API history",
                    count
                ),
                json!({ "positions": count }),
            );

            // Small delay between wallets to avoid rate limiting
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Periodic sync: re-fetch target positions and correct drift.
    /// Uses insert-or-update (not overwrite) to avoid clobbering live data.
    async fn sync_all_target_positions(
        &self,
        active_tokens: &Arc<RwLock<HashMap<String, ActiveToken>>>,
    ) {
        let token_map = active_tokens.read().await;
        let active_ids: HashSet<String> = token_map.keys().cloned().collect();
        drop(token_map);

        if active_ids.is_empty() {
            return;
        }

        let wallets: Vec<String> = {
            self.targets.read().await.keys().cloned().collect()
        };

        for wallet in &wallets {
            let net_positions = self.fetch_wallet_positions(wallet, &active_ids).await;

            if !net_positions.is_empty() {
                let mut targets = self.targets.write().await;
                if let Some(target) = targets.get_mut(wallet) {
                    for (token_id, api_shares) in &net_positions {
                        let current = target
                            .target_positions
                            .get(token_id)
                            .copied()
                            .unwrap_or(Decimal::ZERO);

                        // If API shows more shares than we track, the trader bought
                        // shares we missed — update to API value
                        if *api_shares > current {
                            target
                                .target_positions
                                .insert(token_id.clone(), *api_shares);
                        }
                    }
                }
            }

            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // ── Cleanup: remove stale data to prevent memory/connection leaks ────

    async fn cleanup_stale_data(&self) {
        let now = now_ms();
        let mut targets = self.targets.write().await;
        for (_wallet, target) in targets.iter_mut() {
            // Collect token_ids that have a known end_time (from our_positions)
            let active_tokens: HashSet<String> = target.our_positions.keys().cloned().collect();

            // Remove target_positions entries for tokens we no longer hold
            // and that are zero or tokens not in active set
            let before = target.target_positions.len();
            target.target_positions.retain(|token_id, size| {
                // Keep if we still have a position in this token
                if active_tokens.contains(token_id) {
                    return true;
                }
                // Keep if non-zero and recent (might be tracking for sell ratio)
                // But if it's zero or negative, remove it
                *size > Decimal::ZERO
            });

            // Also remove our_positions that expired long ago but weren't settled
            // (safety net — settlement should handle this, but just in case)
            target.our_positions.retain(|_token_id, pos| {
                if pos.end_time_ms > 0 && now > pos.end_time_ms + SETTLE_GIVEUP_MS + TARGET_POS_EXPIRE_MS {
                    false // way past expiry, remove
                } else {
                    true
                }
            });

            // Prune pending signals
            prune_pending(target, now);

            // Shrink hashmaps if they over-allocated
            let after = target.target_positions.len();
            if before > after + 10 {
                target.target_positions.shrink_to(after + 8);
            }
            if target.seen_txs.capacity() > target.seen_txs.len() * 4 + 64 {
                target.seen_txs.shrink_to(target.seen_txs.len() + 32);
            }
        }
    }

    // ── Settlement: check expired positions and resolve PnL ──────────────

    async fn check_settlements(&self) {
        let now = now_ms();
        let mut to_check: Vec<(String, String, PositionTrack)> = Vec::new();

        {
            let targets = self.targets.read().await;
            for (wallet, target) in targets.iter() {
                for (token_id, pos) in &target.our_positions {
                    if pos.end_time_ms > 0 && now > pos.end_time_ms + SETTLE_DELAY_MS {
                        to_check.push((wallet.clone(), token_id.clone(), pos.clone()));
                    }
                }
            }
        }

        let mut http_checks = 0usize;
        for (wallet, token_id, pos) in to_check {
            // Give up after SETTLE_GIVEUP_MS — mark as unknown
            if now > pos.end_time_ms + SETTLE_GIVEUP_MS {
                self.settle_position(&wallet, &token_id, &pos, None).await;
                continue;
            }

            // Rate-limit HTTP settlement checks to avoid flooding
            if http_checks >= SETTLE_MAX_PER_TICK {
                break;
            }
            http_checks += 1;

            // HTTP check: get best bid from CLOB book
            match self.fetch_settlement_bid(&token_id).await {
                Some(bid) if bid >= dec!(0.85) => {
                    // Won — token settled at ~$1
                    self.settle_position(&wallet, &token_id, &pos, Some(true)).await;
                }
                Some(bid) if bid <= dec!(0.15) => {
                    // Lost — token settled at ~$0
                    self.settle_position(&wallet, &token_id, &pos, Some(false)).await;
                }
                _ => {} // Not resolved yet or couldn't check — try later
            }
        }
    }

    async fn fetch_settlement_bid(&self, token_id: &str) -> Option<Decimal> {
        let resp = self.http
            .get(format!("{}/book", CLOB_BASE))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .ok()?;
        let body: JsonValue = resp.json().await.ok()?;
        // best bid = highest price in bids array
        body.get("bids")
            .and_then(|v| v.as_array())
            .and_then(|bids| {
                bids.iter()
                    .filter_map(|b| {
                        b.get("price")
                            .and_then(|p| p.as_str())
                            .and_then(|s| s.parse::<Decimal>().ok())
                    })
                    .max()
            })
    }

    async fn settle_position(
        &self,
        wallet: &str,
        token_id: &str,
        pos: &PositionTrack,
        won: Option<bool>,
    ) {
        let settle_price = match won {
            Some(true)  => Decimal::ONE,
            Some(false) => Decimal::ZERO,
            None        => Decimal::ZERO, // unknown = assume loss
        };
        let revenue = pos.size * settle_price;
        let cost = pos.size * pos.avg_price;
        let pnl = revenue - cost;

        let mut targets = self.targets.write().await;
        let Some(target) = targets.get_mut(wallet) else { return; };

        target.our_positions.remove(token_id);
        target.target_positions.remove(token_id);  // also clean trader position tracking
        target.stats.realized_pnl += pnl;
        target.stats.total_sold_usdc += revenue;
        match won {
            Some(true)  => target.stats.wins += 1,
            Some(false) => target.stats.losses += 1,
            None        => target.stats.losses += 1,
        }

        let result_str = match won {
            Some(true)  => "WON",
            Some(false) => "LOST",
            None        => "LOST",
        };

        push_history(
            &mut target.stats,
            CopyRecord {
                time: Local::now().format("%H:%M:%S").to_string(),
                side: "SETTLE".to_string(),
                asset: pos.asset.clone(),
                outcome: pos.outcome.clone(),
                their_price: settle_price,
                their_size: pos.size,
                our_price: pos.avg_price,
                our_shares: pos.size,
                our_value: revenue,
                lag_ms: 0,
                note: format!("pnl ${}", pnl.round_dp(2)),
                result: result_str.to_string(),
            },
        );

        drop(targets);

        let (event, label, color) = match won {
            Some(true)  => ("settle_win", "GANHOU", "1;32"),
            Some(false) => ("settle_loss", "PERDEU", "1;31"),
            None        => ("settle_unknown", "PERDEU?", "1;33"),
        };

        log_cl(
            wallet,
            event,
            &format!(
                "{} {} {} | {}sh @{:.3} -> ${} | pnl {}",
                ansi(label, color),
                pos.asset,
                pos.outcome,
                pos.size.round_dp(0),
                pos.avg_price,
                revenue.round_dp(2),
                ansi(
                    &format!("${}", pnl.round_dp(2)),
                    if pnl >= Decimal::ZERO { "1;32" } else { "1;31" },
                ),
            ),
            json!({
                "asset": pos.asset,
                "outcome": pos.outcome,
                "size": pos.size.to_string(),
                "avg_price": pos.avg_price.to_string(),
                "revenue": revenue.to_string(),
                "pnl": pnl.to_string(),
                "won": won,
                "settle_price": settle_price.to_string(),
            }),
        );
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
        .context("copylive initial subscribe")?;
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
        .with_context(|| format!("copylive subscribe op={op}"))?;
    Ok(())
}

fn extract_ws_trades(text: &str) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("PONG") {
        return Vec::new();
    }

    let Ok(parsed) = serde_json::from_str::<JsonValue>(trimmed) else {
        return Vec::new();
    };

    let mut ids = Vec::new();
    match parsed {
        JsonValue::Array(events) => {
            for ev in events {
                collect_ws_asset_ids(&ev, &mut ids);
            }
        }
        JsonValue::Object(_) => collect_ws_asset_ids(&parsed, &mut ids),
        _ => {}
    }
    let mut seen = HashSet::new();
    ids.retain(|id| seen.insert(id.clone()));
    ids
}

fn collect_ws_asset_ids(event: &JsonValue, out: &mut Vec<String>) {
    let event_type = event
        .get("event_type")
        .and_then(|v| v.as_str())
        .unwrap_or_default();

    match event_type {
        "price_change" => {
            if let Some(changes) = event.get("price_changes").and_then(|v| v.as_array()) {
                for change in changes {
                    let has_trade_hint =
                        change.get("price").is_some() || change.get("side").is_some();
                    if has_trade_hint {
                        if let Some(asset_id) = change.get("asset_id").and_then(|v| v.as_str()) {
                            out.push(asset_id.to_string());
                        }
                    }
                }
            } else if let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) {
                let has_trade_hint = event.get("price").is_some() || event.get("side").is_some();
                if has_trade_hint {
                    out.push(asset_id.to_string());
                }
            }
        }
        "last_trade_price" => {
            if let Some(asset_id) = event.get("asset_id").and_then(|v| v.as_str()) {
                out.push(asset_id.to_string());
            }
        }
        _ => {}
    }
}
