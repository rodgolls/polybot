/// Binance BTC/USDT price oracle — polls REST every 2 seconds.
/// Keeps a 60-second price history to detect significant drops.
///
/// Also provides a WebSocket-based real-time ticker (`AssetTicker` / `BtcTicker`)
/// that streams individual trades from Binance and keeps 300s of history.

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{info, warn};

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use tokio_tungstenite::tungstenite::Message;

// ─── REST-based oracle (unchanged) ─────────────────────────────────────────

const BINANCE_PRICE_URL: &str = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT";
const POLL_SECS: u64 = 2;
const HISTORY_SECS: u64 = 60;

#[derive(Debug, Clone)]
struct PricePoint {
    price: f64,
    at: Instant,
}

#[derive(Debug, Default)]
struct OracleState {
    history: Vec<PricePoint>,  // recent prices, newest last
}

impl OracleState {
    fn push(&mut self, price: f64) {
        let now = Instant::now();
        self.history.push(PricePoint { price, at: now });
        // drop entries older than HISTORY_SECS + buffer
        let cutoff = Duration::from_secs(HISTORY_SECS + 10);
        self.history.retain(|p| now.duration_since(p.at) < cutoff);
    }

    fn current(&self) -> Option<f64> {
        self.history.last().map(|p| p.price)
    }

    /// Returns the price from approximately `secs` seconds ago (closest match).
    fn price_ago(&self, secs: u64) -> Option<f64> {
        let target = Duration::from_secs(secs);
        self.history.iter().min_by_key(|p| {
            let age = Instant::now().duration_since(p.at);
            let diff = if age > target { age - target } else { target - age };
            diff.as_millis()
        }).map(|p| p.price)
    }
}

/// Shared handle to the BTC oracle. Clone freely — it's Arc-backed.
#[derive(Clone)]
pub struct BtcOracle {
    state: Arc<RwLock<OracleState>>,
}

impl BtcOracle {
    /// Spawn the background polling task and return the oracle handle.
    pub async fn start() -> Arc<Self> {
        let oracle = Arc::new(BtcOracle {
            state: Arc::new(RwLock::new(OracleState::default())),
        });

        let oracle_bg = Arc::clone(&oracle);
        tokio::spawn(async move {
            oracle_bg.run_poll_loop().await;
        });

        oracle
    }

    async fn run_poll_loop(&self) {
        let http = match reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
        {
            Ok(c) => c,
            Err(e) => { warn!("oracle: failed to build HTTP client: {}", e); return; }
        };

        let mut ticker = tokio::time::interval(Duration::from_secs(POLL_SECS));
        loop {
            ticker.tick().await;
            match self.fetch_price(&http).await {
                Ok(price) => {
                    self.state.write().await.push(price);
                }
                Err(e) => {
                    warn!("oracle: fetch failed: {}", e);
                }
            }
        }
    }

    async fn fetch_price(&self, http: &reqwest::Client) -> anyhow::Result<f64> {
        #[derive(serde::Deserialize)]
        struct BinancePrice { price: String }

        let resp: BinancePrice = http
            .get(BINANCE_PRICE_URL)
            .send()
            .await?
            .json()
            .await?;

        Ok(resp.price.parse()?)
    }

    /// Current BTC price, or None if no data yet.
    pub async fn current_price(&self) -> Option<f64> {
        self.state.read().await.current()
    }

    /// True if BTC has NOT dropped more than `max_drop_pct` (e.g. 0.3 = 0.3%)
    /// over the last 60 seconds. Returns true if insufficient data (safe default).
    pub async fn is_stable(&self, max_drop_pct: f64) -> bool {
        let state = self.state.read().await;
        let current = match state.current() {
            Some(p) => p,
            None => return true,  // no data → don't abort
        };
        let old = match state.price_ago(HISTORY_SECS) {
            Some(p) => p,
            None => return true,  // too new → don't abort
        };

        if old == 0.0 { return true; }
        let change_pct = (current - old) / old * 100.0;
        // stable = price hasn't dropped more than threshold
        change_pct > -(max_drop_pct)
    }
}

// ─── WebSocket-based real-time ticker ──────────────────────────────────────

const TICKER_HISTORY_SECS: i64 = 1800; // 30 min for trend detection
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const PRUNE_INTERVAL: Duration = Duration::from_secs(10);

/// Binance trade message from the <symbol>@trade stream.
#[derive(serde::Deserialize)]
struct BinanceTrade {
    /// Trade price as string
    p: String,
    /// Trade time (unix ms)
    #[serde(rename = "T")]
    trade_time: i64,
}

/// Real-time ticker backed by a Binance WebSocket trade stream.
///
/// Stores the latest price and a rolling history of
/// `(unix_ms, price)` pairs. Auto-reconnects on disconnect.
pub struct AssetTicker {
    symbol: String,
    label: String,
    price: Arc<RwLock<Option<Decimal>>>,
    history: Arc<RwLock<Vec<(i64, Decimal)>>>,
}

/// Backward-compatible alias.
pub type BtcTicker = AssetTicker;

impl AssetTicker {
    /// Create a new ticker for the given Binance symbol (e.g. "btcusdt", "ethusdt").
    /// `label` is used in log messages (e.g. "BTC", "ETH").
    /// Not yet connected — call `start()` to spawn the WS loop.
    pub fn new(symbol: &str, label: &str) -> Arc<Self> {
        Arc::new(Self {
            symbol: symbol.to_ascii_lowercase(),
            label: label.to_owned(),
            price: Arc::new(RwLock::new(None)),
            history: Arc::new(RwLock::new(Vec::with_capacity(4096))),
        })
    }

    /// Build the WebSocket URL for this symbol.
    fn ws_url(&self) -> String {
        format!("wss://stream.binance.com:9443/ws/{}@trade", self.symbol)
    }

    /// Latest trade price, or `None` if no trade received yet.
    pub fn latest(&self) -> Option<Decimal> {
        // Use try_read to avoid blocking; fall back to None if locked.
        self.price.try_read().ok().and_then(|g| *g)
    }

    /// Price approximately `ms_ago` milliseconds in the past (finds the closest entry).
    pub fn price_at(&self, ms_ago: i64) -> Option<Decimal> {
        let hist = self.history.try_read().ok()?;
        if hist.is_empty() {
            return None;
        }
        let now_ms = chrono::Utc::now().timestamp_millis();
        let target = now_ms - ms_ago;
        hist.iter()
            .min_by_key(|(ts, _)| (ts - target).unsigned_abs())
            .map(|(_, p)| *p)
    }

    /// Percentage change from price at `since_ms` (unix timestamp ms) to now.
    ///
    /// Returns `Some((now - old) / old * 100)` or `None` if data is missing.
    pub fn pct_change_since(&self, since_ms: i64) -> Option<Decimal> {
        let hist = self.history.try_read().ok()?;
        if hist.is_empty() {
            return None;
        }

        let now_price = (*self.price.try_read().ok()?)?;

        // Find the entry closest to since_ms
        let old_price = hist
            .iter()
            .min_by_key(|(ts, _)| (ts - since_ms).unsigned_abs())
            .map(|(_, p)| *p)?;

        if old_price.is_zero() {
            return None;
        }

        Some((now_price - old_price) / old_price * Decimal::ONE_HUNDRED)
    }

    /// Price trend over the last `secs` seconds.
    /// Returns the % change (positive = BTC going up, negative = going down).
    /// Returns `None` if not enough history.
    pub fn trend(&self, secs: u64) -> Option<Decimal> {
        let since_ms = chrono::Utc::now().timestamp_millis() - (secs as i64 * 1000);
        self.pct_change_since(since_ms)
    }

    /// Number of Binance trades observed in the last `secs` seconds.
    /// Returns `None` when history is unavailable.
    pub fn trade_count_last_secs(&self, secs: u64) -> Option<usize> {
        let hist = self.history.try_read().ok()?;
        if hist.is_empty() {
            return None;
        }
        let cutoff = chrono::Utc::now().timestamp_millis() - (secs as i64 * 1000);
        Some(hist.iter().filter(|(ts, _)| *ts >= cutoff).count())
    }

    /// Spawn the WebSocket connection loop. Returns a `JoinHandle` that runs
    /// indefinitely (reconnects on error).
    pub fn start(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let ticker = Arc::clone(self);
        tokio::spawn(async move {
            // Spawn a background pruner so we don't grow unbounded.
            let prune_hist = Arc::clone(&ticker.history);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(PRUNE_INTERVAL);
                loop {
                    interval.tick().await;
                    prune_history(&prune_hist, TICKER_HISTORY_SECS).await;
                }
            });

            // Main reconnect loop
            loop {
                if let Err(e) = ticker.ws_loop().await {
                    warn!("{}_ticker: ws disconnected: {e}", ticker.label);
                }
                warn!("{}_ticker: reconnecting in {}s …", ticker.label, RECONNECT_DELAY.as_secs());
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        })
    }

    /// Single WebSocket session. Returns Err when the connection drops.
    async fn ws_loop(&self) -> anyhow::Result<()> {
        let url = self.ws_url();
        let (ws, _resp) = tokio_tungstenite::connect_async(&url).await?;
        info!("{}_ticker: connected to Binance trade stream", self.label);

        let (mut sink, mut stream) = ws.split();

        while let Some(msg) = stream.next().await {
            let msg = msg?;
            match msg {
                Message::Text(txt) => {
                    self.handle_text(&txt).await;
                }
                Message::Ping(payload) => {
                    sink.send(Message::Pong(payload)).await?;
                }
                Message::Close(_) => {
                    warn!("{}_ticker: server sent Close frame", self.label);
                    break;
                }
                _ => {} // Binary, Pong, Frame — ignore
            }
        }

        anyhow::bail!("stream ended")
    }

    /// Parse a trade JSON and update price + history.
    async fn handle_text(&self, txt: &str) {
        let trade: BinanceTrade = match serde_json::from_str(txt) {
            Ok(t) => t,
            Err(e) => {
                warn!("{}_ticker: bad json: {e}", self.label);
                return;
            }
        };

        let price: Decimal = match trade.p.parse() {
            Ok(p) => p,
            Err(e) => {
                warn!("{}_ticker: bad price '{}': {e}", self.label, trade.p);
                return;
            }
        };

        // Update latest price
        *self.price.write().await = Some(price);

        // Append to history
        self.history.write().await.push((trade.trade_time, price));
    }
}

/// Remove entries older than `max_age_secs` from history.
async fn prune_history(history: &RwLock<Vec<(i64, Decimal)>>, max_age_secs: i64) {
    let cutoff = chrono::Utc::now().timestamp_millis() - max_age_secs * 1000;
    let mut hist = history.write().await;
    hist.retain(|(ts, _)| *ts >= cutoff);
}
