use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;


// ─── Auth ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiCredentials {
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub address: String,
}

// ─── Orders ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn as_u8(&self) -> u8 {
        match self {
            Side::Buy => 0,
            Side::Sell => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderType {
    Gtc,  // Good-Till-Cancelled
    Fok,  // Fill-or-Kill (market orders)
    Gtd,  // Good-Till-Date
}

impl OrderType {
    pub fn as_str(&self) -> &'static str {
        match self {
            OrderType::Gtc => "GTC",
            OrderType::Fok => "FOK",
            OrderType::Gtd => "GTD",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureType {
    Eoa = 0,
    PolyProxy = 1,
    PolyGnosisSafe = 2,
}

/// Raw EIP-712 order fields (before API serialization)
#[derive(Debug, Clone)]
pub struct OrderFields {
    pub salt: u64,
    pub maker: String,   // 0x... address
    pub signer: String,  // 0x... address
    pub taker: String,   // always 0x000...000 for public orders
    pub token_id: String,
    pub maker_amount: u64,  // MWEI (10^6)
    pub taker_amount: u64,  // MWEI (10^6)
    pub expiration: u64,
    pub nonce: u64,
    pub fee_rate_bps: u32,
    pub side: Side,
    pub signature_type: SignatureType,
}

/// Signed order ready for API submission
/// salt and signatureType are JSON integers (not strings) — matches Python SignedOrder.dict()
#[derive(Debug, Clone, Serialize)]
pub struct SignedOrder {
    pub salt: u64,
    pub maker: String,
    pub signer: String,
    pub taker: String,
    #[serde(rename = "tokenId")]
    pub token_id: String,
    #[serde(rename = "makerAmount")]
    pub maker_amount: String,
    #[serde(rename = "takerAmount")]
    pub taker_amount: String,
    pub expiration: String,
    pub nonce: String,
    #[serde(rename = "feeRateBps")]
    pub fee_rate_bps: String,
    pub side: String,  // "BUY" or "SELL"
    #[serde(rename = "signatureType")]
    pub signature_type: u8,
    pub signature: String,  // 0x-prefixed hex
}

/// Request body for POST /order
/// py-clob-client: order_to_json(order, owner=api_key, orderType)
#[derive(Debug, Serialize)]
pub struct PostOrderRequest {
    pub order: SignedOrder,
    pub owner: String,      // API key — required by Polymarket CLOB
    #[serde(rename = "orderType")]
    pub order_type: String,
}

/// Response from POST /order
#[derive(Debug, Deserialize)]
pub struct OrderResponse {
    #[serde(rename = "orderID")]
    pub order_id: Option<String>,
    pub status: Option<String>,
    pub success: Option<bool>,
    #[serde(rename = "errorMsg")]
    pub error_msg: Option<String>,
    /// Price at which the order was actually placed (set by market_buy_fast/market_sell_fast).
    #[serde(skip)]
    pub fill_price: Option<Decimal>,
    /// Executed notional in USDC (best-effort in client helpers).
    #[serde(skip)]
    pub filled_usdc: Option<Decimal>,
    /// Executed shares (best-effort in client helpers).
    #[serde(skip)]
    pub filled_shares: Option<Decimal>,
}

// ─── Market Data ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct OrderBookLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderBook {
    pub asset_id: String,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

impl OrderBook {
    /// Best ask price (lowest ask = market buy price)
    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks
            .iter()
            .filter_map(|l| l.price.parse::<Decimal>().ok())
            .reduce(Decimal::min)
    }

    /// Best bid price (highest bid = market sell price)
    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids
            .iter()
            .filter_map(|l| l.price.parse::<Decimal>().ok())
            .reduce(Decimal::max)
    }

    pub fn mid(&self) -> Option<Decimal> {
        let ask = self.best_ask()?;
        let bid = self.best_bid()?;
        Some((ask + bid) / Decimal::from(2))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceResponse {
    pub price: String,
}

// ─── Positions ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Position {
    pub outcome: String,   // "YES" / "NO" or UP/DOWN
    pub size: Decimal,     // shares
    pub entry_price: Decimal,
    pub asset: String,     // friendly name (btc, eth, etc.)
    pub token_id: String,  // Polymarket token ID
}

impl Position {
    pub fn pnl(&self, current_price: Decimal) -> Decimal {
        (current_price - self.entry_price) * self.size
    }

    pub fn pnl_pct(&self, current_price: Decimal) -> Decimal {
        if self.entry_price.is_zero() {
            return Decimal::ZERO;
        }
        (current_price - self.entry_price) / self.entry_price * Decimal::from(100)
    }
}

// ─── Stops ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum StopKind {
    StopLoss,
    TakeProfit,
    TrailingStop { trail_amount: Decimal, peak: Decimal },
}

#[derive(Debug, Clone)]
pub struct StopEntry {
    pub id: u64,
    pub kind: StopKind,
    pub token_id: String,
    pub asset: String,
    pub outcome: String,
    pub size: Decimal,
    pub trigger: Decimal,  // price level to trigger at
}

// ─── BTC Binary Market ─────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Market {
    pub condition_id: String,
    pub slug: String,
    pub question: String,
    pub up_token_id: String,
    pub down_token_id: String,
    pub end_time_ms: i64,   // unix millis
    pub timeframe: String,  // "5m" or "15m"
}

// ─── Price Cache ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default)]
pub struct MarketPrice {
    pub token_id: String,
    pub bid: Decimal,   // best bid (sell price)
    pub ask: Decimal,   // best ask (buy price)
    pub mid: Decimal,
    pub last_trade: Option<Decimal>,
    pub updated_at: u64,  // unix ms
}

pub type PriceMap = Arc<RwLock<HashMap<String, MarketPrice>>>;

pub fn new_price_map() -> PriceMap {
    Arc::new(RwLock::new(HashMap::new()))
}

// ─── Config ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Config {
    pub private_key: String,
    pub funder: Option<String>,     // If set → POLY_PROXY sig type
    pub api_key: Option<String>,    // L2 credentials (derived on first run)
    pub api_secret: Option<String>,
    pub api_passphrase: Option<String>,
    pub chain_id: u64,
    pub clob_url: String,
    pub paper_trading: bool,
}

impl Config {
    pub fn signature_type(&self) -> SignatureType {
        if self.funder.is_some() {
            SignatureType::PolyProxy
        } else {
            SignatureType::Eoa
        }
    }
}

// ─── WebSocket Messages ────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum WsMarketEvent {
    Book(WsBookSnapshot),
    PriceChange(WsPriceChange),
    LastTradePrice(WsLastTradePrice),
    BestBidAsk(WsBestBidAsk),
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
pub struct WsBookSnapshot {
    pub asset_id: String,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

#[derive(Debug, Deserialize)]
pub struct WsPriceChange {
    pub asset_id: String,
    pub changes: Vec<PriceChangeEntry>,
}

#[derive(Debug, Deserialize)]
pub struct PriceChangeEntry {
    pub price: String,
    pub size: String,
    pub side: String,  // "BUY" or "SELL"
}

#[derive(Debug, Deserialize)]
pub struct WsLastTradePrice {
    pub asset_id: String,
    pub price: String,
}

#[derive(Debug, Deserialize)]
pub struct WsBestBidAsk {
    pub asset_id: String,
    pub bid_price: String,
    pub ask_price: String,
}
