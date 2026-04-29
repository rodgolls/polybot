/// Polymarket CLOB HTTP client
///
/// Wraps all REST API calls with Level-2 authentication.
/// Handles order placement, cancellation, and market data queries.

use anyhow::{Context, Result, anyhow, bail};
use alloy::primitives::Address;
use reqwest::Client;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Monotonic counter for unique paper-trade order IDs.
static PAPER_SEQ: AtomicU32 = AtomicU32::new(1);
use alloy::signers::local::PrivateKeySigner;
use rand::Rng;
use tracing::{info, warn};

use crate::auth::{sign_order, sign_clob_auth, l2_headers};
use crate::types::{
    ApiCredentials, Config, OrderBook, OrderFields, OrderResponse, OrderType,
    PostOrderRequest, Side, SignatureType, SignedOrder,
};

pub const CLOB_URL: &str = "https://clob.polymarket.com";
pub const DATA_API_URL: &str = "https://data-api.polymarket.com";
pub const TAKER_ADDRESS: &str = "0x0000000000000000000000000000000000000000";
pub const DEFAULT_FEE_BPS: u32 = 100;
pub const DEFAULT_TICK_SIZE: &str = "0.01";

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn random_salt() -> u64 {
    // Keep salt within JSON's safe integer range to avoid backend parsing issues.
    const MAX_SAFE_JSON_INT: u64 = 9_007_199_254_740_991;
    rand::thread_rng().gen_range(1..=MAX_SAFE_JSON_INT)
}

// â”€â”€â”€ CLOB Client â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

pub struct ClobClient {
    http: Client,
    pub config: Config,
    pub signer: PrivateKeySigner,
    pub creds: Option<ApiCredentials>,
    fee_rate_cache: HashMap<String, u32>,
    tick_size_cache: HashMap<String, String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FillState {
    Live,
    Filled,
    Closed,
}

impl ClobClient {
    pub fn new(config: Config) -> Result<Self> {
        let mut config = config;
        if let Some(funder) = config.funder.as_deref() {
            config.funder = Some(
                normalize_address(funder).context("invalid FUNDER address")?
            );
        }

        let signer = config
            .private_key
            .parse::<PrivateKeySigner>()
            .context("invalid private key")?;

        let creds = if config.api_key.is_some() && config.api_secret.is_some() {
            // POLY_ADDRESS = EOA always (py-clob-client: signer.address() never uses funder)
            Some(ApiCredentials {
                api_key: config.api_key.clone().unwrap(),
                api_secret: config.api_secret.clone().unwrap(),
                api_passphrase: config.api_passphrase.clone().unwrap_or_default(),
                address: signer.address().to_checksum(None),
            })
        } else {
            None
        };

        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .connect_timeout(std::time::Duration::from_secs(5))
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(10)
            .tcp_nodelay(true)
            .build()?;

        Ok(Self {
            http,
            config,
            signer,
            creds,
            fee_rate_cache: HashMap::new(),
            tick_size_cache: HashMap::new(),
        })
    }

    /// Create an independent ClobClient clone with its own HTTP connection pool.
    /// Shares credentials and cached metadata but doesn't share the connection pool,
    /// so multiple assets can place orders concurrently without mutex contention.
    pub fn clone_fresh(&self) -> Result<Self> {
        let signer = self.config
            .private_key
            .parse::<PrivateKeySigner>()
            .context("clone_fresh: invalid private key")?;

        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(8))
            .connect_timeout(std::time::Duration::from_secs(3))
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(10)
            .tcp_nodelay(true)
            .build()?;

        Ok(Self {
            http,
            config: self.config.clone(),
            signer,
            creds: self.creds.clone(),
            fee_rate_cache: self.fee_rate_cache.clone(),
            tick_size_cache: self.tick_size_cache.clone(),
        })
    }

    pub fn address(&self) -> String {
        self.signer.address().to_checksum(None)
    }

    /// Trading wallet used by Polymarket:
    /// - FUNDER/proxy when configured
    /// - otherwise signer EOA
    pub fn trader_address(&self) -> String {
        self.config
            .funder
            .clone()
            .unwrap_or_else(|| self.address())
    }

    /// Derive Level-2 API credentials from the private key.
    /// Mirrors py-clob-client: tries POST /auth/api-key (create) first,
    /// then falls back to GET /auth/derive-api-key (get existing).
    pub async fn derive_api_key(&mut self) -> Result<ApiCredentials> {
        let chain_id = self.config.chain_id;
        let (address, timestamp, signature) =
            sign_clob_auth(&self.signer, chain_id, 0)?;
        // POLY_ADDRESS = EOA always (same address used for both L1 and L2)

        // Python py-clob-client always sends Content-Type: application/json
        let l1_headers = [
            ("POLY_ADDRESS",   address.as_str()),
            ("POLY_SIGNATURE", signature.as_str()),
            ("POLY_TIMESTAMP", timestamp.as_str()),
            ("POLY_NONCE",     "0"),
            ("Content-Type",   "application/json"),
            ("Accept",         "*/*"),
        ];

        // â”€â”€ Attempt 1: POST /auth/api-key (create new key) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
        let post_resp = self
            .http
            .post(format!("{}/auth/api-key", CLOB_URL))
            .headers(build_headers(&l1_headers)?)
            .send()
            .await
            .context("POST /auth/api-key")?;

        if post_resp.status().is_success() {
            let body: Value = post_resp.json().await.context("decode api-key response")?;
            return self.store_creds(parse_api_creds(&body, &address)?);
        }

        let post_status = post_resp.status();
        let post_body: Value = post_resp.json().await.unwrap_or_default();

        // â”€â”€ Attempt 2: GET /auth/derive-api-key (existing key) â”€â”€â”€â”€â”€â”€
        let get_resp = self
            .http
            .get(format!("{}/auth/derive-api-key", CLOB_URL))
            .headers(build_headers(&l1_headers)?)
            .send()
            .await
            .context("GET /auth/derive-api-key")?;

        let status2 = get_resp.status();
        let body2: Value = get_resp.json().await.context("decode derive-api-key response")?;

        if !status2.is_success() {
            bail!("POST {post_status}: {post_body} | GET {status2}: {body2}");
        }

        self.store_creds(parse_api_creds(&body2, &address)?)
    }

    fn store_creds(&mut self, creds: ApiCredentials) -> Result<ApiCredentials> {
        info!("API credentials obtained for {}", creds.address);
        self.creds = Some(creds.clone());
        Ok(creds)
    }

    /// Ensure we have valid API credentials; derive them if missing.
    pub async fn ensure_creds(&mut self) -> Result<ApiCredentials> {
        if let Some(c) = &self.creds {
            return Ok(c.clone());
        }
        self.derive_api_key().await
    }

    // â”€â”€â”€ Market Data (no auth required) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    /// Fetch the orderbook for a given token ID.
    pub async fn get_orderbook(&self, token_id: &str) -> Result<OrderBook> {
        let resp = self
            .http
            .get(format!("{}/book", CLOB_URL))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .context("get orderbook")?;

        let ob: OrderBook = resp.json().await.context("decode orderbook")?;
        Ok(ob)
    }

    /// Get the market buy price (best ask) for a token.
    pub async fn buy_price(&self, token_id: &str) -> Result<Decimal> {
        let ob = self.get_orderbook(token_id).await?;
        ob.best_ask().context("no asks in orderbook")
    }

    /// Get the market sell price (best bid) for a token.
    pub async fn sell_price(&self, token_id: &str) -> Result<Decimal> {
        let ob = self.get_orderbook(token_id).await?;
        ob.best_bid().context("no bids in orderbook")
    }

    /// Get mid price for a token.
    pub async fn mid_price(&self, token_id: &str) -> Result<Decimal> {
        let ob = self.get_orderbook(token_id).await?;
        ob.mid().context("cannot compute mid price")
    }

    /// Get fee rate (bps) required by the token's market.
    /// Polymarket may reject orders with a mismatched feeRateBps.
    pub async fn fee_rate_bps(&self, token_id: &str) -> Result<u32> {
        let resp = self
            .http
            .get(format!("{}/fee-rate", CLOB_URL))
            .timeout(Duration::from_millis(1_500))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .context("get fee-rate")?;

        let v: Value = resp.json().await.context("decode fee-rate")?;
        let fee = v["base_fee"]
            .as_u64()
            .or_else(|| v["base_fee"].as_str().and_then(|s| s.parse::<u64>().ok()))
            .unwrap_or(DEFAULT_FEE_BPS as u64);

        Ok(fee as u32)
    }

    /// Get minimum tick size required by the token's market.
    pub async fn tick_size(&self, token_id: &str) -> Result<String> {
        let resp = self
            .http
            .get(format!("{}/tick-size", CLOB_URL))
            .timeout(Duration::from_millis(1_500))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .context("get tick-size")?;

        let v: Value = resp.json().await.context("decode tick-size")?;
        let raw = v["minimum_tick_size"]
            .as_str()
            .map(|s| s.to_string())
            .or_else(|| v["minimum_tick_size"].as_f64().map(|f| f.to_string()))
            .or_else(|| v["tick_size"].as_str().map(|s| s.to_string()))
            .or_else(|| v["tick_size"].as_f64().map(|f| f.to_string()))
            .context("missing minimum_tick_size in tick-size response")?;

        Ok(raw)
    }

    pub async fn get_fee_rate_bps_cached(&mut self, token_id: &str) -> Result<u32> {
        if let Some(v) = self.fee_rate_cache.get(token_id).copied() {
            return Ok(v);
        }
        let v = match self.fee_rate_bps(token_id).await {
            Ok(v) => v,
            Err(e) => {
                warn!(
                    "fee-rate fetch failed for token={} ({}), fallback={}",
                    &token_id[..token_id.len().min(12)],
                    e,
                    DEFAULT_FEE_BPS
                );
                DEFAULT_FEE_BPS
            }
        };
        self.fee_rate_cache.insert(token_id.to_string(), v);
        Ok(v)
    }

    async fn get_tick_size_cached(&mut self, token_id: &str) -> Result<String> {
        if let Some(v) = self.tick_size_cache.get(token_id) {
            return Ok(v.clone());
        }
        let v = match self.tick_size(token_id).await {
            Ok(v) => v,
            Err(e) => {
                warn!(
                    "tick-size fetch failed for token={} ({}), fallback={}",
                    &token_id[..token_id.len().min(12)],
                    e,
                    DEFAULT_TICK_SIZE
                );
                DEFAULT_TICK_SIZE.to_string()
            }
        };
        self.tick_size_cache.insert(token_id.to_string(), v.clone());
        Ok(v)
    }

    /// Best-effort warmup for fee/tick metadata to speed first order on a token.
    pub async fn warm_order_metadata(&mut self, token_id: &str) {
        let _ = self.get_fee_rate_bps_cached(token_id).await;
        let _ = self.get_tick_size_cached(token_id).await;
    }

    /// Pre-warm fee/tick metadata for two tokens concurrently.
    /// Fires up to 4 HTTP calls in parallel instead of 4 sequential ones.
    pub async fn warm_order_metadata_pair(&mut self, token_a: &str, token_b: &str) {
        let need_fee_a = !self.fee_rate_cache.contains_key(token_a);
        let need_tick_a = !self.tick_size_cache.contains_key(token_a);
        let need_fee_b = !self.fee_rate_cache.contains_key(token_b);
        let need_tick_b = !self.tick_size_cache.contains_key(token_b);

        if !need_fee_a && !need_tick_a && !need_fee_b && !need_tick_b {
            return;
        }

        let http = self.http.clone();
        let h = &http;

        let fa = async {
            if !need_fee_a { return None; }
            let resp = h.get(format!("{}/fee-rate", CLOB_URL))
                .timeout(Duration::from_millis(1_500))
                .query(&[("token_id", token_a)])
                .send().await.ok()?;
            let v: Value = resp.json().await.ok()?;
            Some(v["base_fee"].as_u64()
                .or_else(|| v["base_fee"].as_str().and_then(|s| s.parse::<u64>().ok()))
                .unwrap_or(DEFAULT_FEE_BPS as u64) as u32)
        };

        let ta = async {
            if !need_tick_a { return None; }
            let resp = h.get(format!("{}/tick-size", CLOB_URL))
                .timeout(Duration::from_millis(1_500))
                .query(&[("token_id", token_a)])
                .send().await.ok()?;
            let v: Value = resp.json().await.ok()?;
            v["minimum_tick_size"].as_str().map(|s| s.to_string())
                .or_else(|| v["minimum_tick_size"].as_f64().map(|f| f.to_string()))
                .or_else(|| v["tick_size"].as_str().map(|s| s.to_string()))
                .or_else(|| v["tick_size"].as_f64().map(|f| f.to_string()))
        };

        let fb = async {
            if !need_fee_b { return None; }
            let resp = h.get(format!("{}/fee-rate", CLOB_URL))
                .timeout(Duration::from_millis(1_500))
                .query(&[("token_id", token_b)])
                .send().await.ok()?;
            let v: Value = resp.json().await.ok()?;
            Some(v["base_fee"].as_u64()
                .or_else(|| v["base_fee"].as_str().and_then(|s| s.parse::<u64>().ok()))
                .unwrap_or(DEFAULT_FEE_BPS as u64) as u32)
        };

        let tb = async {
            if !need_tick_b { return None; }
            let resp = h.get(format!("{}/tick-size", CLOB_URL))
                .timeout(Duration::from_millis(1_500))
                .query(&[("token_id", token_b)])
                .send().await.ok()?;
            let v: Value = resp.json().await.ok()?;
            v["minimum_tick_size"].as_str().map(|s| s.to_string())
                .or_else(|| v["minimum_tick_size"].as_f64().map(|f| f.to_string()))
                .or_else(|| v["tick_size"].as_str().map(|s| s.to_string()))
                .or_else(|| v["tick_size"].as_f64().map(|f| f.to_string()))
        };

        let (fa_r, ta_r, fb_r, tb_r) = tokio::join!(fa, ta, fb, tb);

        if let Some(f) = fa_r { self.fee_rate_cache.insert(token_a.to_string(), f); }
        if let Some(t) = ta_r { self.tick_size_cache.insert(token_a.to_string(), t); }
        if let Some(f) = fb_r { self.fee_rate_cache.insert(token_b.to_string(), f); }
        if let Some(t) = tb_r { self.tick_size_cache.insert(token_b.to_string(), t); }

        // Pre-warm TCP connection to /order endpoint — keeps pool alive so
        // the first real POST doesn't pay TCP+TLS handshake (~100-200ms).
        let _ = self.http
            .head(format!("{}/order", CLOB_URL))
            .timeout(Duration::from_millis(1_000))
            .send()
            .await;
    }

    /// Returns the minimum bid price needed to immediately sell `shares`
    /// using current visible depth. `None` means visible depth is insufficient.
    async fn sell_floor_price_for_size(
        &self,
        token_id: &str,
        shares: Decimal,
    ) -> Result<Option<Decimal>> {
        let target = round_down(shares, 4);
        if target <= Decimal::ZERO {
            return Ok(None);
        }

        let ob = self.get_orderbook(token_id).await?;
        let mut bids: Vec<(Decimal, Decimal)> = ob
            .bids
            .iter()
            .filter_map(|lvl| {
                let p = lvl.price.parse::<Decimal>().ok()?;
                let s = lvl.size.parse::<Decimal>().ok()?;
                if p <= Decimal::ZERO || s <= Decimal::ZERO {
                    return None;
                }
                Some((p, s))
            })
            .collect();

        if bids.is_empty() {
            return Ok(None);
        }

        bids.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

        let mut cum = Decimal::ZERO;
        for (price, size) in bids {
            cum += size;
            if cum >= target {
                return Ok(Some(price));
            }
        }

        Ok(None)
    }

    /// Get the USDC balance + allowance.
    pub async fn balance_allowance(&self) -> Result<Value> {
        let creds = self.creds.as_ref().context("no API credentials")?;
        let path = "/balance-allowance";
        let headers = l2_headers(creds, "GET", path, "")?;

        // When FUNDER (POLY_PROXY) is set, pass signature_type=1 so the API
        // returns the proxy wallet's balance, not the EOA's balance.
        let sig_type = if self.config.funder.is_some() { 1u8 } else { 0u8 };
        let url = format!(
            "{}/balance-allowance?asset_type=COLLATERAL&signature_type={}",
            CLOB_URL, sig_type
        );
        let mut req = self.http.get(url);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("balance-allowance")?;
        let body: Value = resp.json().await?;
        Ok(body)
    }

    // â”€â”€â”€ Order Execution â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    /// Build, sign and post a limit order.
    pub async fn limit_order(
        &mut self,
        token_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        order_type: OrderType,
    ) -> Result<OrderResponse> {
        self.ensure_creds().await?;

        if self.config.paper_trading {
            let filled_usdc = round_down(price * size, 2);
            info!(
                "[PAPER] {} {} @ {} x {} shares",
                match side { Side::Buy => "BUY", Side::Sell => "SELL" },
                token_id,
                price,
                size
            );
            return Ok(OrderResponse {
                order_id: Some("PAPER-00000000".to_string()),
                status: Some("live".to_string()),
                success: Some(true),
                error_msg: None,
                fill_price: Some(price),
                filled_usdc: Some(filled_usdc),
                filled_shares: Some(size),
            });
        }

        let fee_rate_bps = self.get_fee_rate_bps_cached(token_id).await?;
        self.limit_order_with_fee_rate(token_id, side, price, size, order_type, fee_rate_bps)
            .await
    }

    pub async fn limit_order_with_fee_rate(
        &mut self,
        token_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        order_type: OrderType,
        fee_rate_bps: u32,
    ) -> Result<OrderResponse> {
        let fields = if order_type == OrderType::Fok && side == Side::Buy {
            // FOK BUY: maker (USDC) max 2 dp, taker (shares) max 4 dp.
            let tick = self.get_tick_size_cached(token_id).await?;
            let round = round_config_for_tick(&tick);
            let (_norm_price, norm_size, norm_usdc) =
                normalize_fok_buy_amounts(price, size, round.price_dp)?;
            self.build_fields_with_amounts(
                token_id,
                side,
                to_mwei(norm_usdc),
                to_mwei(norm_size),
                fee_rate_bps,
            )?
        } else if order_type == OrderType::Fok && side == Side::Sell {
            // FOK SELL: maker (shares) max 2 dp, taker (USDC) max 4 dp.
            let tick = self.get_tick_size_cached(token_id).await?;
            let round = round_config_for_tick(&tick);
            let (_norm_price, norm_size, norm_usdc) =
                normalize_fok_sell_amounts(price, size, round.price_dp)?;
            self.build_fields_with_amounts(
                token_id,
                side,
                to_mwei(norm_size),
                to_mwei(norm_usdc),
                fee_rate_bps,
            )?
        } else {
            self.build_limit_fields(token_id, side, price, size, fee_rate_bps)?
        };
        self.post_order(fields, order_type).await
    }

    /// Market buy with fast fallback ladder for better fill probability.
    ///
    /// `ask_hint` can come from WS cache to avoid one REST call and reduce latency.
    pub async fn market_buy_fast(
        &mut self,
        token_id: &str,
        dollars: Decimal,
        ask_hint: Option<Decimal>,
    ) -> Result<OrderResponse> {
        self.market_buy_fast_capped(token_id, dollars, ask_hint, None).await
    }

    /// Market buy with optional price cap — rejects if real price > cap.
    pub async fn market_buy_fast_capped(
        &mut self,
        token_id: &str,
        dollars: Decimal,
        ask_hint: Option<Decimal>,
        price_cap: Option<Decimal>,
    ) -> Result<OrderResponse> {
        self.ensure_creds().await?;
        anyhow::ensure!(dollars > Decimal::ZERO, "market buy dollars must be > 0");

        if self.config.paper_trading {
            let paper_ask = ask_hint.unwrap_or(Decimal::new(50, 2));
            // Simulate ~1% slippage + taker fee for realistic paper results
            let slipped = (paper_ask * Decimal::new(101, 2)).min(Decimal::new(99, 2));
            let filled_usdc = round_down(dollars, 2);
            let filled_shares = if slipped > Decimal::ZERO {
                round_down(filled_usdc / slipped, 4)
            } else {
                Decimal::ZERO
            };
            let seq = PAPER_SEQ.fetch_add(1, Ordering::Relaxed);
            info!("[PAPER] MARKET BUY ${:.2} of {} fill@{:.3}", dollars, &token_id[..token_id.len().min(12)], slipped);
            return Ok(OrderResponse {
                order_id: Some(format!("PAPER-{:08x}", seq)),
                status: Some("live".to_string()),
                success: Some(true),
                error_msg: None,
                fill_price: Some(slipped),
                filled_usdc: Some(filled_usdc),
                filled_shares: Some(filled_shares),
            });
        }

        let t0 = Instant::now();
        let mut fee_rate_bps = self.get_fee_rate_bps_cached(token_id).await?;
        let tick = self.get_tick_size_cached(token_id).await?;
        let t_meta = t0.elapsed().as_millis();
        let round = round_config_for_tick(&tick);

        let p_min = Decimal::new(1, 2);   // 0.01
        let p_max = Decimal::new(99, 2);  // 0.99

        // If a hint is provided (e.g., from copylive trade price), trust it for speed.
        // Only fetch fresh price when no hint is available or on retry.
        let base_ask = if let Some(hint) = ask_hint {
            hint
        } else {
            self.buy_price(token_id).await
                .context("no price available for FOK buy")?
        }.clamp(p_min, p_max);
        let base_ask = round_normal(base_ask, round.price_dp);

        // Enforce price cap — reject if real ask exceeds max allowed price
        if let Some(cap) = price_cap {
            if base_ask > cap {
                anyhow::bail!("price {:.3} exceeds cap {:.3}", base_ask, cap);
            }
        }

        let usdc_budget = round_down(dollars, round.size_dp);
        anyhow::ensure!(usdc_budget > Decimal::ZERO, "market buy amount too small after rounding");

        // Fresh price: first attempt at ask+0.01 (small buffer for latency).
        // Second attempt +0.03 as fallback. Fresh HTTP price makes 3rd attempt unnecessary.
        let slips = [
            Decimal::new(1, 2),   // +0.01
            Decimal::new(3, 2),   // +0.03
        ];

        let effective_max = match price_cap {
            Some(cap) => (cap + Decimal::new(2, 2)).min(p_max), // allow +0.02 above cap for slippage
            None => p_max,
        };

        for (i, slip) in slips.iter().enumerate() {
            let price = (base_ask + *slip).min(effective_max);
            let raw_size = usdc_budget / price;
            let (_norm_price, norm_size, norm_usdc) =
                normalize_fok_buy_amounts(price, raw_size, round.price_dp)?;

            let fields = self.build_fields_with_amounts(
                token_id,
                Side::Buy,
                to_mwei(norm_usdc),
                to_mwei(norm_size),
                fee_rate_bps,
            )?;

            let t_pre = t0.elapsed().as_millis();
            match self.post_order(fields, OrderType::Fok).await {
                Ok(mut resp) => {
                    println!(
                        "    [TIMING] meta={}ms post={}ms TOTAL={}ms @{:.3}",
                        t_meta, t0.elapsed().as_millis() - t_pre, t0.elapsed().as_millis(), price
                    );
                    resp.fill_price = Some(price);
                    resp.filled_usdc = Some(norm_usdc);
                    resp.filled_shares = Some(norm_size);
                    return Ok(resp);
                }
                Err(e) => {
                    let detail = e.to_string();
                    if let Some(required_fee) = extract_required_taker_fee_bps(&detail) {
                        warn!("market buy fee-rate refresh -> {} bps", required_fee);
                        fee_rate_bps = required_fee;
                        self.fee_rate_cache.insert(token_id.to_string(), required_fee);
                        continue;
                    }
                    let retryable = is_retryable_market_sell_error(&detail);
                    if !retryable || i + 1 == slips.len() {
                        return Err(e);
                    }
                    // No sleep between retries — speed is priority
                }
            }
        }

        Err(anyhow!("market buy failed after retries"))
    }

    /// Market buy: spends `dollars` using fast ladder execution.
    pub async fn market_buy(
        &mut self,
        token_id: &str,
        dollars: Decimal,
    ) -> Result<OrderResponse> {
        self.market_buy_fast(token_id, dollars, None).await
    }

    /// Smart buy: tries limit orders first for better fill price, falls back to FOK.
    ///
    /// Steps:
    /// 1. Post GTC limit BUY at mid price → wait up to 1.5s for fill
    /// 2. Not filled → cancel, post GTC limit at ask-1tick → wait up to 1s
    /// 3. Not filled → cancel, fallback to FOK market buy (existing behavior)
    pub async fn market_buy_smart(
        &mut self,
        token_id: &str,
        dollars: Decimal,
        ask_hint: Option<Decimal>,
        bid_hint: Option<Decimal>,
    ) -> Result<OrderResponse> {
        self.ensure_creds().await?;
        anyhow::ensure!(dollars > Decimal::ZERO, "buy dollars must be > 0");

        let tick = self.get_tick_size_cached(token_id).await?;
        let round = round_config_for_tick(&tick);
        let tick_dec = tick
            .parse::<Decimal>()
            .ok()
            .filter(|v| *v > Decimal::ZERO && *v < Decimal::ONE)
            .unwrap_or(Decimal::new(1, 2));
        let p_min = tick_dec;
        let p_max = Decimal::ONE - tick_dec;

        let ask = match ask_hint {
            Some(a) if a > Decimal::ZERO => a,
            _ => self.buy_price(token_id).await?,
        }
        .clamp(p_min, p_max);

        let bid = match bid_hint {
            Some(b) if b > Decimal::ZERO => b,
            _ => self.sell_price(token_id).await.unwrap_or(ask - tick_dec),
        }
        .clamp(p_min, p_max);

        let requested_usdc = round_down(dollars, 2);
        anyhow::ensure!(requested_usdc > Decimal::ZERO, "buy dollars too small after rounding");

        if self.config.paper_trading {
            // Paper: deterministic mixed execution (mid + ask-1tick + taker fallback).
            // This is less optimistic than always filling 100% at mid.
            let mid = ((ask + bid) / Decimal::from(2))
                .round_dp(round.price_dp)
                .clamp(p_min, p_max);
            let aggressive = (ask - tick_dec)
                .round_dp(round.price_dp)
                .clamp(p_min, p_max);
            let taker = (ask * Decimal::new(101, 2))
                .round_dp(round.price_dp)
                .clamp(p_min, p_max);

            let spread = (ask - bid).max(Decimal::ZERO);
            let mid_ratio = if spread <= Decimal::new(1, 2) {
                Decimal::new(70, 2)
            } else if spread <= Decimal::new(2, 2) {
                Decimal::new(55, 2)
            } else {
                Decimal::new(35, 2)
            };
            let ask_ratio = if spread <= Decimal::new(1, 2) {
                Decimal::new(80, 2)
            } else if spread <= Decimal::new(2, 2) {
                Decimal::new(65, 2)
            } else {
                Decimal::new(50, 2)
            };

            let mut rem_usdc = requested_usdc;
            let mid_budget = round_down(rem_usdc * mid_ratio, 2).min(rem_usdc);
            rem_usdc -= mid_budget;
            let ask_budget = round_down(rem_usdc * ask_ratio, 2).min(rem_usdc);
            rem_usdc -= ask_budget;
            let fok_budget = rem_usdc;

            let mid_shares = if mid_budget > Decimal::ZERO { round_down(mid_budget / mid, 4) } else { Decimal::ZERO };
            let ask_shares = if ask_budget > Decimal::ZERO { round_down(ask_budget / aggressive, 4) } else { Decimal::ZERO };
            let fok_shares = if fok_budget > Decimal::ZERO { round_down(fok_budget / taker, 4) } else { Decimal::ZERO };

            let mid_usdc = round_down(mid_shares * mid, 2);
            let ask_usdc = round_down(ask_shares * aggressive, 2);
            let fok_usdc = round_down(fok_shares * taker, 2);

            let filled_usdc = mid_usdc + ask_usdc + fok_usdc;
            let filled_shares = mid_shares + ask_shares + fok_shares;
            anyhow::ensure!(filled_shares > Decimal::ZERO, "paper smart buy produced no fill");
            let avg = (filled_usdc / filled_shares).round_dp(round.price_dp).clamp(p_min, p_max);
            let fully_filled = filled_usdc + Decimal::new(1, 2) >= requested_usdc;
            let status = smart_buy_status(mid_usdc, ask_usdc, fok_usdc, fully_filled);

            let seq = PAPER_SEQ.fetch_add(1, Ordering::Relaxed);
            info!(
                "[PAPER][SMARTBUY] token={} req=${:.2} ask={:.3} bid={:.3} fill@{:.3} method={} legs[mid=${:.2},ask=${:.2},fok=${:.2}]",
                &token_id[..token_id.len().min(12)],
                requested_usdc,
                ask,
                bid,
                avg,
                status,
                mid_usdc,
                ask_usdc,
                fok_usdc,
            );
            return Ok(OrderResponse {
                order_id: Some(format!("PAPER-{:08x}", seq)),
                status: Some(status),
                success: Some(fully_filled),
                error_msg: None,
                fill_price: Some(avg),
                filled_usdc: Some(filled_usdc),
                filled_shares: Some(filled_shares),
            });
        }

        let t0 = Instant::now();
        let fee_rate_bps = self.get_fee_rate_bps_cached(token_id).await?;
        let mut filled_usdc = Decimal::ZERO;
        let mut filled_shares = Decimal::ZERO;
        let mut mid_exec_usdc = Decimal::ZERO;
        let mut ask_exec_usdc = Decimal::ZERO;
        let mut fok_exec_usdc = Decimal::ZERO;

        let spread = (ask - bid).max(Decimal::ZERO);
        let tag = &token_id[..token_id.len().min(12)];
        println!(
            "    [SMART] ${:.2} | bid={:.3} ask={:.3} spread={:.3} tick={}",
            requested_usdc, bid, ask, spread, tick_dec
        );

        // Helper: try a GTC limit step, cancel after timeout, return filled shares
        // Steps use SHORT timeouts to minimize latency
        async fn try_limit_step(
            client: &mut ClobClient,
            token_id: &str,
            side: Side,
            price: Decimal,
            size: Decimal,
            fee_rate_bps: u32,
            wait_ms: u64,
        ) -> (Decimal, Decimal) {
            // shares=0, usdc=0 on failure
            let zero = (Decimal::ZERO, Decimal::ZERO);
            let resp = match client
                .limit_order_with_fee_rate(token_id, side, price, size, OrderType::Gtc, fee_rate_bps)
                .await
            {
                Ok(r) => r,
                Err(_) => return zero,
            };
            let oid = match &resp.order_id {
                Some(id) => id.clone(),
                None => return zero,
            };

            // Wait for fill with short timeout
            let (state, matched) = client.wait_for_fill_state(&oid, wait_ms).await;
            if state == FillState::Filled && matched > Decimal::ZERO {
                let sh = matched.min(size);
                return (sh, round_down(sh * price, 4));
            }

            // ALWAYS cancel — don't leave GTC orders alive
            let _ = client.cancel_order(&oid).await;
            // Brief wait for cancel to propagate + check final matched
            tokio::time::sleep(Duration::from_millis(150)).await;
            let final_matched = if let Ok(order) = client.get_order(&oid).await {
                matched.max(matched_shares_from_order(&order))
            } else {
                matched
            };

            if final_matched > Decimal::ZERO {
                let sh = final_matched.min(size);
                (sh, round_down(sh * price, 4))
            } else {
                zero
            }
        }

        // ── Step 1: GTC limit at mid price (maker, 0% fee) ──
        let mid = ((ask + bid) / Decimal::from(2))
            .round_dp(round.price_dp)
            .clamp(p_min, p_max);
        let mut remaining_usdc = requested_usdc;
        let size1 = round_down(remaining_usdc / mid, 2);
        if size1 > Decimal::ZERO {
            println!("    [SMART] step1: GTC @{:.3} (mid) {:.0}sh ${:.2}", mid, size1, remaining_usdc);
            let (sh, usd) = try_limit_step(self, token_id, Side::Buy, mid, size1, fee_rate_bps, 800).await;
            if sh > Decimal::ZERO {
                filled_shares += sh;
                filled_usdc += usd;
                mid_exec_usdc += usd;
                remaining_usdc = (requested_usdc - filled_usdc).max(Decimal::ZERO);
                println!("    [SMART] step1 FILLED {:.0}sh @{:.3} (rem ${:.2}) {}ms", sh, mid, remaining_usdc, t0.elapsed().as_millis());
            } else {
                println!("    [SMART] step1 no fill {}ms", t0.elapsed().as_millis());
            }
        }

        // Early exit if fully filled
        if remaining_usdc <= Decimal::new(1, 2) && filled_shares > Decimal::ZERO {
            let avg = (filled_usdc / filled_shares).round_dp(round.price_dp).clamp(p_min, p_max);
            let status = smart_buy_status(mid_exec_usdc, ask_exec_usdc, fok_exec_usdc, true);
            return Ok(OrderResponse {
                order_id: None, status: Some(status), success: Some(true), error_msg: None,
                fill_price: Some(avg), filled_usdc: Some(filled_usdc), filled_shares: Some(filled_shares),
            });
        }

        // ── Step 2: GTC limit at ask-1tick (aggressive maker) ──
        let aggressive = (ask - tick_dec).round_dp(round.price_dp).clamp(p_min, p_max);
        let size2 = round_down(remaining_usdc / aggressive, 2);
        if size2 > Decimal::ZERO {
            println!("    [SMART] step2: GTC @{:.3} (ask-1) {:.0}sh ${:.2}", aggressive, size2, remaining_usdc);
            let (sh, usd) = try_limit_step(self, token_id, Side::Buy, aggressive, size2, fee_rate_bps, 600).await;
            if sh > Decimal::ZERO {
                filled_shares += sh;
                filled_usdc += usd;
                ask_exec_usdc += usd;
                remaining_usdc = (requested_usdc - filled_usdc).max(Decimal::ZERO);
                println!("    [SMART] step2 FILLED {:.0}sh @{:.3} (rem ${:.2}) {}ms", sh, aggressive, remaining_usdc, t0.elapsed().as_millis());
            } else {
                println!("    [SMART] step2 no fill {}ms", t0.elapsed().as_millis());
            }
        }

        // Early exit if fully filled
        if remaining_usdc <= Decimal::new(1, 2) && filled_shares > Decimal::ZERO {
            let avg = (filled_usdc / filled_shares).round_dp(round.price_dp).clamp(p_min, p_max);
            let status = smart_buy_status(mid_exec_usdc, ask_exec_usdc, fok_exec_usdc, true);
            return Ok(OrderResponse {
                order_id: None, status: Some(status), success: Some(true), error_msg: None,
                fill_price: Some(avg), filled_usdc: Some(filled_usdc), filled_shares: Some(filled_shares),
            });
        }

        // ── Step 3: FOK fallback (taker, guaranteed fill) ──
        if remaining_usdc > Decimal::new(1, 2) {
            println!("    [SMART] step3: FOK @{:.3} ${:.2}", ask, remaining_usdc);
            match self.market_buy_fast(token_id, remaining_usdc, Some(ask)).await {
                Ok(resp) => {
                    let leg_usdc = resp.filled_usdc.unwrap_or(round_down(remaining_usdc, 2));
                    let leg_fill = resp.fill_price.unwrap_or(ask);
                    let leg_shares = resp.filled_shares.unwrap_or_else(|| {
                        if leg_fill > Decimal::ZERO { round_down(leg_usdc / leg_fill, 2) } else { Decimal::ZERO }
                    });
                    filled_usdc += leg_usdc;
                    filled_shares += leg_shares;
                    fok_exec_usdc += leg_usdc;
                    println!("    [SMART] step3 FILLED {:.0}sh @{:.3} {}ms", leg_shares, leg_fill, t0.elapsed().as_millis());
                }
                Err(e) => {
                    if filled_shares.is_zero() {
                        return Err(e);
                    }
                    warn!("SMART BUY FOK fallback failed after partial: {}", e);
                    println!("    [SMART] step3 FAIL {} {}ms", e, t0.elapsed().as_millis());
                }
            }
        }

        anyhow::ensure!(filled_shares > Decimal::ZERO, "smart buy produced no fill");
        let avg = (filled_usdc / filled_shares).round_dp(round.price_dp).clamp(p_min, p_max);
        let fully_filled = filled_usdc + Decimal::new(1, 2) >= requested_usdc;
        let method = smart_buy_status(mid_exec_usdc, ask_exec_usdc, fok_exec_usdc, fully_filled);
        println!(
            "    [SMART] DONE {} ${:.2}/{:.2} avg={:.3} {}sh {}ms",
            method, filled_usdc, requested_usdc, avg, filled_shares, t0.elapsed().as_millis()
        );

        Ok(OrderResponse {
            order_id: None,
            status: Some(method),
            success: Some(fully_filled),
            error_msg: None,
            fill_price: Some(avg),
            filled_usdc: Some(filled_usdc),
            filled_shares: Some(filled_shares),
        })
    }

    /// Poll order status and best-known matched shares until timeout.
    async fn wait_for_fill_state(
        &mut self,
        order_id: &str,
        timeout_ms: u64,
    ) -> (FillState, Decimal) {
        let start = std::time::Instant::now();
        let timeout = Duration::from_millis(timeout_ms);
        let mut matched = Decimal::ZERO;

        while start.elapsed() < timeout {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if let Ok(order) = self.get_order(order_id).await {
                let m = matched_shares_from_order(&order);
                if m > matched {
                    matched = m;
                }
                match order_status_from_value(&order) {
                    FillState::Filled => return (FillState::Filled, matched),
                    FillState::Closed => return (FillState::Closed, matched),
                    FillState::Live => {}
                }
            }
        }
        (FillState::Live, matched)
    }

    /// Cancel order and wait a bit for the final status/matched amount to settle.
    async fn cancel_and_wait_state(&mut self, order_id: &str, timeout_ms: u64) -> (FillState, Decimal) {
        if let Err(e) = self.cancel_order(order_id).await {
            warn!("cancel_order failed for {}: {}", order_id, e);
        }
        let (state, matched) = self.wait_for_fill_state(order_id, timeout_ms).await;
        if state != FillState::Live {
            return (state, matched);
        }
        if let Ok(order) = self.get_order(order_id).await {
            let m = matched.max(matched_shares_from_order(&order));
            return (order_status_from_value(&order), m);
        }
        (FillState::Live, matched)
    }

    /// Market sell with fast fallback ladder for better fill probability.
    ///
    /// `bid_hint` can come from WS cache to avoid one REST call and reduce latency.
    pub async fn market_sell_fast(
        &mut self,
        token_id: &str,
        shares: Decimal,
        bid_hint: Option<Decimal>,
    ) -> Result<OrderResponse> {
        self.ensure_creds().await?;
        let shares = round_down(shares, 4);
        anyhow::ensure!(shares > Decimal::ZERO, "market sell shares must be > 0");

        if self.config.paper_trading {
            let paper_bid = bid_hint.unwrap_or(Decimal::new(50, 2));
            // Simulate ~1% slippage for realistic paper results
            let slipped = (paper_bid * Decimal::new(99, 2)).max(Decimal::new(1, 2));
            let filled_usdc = round_down(shares * slipped, 2);
            let seq = PAPER_SEQ.fetch_add(1, Ordering::Relaxed);
            info!("[PAPER] MARKET SELL {}sh of {} fill@{:.3}", shares, &token_id[..token_id.len().min(12)], slipped);
            return Ok(OrderResponse {
                order_id: Some(format!("PAPER-{:08x}", seq)),
                status: Some("live".to_string()),
                success: Some(true),
                error_msg: None,
                fill_price: Some(slipped),
                filled_usdc: Some(filled_usdc),
                filled_shares: Some(shares),
            });
        }

        let mut fee_rate_bps = self.get_fee_rate_bps_cached(token_id).await?;
        let tick = self.get_tick_size_cached(token_id).await?;
        let round = round_config_for_tick(&tick);
        let tick_dec = tick
            .parse::<Decimal>()
            .ok()
            .filter(|v| *v > Decimal::ZERO && *v < Decimal::ONE)
            .unwrap_or(Decimal::new(1, 2));
        let p_min = tick_dec;
        let p_max = Decimal::ONE - tick_dec;

        // If a hint is provided (e.g., from copylive trade price), trust it for speed.
        // Only fetch fresh price when no hint is available or on retry.
        let mut base_bid = if let Some(hint) = bid_hint {
            hint
        } else {
            let fresh = self.sell_price(token_id).await
                .context("no price available for FOK sell")?;
            // Only check depth when fetching fresh (no hint = not time-critical)
            if let Ok(Some(depth_floor)) = self.sell_floor_price_for_size(token_id, shares).await {
                fresh.min(depth_floor)
            } else {
                fresh
            }
        };
        base_bid = base_bid.clamp(p_min, p_max);
        base_bid = round_down(base_bid, round.price_dp);

        // Fresh price: fewer retries needed. -0.01 buffer then -0.03 fallback.
        let slips = [
            Decimal::new(1, 2),   // -0.01
            Decimal::new(3, 2),   // -0.03
            Decimal::new(5, 2),   // -0.05
        ];

        for (i, slip) in slips.iter().enumerate() {
            if i > 0 {
                // Skip sell_floor_price_for_size on retries — saves ~100-200ms per retry.
                // Just use the already-adjusted base_bid with increasing slip.
            }
            let price = (base_bid - *slip).max(p_min);
            info!(
                "MARKET SELL attempt {}/{}: {} shares @ {}",
                i + 1,
                slips.len(),
                shares,
                price
            );

            match self
                .limit_order_with_fee_rate(token_id, Side::Sell, price, shares, OrderType::Fok, fee_rate_bps)
                .await
            {
                Ok(mut resp) => {
                    resp.fill_price = Some(price);
                    resp.filled_usdc = Some(round_down(shares * price, 2));
                    resp.filled_shares = Some(shares);
                    return Ok(resp);
                }
                Err(e) => {
                    let detail = e.to_string();
                    if let Some(required_fee) = extract_required_taker_fee_bps(&detail) {
                        warn!("market sell fee-rate refresh -> {} bps", required_fee);
                        fee_rate_bps = required_fee;
                        self.fee_rate_cache.insert(token_id.to_string(), required_fee);
                        continue;
                    }
                    let retryable = is_retryable_market_sell_error(&detail);
                    if !retryable || i + 1 == slips.len() {
                        return Err(e);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }

        Err(anyhow!("market sell failed after retries"))
    }

    /// Market sell: sells `shares` using fast ladder execution.
    pub async fn market_sell(
        &mut self,
        token_id: &str,
        shares: Decimal,
    ) -> Result<OrderResponse> {
        self.market_sell_fast(token_id, shares, None).await
    }

    /// Fetch order status by ID (L2 auth). Returns the raw JSON.
    pub async fn get_order(&mut self, order_id: &str) -> Result<Value> {
        let creds = self.ensure_creds().await?;
        let path = format!("/data/order/{}", order_id);
        let headers = l2_headers(&creds, "GET", &path, "")?;

        let mut req = self.http.get(format!("{}{}", CLOB_URL, path));
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("get order")?;
        let body: Value = resp.json().await?;
        Ok(body)
    }

    /// Cancel a specific order by ID.
    pub async fn cancel_order(&mut self, order_id: &str) -> Result<Value> {
        let creds = self.ensure_creds().await?;
        let body = json!({ "orderID": order_id }).to_string();
        let path = "/order";
        let headers = l2_headers(&creds, "DELETE", path, &body)?;

        let mut req = self.http.delete(format!("{}{}", CLOB_URL, path)).body(body);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("cancel order")?;
        let result: Value = resp.json().await?;
        Ok(result)
    }

    /// Cancel all open orders.
    pub async fn cancel_all(&mut self) -> Result<Value> {
        let creds = self.ensure_creds().await?;
        let path = "/cancel-all";
        let headers = l2_headers(&creds, "DELETE", path, "")?;

        let mut req = self.http.delete(format!("{}{}", CLOB_URL, path));
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("cancel all")?;
        let result: Value = resp.json().await?;
        Ok(result)
    }

    /// Get open orders.
    pub async fn open_orders(&mut self) -> Result<Value> {
        let creds = self.ensure_creds().await?;
        let path = "/data/orders";
        let headers = l2_headers(&creds, "GET", path, "")?;

        let mut req = self.http.get(format!("{}/data/orders?status=LIVE", CLOB_URL));
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("open orders")?;
        let status = resp.status();
        let body_text = resp.text().await.context("read open orders body")?;
        if !status.is_success() {
            bail!("open orders failed ({}): {}", status, body_text);
        }
        let result: Value = serde_json::from_str(&body_text).context("decode open orders")?;
        Ok(result)
    }

    /// Recent wallet trades from Data API (includes trades from website and bot).
    pub async fn recent_wallet_trades(&self, limit: u32) -> Result<Value> {
        let lim = limit.clamp(1, 100);
        let lim_s = lim.to_string();
        let trader = self.trader_address();

        let resp = self
            .http
            .get(format!("{}/activity", DATA_API_URL))
            .query(&[
                ("user", trader.as_str()),
                ("type", "TRADE"),
                ("sortBy", "TIMESTAMP"),
                ("sortDirection", "DESC"),
                ("limit", lim_s.as_str()),
            ])
            .send()
            .await
            .context("recent wallet trades")?;

        let status = resp.status();
        let body_text = resp.text().await.context("read recent trades body")?;
        if !status.is_success() {
            bail!("recent trades failed ({}): {}", status, body_text);
        }

        let result: Value = serde_json::from_str(&body_text).context("decode recent trades")?;
        Ok(result)
    }

    /// Current wallet positions from Data API.
    pub async fn wallet_positions(&self, limit: u32) -> Result<Value> {
        let lim = limit.clamp(1, 2000);
        let lim_s = lim.to_string();
        let trader = self.trader_address();

        let resp = self
            .http
            .get(format!("{}/positions", DATA_API_URL))
            .query(&[("user", trader.as_str()), ("limit", lim_s.as_str())])
            .send()
            .await
            .context("wallet positions")?;

        let status = resp.status();
        let body_text = resp.text().await.context("read wallet positions body")?;
        if !status.is_success() {
            bail!("wallet positions failed ({}): {}", status, body_text);
        }

        let result: Value = serde_json::from_str(&body_text).context("decode wallet positions")?;
        Ok(result)
    }

    fn build_limit_fields(
        &self,
        token_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        fee_rate_bps: u32,
    ) -> Result<OrderFields> {
        let maker = self.address();
        let signer_addr = self.address();
        let funder = self.config.funder.clone();

        let (actual_maker, sig_type) = if let Some(ref f) = funder {
            (f.clone(), SignatureType::PolyProxy)
        } else {
            (maker.clone(), SignatureType::Eoa)
        };

        let (maker_amount, taker_amount) = match side {
            Side::Buy => {
                // GTC Buy: maker=USDC (max 4dp), taker=shares (max 2dp)
                let rounded_size = round_down(size, 2);
                let usdc = round_down(price * rounded_size, 4);
                (to_mwei(usdc), to_mwei(rounded_size))
            }
            Side::Sell => {
                // GTC Sell: maker=shares (max 2dp), taker=USDC (max 4dp)
                let rounded_size = round_down(size, 2);
                let usdc = round_down(price * rounded_size, 4);
                (to_mwei(rounded_size), to_mwei(usdc))
            }
        };

        Ok(OrderFields {
            salt: random_salt(),
            maker: actual_maker,
            signer: signer_addr,
            taker: TAKER_ADDRESS.to_string(),
            token_id: token_id.to_string(),
            maker_amount,
            taker_amount,
            expiration: 0,
            nonce: 0,
            fee_rate_bps,
            side,
            signature_type: sig_type,
        })
    }

    fn build_fields_with_amounts(
        &self,
        token_id: &str,
        side: Side,
        maker_amount: u64,
        taker_amount: u64,
        fee_rate_bps: u32,
    ) -> Result<OrderFields> {
        let eoa = self.address();
        let funder = self.config.funder.clone();
        let (actual_maker, sig_type) = if let Some(ref f) = funder {
            (f.clone(), SignatureType::PolyProxy)
        } else {
            (eoa.clone(), SignatureType::Eoa)
        };
        Ok(OrderFields {
            salt: random_salt(),
            maker: actual_maker,
            signer: eoa,
            taker: TAKER_ADDRESS.to_string(),
            token_id: token_id.to_string(),
            maker_amount,
            taker_amount,
            expiration: 0,
            nonce: 0,
            fee_rate_bps,
            side,
            signature_type: sig_type,
        })
    }

    async fn post_order(
        &mut self,
        fields: OrderFields,
        order_type: OrderType,
    ) -> Result<OrderResponse> {
        let creds = self.creds.as_ref().context("no API credentials")?.clone();
        let signature = sign_order(&fields, &self.signer)?;

        let signed = SignedOrder {
            salt: fields.salt,
            maker: fields.maker.clone(),
            signer: fields.signer.clone(),
            taker: fields.taker.clone(),
            token_id: fields.token_id.clone(),
            maker_amount: fields.maker_amount.to_string(),
            taker_amount: fields.taker_amount.to_string(),
            expiration: fields.expiration.to_string(),
            nonce: fields.nonce.to_string(),
            fee_rate_bps: fields.fee_rate_bps.to_string(),
            side: match fields.side {
                Side::Buy => "BUY".to_string(),
                Side::Sell => "SELL".to_string(),
            },
            signature_type: fields.signature_type as u8,
            signature,
        };

        let request = PostOrderRequest {
            order: signed,
            owner: creds.api_key.clone(),
            order_type: order_type.as_str().to_string(),
        };

        let body = serde_json::to_string(&request)?;
        tracing::debug!("POST /order body: {}", body);
        let path = "/order";
        let headers = l2_headers(&creds, "POST", path, &body)?;

        // FOK orders resolve instantly — use tight timeout.
        // GTC orders may need longer for the API to process.
        let order_timeout = if order_type == OrderType::Fok {
            Duration::from_secs(8)
        } else {
            Duration::from_secs(10)
        };

        let mut req = self
            .http
            .post(format!("{}{}", CLOB_URL, path))
            .timeout(order_timeout)
            .header("Content-Type", "application/json")
            .body(body);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }

        let resp = req.send().await.context("post order")?;
        let status = resp.status();
        let body_text = resp.text().await.context("read order response body")?;

        if !status.is_success() {
            warn!("Order failed ({}):\n  body: {}", status, body_text);
            bail!("order failed ({}): {}", status, body_text);
        }

        let result: OrderResponse =
            serde_json::from_str(&body_text).context("decode order response")?;

        if result.success == Some(false) {
            warn!("Order rejected: {:?} â€” body: {}", result.error_msg, body_text);
            bail!("order rejected: {}", result.error_msg.unwrap_or(body_text));
        }

        info!(
            "Order placed: {:?} ({})",
            result.order_id,
            result.status.as_deref().unwrap_or("?")
        );
        Ok(result)
    }
}

fn to_mwei(v: Decimal) -> u64 {
    let scaled = v * Decimal::from(1_000_000u64);
    scaled
        .round_dp_with_strategy(0, RoundingStrategy::ToZero)
        .to_string()
        .parse::<u64>()
        .unwrap_or(0)
}

fn normalize_fok_buy_amounts(
    price: Decimal,
    size: Decimal,
    price_dp: u32,
) -> Result<(Decimal, Decimal, Decimal)> {
    // FOK Buy (market buy): maker=USDC (max 2dp), taker=shares (max 4dp).
    // NOTE: DIFFERENT from GTC Buy which is USDC 4dp / shares 2dp.
    let norm_price = round_normal(price, price_dp);
    anyhow::ensure!(norm_price > Decimal::ZERO, "fok buy price too small after rounding");

    let mut norm_usdc = round_down(norm_price * size, 2);
    anyhow::ensure!(norm_usdc > Decimal::ZERO, "fok buy usdc too small after rounding");

    let mut norm_size = round_down(norm_usdc / norm_price, 4);
    anyhow::ensure!(norm_size > Decimal::ZERO, "fok buy size too small after rounding");

    // Re-derive to ensure consistency
    norm_usdc = round_down(norm_price * norm_size, 2);
    anyhow::ensure!(norm_usdc > Decimal::ZERO, "fok buy usdc too small after normalization");

    norm_size = round_down(norm_usdc / norm_price, 4);
    anyhow::ensure!(norm_size > Decimal::ZERO, "fok buy size too small after final normalization");

    Ok((norm_price, norm_size, norm_usdc))
}

fn normalize_fok_sell_amounts(
    price: Decimal,
    size: Decimal,
    price_dp: u32,
) -> Result<(Decimal, Decimal, Decimal)> {
    // FOK Sell: maker=shares (max 2dp), taker=USDC (max 4dp)
    let norm_price = round_normal(price, price_dp);
    anyhow::ensure!(norm_price > Decimal::ZERO, "fok sell price too small after rounding");

    let mut norm_size = round_down(size, 2);
    anyhow::ensure!(norm_size > Decimal::ZERO, "fok sell size too small after rounding");

    let mut norm_usdc = round_down(norm_price * norm_size, 4);
    anyhow::ensure!(norm_usdc > Decimal::ZERO, "fok sell usdc too small after rounding");

    // Re-derive to ensure consistency
    norm_size = round_down(norm_usdc / norm_price, 2);
    anyhow::ensure!(norm_size > Decimal::ZERO, "fok sell size too small after normalization");

    norm_usdc = round_down(norm_price * norm_size, 4);
    anyhow::ensure!(norm_usdc > Decimal::ZERO, "fok sell usdc too small after final normalization");

    Ok((norm_price, norm_size, norm_usdc))
}

#[derive(Clone, Copy)]
struct RoundConfig {
    price_dp: u32,
    size_dp: u32,
    amount_dp: u32,
}

fn round_config_for_tick(tick: &str) -> RoundConfig {
    match tick.trim() {
        "0.1" => RoundConfig {
            price_dp: 1,
            size_dp: 2,
            amount_dp: 3,
        },
        "0.01" => RoundConfig {
            price_dp: 2,
            size_dp: 2,
            amount_dp: 4,
        },
        "0.001" => RoundConfig {
            price_dp: 3,
            size_dp: 2,
            amount_dp: 5,
        },
        "0.0001" => RoundConfig {
            price_dp: 4,
            size_dp: 2,
            amount_dp: 6,
        },
        _ => RoundConfig {
            price_dp: 2,
            size_dp: 2,
            amount_dp: 4,
        },
    }
}

fn round_normal(v: Decimal, dp: u32) -> Decimal {
    v.round_dp(dp)
}

fn round_down(v: Decimal, dp: u32) -> Decimal {
    v.round_dp_with_strategy(dp, RoundingStrategy::ToZero)
}

fn round_up(v: Decimal, dp: u32) -> Decimal {
    v.round_dp_with_strategy(dp, RoundingStrategy::AwayFromZero)
}

fn decimal_places(v: Decimal) -> u32 {
    v.normalize().scale()
}

/// Parse a fee value from JSON (handles both string and numeric).
fn parse_fee_bps_value(v: &Value, key: &str) -> Option<u32> {
    let field = v.get(key)?;
    if let Some(s) = field.as_str() {
        if let Ok(f) = s.trim().parse::<f64>() {
            let bps = if f < 1.0 { (f * 10_000.0).round() as u32 } else { f.round() as u32 };
            return Some(bps);
        }
    }
    if let Some(n) = field.as_f64() {
        let bps = if n < 1.0 { (n * 10_000.0).round() as u32 } else { n.round() as u32 };
        return Some(bps);
    }
    if let Some(n) = field.as_u64() {
        return Some(n as u32);
    }
    None
}

/// Extract required fee rate from error message like "invalid fee rate (0), current market's taker fee: 1000"
fn extract_required_taker_fee_bps(detail: &str) -> Option<u32> {
    let s = detail.to_ascii_lowercase();
    if !s.contains("fee rate") && !s.contains("fee_rate") && !s.contains("feerate") {
        return None;
    }
    // Look for "taker fee: <number>" pattern
    for pat in &["taker fee: ", "taker_fee: ", "takerfee: ", "fee: "] {
        if let Some(idx) = s.find(pat) {
            let after = &detail[idx + pat.len()..];
            let num_str: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(v) = num_str.parse::<u32>() {
                if v > 0 { return Some(v); }
            }
        }
    }
    None
}

fn is_retryable_market_sell_error(detail: &str) -> bool {
    let s = detail.to_ascii_lowercase();
    if s.contains("invalid order payload")
        || s.contains("invalid maker amount")
        || s.contains("invalid taker amount")
        || s.contains("unauthorized")
        || s.contains("signature")
        || s.contains("401")
        || s.contains("403")
        || s.contains("insufficient")
        || s.contains("allowance")
        || s.contains("not enough")
    {
        return false;
    }

    s.contains("429")
        || s.contains("1015")
        || s.contains("rate limit")
        || s.contains("timeout")
        || s.contains("timed out")
        || s.contains("connection")
        || s.contains("network")
        || s.contains("broken pipe")
        || s.contains("connect")
        || s.contains("500")
        || s.contains("502")
        || s.contains("503")
        || s.contains("504")
        || s.contains("bad gateway")
        || s.contains("service unavailable")
        || s.contains("fok")
        || s.contains("no fill")
}

fn decimal_from_json(v: Option<&Value>) -> Option<Decimal> {
    let val = v?;
    if let Some(s) = val.as_str() {
        return s.trim().parse::<Decimal>().ok();
    }
    if let Some(i) = val.as_i64() {
        return Some(Decimal::from(i));
    }
    if let Some(u) = val.as_u64() {
        return Some(Decimal::from(u));
    }
    if let Some(f) = val.as_f64() {
        return Decimal::from_f64_retain(f);
    }
    None
}

fn matched_shares_from_order(order: &Value) -> Decimal {
    const CANDIDATES: &[&str] = &[
        "size_matched",
        "sizeMatched",
        "filled_size",
        "filledSize",
        "executed_size",
        "executedSize",
        "sizeFilled",
        "size_filled",
    ];
    for k in CANDIDATES {
        if let Some(v) = decimal_from_json(order.get(k)) {
            if v > Decimal::ZERO {
                return v;
            }
        }
    }
    Decimal::ZERO
}

fn order_status_from_value(order: &Value) -> FillState {
    let status = order
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_ascii_uppercase();
    match status.as_str() {
        "MATCHED" | "FILLED" => FillState::Filled,
        "CANCELED" | "CANCELLED" | "EXPIRED" => FillState::Closed,
        _ => FillState::Live,
    }
}

fn smart_buy_status(
    mid_usdc: Decimal,
    ask_usdc: Decimal,
    fok_usdc: Decimal,
    fully_filled: bool,
) -> String {
    let has_mid = mid_usdc > Decimal::ZERO;
    let has_ask = ask_usdc > Decimal::ZERO;
    let has_fok = fok_usdc > Decimal::ZERO;

    if has_mid && !has_ask && !has_fok {
        return if fully_filled {
            "limit-mid".to_string()
        } else {
            "limit-mid-partial".to_string()
        };
    }
    if !has_mid && has_ask && !has_fok {
        return if fully_filled {
            "limit-ask".to_string()
        } else {
            "limit-ask-partial".to_string()
        };
    }
    if !has_mid && !has_ask && has_fok {
        return if fully_filled {
            "fok".to_string()
        } else {
            "fok-partial".to_string()
        };
    }
    if !has_mid && !has_ask && !has_fok {
        return "nofill".to_string();
    }

    let mut legs: Vec<&str> = Vec::new();
    if has_mid {
        legs.push(if has_ask || has_fok { "midp" } else { "mid" });
    }
    if has_ask {
        legs.push(if has_fok { "askp" } else { "ask" });
    }
    if has_fok {
        legs.push("fok");
    }

    if fully_filled {
        format!("smart[{}]", legs.join("+"))
    } else {
        format!("smart-partial[{}]", legs.join("+"))
    }
}

fn parse_api_creds(body: &Value, address: &str) -> Result<ApiCredentials> {
    Ok(ApiCredentials {
        api_key: body["apiKey"]
            .as_str()
            .context("missing apiKey in response")?
            .to_string(),
        api_secret: body["secret"]
            .as_str()
            .context("missing secret in response")?
            .to_string(),
        api_passphrase: body["passphrase"]
            .as_str()
            .context("missing passphrase in response")?
            .to_string(),
        address: address.to_string(),
    })
}

fn normalize_address(addr: &str) -> Result<String> {
    let parsed: Address = addr.trim().parse().context("invalid address")?;
    Ok(parsed.to_checksum(None))
}

fn build_headers(pairs: &[(&str, &str)]) -> Result<reqwest::header::HeaderMap> {
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    let mut map = HeaderMap::new();
    for (k, v) in pairs {
        let name = HeaderName::from_bytes(k.as_bytes()).context("invalid header name")?;
        let val = HeaderValue::from_str(v).context("invalid header value")?;
        map.insert(name, val);
    }
    Ok(map)
}

