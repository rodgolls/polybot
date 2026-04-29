mod auth;
mod client;
mod copytrade;
mod logger;
mod markets;
mod oracle;
mod prices;
mod stops;
mod strategy;
mod sniper;
mod sniper2;
mod sniper3;
mod sniper4;
mod copylive;
mod scalper;
mod sniper5;
mod sniper6;
mod streak;
mod types;

use anyhow::{Context, Result};
use alloy::primitives::Address;
use dotenvy::dotenv;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead, IsTerminal, Write};
use std::sync::{Arc, atomic::{AtomicBool, AtomicU32, Ordering}};
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio::time::MissedTickBehavior;
use tracing::warn;
use tracing_subscriber::EnvFilter;

use crate::client::ClobClient;
use crate::copytrade::{CopyConfig, CopyEvent, CopyEventStatus, CopyPollReport, CopySizing, CopyTrader, parse_sizing};
use crate::markets::{
    find_all_asset_markets, find_asset_market, find_btc_market, find_next_asset_market, find_next_btc_market, is_expired, ASSETS,
};
use crate::oracle::{AssetTicker, BtcOracle};
use crate::sniper::{Sniper, SniperConfig, SniperAsset};
use crate::sniper2::{Sniper2, Sniper2Config, Sniper2Asset};
use crate::sniper3::{Sniper3, Sniper3Config, Sniper3Asset};
use crate::sniper4::{Sniper4, Sniper4Config, Sniper4Asset};
use crate::copylive::{CopyLive, CopyLiveConfig};
use crate::scalper::{Scalper, ScalperConfig, ScalperAsset};
use crate::sniper5::{Sniper5, Sniper5Config, Sniper5Asset};
use crate::sniper6::{Sniper6, Sniper6Config, Sniper6Asset};
use crate::prices::{get_ask, get_bid, get_mid, start_price_feed, WsCommand};
use crate::streak::{get_btc_streak, Streak};
use crate::stops::{
    add_stop_loss, add_take_profit, add_trailing_stop, cancel_stop,
    list_stops, new_stop_list, start_stop_manager,
};
use crate::strategy::{BotConfig, run_bot};
use crate::types::{Config, Market, OrderType, PriceMap, Side, new_price_map};

const UI_REFRESH_MS: u64 = 250;
const UI_REFRESH_MIN_MS: u64 = 50;
const UI_REFRESH_MAX_MS: u64 = 1_000;
const UI_REDRAW_MAX_CHARS: usize = 96;
const UI_REDRAW_MIN_CHARS: usize = 48;
const UI_REDRAW_MAX_CHARS_LIMIT: usize = 240;
const POSITIONS_POLL_MS: u64 = 2_000;
const POSITIONS_POLL_MIN_MS: u64 = 500;
const POSITIONS_POLL_MAX_MS: u64 = 20_000;
const POSITIONS_BACKOFF_MAX_MS: u64 = 60_000;
const STREAK_POLL_MS: u64 = 5_000;
const STREAK_POLL_MIN_MS: u64 = 5_000;
const STREAK_POLL_MAX_MS: u64 = 120_000;
const CT_POLL_BASE_MS: u64 = 2_000;
const CT_POLL_MIN_MS: u64 = 1_000;
const CT_POLL_MAX_MS: u64 = 15_000;
const CT_POLL_FAIL_MAX_MS: u64 = 90_000;
const LARGE_TRADE_CONFIRM_DEFAULT_USDC: u64 = 300;

type PositionMap = Arc<RwLock<HashMap<String, Decimal>>>;
type StreakMap = Arc<RwLock<HashMap<String, Option<Streak>>>>;
type CopySessionList = Arc<Mutex<Vec<CopySession>>>;

struct CopySession {
    id: u32,
    trader: CopyTrader,
    next_poll_at: std::time::Instant,
    fail_streak: u32,
}

struct CopySessionPoll {
    session_id: u32,
    target: String,
    max_market_usdc: Decimal,
    report: CopyPollReport,
}

fn ui_refresh_ms() -> u64 {
    std::env::var("UI_REFRESH_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(UI_REFRESH_MIN_MS, UI_REFRESH_MAX_MS))
        .unwrap_or(UI_REFRESH_MS)
}

fn ui_redraw_max_chars() -> usize {
    std::env::var("UI_REDRAW_MAX_CHARS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|v| v.clamp(UI_REDRAW_MIN_CHARS, UI_REDRAW_MAX_CHARS_LIMIT))
        .unwrap_or(UI_REDRAW_MAX_CHARS)
}

fn ui_live_redraw_enabled() -> bool {
    if !io::stdout().is_terminal() {
        return false;
    }

    std::env::var("UI_LIVE_REDRAW")
        .ok()
        .map(|s| {
            let v = s.trim().to_ascii_lowercase();
            !matches!(v.as_str(), "0" | "false" | "off" | "no")
        })
        .unwrap_or(true)
}

fn fit_ui_line(mut line: String, max_chars: usize) -> String {
    if line.chars().count() <= max_chars {
        return line;
    }

    let keep = max_chars.saturating_sub(3);
    line = line.chars().take(keep).collect::<String>();
    line.push_str("...");
    line
}

fn positions_poll_ms() -> u64 {
    std::env::var("POSITIONS_POLL_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(POSITIONS_POLL_MIN_MS, POSITIONS_POLL_MAX_MS))
        .unwrap_or(POSITIONS_POLL_MS)
}

fn streak_poll_ms() -> u64 {
    std::env::var("STREAK_POLL_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(STREAK_POLL_MIN_MS, STREAK_POLL_MAX_MS))
        .unwrap_or(STREAK_POLL_MS)
}

fn ct_poll_base_ms() -> u64 {
    std::env::var("CT_POLL_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(CT_POLL_MIN_MS, CT_POLL_MAX_MS))
        .unwrap_or(CT_POLL_BASE_MS)
}

fn large_trade_confirm_usdc() -> Decimal {
    std::env::var("LARGE_TRADE_CONFIRM_USDC")
        .ok()
        .and_then(|s| s.trim().parse::<Decimal>().ok())
        .filter(|v| *v > Decimal::ZERO)
        .unwrap_or(Decimal::from(LARGE_TRADE_CONFIRM_DEFAULT_USDC))
}

fn confirm_large_trade(label: &str, est_usdc: Decimal) -> bool {
    let threshold = large_trade_confirm_usdc();
    if est_usdc <= threshold {
        return true;
    }

    print!(
        "[CONFIRM] {} estimado ${} (> ${}). Digite 'yes' para confirmar: ",
        label,
        est_usdc.round_dp(2),
        threshold.round_dp(2)
    );
    let _ = io::stdout().flush();

    let mut ans = String::new();
    match io::stdin().read_line(&mut ans) {
        Ok(_) => {
            let v = ans.trim().to_ascii_lowercase();
            if matches!(v.as_str(), "yes" | "y" | "sim" | "s") {
                true
            } else {
                println!("Ordem cancelada.");
                false
            }
        }
        Err(e) => {
            println!("Ordem cancelada (falha ao ler confirmacao: {}).", e);
            false
        }
    }
}

// Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬ Main Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    let _ = dotenvy::from_filename("../.env");

    // SÃƒÂ³ mostra WARN+ para nÃƒÂ£o poluir o display
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .with_target(false)
        .compact()
        .init();

    // Enable ANSI colors on Windows
    #[cfg(windows)]
    { let _ = enable_ansi_support::enable_ansi_support(); }

    let config = load_config()?;
    let paper = config.paper_trading;

    let client = Arc::new(Mutex::new(
        ClobClient::new(config.clone()).context("init client")?,
    ));
    let manual_client = Arc::new(Mutex::new(
        ClobClient::new(config.clone()).context("init manual client")?,
    ));

    // HTTP sem auth para APIs pÃƒÂºblicas
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;

    // Ã¢â€â‚¬Ã¢â€â‚¬ Banner Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    println!("\nÃ¢â€¢â€Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¢â€¢â€”");
    println!("Ã¢â€¢â€˜   Polymarket Fast Bot Ã¢â‚¬â€ Rust          Ã¢â€¢â€˜");
    if paper {
        println!("Ã¢â€¢â€˜        [PAPER TRADING ATIVO]          Ã¢â€¢â€˜");
    }
    println!("Ã¢â€¢Å¡Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?Ã¯Â¿Â½?\n");

    // Ã¢â€â‚¬Ã¢â€â‚¬ Derivar credenciais L2 Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    let synced_creds = {
        let mut c = client.lock().await;
        if c.creds.is_none() {
            print!("Derivando credenciais API... ");
            io::stdout().flush().ok();
            match c.derive_api_key().await {
                Ok(_)  => println!("Ã¢Å“â€œ"),
                Err(e) => {
                    println!("Ã¢Å“â€” {:#}", e);
                    println!();
                    println!("  DICA: Execute o script Python para salvar as credenciais no .env:");
                    println!("  cd C:\\Users\\Paulo\\Downloads\\bot");
                    println!("  python get_creds.py");
                    println!("  Depois reinicie o bot.");
                    println!();
                }
            }
        } else {
            println!("Credenciais L2 carregadas do .env Ã¢Å“â€œ");
        }
        c.creds.clone()
    };
    if let Some(creds) = synced_creds {
        let mut c = manual_client.lock().await;
        c.creds = Some(creds);
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Estado compartilhado Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    let prices: PriceMap = new_price_map();
    let positions: PositionMap = Arc::new(RwLock::new(HashMap::new()));
    let streaks: StreakMap = Arc::new(RwLock::new(HashMap::from([
        ("5m".to_string(), None),
        ("15m".to_string(), None),
    ])));
    let stops = new_stop_list();
    let ws_tx = start_price_feed(vec![], Arc::clone(&prices)).await?;

    // Ã¢â€â‚¬Ã¢â€â‚¬ Oracle BTC (Binance REST, polling 2s) Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    let oracle = BtcOracle::start().await;

    // Asset Tickers (Binance WS real-time) — one per asset
    let btc_ticker = AssetTicker::new("btcusdt", "BTC");
    btc_ticker.start();

    let mut asset_tickers: Vec<Arc<AssetTicker>> = vec![Arc::clone(&btc_ticker)];
    for profile in &ASSETS[1..] {
        let tk = AssetTicker::new(profile.symbol, profile.name);
        tk.start();
        asset_tickers.push(tk);
    }
    println!("Binance tickers iniciados: {}", ASSETS.iter().map(|a| a.name).collect::<Vec<_>>().join(", "));

    // Market slots for each asset's 5m market
    let mut asset_5m_slots: Vec<Arc<Mutex<Option<Market>>>> = Vec::new();
    for _ in ASSETS {
        asset_5m_slots.push(Arc::new(Mutex::new(None)));
    }

    // Sniper instance (shared across CLI)
    let sniper: Arc<Sniper> = Sniper::new(SniperConfig::default());
    let sniper2: Arc<Sniper2> = Sniper2::new(Sniper2Config::default());
    let sniper3: Arc<Sniper3> = Sniper3::new(Sniper3Config::default());
    let sniper4: Arc<Sniper4> = Sniper4::new(Sniper4Config::default());
    let sniper5: Arc<Sniper5> = Sniper5::new(Sniper5Config::default());
    let sniper6: Arc<Sniper6> = Sniper6::new(Sniper6Config::default());
    let scalper: Arc<Scalper> = Scalper::new(ScalperConfig::default());
    let copylive: Arc<CopyLive> = CopyLive::new(CopyLiveConfig::default());

    // Flag para controlar o bot autÃƒÂ´nomo
    let bot_running = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Stop manager a cada 300ms
    let mut stop_rx = start_stop_manager(Arc::clone(&stops), Arc::clone(&prices), 300).await;

    // Executa stops em background
    {
        let client = Arc::clone(&client);
        tokio::spawn(async move {
            while let Some(t) = stop_rx.recv().await {
                let mut c = client.lock().await;
                match c.market_sell(&t.token_id, t.size).await {
                    Ok(r)  => println!("\nÃ¢Å“â€œ Stop #{} executado: {:?}", t.stop_id, r.order_id),
                    Err(e) => println!("\nÃ¢Å“â€” Stop #{} falhou: {:#}", t.stop_id, e),
                }
            }
        });
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Descobrir mercados BTC Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    let btc5m  = Arc::clone(&asset_5m_slots[0]);
    let btc15m: Arc<Mutex<Option<Market>>> = Arc::new(Mutex::new(None));

    // Discover all asset markets in batch (single Gamma API call for shared tag_id)
    {
        println!("Buscando mercados 5m (batch)...");
        let batch_5m = find_all_asset_markets(&http, "5m").await;
        for (i, result) in batch_5m {
            let profile = &ASSETS[i];
            let slot = Arc::clone(&asset_5m_slots[i]);
            match result {
                Ok(m) => {
                    println!(
                        "  {} 5m ok  ↑...{}  ↓...{}",
                        profile.name,
                        &m.up_token_id[m.up_token_id.len()-6..],
                        &m.down_token_id[m.down_token_id.len()-6..]
                    );
                    ws_tx.send(WsCommand::Subscribe(vec![m.up_token_id.clone(), m.down_token_id.clone()])).await.ok();
                    {
                        let cli = Arc::clone(&manual_client);
                        let up = m.up_token_id.clone();
                        let down = m.down_token_id.clone();
                        tokio::spawn(async move {
                            let mut c = cli.lock().await;
                            c.warm_order_metadata(&up).await;
                            c.warm_order_metadata(&down).await;
                        });
                    }
                    *slot.lock().await = Some(m);
                }
                Err(e) => {
                    println!("  {} 5m nao encontrado ({})", profile.name, e);
                }
            }
        }
    }
    // BTC 15m (used by strategy/bot, not sniper)
    {
        print!("Buscando mercado BTC 15m... ");
        io::stdout().flush().ok();
        match find_btc_market(&http, "15m").await {
            Ok(m) => {
                println!("OK");
                ws_tx.send(WsCommand::Subscribe(vec![m.up_token_id.clone(), m.down_token_id.clone()])).await.ok();
                *btc15m.lock().await = Some(m);
            }
            Err(e) => println!("nao encontrado ({})", e),
        }
    }

    // Background: refresh sniper asset markets (5m with 15m fallback) + BTC 15m when they expire
    {
        let slots_5m: Vec<(usize, Arc<Mutex<Option<Market>>>)> = asset_5m_slots.iter().enumerate()
            .map(|(i, s)| (i, Arc::clone(s))).collect();
        let b15 = Arc::clone(&btc15m);
        let tx = ws_tx.clone();
        let h = http.clone();
        let mcli = Arc::clone(&manual_client);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            let mut prewarmed_next: HashMap<usize, String> = HashMap::new();
            loop {
                tick.tick().await;
                let now_ms = chrono::Utc::now().timestamp_millis();

                // Check which assets need near_roll (individual next-market fetch)
                for (idx, slot) in &slots_5m {
                    let current = {
                        let lock = slot.lock().await;
                        lock.clone()
                    };
                    if let Some(profile) = ASSETS.get(*idx) {
                        let expired = current.as_ref().map(|m| is_expired(m)).unwrap_or(true);
                        if !expired {
                            let near_roll = current
                                .as_ref()
                                .map(|m| (m.end_time_ms - now_ms) <= 25_000)
                                .unwrap_or(false);
                            if near_roll {
                                if let Some(cur) = current.as_ref() {
                                    let cur_tf = if cur.timeframe == "15m" { "15m" } else { "5m" };
                                    match find_next_asset_market(&h, profile, cur_tf).await {
                                        Ok(next) if next.condition_id != cur.condition_id => {
                                            let already = prewarmed_next
                                                .get(idx)
                                                .map(|v| v == &next.condition_id)
                                                .unwrap_or(false);
                                            if already {
                                                continue;
                                            }
                                            // Pre-subscribe and warm next market, but do NOT
                                            // replace the slot yet — keep current market until
                                            // it actually expires so the CLI timer is accurate.
                                            println!("[MKT] {} pre-warm proximo: {} [{}]", profile.name, next.slug, cur_tf);
                                            prewarmed_next.insert(*idx, next.condition_id.clone());
                                            tx.send(WsCommand::Subscribe(vec![next.up_token_id.clone(), next.down_token_id.clone()])).await.ok();
                                            {
                                                let cli = Arc::clone(&mcli);
                                                let up = next.up_token_id.clone();
                                                let down = next.down_token_id.clone();
                                                tokio::spawn(async move {
                                                    let mut c = cli.lock().await;
                                                    c.warm_order_metadata(&up).await;
                                                    c.warm_order_metadata(&down).await;
                                                });
                                            }
                                            // Slot swap happens in the batch refresh below
                                            // when is_expired() returns true.
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    }
                }

                // Batch refresh: check if any asset needs a fresh market (expired or missing)
                let needs_batch = {
                    let mut any = false;
                    for (_idx, slot) in &slots_5m {
                        let lock = slot.lock().await;
                        let expired = lock.as_ref().map(|m| is_expired(m)).unwrap_or(true);
                        if expired || lock.is_none() {
                            any = true;
                            break;
                        }
                    }
                    any
                };

                if needs_batch {
                    let batch = find_all_asset_markets(&h, "5m").await;
                    for (i, result) in batch {
                        let slot = &slots_5m.iter().find(|(idx, _)| *idx == i).map(|(_, s)| s);
                        let Some(slot) = slot else { continue };
                        let profile = &ASSETS[i];
                        let current = { slot.lock().await.clone() };
                        let expired = current.as_ref().map(|m| is_expired(m)).unwrap_or(true);
                        if !expired && current.is_some() {
                            continue; // still valid, skip
                        }
                        match result {
                            Ok(m) => {
                                let should_swap = current
                                    .as_ref()
                                    .map(|c| c.condition_id != m.condition_id)
                                    .unwrap_or(true);
                                if should_swap {
                                    println!("[MKT] {} -> {} [5m]", profile.name, m.slug);
                                    prewarmed_next.remove(&i);
                                    tx.send(WsCommand::Subscribe(vec![m.up_token_id.clone(), m.down_token_id.clone()])).await.ok();
                                    {
                                        let cli = Arc::clone(&mcli);
                                        let up = m.up_token_id.clone();
                                        let down = m.down_token_id.clone();
                                        tokio::spawn(async move {
                                            let mut c = cli.lock().await;
                                            c.warm_order_metadata(&up).await;
                                            c.warm_order_metadata(&down).await;
                                        });
                                    }
                                    *slot.lock().await = Some(m);
                                }
                            }
                            Err(_) => {
                                if expired || current.is_none() {
                                    *slot.lock().await = None;
                                }
                            }
                        }
                    }
                }
                // Refresh BTC 15m
                {
                    let current = {
                        let lock = b15.lock().await;
                        lock.clone()
                    };
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let expired = current.as_ref().map(|m| is_expired(m)).unwrap_or(true);
                    let near_roll = current
                        .as_ref()
                        .map(|m| !expired && (m.end_time_ms - now_ms) <= 45_000)
                        .unwrap_or(false);

                    let mut refreshed: Option<Market> = None;
                    if near_roll {
                        if let Some(cur) = current.as_ref() {
                            if let Ok(next) = find_next_btc_market(&h, "15m").await {
                                if next.condition_id != cur.condition_id {
                                    refreshed = Some(next);
                                }
                            }
                        }
                    }
                    if refreshed.is_none() && (expired || current.is_none()) {
                        refreshed = find_btc_market(&h, "15m").await.ok();
                    }
                    match refreshed {
                        Some(m) => {
                            let should_swap = current
                                .as_ref()
                                .map(|c| c.condition_id != m.condition_id)
                                .unwrap_or(true);
                            if should_swap {
                                println!("[MKT] BTC 15m -> {}", m.slug);
                                tx.send(WsCommand::Subscribe(vec![m.up_token_id.clone(), m.down_token_id.clone()])).await.ok();
                                *b15.lock().await = Some(m);
                            }
                        }
                        None => {
                            if expired || current.is_none() {
                                *b15.lock().await = None;
                            }
                        }
                    }
                }
            }
        });
    }


    // Ã¢â€â‚¬Ã¢â€â‚¬ Copytrade state Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    // Background: refresh streak cache for display, independent from bot mode.
    {
        let h = http.clone();
        let s = Arc::clone(&streaks);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(streak_poll_ms()));
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                for tf in ["5m", "15m"] {
                    let streak = get_btc_streak(&h, tf, 1).await;
                    s.write().await.insert(tf.to_string(), streak);
                }
            }
        });
    }

    let copy_traders: CopySessionList = Arc::new(Mutex::new(Vec::new()));
    let copy_next_id = Arc::new(AtomicU32::new(1));

    // Graceful shutdown report for copytrade sessions on Ctrl+C.
    {
        let ct = Arc::clone(&copy_traders);
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                let mut lock = ct.lock().await;
                if lock.is_empty() {
                    println!("\n[SHUTDOWN] sem sessoes de copytrade ativas.");
                } else {
                    println!("\n[SHUTDOWN] Ctrl+C recebido. Relatorio final do copytrade:");
                    for s in lock.iter() {
                        print_copy_session_report(s.id, &s.trader, "ctrl_c");
                    }
                    lock.clear();
                }
                std::process::exit(0);
            }
        });
    }

    // Flag: true quando estamos bloqueados aguardando input (ticker pode atualizar)
    let at_prompt = Arc::new(AtomicBool::new(false));

    // Background: poll copytrade com agendamento adaptativo por sessao
    {
        let ct  = Arc::clone(&copy_traders);
        let cli = Arc::clone(&client);
        let h   = http.clone();
        let b5  = Arc::clone(&btc5m);
        let b15 = Arc::clone(&btc15m);
        let ct_asset_slots: Vec<Arc<Mutex<Option<Market>>>> = asset_5m_slots.iter().map(Arc::clone).collect();
        let pr  = Arc::clone(&prices);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(500));
            let mut last_resolved_refresh = std::time::Instant::now() - Duration::from_secs(60);
            let mut resolved_token_payouts: HashMap<String, Decimal> = HashMap::new();
            loop {
                tick.tick().await;

                if last_resolved_refresh.elapsed() >= Duration::from_secs(15) {
                    resolved_token_payouts = fetch_btc_resolved_token_payouts(&h).await;
                    last_resolved_refresh = std::time::Instant::now();
                }

                let mut session_reports: Vec<CopySessionPoll> = Vec::new();
                let had_sessions = {
                    let mut sessions = ct.lock().await;
                    let had = !sessions.is_empty();
                    let mut idx = 0usize;
                    while idx < sessions.len() {
                        let now = std::time::Instant::now();
                        if now < sessions[idx].next_poll_at {
                            idx += 1;
                            continue;
                        }

                        let sid = sessions[idx].id;
                        let target = sessions[idx].trader.config.target.clone();
                        let max_market_usdc = sessions[idx].trader.config.max_market_usdc;
                        let active_sessions = sessions.len();

                        if let Some(reason) = sessions[idx].trader.stop_reason() {
                            println!(
                                "\n[CT#{}] limite de perda atingido, parando sessao: {}",
                                sid, reason
                            );
                            print_copy_session_report(sid, &sessions[idx].trader, "loss_limit");
                            sessions.remove(idx);
                            continue;
                        }

                        match sessions[idx].trader.poll_with_report(&h).await {
                            Ok(report) => {
                                sessions[idx].fail_streak = 0;
                                let delay_ms = ct_poll_success_delay_ms(active_sessions, sid);
                                sessions[idx].next_poll_at =
                                    std::time::Instant::now() + Duration::from_millis(delay_ms);
                                session_reports.push(CopySessionPoll {
                                    session_id: sid,
                                    target,
                                    max_market_usdc,
                                    report,
                                });
                            }
                            Err(e) => {
                                let detail = format_error_chain(&e);
                                sessions[idx].fail_streak = sessions[idx].fail_streak.saturating_add(1);
                                let delay_ms = ct_poll_failure_delay_ms(
                                    active_sessions,
                                    sid,
                                    sessions[idx].fail_streak,
                                    &detail,
                                );
                                sessions[idx].next_poll_at =
                                    std::time::Instant::now() + Duration::from_millis(delay_ms);

                                if sessions[idx].fail_streak == 1 || sessions[idx].fail_streak % 5 == 0 {
                                    println!(
                                        "\n[CT#{}][POLL-FAIL] {} | backoff={}ms (fail#{})",
                                        sid, detail, delay_ms, sessions[idx].fail_streak
                                    );
                                }
                                warn!("copytrade poll #{}: {}", sid, detail);
                            }
                        }

                        idx += 1;
                    }
                    had
                };

                if !had_sessions {
                    continue;
                }

                let active_all_markets = current_copytrade_all_markets(&ct_asset_slots, &b15).await;
                let (allowed_tokens, token_market_index) = copytrade_market_index(&active_all_markets);

                for sr in session_reports {
                    let prefix = format!("[CT#{}]", sr.session_id);
                    let mut market_pending_usdc: HashMap<String, Decimal> = HashMap::new();

                    for event in &sr.report.events {
                        print_copy_event_btc_filtered(&prefix, event, &allowed_tokens);
                    }

                    let trades: Vec<_> = sr
                        .report
                        .trades
                        .into_iter()
                        .filter(|t| allowed_tokens.contains(&t.token_id))
                        .collect();

                    for trade in trades {
                        let side = if trade.side == "BUY" { Side::Buy } else { Side::Sell };
                        let mut exec_size = trade.our_size;
                        let mut cap_market_key: Option<String> = None;

                        if side == Side::Sell {
                            let tracked_size = {
                                let sessions = ct.lock().await;
                                sessions
                                    .iter()
                                    .find(|s| s.id == sr.session_id)
                                    .map(|s| s.trader.position_size(&trade.token_id))
                                    .unwrap_or(Decimal::ZERO)
                            };

                            if tracked_size <= Decimal::ZERO {
                                println!(
                                    "{}[SKIP] SELL sem posicao rastreada token={}",
                                    prefix,
                                    short_id(&trade.token_id, 8)
                                );
                                continue;
                            }

                            if exec_size > tracked_size {
                                println!(
                                    "{}[CLAMP] SELL size {} -> {} (posicao rastreada)",
                                    prefix, exec_size, tracked_size
                                );
                                exec_size = tracked_size;
                            }
                        }

                        if side == Side::Buy && sr.max_market_usdc > Decimal::ZERO {
                            if let Some(market) = token_market_index.get(&trade.token_id) {
                                let market_key = market.condition_id.clone();
                                let pending_usdc = market_pending_usdc
                                    .get(&market_key)
                                    .copied()
                                    .unwrap_or(Decimal::ZERO);
                                let current_usdc =
                                    copy_session_market_usdc(sr.session_id, market, &ct, &pr).await
                                        + pending_usdc;
                                let trade_usdc = trade.our_price * exec_size;
                                let remaining = sr.max_market_usdc - current_usdc;
                                cap_market_key = Some(market_key);

                                if remaining <= Decimal::ZERO {
                                    println!(
                                        "{}[CAP] wallet={} mercado={} limite={} atual={} -> SKIP",
                                        prefix,
                                        short_id(&sr.target, 6),
                                        copytrade_market_label(market),
                                        sr.max_market_usdc,
                                        current_usdc,
                                    );
                                    continue;
                                }

                                if trade_usdc > remaining {
                                    let adjusted = (remaining / trade.our_price)
                                        .round_dp_with_strategy(4, rust_decimal::RoundingStrategy::ToZero);
                                    if adjusted < dec!(1.0) {
                                        println!(
                                            "{}[CAP] wallet={} mercado={} restante={} muito baixo para 1 share -> SKIP",
                                            prefix,
                                            short_id(&sr.target, 6),
                                            copytrade_market_label(market),
                                            remaining,
                                        );
                                        continue;
                                    }

                                    println!(
                                        "{}[CAP] wallet={} mercado={} ajustando size {} -> {} (limite={}, atual={})",
                                        prefix,
                                        short_id(&sr.target, 6),
                                        copytrade_market_label(market),
                                        trade.our_size,
                                        adjusted,
                                        sr.max_market_usdc,
                                        current_usdc,
                                    );
                                    exec_size = adjusted;
                                }
                            }
                        }

                        println!(
                            "{}[EXEC] tx={} {} token={} price={} size={}",
                            prefix,
                            short_id(&trade.tx_hash, 8),
                            trade.side,
                            short_id(&trade.token_id, 8),
                            trade.our_price,
                            exec_size,
                        );

                        let exec_usdc_est = trade.our_price * exec_size;
                        let max_attempts = copy_exec_max_attempts();
                        let base_backoff_ms = copy_exec_backoff_ms();
                        for attempt in 1..=max_attempts {
                            let res = {
                                let mut c = cli.lock().await;
                                if side == Side::Buy {
                                    c.market_buy_fast(&trade.token_id, exec_usdc_est, Some(trade.our_price))
                                        .await
                                } else {
                                    c.market_sell_fast(&trade.token_id, exec_size, Some(trade.our_price))
                                        .await
                                }
                            };

                            match res {
                                Ok(r) => {
                                    {
                                        let mut sessions = ct.lock().await;
                                        if let Some(s) = sessions.iter_mut().find(|s| s.id == sr.session_id) {
                                            s.trader.record_fill(
                                                &trade.side,
                                                &trade.token_id,
                                                trade.our_price,
                                                exec_size,
                                            );
                                        }
                                    }
                                    if side == Side::Buy {
                                        if let Some(ref mk) = cap_market_key {
                                            let executed_usdc = exec_usdc_est;
                                            *market_pending_usdc.entry(mk.clone()).or_insert(Decimal::ZERO) += executed_usdc;
                                        }
                                    }
                                    if attempt == 1 {
                                        println!(
                                            "  {}[OK] order_id={:?} px~{} (estimado)",
                                            prefix, r.order_id, trade.our_price
                                        );
                                    } else {
                                        println!(
                                            "  {}[OK] order_id={:?} px~{} (estimado) (tentativa {}/{})",
                                            prefix, r.order_id, trade.our_price, attempt, max_attempts
                                        );
                                    }
                                    break;
                                }
                                Err(e) => {
                                    let detail = format_error_chain(&e);
                                    let d = detail.to_ascii_lowercase();
                                    // market_*_fast already runs an internal ladder; avoid repeating
                                    // the full outer retry cycle on typical no-fill/FOK exhaustion.
                                    let ladder_exhausted = d.contains("failed after retries")
                                        || d.contains("market buy failed")
                                        || d.contains("market sell failed")
                                        || d.contains("no fill")
                                        || d.contains("fok");
                                    let retryable = !ladder_exhausted && copy_error_retryable(&detail);
                                    println!(
                                        "  {}[FAIL] tentativa {}/{} motivo: {}",
                                        prefix,
                                        attempt,
                                        max_attempts,
                                        detail
                                    );
                                    println!("  {}[HINT] {}", prefix, copy_error_hint(&detail));

                                    if retryable && attempt < max_attempts {
                                        let wait_ms = copy_exec_backoff_for_attempt(base_backoff_ms, attempt);
                                        println!("  {}[RETRY] erro transiente, nova tentativa em {}ms", prefix, wait_ms);
                                        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                                        continue;
                                    }

                                    if ladder_exhausted {
                                        println!("  {}[GIVEUP] ladder interna esgotada (sem fill).", prefix);
                                    } else if !retryable {
                                        println!("  {}[GIVEUP] erro nao-retryable.", prefix);
                                    } else {
                                        println!("  {}[GIVEUP] esgotou tentativas.", prefix);
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }

                if !resolved_token_payouts.is_empty() {
                    let mut sessions = ct.lock().await;
                    let mut idx = 0usize;
                    while idx < sessions.len() {
                        let sid = sessions[idx].id;
                        let prefix = format!("[CT#{}]", sid);
                        let token_ids = sessions[idx].trader.open_token_ids();

                        for token_id in token_ids {
                            let Some(payout) = resolved_token_payouts.get(&token_id).copied() else {
                                continue;
                            };

                            if let Some(pnl) = sessions[idx].trader.settle_resolved_token(&token_id, payout) {
                                let verdict = if pnl > Decimal::ZERO {
                                    "WIN"
                                } else if pnl < Decimal::ZERO {
                                    "LOSS"
                                } else {
                                    "BE"
                                };
                                println!(
                                    "\n{}[SETTLED] token={} payout={} pnl={} => {}",
                                    prefix,
                                    short_id(&token_id, 8),
                                    payout,
                                    pnl.round_dp(4),
                                    verdict
                                );
                            }
                        }

                        if let Some(reason) = sessions[idx].trader.stop_reason() {
                            println!(
                                "\n[CT#{}] limite de perda atingido, parando sessao: {}",
                                sid, reason
                            );
                            print_copy_session_report(sid, &sessions[idx].trader, "loss_limit");
                            sessions.remove(idx);
                            continue;
                        }

                        idx += 1;
                    }
                }
            }
        });
    }

    // Background: poll wallet positions and keep token->shares cache updated.
    {
        let h = http.clone();
        let trader = {
            let c = client.lock().await;
            c.trader_address()
        };
        let pos = Arc::clone(&positions);
        tokio::spawn(async move {
            let base_ms = positions_poll_ms();
            let mut wait_ms = base_ms;
            let mut fail_streak = 0u32;
            loop {
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                let result = fetch_wallet_positions_public(&h, &trader, 1000).await;
                match result {
                    Ok(v) => {
                        let mut next: HashMap<String, Decimal> = HashMap::new();
                        for item in json_items(&v) {
                            let Some(asset) = item.get("asset").and_then(|x| x.as_str()) else {
                                continue;
                            };
                            let Some(size) = decimal_from_value(item.get("size")) else {
                                continue;
                            };
                            if size > Decimal::ZERO {
                                next.insert(asset.to_string(), size);
                            }
                        }
                        *pos.write().await = next;
                        fail_streak = 0;
                        wait_ms = base_ms;
                    }
                    Err(e) => {
                        let detail = e.to_string();
                        fail_streak = fail_streak.saturating_add(1);
                        wait_ms = positions_failure_delay_ms(base_ms, fail_streak, &detail);
                        if fail_streak == 1 || fail_streak % 5 == 0 {
                            warn!(
                                "positions poll fail#{} (next={}ms): {}",
                                fail_streak, wait_ms, detail
                            );
                        }
                    }
                }
            }
        });
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Background: atualiza linha de preÃƒÂ§o ao vivo Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    // TÃƒÂ©cnica: salva cursor (\x1b[s), sobe 1 linha (\x1b[A), limpa (\r\x1b[2K),
    // imprime preÃƒÂ§o, restaura cursor (\x1b[u). Funciona sem apagar o que o
    // usuÃƒÂ¡rio estÃƒÂ¡ digitando, pois o at_prompt sÃƒÂ³ ÃƒÂ© true durante read_line().
    {
        let slots_5m_ui: Vec<Arc<Mutex<Option<Market>>>> =
            asset_5m_slots.iter().map(Arc::clone).collect();
        let (b15, pr, ps, st, ap) = (
            Arc::clone(&btc15m),
            Arc::clone(&prices),
            Arc::clone(&positions),
            Arc::clone(&streaks),
            Arc::clone(&at_prompt),
        );
        tokio::spawn(async move {
            let refresh_ms = ui_refresh_ms();
            let redraw_enabled = ui_live_redraw_enabled();
            let redraw_max_chars = ui_redraw_max_chars();
            let mut tick = tokio::time::interval(Duration::from_millis(refresh_ms));
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut last_line = String::new();
            loop {
                tick.tick().await;
                if !redraw_enabled || !ap.load(Ordering::Relaxed) {
                    continue;
                }
                let line = fit_ui_line(
                    price_line(&slots_5m_ui, &b15, &pr, &ps, &st).await,
                    redraw_max_chars,
                );
                if line != last_line {
                    print!("\x1b[s\x1b[A\r\x1b[2K{}\x1b[u", line);
                    let _ = io::stdout().flush();
                    last_line = line;
                }
            }
        });
    }

    println!("\nDigite 'help' para ver os comandos.\n");

    // Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬ CLI loop Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
    let stdin = io::stdin();
    let mut active_token: Option<String> = None;

    loop {
        // Linha de preÃƒÂ§os ao vivo + prompt (fundo branco/default)
        // Layout:  <linha de preÃƒÂ§o>
        //          [token] > |cursor
        // O ticker de background atualiza a linha de preÃƒÂ§os com save/restore cursor
        let pline = fit_ui_line(
            price_line(&asset_5m_slots, &btc15m, &prices, &positions, &streaks).await,
            ui_redraw_max_chars(),
        );
        print!("\n\x1b[0m{}\n[{}] > ", pline, active_token.as_deref().unwrap_or("sem-token"));
        io::stdout().flush().ok();

        at_prompt.store(true, Ordering::Relaxed);
        let mut line = String::new();
        match stdin.lock().read_line(&mut line) {
            Ok(0)  => break,
            Err(e) => { eprintln!("stdin: {}", e); break; }
            Ok(_)  => {}
        }
        at_prompt.store(false, Ordering::Relaxed);
        let line = line.trim();
        if line.is_empty() { continue; }

        let parts: Vec<&str> = line.split_whitespace().collect();
        let cmd = parts[0].to_lowercase();

        match cmd.as_str() {

            // -- Atalhos BTC -----------------------------------------------
            // Uso: u5 [valor$] / d5 [valor$] / u15 [valor$] / d15 [valor$]
            // Proximo mercado: u5n [valor$] / d5n [valor$] / u15n [valor$] / d15n [valor$]
            "up5" | "u5" | "down5" | "d5"
            | "up15" | "u15" | "down15" | "d15"
            | "up5n" | "u5n" | "down5n" | "d5n"
            | "up15n" | "u15n" | "down15n" | "d15n" => {
                let is_next = cmd.ends_with('n');
                let base_cmd = cmd.trim_end_matches('n');

                // Determina qual mercado e qual lado
                let is5m = matches!(base_cmd, "up5" | "u5" | "down5" | "d5");
                let is_up = matches!(base_cmd, "up5" | "u5" | "up15" | "u15");
                let tf = if is5m { "5m" } else { "15m" };
                let market_kind = if is_next { "proximo" } else { "atual" };
                let label = match base_cmd {
                    "up5"   | "u5"   => if is_next { "BTC UP 5m (proximo)" } else { "BTC UP 5m" },
                    "down5" | "d5"   => if is_next { "BTC DOWN 5m (proximo)" } else { "BTC DOWN 5m" },
                    "up15"  | "u15"  => if is_next { "BTC UP 15m (proximo)" } else { "BTC UP 15m" },
                    _                => if is_next { "BTC DOWN 15m (proximo)" } else { "BTC DOWN 15m" },
                };

                let market = if is_next {
                    match find_next_btc_market(&http, tf).await {
                        Ok(m) => m,
                        Err(e) => {
                            println!("Falha ao buscar mercado {} {}: {:#}", market_kind, tf, e);
                            continue;
                        }
                    }
                } else {
                    let market_lock = if is5m { btc5m.lock().await } else { btc15m.lock().await };
                    if let Some(m) = market_lock.as_ref() {
                        m.clone()
                    } else {
                        println!("Mercado {} nao carregado.", label);
                        continue;
                    }
                };

                let tid = if is_up { market.up_token_id.clone() } else { market.down_token_id.clone() };
                ws_tx.send(WsCommand::Subscribe(vec![tid.clone()])).await.ok();
                active_token = Some(tid.clone());
                {
                    let cli = Arc::clone(&manual_client);
                    let tid_warm = tid.clone();
                    tokio::spawn(async move {
                        let mut c = cli.lock().await;
                        c.warm_order_metadata(&tid_warm).await;
                    });
                }

                let now_ms = chrono::Utc::now().timestamp_millis();
                let rem_ms = (market.end_time_ms - now_ms).max(0);
                let rem_min = rem_ms / 60_000;
                let rem_sec = (rem_ms / 1000) % 60;

                // Se vier valor, compra imediatamente
                match parts.get(1).and_then(|s| s.parse::<Decimal>().ok()) {
                    Some(dollars) => {
                        if !confirm_large_trade(label, dollars) {
                            continue;
                        }
                        println!(
                            "-> {} - comprando ${} (fecha em {:02}:{:02}) ...",
                            label, dollars, rem_min, rem_sec
                        );
                        let ask_hint = get_ask(&prices, &tid).await;
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.market_buy_fast(&tid, dollars, ask_hint).await {
                            Ok(r)  => println!(
                                "OK Compra {}: {:?} ({}ms)",
                                label,
                                r.order_id,
                                started.elapsed().as_millis()
                            ),
                            Err(e) => println!("Erro: {:#}", e),
                        }
                    }
                    None => println!(
                        "OK Token ativo: {}  (fecha em {:02}:{:02}; dica: {} 10 compra $10)",
                        label, rem_min, rem_sec, cmd
                    ),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Token manual Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            // -- Atalhos ETH / SOL / XRP  5m --------------------------------
            // eu5 [valor$] = ETH UP 5m, ed5 = ETH DOWN 5m
            // su5 / sd5 = SOL, xu5 / xd5 = XRP
            // Append 'n' for next market: eu5n, sd5n, etc.
            "eu5" | "ed5" | "eu5n" | "ed5n"
            | "su5" | "sd5" | "su5n" | "sd5n"
            | "xu5" | "xd5" | "xu5n" | "xd5n" => {
                let is_next = cmd.ends_with('n');
                let base_cmd = cmd.trim_end_matches('n');

                let (slot_idx, asset_name) = match &base_cmd[..1] {
                    "e" => (1usize, "ETH"),
                    "s" => (2usize, "SOL"),
                    "x" => (3usize, "XRP"),
                    _   => unreachable!(),
                };
                let is_up = base_cmd.contains('u');
                let side_label = if is_up { "UP" } else { "DOWN" };
                let label = if is_next {
                    format!("{} {} 5m (proximo)", asset_name, side_label)
                } else {
                    format!("{} {} 5m", asset_name, side_label)
                };

                let profile = &ASSETS[slot_idx];
                let market = if is_next {
                    match find_next_asset_market(&http, profile, "5m").await {
                        Ok(m) => m,
                        Err(e) => {
                            println!("Falha ao buscar mercado {} 5m proximo: {:#}", asset_name, e);
                            continue;
                        }
                    }
                } else {
                    let lock = asset_5m_slots[slot_idx].lock().await;
                    if let Some(m) = lock.as_ref() {
                        m.clone()
                    } else {
                        println!("Mercado {} 5m nao carregado.", asset_name);
                        continue;
                    }
                };

                let tid = if is_up { market.up_token_id.clone() } else { market.down_token_id.clone() };
                ws_tx.send(WsCommand::Subscribe(vec![tid.clone()])).await.ok();
                active_token = Some(tid.clone());
                {
                    let cli = Arc::clone(&manual_client);
                    let tid_warm = tid.clone();
                    tokio::spawn(async move {
                        let mut c = cli.lock().await;
                        c.warm_order_metadata(&tid_warm).await;
                    });
                }

                let now_ms = chrono::Utc::now().timestamp_millis();
                let rem_ms = (market.end_time_ms - now_ms).max(0);
                let rem_min = rem_ms / 60_000;
                let rem_sec = (rem_ms / 1000) % 60;

                match parts.get(1).and_then(|s| s.parse::<Decimal>().ok()) {
                    Some(dollars) => {
                        if !confirm_large_trade(&label, dollars) {
                            continue;
                        }
                        println!(
                            "-> {} - comprando ${} (fecha em {:02}:{:02}) ...",
                            label, dollars, rem_min, rem_sec
                        );
                        let ask_hint = get_ask(&prices, &tid).await;
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.market_buy_fast(&tid, dollars, ask_hint).await {
                            Ok(r)  => println!(
                                "OK Compra {}: {:?} ({}ms)",
                                label, r.order_id, started.elapsed().as_millis()
                            ),
                            Err(e) => println!("Erro: {:#}", e),
                        }
                    }
                    None => println!(
                        "OK Token ativo: {}  (fecha em {:02}:{:02}; dica: {} 10 compra $10)",
                        label, rem_min, rem_sec, cmd
                    ),
                }
            }

            // ── Hedge: dispara compras em múltiplos ativos simultaneamente ──────
            // hg <token1> <token2> ... <valor>
            // Tokens: bu=BTC UP, bd=BTC DOWN, eu=ETH UP, ed=ETH DOWN,
            //         su=SOL UP, sd=SOL DOWN, xu=XRP UP, xd=XRP DOWN
            // Ex: hg bd xu 10  → compra BTC DOWN e XRP UP com $10 cada
            "hg" | "hedge" => {
                // Parse: last numeric arg = dollars, rest = token codes
                let mut token_codes: Vec<&str> = Vec::new();
                let mut dollars: Option<Decimal> = None;
                for p in parts.iter().skip(1) {
                    if let Ok(d) = p.parse::<Decimal>() {
                        dollars = Some(d);
                    } else {
                        token_codes.push(p);
                    }
                }
                let Some(dollars) = dollars else {
                    println!("Uso: hg <tokens> <valor>   Ex: hg bd xu 10");
                    println!("  Tokens: bu bd eu ed su sd xu xd");
                    continue;
                };
                if token_codes.is_empty() {
                    println!("Informe ao menos 2 tokens. Ex: hg bd xu 10");
                    continue;
                }
                if !confirm_large_trade("hedge", dollars) {
                    continue;
                }

                // Resolve token IDs
                let mut buys: Vec<(String, String)> = Vec::new(); // (label, token_id)
                let mut missing = false;
                for code in &token_codes {
                    let (slot_idx, asset_name, is_up) = match *code {
                        "bu" => (0usize, "BTC", true),
                        "bd" => (0usize, "BTC", false),
                        "eu" => (1usize, "ETH", true),
                        "ed" => (1usize, "ETH", false),
                        "su" => (2usize, "SOL", true),
                        "sd" => (2usize, "SOL", false),
                        "xu" => (3usize, "XRP", true),
                        "xd" => (3usize, "XRP", false),
                        _ => {
                            println!("Token desconhecido: {}. Use: bu bd eu ed su sd xu xd", code);
                            missing = true;
                            break;
                        }
                    };
                    let lock = asset_5m_slots[slot_idx].lock().await;
                    let Some(market) = lock.as_ref() else {
                        println!("Mercado {} 5m nao carregado.", asset_name);
                        missing = true;
                        break;
                    };
                    let tid = if is_up { market.up_token_id.clone() } else { market.down_token_id.clone() };
                    let side = if is_up { "UP" } else { "DOWN" };
                    buys.push((format!("{} {}", asset_name, side), tid));
                }
                if missing { continue; }

                // Fetch current ask prices to compute proportional allocation
                let mut ask_prices: Vec<Decimal> = Vec::new();
                for (_, tid) in &buys {
                    let ask = get_ask(&prices, tid).await.unwrap_or(dec!(0.50));
                    ask_prices.push(ask);
                }
                let price_sum: Decimal = ask_prices.iter().sum();
                if price_sum <= Decimal::ZERO {
                    println!("Erro: nao foi possivel obter precos.");
                    continue;
                }

                // Each leg gets dollars × (its_price / sum_of_prices)
                // This ensures equal shares (and equal payout) on all legs
                let legs: Vec<(String, String, Decimal, Decimal)> = buys.iter().zip(ask_prices.iter())
                    .map(|((label, tid), ask)| {
                        let alloc = (dollars * ask / price_sum).round_dp(2).max(dec!(1));
                        (label.clone(), tid.clone(), *ask, alloc)
                    })
                    .collect();

                let shares_per_leg = if ask_prices[0] > Decimal::ZERO {
                    (legs[0].3 / legs[0].2).round_dp(1)
                } else { Decimal::ZERO };

                println!("HEDGE: total ${} | soma precos {:.3} | ~{} shares cada",
                    dollars, price_sum, shares_per_leg);
                for (label, _, ask, alloc) in &legs {
                    println!("  {} @ {:.3} -> ${}", label, ask, alloc);
                }

                // Execute all buys in parallel
                let mut handles = Vec::new();
                for (label, tid, ask, alloc) in legs {
                    let cli = Arc::clone(&manual_client);
                    handles.push(tokio::spawn(async move {
                        let started = std::time::Instant::now();
                        let mut c = cli.lock().await;
                        match c.market_buy_fast(&tid, alloc, Some(ask)).await {
                            Ok(r)  => println!("  OK {} -> {:?} ({}ms)", label, r.order_id, started.elapsed().as_millis()),
                            Err(e) => println!("  ERRO {} -> {:#}", label, e),
                        }
                    }));
                }
                for h in handles { let _ = h.await; }
            }

            "market" | "m" => {
                match parts.get(1) {
                    Some(tid) => {
                        let tid = tid.to_string();
                        ws_tx.send(WsCommand::Subscribe(vec![tid.clone()])).await.ok();
                        active_token = Some(tid.clone());
                        {
                            let cli = Arc::clone(&manual_client);
                            let tid_warm = tid.clone();
                            tokio::spawn(async move {
                                let mut c = cli.lock().await;
                                c.warm_order_metadata(&tid_warm).await;
                            });
                        }
                        println!("Token ativo: {}", tid);
                    }
                    None => println!("Uso: market <token_id>"),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ PreÃƒÂ§o Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "price" | "p" => {
                let line = price_line(&asset_5m_slots, &btc15m, &prices, &positions, &streaks).await;
                println!("{}", line);
                if let Some(ref tid) = active_token {
                    let bid = get_bid(&prices, tid).await;
                    let ask = get_ask(&prices, tid).await;
                    println!("  Token ativo Ã¢â‚¬â€ BID: {}  ASK: {}", fp(bid), fp(ask));
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Compra a mercado Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "buy" | "b" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match parts.get(1).and_then(|s| s.parse::<Decimal>().ok()) {
                    Some(d) => {
                        if !confirm_large_trade("buy", d) {
                            continue;
                        }
                        let ask_hint = get_ask(&prices, &tid).await;
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.market_buy_fast(&tid, d, ask_hint).await {
                            Ok(r)  => println!("Ã¢Å“â€œ Compra: {:?} ({}ms)", r.order_id, started.elapsed().as_millis()),
                            Err(e) => println!("Erro: {:#}", e),
                        }
                    }
                    None => println!("Uso: buy <dollars>"),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Venda a mercado Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "sell" | "s" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match parts.get(1).and_then(|s| s.parse::<Decimal>().ok()) {
                    Some(sh) => {
                        let bid_hint = get_bid(&prices, &tid).await;
                        let px_ref = bid_hint
                            .or(get_ask(&prices, &tid).await)
                            .unwrap_or(dec!(0.50));
                        let est_usdc = sh * px_ref;
                        if !confirm_large_trade("sell", est_usdc) {
                            continue;
                        }
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.market_sell_fast(&tid, sh, bid_hint).await {
                            Ok(r)  => println!("Ã¢Å“â€œ Venda: {:?} ({}ms)", r.order_id, started.elapsed().as_millis()),
                            Err(e) => {
                                let detail = e.to_string();
                                let d = detail.to_ascii_lowercase();
                                let fok_like = d.contains("fok") || d.contains("no fill");
                                if fok_like {
                                    let base = bid_hint.unwrap_or(dec!(0.50));
                                    let fallback_price = (base - dec!(0.10)).max(dec!(0.01));
                                    println!(
                                        "FOK sem fill. Fallback: LIMIT GTC @{} ...",
                                        fallback_price
                                    );
                                    match c
                                        .limit_order(&tid, Side::Sell, fallback_price, sh, OrderType::Gtc)
                                        .await
                                    {
                                        Ok(r2) => println!(
                                            "Ã¢Å“â€œ Venda (fallback GTC): {:?} ({}ms)",
                                            r2.order_id,
                                            started.elapsed().as_millis()
                                        ),
                                        Err(e2) => println!(
                                            "Erro no FOK e no fallback GTC:\n  FOK: {}\n  GTC: {:#}",
                                            detail, e2
                                        ),
                                    }
                                } else {
                                    println!("Erro: {:#}", e);
                                }
                            }
                        }
                    }
                    None => println!("Uso: sell <shares>"),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Limite compra Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "bl" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match p2d(&parts, 1) {
                    Ok((p, s)) => {
                        let est_usdc = p * s;
                        if !confirm_large_trade("bl", est_usdc) {
                            continue;
                        }
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.limit_order(&tid, Side::Buy, p, s, OrderType::Gtc).await {
                            Ok(r)  => println!(
                                "Ã¢Å“â€œ Limite compra: {:?} ({}ms)",
                                r.order_id,
                                started.elapsed().as_millis()
                            ),
                            Err(e) => println!("Erro: {:#}", e),
                        }
                    }
                    Err(e) => println!("Uso: bl <preÃƒÂ§o> <shares> Ã¢â‚¬â€ {}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Limite venda Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "lv" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match p2d(&parts, 1) {
                    Ok((p, s)) => {
                        let est_usdc = p * s;
                        if !confirm_large_trade("lv", est_usdc) {
                            continue;
                        }
                        let started = std::time::Instant::now();
                        let mut c = manual_client.lock().await;
                        match c.limit_order(&tid, Side::Sell, p, s, OrderType::Gtc).await {
                            Ok(r)  => println!(
                                "Ã¢Å“â€œ Limite venda: {:?} ({}ms)",
                                r.order_id,
                                started.elapsed().as_millis()
                            ),
                            Err(e) => println!("Erro: {:#}", e),
                        }
                    }
                    Err(e) => println!("Uso: lv <preÃƒÂ§o> <shares> Ã¢â‚¬â€ {}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Stop-loss Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "stop" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match p2d(&parts, 1) {
                    Ok((p, s)) => {
                        let id = add_stop_loss(&stops, &tid, "pos", s, p).await;
                        println!("Ã¢Å“â€œ Stop-loss #{} @ {}", id, p);
                    }
                    Err(e) => println!("Uso: stop <preÃƒÂ§o> <shares> Ã¢â‚¬â€ {}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Take-profit Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "tp" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match p2d(&parts, 1) {
                    Ok((p, s)) => {
                        let id = add_take_profit(&stops, &tid, "pos", s, p).await;
                        println!("Ã¢Å“â€œ Take-profit #{} @ {}", id, p);
                    }
                    Err(e) => println!("Uso: tp <preÃƒÂ§o> <shares> Ã¢â‚¬â€ {}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Trailing stop Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "trail" => {
                let tid = req_token(&active_token)?; if tid.is_empty() { continue; }
                match p2d(&parts, 1) {
                    Ok((shares, dist)) => {
                        let cur = get_mid(&prices, &tid).await.unwrap_or_default();
                        if cur.is_zero() { println!("PreÃƒÂ§o indisponÃƒÂ­vel."); continue; }
                        let id = add_trailing_stop(&stops, &tid, "pos", shares, dist, cur).await;
                        println!("Ã¢Å“â€œ Trailing-stop #{} dist={} atual={}", id, dist, cur);
                    }
                    Err(e) => println!("Uso: trail <shares> <distÃƒÂ¢ncia> Ã¢â‚¬â€ {}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Listar / cancelar stops Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "stops" => {
                let list = list_stops(&stops).await;
                if list.is_empty() {
                    println!("Nenhum stop ativo.");
                } else {
                    println!("{:<5} {:<5} {:<14} {:<10} {:<10}", "ID", "Tipo", "Token", "Shares", "Gatilho");
                    println!("{}", "Ã¢â€â‚¬".repeat(48));
                    for s in &list {
                        println!("{:<5} {:<5} {:<14} {:<10} {:<10}",
                            s.id, s.kind, &s.token_id[s.token_id.len().saturating_sub(14)..], s.size, s.trigger);
                    }
                }
            }

            "cs" => {
                match parts.get(1).and_then(|s| s.parse::<u64>().ok()) {
                    Some(id) => { cancel_stop(&stops, id).await; println!("Ã¢Å“â€œ Stop #{} cancelado", id); }
                    None => println!("Uso: cs <id>"),
                }
            }

            "ca" => {
                let started = std::time::Instant::now();
                let mut c = manual_client.lock().await;
                match c.cancel_all().await {
                    Ok(_)  => println!("Ã¢Å“â€œ Todas as ordens canceladas ({}ms)", started.elapsed().as_millis()),
                    Err(e) => println!("Erro: {:#}", e),
                }
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Copytrade Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "ct" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {

                    Some("start") => {
                        let wallet = match parts.get(2) {
                            Some(w) => w.to_string(),
                            None => { println!("Uso: ct start <wallet> <sizing> [loss_limit] [max_market] [max_price] [min_price]"); continue; }
                        };
                        let sizing_str = parts.get(3).copied().unwrap_or("5");
                        let sizing = match parse_sizing(sizing_str) {
                            Ok(s)  => s,
                            Err(e) => { println!("Sizing invalido ({}). Exemplos: 5 | $5 | 50% | 2x", e); continue; }
                        };
                        let loss: Decimal = parts.get(4)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(Decimal::from(50));
                        let max_market: Decimal = parts.get(5)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(Decimal::from(50));
                        let max_price: Decimal = parts.get(6)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(Decimal::ZERO);
                        let min_price: Decimal = parts.get(7)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(Decimal::ZERO);

                        if loss < Decimal::ZERO {
                            println!("loss_limit deve ser >= 0");
                            continue;
                        }
                        if max_market < Decimal::ZERO {
                            println!("max_market deve ser >= 0");
                            continue;
                        }

                        let id = copy_next_id.fetch_add(1, Ordering::Relaxed);
                        let sizing_disp = copy_sizing_label(&sizing);
                        let market_cap_disp = if max_market > Decimal::ZERO {
                            format!("${}", max_market)
                        } else {
                            "desligado".to_string()
                        };
                        let base_poll_ms = ct_poll_base_ms();
                        let stagger_ms = ((id as u64 % 7) * 300).min(base_poll_ms);

                        copy_traders.lock().await.push(CopySession {
                            id,
                            trader: CopyTrader::new(CopyConfig {
                                target: wallet.clone(),
                                sizing,
                                loss_limit: loss,
                                min_trade_usdc: Decimal::ZERO,
                                max_market_usdc: max_market,
                                max_entry_price: max_price,
                                min_entry_price: min_price,
                            }),
                            next_poll_at: std::time::Instant::now() + Duration::from_millis(stagger_ms),
                            fail_streak: 0,
                        });

                        let active_all_markets = current_copytrade_all_markets(&asset_5m_slots, &btc15m).await;
                        if !active_all_markets.is_empty() {
                            let mut warm_tokens: Vec<String> = Vec::new();
                            for m in &active_all_markets {
                                warm_tokens.push(m.up_token_id.clone());
                                warm_tokens.push(m.down_token_id.clone());
                            }
                            warm_tokens.sort();
                            warm_tokens.dedup();

                            let mut c = client.lock().await;
                            for tid in &warm_tokens {
                                c.warm_order_metadata(tid).await;
                            }
                        }

                        let price_filter_disp = if max_price > Decimal::ZERO && max_price < Decimal::ONE {
                            if min_price > Decimal::ZERO {
                                format!("${} - ${}", min_price, max_price)
                            } else {
                                format!("max ${}", max_price)
                            }
                        } else if min_price > Decimal::ZERO {
                            format!("min ${}", min_price)
                        } else {
                            "desligado".to_string()
                        };

                        println!("[OK] Copytrade iniciado (#{}).", id);
                        println!("  Carteira:    {}", wallet);
                        println!("  Sizing:      {}", sizing_disp);
                        println!("  Loss limit:  ${}", loss);
                        println!("  Max/mercado: {}", market_cap_disp);
                        println!("  Filtro preco: {}", price_filter_disp);
                        println!("  Polling:     adaptativo (base={}ms)", base_poll_ms);
                        println!("  Ativos:      BTC, ETH, SOL, XRP (5m/15m)");
                    }

                    Some("stop") => {
                        match parts.get(2).map(|s| s.to_ascii_lowercase()) {
                            None => {
                                let mut lock = copy_traders.lock().await;
                                let n = lock.len();
                                for s in lock.iter() {
                                    print_copy_session_report(s.id, &s.trader, "manual_stop");
                                }
                                lock.clear();
                                println!("[OK] Copytrade parado: {} sessao(oes) encerradas.", n);
                            }
                            Some(v) if v == "all" => {
                                let mut lock = copy_traders.lock().await;
                                let n = lock.len();
                                for s in lock.iter() {
                                    print_copy_session_report(s.id, &s.trader, "manual_stop_all");
                                }
                                lock.clear();
                                println!("[OK] Copytrade parado: {} sessao(oes) encerradas.", n);
                            }
                            Some(id_s) => {
                                let id: u32 = match id_s.parse() {
                                    Ok(v) => v,
                                    Err(_) => {
                                        println!("Uso: ct stop <id|all>");
                                        continue;
                                    }
                                };
                                let mut lock = copy_traders.lock().await;
                                if let Some(pos) = lock.iter().position(|s| s.id == id) {
                                    let s = lock.remove(pos);
                                    print_copy_session_report(s.id, &s.trader, "manual_stop_id");
                                    println!("[OK] Sessao CT #{} parada.", id);
                                } else {
                                    println!("Nenhuma sessao CT com id={}", id);
                                }
                            }
                        }
                    }

                    Some("status") | Some("list") => {
                        let lock = copy_traders.lock().await;
                        if lock.is_empty() {
                            println!("Copytrade: inativo");
                        } else {
                            println!("Copytrade: {} sessao(oes) ativas", lock.len());
                            for s in lock.iter() {
                                let cap_disp = if s.trader.config.max_market_usdc > Decimal::ZERO {
                                    format!("${}", s.trader.config.max_market_usdc)
                                } else {
                                    "off".to_string()
                                };
                                println!(
                                    "  #{} wallet={} sizing={} loss=${} max/mercado={} exec={} settled={} wr={:.2}% pnl={:.2} risk_open={:.2} pnl_floor={:.2} fail_streak={}",
                                    s.id,
                                    s.trader.config.target,
                                    copy_sizing_label(&s.trader.config.sizing),
                                    s.trader.config.loss_limit,
                                    cap_disp,
                                    s.trader.trades_executed,
                                    s.trader.settled_trades,
                                    s.trader.winrate_pct(),
                                    s.trader.total_pnl,
                                    s.trader.open_risk_usdc(),
                                    s.trader.pnl_floor(),
                                    s.fail_streak,
                                );
                            }
                        }
                    }

                    _ => println!(
                        "Uso:
  ct start <wallet> <sizing> [loss_limit] [max_market]
  ct stop [id|all]
  ct status"
                    ),
                }
            }

            "orders" | "o" => {
                let mut c = client.lock().await;
                let trader = c.trader_address();
                let live_res = c.open_orders().await;
                let recent_res = c.recent_wallet_trades(20).await;

                println!("Carteira trader: {}", trader);

                let mut live_count = 0usize;
                match live_res {
                    Ok(r) => {
                        let items = json_items(&r);
                        live_count = items.len();
                        println!("Ordens LIVE (CLOB/L2): {}", live_count);
                        for (idx, item) in items.iter().take(10).enumerate() {
                            let id = item
                                .get("id")
                                .or_else(|| item.get("orderID"))
                                .or_else(|| item.get("order_id"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("?");
                            let side = item.get("side").and_then(|v| v.as_str()).unwrap_or("?");
                            let status = item.get("status").and_then(|v| v.as_str()).unwrap_or("?");
                            let price = json_scalar(item.get("price")).unwrap_or_else(|| "?".to_string());
                            let size = json_scalar(
                                item.get("size")
                                    .or_else(|| item.get("original_size"))
                                    .or_else(|| item.get("size_matched"))
                            ).unwrap_or_else(|| "?".to_string());
                            println!(
                                "  {:02}. {} id={} price={} size={} status={}",
                                idx + 1,
                                side,
                                short_id(id, 14),
                                price,
                                size,
                                status
                            );
                        }
                        if live_count == 0 {
                            println!("  nenhuma ordem LIVE encontrada.");
                        }
                    }
                    Err(e) => println!("Erro ao buscar ordens LIVE: {:#}", e),
                }

                let mut recent_count = 0usize;
                match recent_res {
                    Ok(r) => {
                        let items = json_items(&r);
                        recent_count = items.len();
                        println!("Trades recentes da carteira (site + bot): {}", recent_count);
                        for (idx, item) in items.iter().take(10).enumerate() {
                            let ts = json_scalar(item.get("timestamp")).unwrap_or_else(|| "?".to_string());
                            let side = item.get("side").and_then(|v| v.as_str()).unwrap_or("?");
                            let outcome = item.get("outcome").and_then(|v| v.as_str()).unwrap_or("?");
                            let usdc = json_scalar(
                                item.get("usdcSize")
                                    .or_else(|| item.get("usdc_size"))
                            ).unwrap_or_else(|| "?".to_string());
                            let price = json_scalar(item.get("price")).unwrap_or_else(|| "?".to_string());
                            let slug = item
                                .get("slug")
                                .or_else(|| item.get("eventSlug"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("-");
                            println!(
                                "  {:02}. ts={} {} {} usdc={} price={} slug={}",
                                idx + 1,
                                ts,
                                side,
                                outcome,
                                usdc,
                                price,
                                slug
                            );
                        }
                        if recent_count == 0 {
                            println!("  nenhum trade recente encontrado.");
                        }
                    }
                    Err(e) => println!("Erro ao buscar trades recentes: {:#}", e),
                }

                if live_count == 0 && recent_count > 0 {
                    println!(
                        "Obs: compras feitas no site podem executar na hora e nao ficar como ordem LIVE; por isso aparecem em trades recentes."
                    );
                }
            }

            "balance" | "bal" => {
                let c = client.lock().await;
                match c.balance_allowance().await {
                    Ok(r) => {
                        // Mostra JSON completo para depuraÃƒÂ§ÃƒÂ£o
                        println!("{}", serde_json::to_string_pretty(&r).unwrap());
                        let bal = r["balance"].as_str()
                            .map(String::from)
                            .or_else(|| r["balance"].as_f64().map(|n| format!("{:.6}", n)))
                            .unwrap_or_else(|| format!("{}", r));
                        println!("Saldo: {} USDC", bal);
                    }
                    Err(e) => println!("Erro: {:#}", e),
                }
            }

            "markets" => {
                let m5  = btc5m.lock().await;
                let m15 = btc15m.lock().await;
                println!("BTC 5m:  {}", m5.as_ref().map(|m| m.question.as_str()).unwrap_or("nÃƒÂ£o carregado"));
                println!("BTC 15m: {}", m15.as_ref().map(|m| m.question.as_str()).unwrap_or("nÃƒÂ£o carregado"));
            }

            // Ã¢â€â‚¬Ã¢â€â‚¬ Bot autÃƒÂ´nomo Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
            "bot" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        bot_running.store(false, Ordering::Relaxed);
                        println!("Ã¯Â¿Â½?Ã¯Â¿Â½  Bot autÃƒÂ´nomo parado.");
                    }
                    Some("status") => {
                        if bot_running.load(Ordering::Relaxed) {
                            println!("Bot: ATIVO (24h | stake dinÃƒÂ¢mico por performance)");
                        } else {
                            println!("Bot: INATIVO Ã¢â‚¬â€ use 'bot start' para iniciar");
                        }
                    }
                    _ => {
                        // "bot [valor]" ou "bot start [valor]"
                        // Aceita: bot 10 | bot start 10 | bot start
                        if bot_running.load(Ordering::Relaxed) {
                            println!("Bot jÃƒÂ¡ estÃƒÂ¡ rodando. Use 'bot stop' para parar.");
                        } else {
                            // Procura valor em parts[1] ou parts[2]
                            let stake: Decimal = parts.iter().skip(1)
                                .find_map(|s| s.parse::<Decimal>().ok())
                                .unwrap_or(Decimal::from(10));

                            bot_running.store(true, Ordering::Relaxed);
                            println!("Ã°Å¸Â¤â€“ Bot autÃƒÂ´nomo INICIADO");
                            println!("   Janela: 24h | Stake base: ${}/ordem", stake);
                            println!("   Filtros: streak, direÃƒÂ§ÃƒÂ£o (>$0.85), oracle BTC, volume");
                            println!("   Use 'bot stop' para parar.\n");

                            let br   = Arc::clone(&bot_running);
                            let cli  = Arc::clone(&client);
                            let b5   = Arc::clone(&btc5m);
                            let b15  = Arc::clone(&btc15m);
                            let pr   = Arc::clone(&prices);
                            let orc  = Arc::clone(&oracle);
                            let h    = http.clone();
                            tokio::spawn(async move {
                                let cfg = BotConfig {
                                    stake_usdc: stake,
                                    direction_threshold: rust_decimal_macros::dec!(0.85),
                                };
                                if let Err(e) = run_bot(cli, h, b5, b15, pr, orc, cfg, br).await {
                                    println!("\n[ERRO] Bot encerrado com erro: {:#}", e);
                                } else {
                                    println!("\n[OK] Bot encerrado.");
                                }
                            });
                        }
                    }
                }
            }

            // ── Sniper BTC ────────────────────────────────────────────────
            "sniper" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper.stop().await;
                        println!("Sniper parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper.status().await);
                    }
                    _ => {
                        if sniper.is_running().await {
                            println!("Sniper ja esta rodando. Use 'sniper stop' para parar.");
                        } else {
                            // Parse optional args: sniper [stake] [threshold] [max_entry]
                            let stake: Decimal = parts.iter().skip(1)
                                .find_map(|s| s.parse::<Decimal>().ok())
                                .unwrap_or(dec!(10));

                            // Update config
                            {
                                let mut cfg = sniper.config.write().await;
                                cfg.stake_usd = stake;
                                // Check for threshold= and max_entry= flags
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("threshold=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("dthreshold=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.down_threshold_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("dth=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.down_threshold_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("down=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.enable_down_trades =
                                            v == "on" || v == "1" || v == "true" || v == "yes";
                                    }
                                    if let Some(v) = p.strip_prefix("max=") {
                                        if let Ok(m) = v.parse::<Decimal>() {
                                            cfg.max_entry_price = m;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.wait_window_secs = w;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("trend=") {
                                        if let Ok(t) = v.parse::<u64>() {
                                            cfg.trend_window_secs = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tmin=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.trend_min_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("confirm=") {
                                        if let Ok(c) = v.parse::<u64>() {
                                            cfg.confirm_secs = c;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("hours=") {
                                        // "hours=7-12" or "hours=off"
                                        if v == "off" || v == "none" {
                                            cfg.skip_hours_est.clear();
                                        } else if let Some((a, b)) = v.split_once('-') {
                                            if let (Ok(start), Ok(end)) = (a.parse::<u32>(), b.parse::<u32>()) {
                                                cfg.skip_hours_est = (start..=end).collect();
                                            }
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vwin=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.volume_window_secs = w.max(1);
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vmin=") {
                                        if let Ok(n) = v.parse::<usize>() {
                                            cfg.min_trades_in_volume_window = n;
                                        }
                                    }
                                }
                            }

                            let cfg = sniper.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER MULTI-ASSET INICIADO ({})", asset_names.join(", "));
                            println!(
                                "   Stake: ${}/trade | UP {}% | DOWN {}% ({})",
                                cfg.stake_usd,
                                cfg.threshold_pct,
                                cfg.down_threshold_pct,
                                if cfg.enable_down_trades { "down:on" } else { "down:off" },
                            );
                            println!("   Max entry: ${} | Window: {}s", cfg.max_entry_price, cfg.wait_window_secs);
                            println!("   Trend filter: {}s window | min {}%", cfg.trend_window_secs, cfg.trend_min_pct);
                            println!("   Confirm: {}s | Skip hours (EST): {:?}", cfg.confirm_secs, cfg.skip_hours_est);
                            println!(
                                "   Volume filter: min {} trades / {}s",
                                cfg.min_trades_in_volume_window,
                                cfg.volume_window_secs
                            );
                            println!("   Use 'sniper stop' para parar.\n");
                            drop(cfg);

                            let sn = Arc::clone(&sniper);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            // Build SniperAsset list for all configured assets
                            let mut sniper_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(tk) = asset_tickers.get(i) {
                                    if let Some(slot) = asset_5m_slots.get(i) {
                                        sniper_assets.push(SniperAsset {
                                            name: profile.name.to_string(),
                                            ticker: Arc::clone(tk),
                                            market_slot: Arc::clone(slot),
                                        });
                                    }
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(sniper_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }


            "sniper2" | "s2" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper2.stop().await;
                        println!("Sniper2 parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper2.status().await);
                    }
                    _ => {
                        if sniper2.is_running().await {
                            println!("Sniper2 ja esta rodando. Use 'sniper2 stop' para parar.");
                        } else {
                            // Parse optional budget: sniper2 [budget]
                            let budget: Decimal = parts.iter().skip(1)
                                .find_map(|s| s.parse::<Decimal>().ok())
                                .unwrap_or(dec!(100));

                            // Update config
                            {
                                let mut cfg = sniper2.config.write().await;
                                // Always start from the original Sniper2 defaults on each run,
                                // then apply only the CLI overrides from this command.
                                *cfg = Sniper2Config::default();
                                cfg.budget_usd = budget;
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.wait_window_secs = w;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("trend=") {
                                        if let Ok(t) = v.parse::<u64>() {
                                            cfg.trend_window_secs = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tmin=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.trend_min_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("min=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_min = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("max=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_max = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("fbuy=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            let frac = if t > Decimal::ONE { t / dec!(100) } else { t };
                                            cfg.first_buy_min_frac = frac;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("minord=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.min_order_usd = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("pmax=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.max_entry_price = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("cooldown=") {
                                        if let Ok(c) = v.parse::<u64>() {
                                            cfg.cooldown_secs = c;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("down=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.enable_down_trades =
                                            v == "on" || v == "1" || v == "true" || v == "yes";
                                    }
                                    if let Some(v) = p.strip_prefix("resolve=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.resolve_after_close = !(
                                            v == "proxy" || v == "book" || v == "fast" || v == "preclose"
                                        );
                                    }
                                    if let Some(v) = p.strip_prefix("hours=") {
                                        if v == "off" || v == "none" {
                                            cfg.skip_hours_est.clear();
                                        } else if let Some((a, b)) = v.split_once('-') {
                                            if let (Ok(start), Ok(end)) = (a.parse::<u32>(), b.parse::<u32>()) {
                                                cfg.skip_hours_est = (start..=end).collect();
                                            }
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vwin=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.volume_window_secs = w.max(1);
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vmin=") {
                                        if let Ok(n) = v.parse::<usize>() {
                                            cfg.min_trades_in_volume_window = n;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() {
                                            cfg.bankroll = b;
                                        }
                                    }
                                }

                                // Safety clamps.
                                if cfg.threshold_max <= cfg.threshold_min {
                                    cfg.threshold_max = cfg.threshold_min + dec!(0.01);
                                }
                                if cfg.first_buy_min_frac < Decimal::ZERO {
                                    cfg.first_buy_min_frac = Decimal::ZERO;
                                }
                                if cfg.first_buy_min_frac > Decimal::ONE {
                                    cfg.first_buy_min_frac = Decimal::ONE;
                                }
                                if cfg.min_order_usd < dec!(1) {
                                    cfg.min_order_usd = dec!(1);
                                }
                                if cfg.max_entry_price < dec!(0.05) {
                                    cfg.max_entry_price = dec!(0.05);
                                }
                            }

                            let cfg = sniper2.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER2 LINEAR DCA INICIADO ({})", asset_names.join(", "));
                            println!("   Budget: ${}/candle", cfg.budget_usd);
                            println!(
                                "   Range: min {}% -> max {}% | first buy min {}%",
                                cfg.threshold_min,
                                cfg.threshold_max,
                                (cfg.first_buy_min_frac * dec!(100)).round()
                            );
                            println!(
                                "   Min order: ${} | Max price: ${}",
                                cfg.min_order_usd,
                                cfg.max_entry_price
                            );
                            println!("   Cooldown: {}s | Down: {}", cfg.cooldown_secs,
                                if cfg.enable_down_trades { "on" } else { "off" });
                            println!("   Trend: {}s | min {}%", cfg.trend_window_secs, cfg.trend_min_pct);
                            println!("   Volume: min {} trades/{}s", cfg.min_trades_in_volume_window, cfg.volume_window_secs);
                            println!(
                                "   Resolve: {}",
                                if cfg.resolve_after_close { "close (oficial)" } else { "proxy (pre-close)" }
                            );
                            println!("   Hours skip (EST): {:?}", cfg.skip_hours_est);
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2} (paper)", cfg.bankroll);
                            }
                            println!("   Use 'sniper2 stop' para parar.\n");
                            drop(cfg);
                            sniper2.reset_bankroll().await;

                            let sn = Arc::clone(&sniper2);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            let mut sniper2_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(tk) = asset_tickers.get(i) {
                                    if let Some(slot) = asset_5m_slots.get(i) {
                                        sniper2_assets.push(Sniper2Asset {
                                            name: profile.name.to_string(),
                                            ticker: Arc::clone(tk),
                                            market_slot: Arc::clone(slot),
                                        });
                                    }
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(sniper2_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            "sniper3" | "s3" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper3.stop().await;
                        println!("Sniper3 parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper3.status().await);
                    }
                    _ => {
                        if sniper3.is_running().await {
                            println!("Sniper3 ja esta rodando. Use 'sniper3 stop' para parar.");
                        } else {
                            // Parse optional budget: sniper3 [budget]
                            let budget: Decimal = parts.iter().skip(1)
                                .find_map(|s| s.parse::<Decimal>().ok())
                                .unwrap_or(dec!(100));

                            // Update config
                            {
                                let mut cfg = sniper3.config.write().await;
                                cfg.budget_usd = budget;
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.wait_window_secs = w;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("trend=") {
                                        if let Ok(t) = v.parse::<u64>() {
                                            cfg.trend_window_secs = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tmin=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.trend_min_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("min=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_min = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("max=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_max = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("fbuy=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            let frac = if t > Decimal::ONE { t / dec!(100) } else { t };
                                            cfg.first_buy_min_frac = frac;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("minord=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.min_order_usd = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("pmax=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.max_entry_price = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("cooldown=") {
                                        if let Ok(c) = v.parse::<u64>() {
                                            cfg.cooldown_secs = c;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("down=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.enable_down_trades =
                                            v == "on" || v == "1" || v == "true" || v == "yes";
                                    }
                                    if let Some(v) = p.strip_prefix("resolve=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.resolve_after_close = !(
                                            v == "proxy" || v == "book" || v == "fast" || v == "preclose"
                                        );
                                    }
                                    if let Some(v) = p.strip_prefix("hours=") {
                                        if v == "off" || v == "none" {
                                            cfg.skip_hours_est.clear();
                                        } else if let Some((a, b)) = v.split_once('-') {
                                            if let (Ok(start), Ok(end)) = (a.parse::<u32>(), b.parse::<u32>()) {
                                                cfg.skip_hours_est = (start..=end).collect();
                                            }
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vwin=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.volume_window_secs = w.max(1);
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vmin=") {
                                        if let Ok(n) = v.parse::<usize>() {
                                            cfg.min_trades_in_volume_window = n;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("flipstart=") {
                                        if let Ok(s) = v.parse::<u64>() {
                                            cfg.final_flip_start_secs = s;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("freeze=") {
                                        if let Ok(s) = v.parse::<u64>() {
                                            cfg.final_freeze_secs = s;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("revconf=") {
                                        if let Ok(s) = v.parse::<u64>() {
                                            cfg.reverse_confirm_secs = s;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("revcd=") {
                                        if let Ok(s) = v.parse::<u64>() {
                                            cfg.reverse_cooldown_secs = s;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("revextra=") {
                                        if let Ok(d) = v.parse::<Decimal>() {
                                            cfg.reverse_extra_pct = d;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() {
                                            cfg.bankroll = b;
                                        }
                                    }
                                }

                                // Safety clamps.
                                if cfg.threshold_max <= cfg.threshold_min {
                                    cfg.threshold_max = cfg.threshold_min + dec!(0.01);
                                }
                                if cfg.first_buy_min_frac < Decimal::ZERO {
                                    cfg.first_buy_min_frac = Decimal::ZERO;
                                }
                                if cfg.first_buy_min_frac > Decimal::ONE {
                                    cfg.first_buy_min_frac = Decimal::ONE;
                                }
                                if cfg.min_order_usd < dec!(1) {
                                    cfg.min_order_usd = dec!(1);
                                }
                                if cfg.max_entry_price < dec!(0.05) {
                                    cfg.max_entry_price = dec!(0.05);
                                }
                                if cfg.wait_window_secs < 10 {
                                    cfg.wait_window_secs = 10;
                                }
                                if cfg.final_flip_start_secs >= cfg.wait_window_secs {
                                    cfg.final_flip_start_secs = cfg.wait_window_secs.saturating_sub(1);
                                }
                                if cfg.final_freeze_secs >= cfg.wait_window_secs {
                                    cfg.final_freeze_secs = cfg.wait_window_secs.saturating_sub(1);
                                }
                                if cfg.reverse_confirm_secs == 0 {
                                    cfg.reverse_confirm_secs = 1;
                                }
                                if cfg.reverse_cooldown_secs == 0 {
                                    cfg.reverse_cooldown_secs = 1;
                                }
                                if cfg.reverse_extra_pct < Decimal::ZERO {
                                    cfg.reverse_extra_pct = Decimal::ZERO;
                                }
                            }

                            let cfg = sniper3.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER3 LINEAR DCA + FINAL FLIP INICIADO ({})", asset_names.join(", "));
                            println!("   Budget: ${}/candle", cfg.budget_usd);
                            println!(
                                "   Range: min {}% -> max {}% | first buy min {}%",
                                cfg.threshold_min,
                                cfg.threshold_max,
                                (cfg.first_buy_min_frac * dec!(100)).round()
                            );
                            println!(
                                "   Min order: ${} | Max price: ${}",
                                cfg.min_order_usd,
                                cfg.max_entry_price
                            );
                            println!("   Cooldown: {}s | Down: {}", cfg.cooldown_secs,
                                if cfg.enable_down_trades { "on" } else { "off" });
                            println!("   Trend: {}s | min {}%", cfg.trend_window_secs, cfg.trend_min_pct);
                            println!("   Volume: min {} trades/{}s", cfg.min_trades_in_volume_window, cfg.volume_window_secs);
                            println!(
                                "   Resolve: {}",
                                if cfg.resolve_after_close { "close (oficial)" } else { "proxy (pre-close)" }
                            );
                            println!(
                                "   Flip: start {}s | freeze {}s | confirm {}s | rev cooldown {}s | rev extra {}%",
                                cfg.final_flip_start_secs,
                                cfg.final_freeze_secs,
                                cfg.reverse_confirm_secs,
                                cfg.reverse_cooldown_secs,
                                cfg.reverse_extra_pct
                            );
                            println!("   Hours skip (EST): {:?}", cfg.skip_hours_est);
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2} (paper)", cfg.bankroll);
                            }
                            println!("   Use 'sniper3 stop' para parar.\n");
                            drop(cfg);
                            sniper3.reset_bankroll().await;

                            let sn = Arc::clone(&sniper3);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            let mut sniper3_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(tk) = asset_tickers.get(i) {
                                    if let Some(slot) = asset_5m_slots.get(i) {
                                        sniper3_assets.push(Sniper3Asset {
                                            name: profile.name.to_string(),
                                            ticker: Arc::clone(tk),
                                            market_slot: Arc::clone(slot),
                                        });
                                    }
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(sniper3_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            "sniper4" | "s4" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper4.stop().await;
                        println!("Sniper4 parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper4.status().await);
                    }
                    _ => {
                        if sniper4.is_running().await {
                            println!("Sniper4 ja esta rodando. Use 'sniper4 stop' para parar.");
                        } else {
                            let budget_side: Decimal = parts
                                .iter()
                                .skip(1)
                                .find_map(|s| s.parse::<Decimal>().ok())
                                .unwrap_or(dec!(50));

                            {
                                let mut cfg = sniper4.config.write().await;
                                *cfg = Sniper4Config::default();
                                cfg.budget_per_side_usd = budget_side;
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.wait_window_secs = w;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("freeze=") {
                                        if let Ok(f) = v.parse::<u64>() {
                                            cfg.final_freeze_secs = f;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("trend=") {
                                        if let Ok(t) = v.parse::<u64>() {
                                            cfg.trend_window_secs = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tmin=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.trend_min_pct = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("min=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_min = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("max=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.threshold_max = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("minord=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.min_order_usd = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("pmax=") {
                                        if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.max_entry_price = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("cooldown=") {
                                        if let Ok(c) = v.parse::<u64>() {
                                            cfg.cooldown_secs = c;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("resolve=") {
                                        let v = v.to_ascii_lowercase();
                                        cfg.resolve_after_close = !(
                                            v == "proxy" || v == "book" || v == "fast" || v == "preclose"
                                        );
                                    }
                                    if let Some(v) = p.strip_prefix("hours=") {
                                        if v == "off" || v == "none" {
                                            cfg.skip_hours_est.clear();
                                        } else if let Some((a, b)) = v.split_once('-') {
                                            if let (Ok(start), Ok(end)) = (a.parse::<u32>(), b.parse::<u32>()) {
                                                cfg.skip_hours_est = (start..=end).collect();
                                            }
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vwin=") {
                                        if let Ok(w) = v.parse::<u64>() {
                                            cfg.volume_window_secs = w.max(1);
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("vmin=") {
                                        if let Ok(n) = v.parse::<usize>() {
                                            cfg.min_trades_in_volume_window = n;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("hedge=") {
                                        if v == "off" || v == "0" {
                                            cfg.hedge_exit_threshold = Decimal::ZERO;
                                        } else if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.hedge_exit_threshold = t;
                                        }
                                    }
                                    if *p == "nomax" {
                                        cfg.uncapped = true;
                                    }
                                    if *p == "capped" {
                                        cfg.uncapped = false;
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() {
                                            cfg.bankroll = b;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("spread=") {
                                        if let Ok(s) = v.parse::<Decimal>() {
                                            cfg.max_spread = s;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tp=") {
                                        if v == "off" || v == "0" {
                                            cfg.take_profit_price = Decimal::ZERO;
                                        } else if let Ok(t) = v.parse::<Decimal>() {
                                            cfg.take_profit_price = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("tpsecs=") {
                                        if let Ok(t) = v.parse::<u64>() {
                                            cfg.take_profit_secs = t;
                                        }
                                    }
                                    if let Some(v) = p.strip_prefix("delta=") {
                                        if let Ok(d) = v.parse::<Decimal>() {
                                            cfg.cooldown_delta_pct = d;
                                        }
                                    }
                                }

                                if cfg.budget_per_side_usd < dec!(1) {
                                    cfg.budget_per_side_usd = dec!(1);
                                }
                                if cfg.threshold_max <= cfg.threshold_min {
                                    cfg.threshold_max = cfg.threshold_min + dec!(0.01);
                                }
                                if cfg.min_order_usd < dec!(1) {
                                    cfg.min_order_usd = dec!(1);
                                }
                                if cfg.max_entry_price < dec!(0.05) {
                                    cfg.max_entry_price = dec!(0.05);
                                }
                                if cfg.cooldown_secs == 0 {
                                    cfg.cooldown_secs = 1;
                                }
                                if cfg.wait_window_secs < 10 {
                                    cfg.wait_window_secs = 10;
                                }
                                if cfg.final_freeze_secs >= cfg.wait_window_secs {
                                    cfg.final_freeze_secs = cfg.wait_window_secs.saturating_sub(1);
                                }
                                if cfg.min_trades_in_volume_window == 0 {
                                    cfg.min_trades_in_volume_window = 1;
                                }
                                if cfg.hedge_exit_threshold > Decimal::ZERO && cfg.hedge_exit_threshold < dec!(0.51) {
                                    cfg.hedge_exit_threshold = dec!(0.51);
                                }
                            }

                            let cfg = sniper4.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER4 DUAL DCA INICIADO ({})", asset_names.join(", "));
                            println!(
                                "   Budget: ${}/side (max total ${})",
                                cfg.budget_per_side_usd,
                                cfg.budget_per_side_usd * dec!(2)
                            );
                            println!(
                                "   Range: min {}% -> max {}% | Min order ${} | Max price ${}",
                                cfg.threshold_min,
                                cfg.threshold_max,
                                cfg.min_order_usd,
                                cfg.max_entry_price
                            );
                            println!(
                                "   Window {}s | Freeze {}s | Cooldown {}s/+{}% | Resolve {}",
                                cfg.wait_window_secs,
                                cfg.final_freeze_secs,
                                cfg.cooldown_secs,
                                cfg.cooldown_delta_pct,
                                if cfg.resolve_after_close { "close" } else { "proxy" }
                            );
                            println!(
                                "   Spread max ${} | TP @${} last {}s",
                                cfg.max_spread,
                                cfg.take_profit_price,
                                cfg.take_profit_secs
                            );
                            println!(
                                "   Volume: min {} trades/{}s",
                                cfg.min_trades_in_volume_window,
                                cfg.volume_window_secs
                            );
                            println!("   Trend label: {}s | min {}%", cfg.trend_window_secs, cfg.trend_min_pct);
                            println!(
                                "   Hedge exit: {}",
                                if cfg.hedge_exit_threshold > Decimal::ZERO {
                                    format!("bid > ${:.2} → sell loser", cfg.hedge_exit_threshold)
                                } else {
                                    "off".to_string()
                                }
                            );
                            println!("   Budget cap: {}", if cfg.uncapped { "NOMAX (unlimited scaling)" } else { "capped" });
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2} (paper)", cfg.bankroll);
                            }
                            println!("   Hours skip (EST): {:?}", cfg.skip_hours_est);
                            println!("   Use 'sniper4 stop' para parar.\n");
                            drop(cfg);

                            sniper4.reset_bankroll().await;
                            let sn = Arc::clone(&sniper4);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            let mut sniper4_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(tk) = asset_tickers.get(i) {
                                    if let Some(slot) = asset_5m_slots.get(i) {
                                        sniper4_assets.push(Sniper4Asset {
                                            name: profile.name.to_string(),
                                            ticker: Arc::clone(tk),
                                            market_slot: Arc::clone(slot),
                                        });
                                    }
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(sniper4_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            "sniper5" | "s5" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper5.stop().await;
                        println!("Sniper5 parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper5.status().await);
                    }
                    _ => {
                        if sniper5.is_running().await {
                            println!("Sniper5 ja esta rodando. Use 's5 stop' para parar.");
                        } else {
                            {
                                let mut cfg = sniper5.config.write().await;
                                *cfg = Sniper5Config::default();
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("stake=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.stake_usd = s.max(dec!(1)); }
                                    }
                                    if let Some(v) = p.strip_prefix("max_price=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.max_entry_price = s.clamp(dec!(0.05), dec!(0.49)); }
                                    }
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() { cfg.entry_window_secs = w.clamp(30, 240); }
                                    }
                                    if let Some(v) = p.strip_prefix("safety=") {
                                        if let Ok(s) = v.parse::<u64>() { cfg.min_time_remaining_secs = s.clamp(2, 30); }
                                    }
                                    if let Some(v) = p.strip_prefix("min_move=") {
                                        if let Ok(m) = v.parse::<Decimal>() { cfg.min_move_pct = m; }
                                    }
                                    if let Some(v) = p.strip_prefix("max_move=") {
                                        if let Ok(m) = v.parse::<Decimal>() { cfg.max_move_pct = m; }
                                    }
                                    if let Some(v) = p.strip_prefix("spread=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.max_spread = s; }
                                    }
                                    if let Some(v) = p.strip_prefix("cb=") {
                                        if let Ok(n) = v.parse::<u32>() { cfg.circuit_breaker_losses = n.max(2); }
                                    }
                                    if let Some(v) = p.strip_prefix("cb_pause=") {
                                        if let Ok(n) = v.parse::<u64>() { cfg.circuit_breaker_pause_min = n.max(1); }
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() { cfg.bankroll = b; }
                                    }
                                }
                            }

                            let cfg = sniper5.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER5 REVERSAL INICIADO ({})", asset_names.join(", "));
                            println!("   Stake: ${} | Max price: ${}", cfg.stake_usd, cfg.max_entry_price);
                            println!("   Window: {}s | Safety: {}s", cfg.entry_window_secs, cfg.min_time_remaining_secs);
                            println!("   Move: {:.2}% - {:.2}% | Spread <= {}", cfg.min_move_pct, cfg.max_move_pct, cfg.max_spread);
                            println!("   Circuit breaker: {} losses -> {}min pause", cfg.circuit_breaker_losses, cfg.circuit_breaker_pause_min);
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2}", cfg.bankroll);
                            }
                            println!("   Use 's5 stop' para parar.\n");
                            drop(cfg);

                            sniper5.reset_bankroll().await;
                            let sn = Arc::clone(&sniper5);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            let mut s5_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(tk) = asset_tickers.get(i) {
                                    if let Some(slot) = asset_5m_slots.get(i) {
                                        s5_assets.push(Sniper5Asset {
                                            name: profile.name.to_string(),
                                            ticker: Arc::clone(tk),
                                            market_slot: Arc::clone(slot),
                                        });
                                    }
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(s5_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            "sniper6" | "s6" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        sniper6.stop().await;
                        println!("Sniper6 parado.");
                    }
                    Some("status") => {
                        println!("{}", sniper6.status().await);
                    }
                    _ => {
                        if sniper6.is_running().await {
                            println!("Sniper6 ja esta rodando. Use 's6 stop' para parar.");
                        } else {
                            {
                                let mut cfg = sniper6.config.write().await;
                                *cfg = Sniper6Config::default();
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("stake=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.stake_usd = s.max(dec!(1)); }
                                    }
                                    if let Some(v) = p.strip_prefix("limit=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.limit_price = s.clamp(dec!(0.90), dec!(0.99)); }
                                    }
                                    if let Some(v) = p.strip_prefix("conf=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.confirmation_bid = s.clamp(dec!(0.90), dec!(0.99)); }
                                    }
                                    if let Some(v) = p.strip_prefix("window=") {
                                        if let Ok(w) = v.parse::<u64>() { cfg.window_secs = w.clamp(10, 180); }
                                    }
                                    if let Some(v) = p.strip_prefix("safety=") {
                                        if let Ok(s) = v.parse::<u64>() { cfg.min_remaining_secs = s.clamp(1, 30); }
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() { cfg.bankroll = b; }
                                    }
                                    if let Some(v) = p.strip_prefix("maxloss=") {
                                        if let Ok(b) = v.parse::<Decimal>() { cfg.max_loss_usd = b.max(Decimal::ZERO); }
                                    }
                                }
                            }

                            let cfg = sniper6.config.read().await;
                            let asset_names: Vec<_> = ASSETS.iter().map(|a| a.name).collect();
                            println!("SNIPER6 LIMIT@0.99 INICIADO ({})", asset_names.join(", "));
                            println!("   Stake: ${} | Limit: @{} | Conf bid >={}", cfg.stake_usd, cfg.limit_price, cfg.confirmation_bid);
                            println!("   Window: {}s | Safety: {}s | Max loss: ${}", cfg.window_secs, cfg.min_remaining_secs, cfg.max_loss_usd);
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2}", cfg.bankroll);
                            }
                            println!("   Use 's6 stop' para parar.\n");
                            drop(cfg);

                            sniper6.reset_bankroll().await;
                            let sn = Arc::clone(&sniper6);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            let mut s6_assets = Vec::new();
                            for (i, profile) in ASSETS.iter().enumerate() {
                                if let Some(slot) = asset_5m_slots.get(i) {
                                    s6_assets.push(Sniper6Asset {
                                        name: profile.name.to_string(),
                                        market_slot: Arc::clone(slot),
                                    });
                                }
                            }

                            tokio::spawn(async move {
                                sn.run(s6_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            "scalp" => {
                match parts.get(1).map(|s| s.to_lowercase()).as_deref() {
                    Some("stop") => {
                        scalper.stop().await;
                        println!("Scalper parado.");
                    }
                    Some("status") => {
                        println!("{}", scalper.status().await);
                    }
                    _ => {
                        if scalper.is_running().await {
                            println!("Scalper ja esta rodando. Use 'scalp stop' para parar.");
                        } else {
                            {
                                let mut cfg = scalper.config.write().await;
                                *cfg = ScalperConfig::default();
                                for p in parts.iter().skip(1) {
                                    if let Some(v) = p.strip_prefix("budget=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.budget_per_market = s.max(dec!(2)); }
                                    }
                                    if let Some(v) = p.strip_prefix("size=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.order_size = s.max(dec!(1)); }
                                    }
                                    if let Some(v) = p.strip_prefix("max=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.max_entry = s.clamp(dec!(0.05), dec!(0.49)); }
                                    }
                                    if let Some(v) = p.strip_prefix("min=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.min_entry = s.clamp(dec!(0.01), dec!(0.20)); }
                                    }
                                    if let Some(v) = p.strip_prefix("sl=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.stop_loss_pct = s.clamp(dec!(0.05), dec!(0.50)); }
                                    }
                                    if let Some(v) = p.strip_prefix("tp=") {
                                        if let Ok(s) = v.parse::<Decimal>() { cfg.take_profit_pct = s.clamp(dec!(0.05), dec!(0.50)); }
                                    }
                                    if let Some(v) = p.strip_prefix("deadline=") {
                                        if let Ok(w) = v.parse::<u64>() { cfg.exit_deadline_secs = w.clamp(60, 240); }
                                    }
                                    if let Some(v) = p.strip_prefix("buywin=") {
                                        if let Ok(w) = v.parse::<u64>() { cfg.buy_window_secs = w.clamp(30, 120); }
                                    }
                                    if let Some(v) = p.strip_prefix("cb=") {
                                        if let Ok(n) = v.parse::<u32>() { cfg.circuit_breaker_losses = n.max(2); }
                                    }
                                    if let Some(v) = p.strip_prefix("bank=") {
                                        if let Ok(b) = v.parse::<Decimal>() { cfg.bankroll = b; }
                                    }
                                }
                            }

                            let cfg = scalper.config.read().await;
                            println!("SCALPER OTM INICIADO (BTC)");
                            println!("   Budget: ${}/mkt | Order: ${} | Entry: {:.2}-{:.2}",
                                cfg.budget_per_market, cfg.order_size, cfg.min_entry, cfg.max_entry);
                            println!("   Buy window: {}s | Exit deadline: {}s",
                                cfg.buy_window_secs, cfg.exit_deadline_secs);
                            println!("   SL: -{}% | TP: +{}% | 2x moonbag (stop @{})",
                                cfg.stop_loss_pct * dec!(100), cfg.take_profit_pct * dec!(100), cfg.moonbag_stop);
                            println!("   CB: {} losses -> {}min pause",
                                cfg.circuit_breaker_losses, cfg.circuit_breaker_pause_min);
                            if cfg.bankroll > Decimal::ZERO {
                                println!("   Bankroll: ${:.2}", cfg.bankroll);
                            }
                            println!("   Use 'scalp stop' para parar.\n");
                            drop(cfg);

                            scalper.reset_bankroll().await;
                            let sc = Arc::clone(&scalper);
                            let cl = Arc::clone(&client);
                            let pr = Arc::clone(&prices);

                            // Only BTC (index 0) for now
                            let mut sc_assets = Vec::new();
                            if let Some(slot) = asset_5m_slots.get(0) {
                                sc_assets.push(ScalperAsset {
                                    name: "BTC".to_string(),
                                    market_slot: Arc::clone(slot),
                                });
                            }

                            tokio::spawn(async move {
                                sc.run(sc_assets, cl, pr).await;
                            });
                        }
                    }
                }
            }

            // ── COPYLIVE ──────────────────────────────────────────────
            "copylive" | "cl" => {
                let sub = parts.get(1).map(|s| s.to_ascii_lowercase());
                match sub.as_deref() {
                    Some("stop") => {
                        if let Some(wallet) = parts.get(2) {
                            match copylive.remove_target(wallet).await {
                                Some(remaining) => {
                                    println!("COPYLIVE REMOVIDO");
                                    println!("   Target: {}", wallet);
                                    println!("   Wallets ativas: {}", remaining);
                                }
                                None => {
                                    println!("Wallet nao encontrada no CopyLive: {}", wallet);
                                }
                            }
                        } else {
                            copylive.stop().await;
                            println!("CopyLive parado.");
                        }
                    }
                    Some("status") => {
                        println!("{}", copylive.status().await);
                    }
                    _ => {
                        let wallet_idx = if matches!(sub.as_deref(), Some("add")) { 2 } else { 1 };
                        let arg_start = wallet_idx + 1;
                        let wallet = parts.get(wallet_idx).map(|s| s.to_string()).unwrap_or_default();

                        if wallet.is_empty() || !wallet.starts_with("0x") {
                            println!("Uso: cl <wallet> [size=10] [max=0.50] [min=0.01] [slip=0.03] [tleft=3]");
                            println!("  ou: cl add <wallet> size=5 max=0.70 tleft=1");
                            println!("  cl stop             — parar tudo");
                            println!("  cl stop <wallet>    — remover uma wallet");
                            println!("  cl status           — ver stats");
                        } else {
                            let mut cfg = CopyLiveConfig::default();
                            cfg.target_wallet = wallet.clone();

                            for p in parts.iter().skip(arg_start) {
                                if let Some(v) = p.strip_prefix("size=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.order_size = s.max(dec!(1)); }
                                }
                                if let Some(v) = p.strip_prefix("max=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.max_price = s.clamp(dec!(0.05), dec!(0.99)); }
                                }
                                if let Some(v) = p.strip_prefix("min=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.min_price = s.clamp(dec!(0.01), dec!(0.50)); }
                                }
                                if let Some(v) = p.strip_prefix("slip=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.slippage = s.clamp(dec!(0.01), dec!(0.10)); }
                                }
                                if let Some(v) = p.strip_prefix("tleft=") {
                                    if let Ok(s) = v.parse::<i64>() { cfg.min_time_left_secs = s.clamp(0, 15); }
                                }
                                if let Some(v) = p.strip_prefix("maxpos=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.max_position_per_market = s.max(Decimal::ZERO); }
                                }
                                if let Some(v) = p.strip_prefix("scale=") {
                                    if let Ok(s) = v.parse::<Decimal>() { cfg.scale = s.clamp(Decimal::ZERO, dec!(10)); }
                                }
                                if *p == "pollalways" || *p == "poll" {
                                    cfg.poll_always = true;
                                }
                            }

                            let should_spawn = !copylive.is_running().await;
                            let (added, total) = copylive.upsert_target(cfg.clone()).await;

                            println!(
                                "{}",
                                if added { "COPYLIVE ADICIONADO" } else { "COPYLIVE ATUALIZADO" }
                            );
                            println!("   Target: {}", cfg.target_wallet);
                            if cfg.scale > Decimal::ZERO {
                                println!(
                                    "   Scale: {:.0}% do trader | Price: {:.2}-{:.2} | Slip: +{:.2} | Min left: {}s",
                                    cfg.scale * dec!(100), cfg.min_price, cfg.max_price, cfg.slippage, cfg.min_time_left_secs
                                );
                            } else {
                                println!(
                                    "   Order: ${} | Price: {:.2}-{:.2} | Slip: +{:.2} | Min left: {}s",
                                    cfg.order_size, cfg.min_price, cfg.max_price, cfg.slippage, cfg.min_time_left_secs
                                );
                            }
                            if cfg.max_position_per_market > Decimal::ZERO {
                                println!("   Max pos/mkt: ${}", cfg.max_position_per_market);
                            }
                            println!("   Wallets ativas: {}", total);
                            println!("   Use 'cl stop' para parar tudo.");
                            println!("   Use 'cl stop {}' para remover so essa wallet.\n", cfg.target_wallet);

                            if should_spawn {
                                let cl_inst = Arc::clone(&copylive);
                                let cl_client = Arc::clone(&client);
                                let cl_slots: Vec<_> = asset_5m_slots.iter().map(Arc::clone).collect();

                                tokio::spawn(async move {
                                    cl_inst.run(cl_slots, cl_client).await;
                                });
                            }
                        }
                    }
                }
            }

            "help" | "h" | "?" => print_help(),

            "quit" | "exit" | "q" => { println!("Saindo."); break; }

            _ => println!("Comando desconhecido: '{}'. Digite 'help'.", cmd),
        }
    }
    Ok(())
}

// Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬ Display Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

fn format_streak_for_display(closed_streak: Option<&Streak>) -> String {
    match closed_streak {
        Some(s) if s.count >= 2 => format!("S:{}{}", s.side, s.count),
        _ => "S:0".to_string(),
    }
}

fn fmt_countdown(rem_ms: i64) -> String {
    let total_secs = (rem_ms / 1000).max(0);
    let min = total_secs / 60;
    let sec = total_secs % 60;
    format!("{:02}:{:02}", min, sec)
}

async fn price_line(
    asset_5m_slots: &[Arc<Mutex<Option<Market>>>],
    _btc15m: &Arc<Mutex<Option<Market>>>,
    prices: &PriceMap,
    positions: &PositionMap,
    streaks: &StreakMap,
) -> String {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    let mut segs = vec![];
    let streak_snapshot = streaks.read().await.clone();

    for (i, slot) in asset_5m_slots.iter().enumerate() {
        let asset_name = ASSETS.get(i).map(|a| a.name).unwrap_or("ASSET");
        let lock = slot.lock().await;
        if let Some(m) = lock.as_ref().filter(|m| m.timeframe != "15m") {
            let up = get_ask(prices, &m.up_token_id).await;
            let dn = get_ask(prices, &m.down_token_id).await;
            let (up_shares, dn_shares) = {
                let pos = positions.read().await;
                (
                    pos.get(&m.up_token_id).copied().unwrap_or(Decimal::ZERO),
                    pos.get(&m.down_token_id).copied().unwrap_or(Decimal::ZERO),
                )
            };
            let rem_ms = (m.end_time_ms - now_ms).max(0);
            let timer = fmt_countdown(rem_ms);

            let streak_display = if asset_name == "BTC" {
                let closed_streak = streak_snapshot.get("5m").and_then(|v| v.as_ref());
                format_streak_for_display(closed_streak)
            } else {
                "S:-".to_string()
            };

            let has_pos = up_shares > Decimal::ZERO || dn_shares > Decimal::ZERO;
            let pos_display = if has_pos {
                format!(" P:{}/{}", fshares(up_shares), fshares(dn_shares))
            } else {
                String::new()
            };

            if asset_name == "BTC" {
                segs.push(format!(
                    "{} {}/{} {}{}",
                    asset_name,
                    fp(up),
                    fp(dn),
                    timer,
                    pos_display,
                ));
                if let Some(last) = segs.last_mut() {
                    last.push(' ');
                    last.push_str(&streak_display);
                }
            } else {
                segs.push(format!(
                    "{} {}/{} {}{}",
                    asset_name,
                    fp(up),
                    fp(dn),
                    timer,
                    pos_display,
                ));
            }
        } else {
            segs.push(format!("{} sem-mercado", asset_name));
        }
    }

    if segs.is_empty() {
        "Aguardando precos...".to_string()
    } else {
        segs.join(" | ")
    }
}

fn load_config() -> Result<Config> {
    let private_key = std::env::var("PRIVATE_KEY")
        .context("PRIVATE_KEY nÃƒÂ£o definida. Configure o .env")?;
    let funder = std::env::var("FUNDER")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|raw| {
            raw.parse::<Address>()
                .map(|a| a.to_checksum(None))
                .map_err(|e| anyhow::anyhow!("FUNDER invÃƒÂ¡lido: {}", e))
        })
        .transpose()?;
    Ok(Config {
        private_key,
        funder,
        api_key:         std::env::var("POLY_API_KEY").ok(),
        api_secret:      std::env::var("POLY_API_SECRET").ok(),
        api_passphrase:  std::env::var("POLY_API_PASSPHRASE").ok(),
        chain_id:        auth::CHAIN_ID_POLYGON,
        clob_url:        client::CLOB_URL.to_string(),
        paper_trading:   std::env::var("PAPER_TRADING").unwrap_or_default().trim() == "1",
    })
}

/// Resolve token ativo ou imprime mensagem e retorna string vazia.
fn req_token(active: &Option<String>) -> Result<String> {
    match active {
        Some(t) => Ok(t.clone()),
        None => { println!("Nenhum token ativo. Use up5/down5/up15/down15 ou market <token_id>"); Ok(String::new()) }
    }
}

/// Parse dois Decimal de partes[offset] e partes[offset+1].
fn p2d(parts: &[&str], offset: usize) -> Result<(Decimal, Decimal)> {
    let a = parts.get(offset)
        .ok_or_else(|| anyhow::anyhow!("falta 1Ã‚Âº valor"))?
        .parse::<Decimal>()
        .map_err(|_| anyhow::anyhow!("valor invÃƒÂ¡lido"))?;
    let b = parts.get(offset + 1)
        .ok_or_else(|| anyhow::anyhow!("falta 2Ã‚Âº valor"))?
        .parse::<Decimal>()
        .map_err(|_| anyhow::anyhow!("valor invÃƒÂ¡lido"))?;
    Ok((a, b))
}

/// Formata preÃƒÂ§o opcional.
fn fp(v: Option<Decimal>) -> String {
    match v {
        Some(p) => format!("{:.3}", p),
        None    => "-.---".to_string(),
    }
}

fn fshares(v: Decimal) -> String {
    if v.fract().is_zero() {
        return format!("{:.0}", v);
    }
    format!("{:.3}", v.normalize())
}

fn json_items(v: &Value) -> Vec<&Value> {
    if let Some(arr) = v.as_array() {
        return arr.iter().collect();
    }
    if let Some(arr) = v.get("data").and_then(|x| x.as_array()) {
        return arr.iter().collect();
    }
    vec![]
}

fn json_scalar(v: Option<&Value>) -> Option<String> {
    let val = v?;
    if let Some(s) = val.as_str() {
        return Some(s.to_string());
    }
    if let Some(i) = val.as_i64() {
        return Some(i.to_string());
    }
    if let Some(u) = val.as_u64() {
        return Some(u.to_string());
    }
    if let Some(f) = val.as_f64() {
        return Some(format!("{:.6}", f));
    }
    Some(val.to_string())
}
fn decimal_from_value(v: Option<&Value>) -> Option<Decimal> {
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

fn parse_string_or_array(v: Option<&Value>) -> Vec<Value> {
    match v {
        Some(Value::Array(arr)) => arr.clone(),
        Some(Value::String(s)) => serde_json::from_str::<Value>(s)
            .ok()
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default(),
        _ => vec![],
    }
}

fn parse_string_or_array_strings(v: Option<&Value>) -> Vec<String> {
    parse_string_or_array(v)
        .into_iter()
        .filter_map(|it| it.as_str().map(|s| s.to_string()))
        .collect()
}

fn parse_string_or_array_decimals(v: Option<&Value>) -> Vec<Decimal> {
    parse_string_or_array(v)
        .iter()
        .filter_map(|it| decimal_from_value(Some(it)))
        .collect()
}

async fn fetch_btc_resolved_token_payouts(http: &reqwest::Client) -> HashMap<String, Decimal> {
    let mut out: HashMap<String, Decimal> = HashMap::new();
    for tag_id in ["102892", "102467"] {
        let resp = match http
            .get("https://gamma-api.polymarket.com/events")
            .query(&[
                ("closed", "true"),
                ("limit", "120"),
                ("tag_id", tag_id),
            ])
            .send()
            .await
        {
            Ok(r) => r,
            Err(_) => continue,
        };
        if !resp.status().is_success() {
            continue;
        }
        let body = match resp.text().await {
            Ok(t) => t,
            Err(_) => continue,
        };
        let root: Value = match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(_) => continue,
        };

        for event in json_items(&root) {
            let Some(markets) = event.get("markets").and_then(|m| m.as_array()) else {
                continue;
            };

            for market in markets {
                if !market.get("closed").and_then(|v| v.as_bool()).unwrap_or(false) {
                    continue;
                }
                let slug_lc = market
                    .get("slug")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let question_lc = market
                    .get("question")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let is_updown = slug_lc.contains("up-or-down")
                    || slug_lc.contains("updown")
                    || question_lc.contains("up or down");
                if !is_updown {
                    continue;
                }
                let status = market
                    .get("umaResolutionStatus")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                if !status.eq_ignore_ascii_case("resolved") {
                    continue;
                }

                let token_ids = parse_string_or_array_strings(market.get("clobTokenIds"));
                let payouts = parse_string_or_array_decimals(market.get("outcomePrices"));
                if token_ids.len() < 2 || token_ids.len() != payouts.len() {
                    continue;
                }

                for (token_id, payout) in token_ids.into_iter().zip(payouts.into_iter()) {
                    if dec!(0) <= payout && payout <= dec!(1) {
                        out.insert(token_id, payout);
                    }
                }
            }
        }
    }
    out
}

fn short_id(id: &str, keep: usize) -> String {
    if id.chars().count() <= keep * 2 + 3 {
        return id.to_string();
    }
    let start: String = id.chars().take(keep).collect();
    let end: String = id
        .chars()
        .rev()
        .take(keep)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{}...{}", start, end)
}

fn fmt_opt_decimal(v: Option<Decimal>) -> String {
    match v {
        Some(d) => d.normalize().to_string(),
        None => "-".to_string(),
    }
}

fn copy_sizing_label(sizing: &CopySizing) -> String {
    match sizing {
        CopySizing::Fixed(d) => format!("${} fixo", d),
        CopySizing::Proportional(r) => format!("{}x proporcional", r),
    }
}

fn print_copy_session_report(id: u32, trader: &CopyTrader, reason: &str) {
    println!(
        "\n[CT#{}][REPORT] reason={} exec={} settled={} win={} loss={} be={} winrate={:.2}% pnl={:.4} risk_open={:.4} pnl_floor={:.4}",
        id,
        reason,
        trader.trades_executed,
        trader.settled_trades,
        trader.wins,
        trader.losses,
        trader.breakeven,
        trader.winrate_pct(),
        trader.total_pnl,
        trader.open_risk_usdc(),
        trader.pnl_floor(),
    );
}

async fn fetch_wallet_positions_public(
    http: &reqwest::Client,
    trader: &str,
    limit: u32,
) -> Result<Value> {
    let lim = limit.clamp(1, 2000).to_string();
    let resp = http
        .get("https://data-api.polymarket.com/positions")
        .query(&[("user", trader), ("limit", lim.as_str())])
        .send()
        .await
        .context("wallet positions")?;

    let status = resp.status();
    let body_text = resp.text().await.context("read wallet positions body")?;
    if !status.is_success() {
        anyhow::bail!("wallet positions failed ({}): {}", status, body_text);
    }
    let result: Value = serde_json::from_str(&body_text).context("decode wallet positions")?;
    Ok(result)
}

async fn current_copytrade_btc_markets(
    btc5m: &Arc<Mutex<Option<Market>>>,
    btc15m: &Arc<Mutex<Option<Market>>>,
) -> Vec<Market> {
    let mut out = Vec::new();

    if let Some(m) = btc5m.lock().await.as_ref().cloned() {
        out.push(m);
    }
    if let Some(m) = btc15m.lock().await.as_ref().cloned() {
        out.push(m);
    }

    out
}

async fn current_copytrade_all_markets(
    asset_5m_slots: &[Arc<Mutex<Option<Market>>>],
    btc15m: &Arc<Mutex<Option<Market>>>,
) -> Vec<Market> {
    let mut out = Vec::new();
    for slot in asset_5m_slots {
        if let Some(m) = slot.lock().await.as_ref().cloned() {
            out.push(m);
        }
    }
    if let Some(m) = btc15m.lock().await.as_ref().cloned() {
        out.push(m);
    }
    out
}

fn copytrade_market_index(markets: &[Market]) -> (HashSet<String>, HashMap<String, Market>) {
    let mut allowed = HashSet::new();
    let mut by_token = HashMap::new();
    for m in markets {
        allowed.insert(m.up_token_id.clone());
        allowed.insert(m.down_token_id.clone());
        by_token.insert(m.up_token_id.clone(), m.clone());
        by_token.insert(m.down_token_id.clone(), m.clone());
    }
    (allowed, by_token)
}

fn copytrade_market_label(market: &Market) -> String {
    format!("{} {}", market.timeframe, short_id(&market.condition_id, 6))
}

async fn copy_session_market_usdc(
    session_id: u32,
    market: &Market,
    sessions: &CopySessionList,
    prices: &PriceMap,
) -> Decimal {
    let (up_shares, down_shares) = {
        let lock = sessions.lock().await;
        if let Some(s) = lock.iter().find(|s| s.id == session_id) {
            (
                s.trader.position_size(&market.up_token_id),
                s.trader.position_size(&market.down_token_id),
            )
        } else {
            (Decimal::ZERO, Decimal::ZERO)
        }
    };

    let up_px = get_mid(prices, &market.up_token_id)
        .await
        .or(get_ask(prices, &market.up_token_id).await)
        .or(get_bid(prices, &market.up_token_id).await)
        .unwrap_or(Decimal::ZERO);
    let down_px = get_mid(prices, &market.down_token_id)
        .await
        .or(get_ask(prices, &market.down_token_id).await)
        .or(get_bid(prices, &market.down_token_id).await)
        .unwrap_or(Decimal::ZERO);

    (up_shares * up_px) + (down_shares * down_px)
}

fn print_copy_event_btc_filtered(prefix: &str, event: &CopyEvent, allowed_tokens: &HashSet<String>) {
    let is_outside_btc = event
        .token_id
        .as_ref()
        .map(|t| !allowed_tokens.contains(t))
        .unwrap_or(false);

    if is_outside_btc && matches!(event.status, CopyEventStatus::Queued) {
        let mut e = event.clone();
        e.status = CopyEventStatus::Skipped {
            reason: "fora dos mercados ativos (5m/15m)".to_string(),
        };
        print_copy_event(prefix, &e);
        return;
    }

    print_copy_event(prefix, event);
}

fn print_copy_event(prefix: &str, event: &CopyEvent) {
    let ts = event
        .timestamp
        .map(|t| t.to_string())
        .unwrap_or_else(|| "?".to_string());
    let side = event.side.as_deref().unwrap_or("?");
    let token = event
        .token_id
        .as_deref()
        .map(|t| short_id(t, 8))
        .unwrap_or_else(|| "?".to_string());
    let outcome = event.outcome.as_deref().unwrap_or("-");
    let price = fmt_opt_decimal(event.orig_price);
    let size = fmt_opt_decimal(event.orig_size);
    let usdc = fmt_opt_decimal(event.orig_usdc);

    match &event.status {
        CopyEventStatus::Queued => {
            let our_price = fmt_opt_decimal(event.our_price);
            let our_size = fmt_opt_decimal(event.our_size);
            println!(
                "\n{}[TARGET] ts={} tx={} {} {} token={} px={} size={} usdc={} => COPY px={} size={}",
                prefix,
                ts,
                short_id(&event.tx_hash, 8),
                side,
                outcome,
                token,
                price,
                size,
                usdc,
                our_price,
                our_size,
            );
        }
        CopyEventStatus::Skipped { reason } => {
            println!(
                "\n{}[TARGET] ts={} tx={} {} {} token={} px={} size={} usdc={} => SKIP ({})",
                prefix,
                ts,
                short_id(&event.tx_hash, 8),
                side,
                outcome,
                token,
                price,
                size,
                usdc,
                reason,
            );
        }
    }
}

fn format_error_chain(err: &anyhow::Error) -> String {
    let mut parts: Vec<String> = vec![];
    for cause in err.chain() {
        let msg = cause.to_string();
        if !parts.iter().any(|p| p == &msg) {
            parts.push(msg);
        }
    }
    parts.join(" | ")
}

fn copy_error_hint(detail: &str) -> &'static str {
    let s = detail.to_ascii_lowercase();
    if s.contains("invalid order payload")
        || s.contains("invalid maker amount")
        || s.contains("invalid taker amount")
        || s.contains("invalid amounts")
    {
        "payload invalido (token, preco, size ou tipo de ordem)."
    } else if s.contains("400 bad request") {
        "erro 400 do CLOB; valide payload, precisao de amounts/tick e liquidez."
    } else if s.contains("insufficient")
        || s.contains("balance")
        || s.contains("allowance")
        || s.contains("not enough")
    {
        "saldo/allowance insuficiente para copiar a ordem."
    } else if s.contains("401")
        || s.contains("403")
        || s.contains("signature")
        || s.contains("unauthorized")
    {
        "falha de autenticacao L2 (api key, passphrase, assinatura)."
    } else if s.contains("429") || s.contains("rate limit") || s.contains("1015") {
        "rate limit da API; precisa reduzir frequencia e usar backoff."
    } else if s.contains("fok") || s.contains("no fill") {
        "ordem FOK sem liquidez imediata no preco alvo."
    } else {
        "motivo nao classificado; use o texto completo para diagnostico."
    }
}

fn copy_error_retryable(detail: &str) -> bool {
    let s = detail.to_ascii_lowercase();

    // Hard failures: retry usually does not help.
    if s.contains("invalid order payload")
        || s.contains("invalid maker amount")
        || s.contains("invalid taker amount")
        || s.contains("invalid amounts")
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

    // Transient failures: retry with backoff.
    if s.contains("429")
        || s.contains("1015")
        || s.contains("rate limit")
        || s.contains("timeout")
        || s.contains("timed out")
        || s.contains("connection")
        || s.contains("connect")
        || s.contains("network")
        || s.contains("broken pipe")
        || s.contains("500")
        || s.contains("502")
        || s.contains("503")
        || s.contains("504")
        || s.contains("bad gateway")
        || s.contains("service unavailable")
        || s.contains("no fill")
        || s.contains("fok")
    {
        return true;
    }

    false
}

fn copy_exec_max_attempts() -> u32 {
    std::env::var("CT_EXEC_MAX_ATTEMPTS")
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .map(|v| v.clamp(1, 8))
        .unwrap_or(3)
}

fn copy_exec_backoff_ms() -> u64 {
    std::env::var("CT_EXEC_BACKOFF_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(100, 5_000))
        .unwrap_or(300)
}

fn copy_exec_backoff_max_ms() -> u64 {
    std::env::var("CT_EXEC_BACKOFF_MAX_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.clamp(500, 30_000))
        .unwrap_or(4_000)
}

fn copy_exec_backoff_for_attempt(base_ms: u64, attempt: u32) -> u64 {
    let shift = attempt.saturating_sub(1).min(8);
    let factor = 1u64 << shift;
    base_ms
        .saturating_mul(factor)
        .min(copy_exec_backoff_max_ms())
}

fn is_rate_limit_error(detail: &str) -> bool {
    let s = detail.to_ascii_lowercase();
    s.contains("429") || s.contains("1015") || s.contains("rate limit")
}

fn is_timeout_or_network_error(detail: &str) -> bool {
    let s = detail.to_ascii_lowercase();
    s.contains("timeout")
        || s.contains("timed out")
        || s.contains("connection")
        || s.contains("network")
        || s.contains("broken pipe")
        || s.contains("connect")
}

fn exp_backoff(base_ms: u64, fail_streak: u32, max_ms: u64) -> u64 {
    let shift = fail_streak.saturating_sub(1).min(8);
    let factor = 1u64 << shift;
    base_ms.saturating_mul(factor).min(max_ms)
}

fn ct_poll_success_delay_ms(active_sessions: usize, session_id: u32) -> u64 {
    let active = active_sessions.max(1) as u64;
    let base = ct_poll_base_ms();
    let jitter = (session_id as u64 % 5) * 120;
    base.saturating_mul(active).saturating_add(jitter)
}

fn ct_poll_failure_delay_ms(
    active_sessions: usize,
    session_id: u32,
    fail_streak: u32,
    detail: &str,
) -> u64 {
    let active = active_sessions.max(1) as u64;
    let base = if is_rate_limit_error(detail) {
        6_000
    } else if is_timeout_or_network_error(detail) {
        3_000
    } else {
        2_000
    };
    let exp = exp_backoff(base, fail_streak, CT_POLL_FAIL_MAX_MS);
    let scaled = exp.saturating_mul(active.min(6));
    let jitter = (session_id as u64 % 7) * 150;
    scaled.saturating_add(jitter).min(CT_POLL_FAIL_MAX_MS)
}

fn positions_failure_delay_ms(base_ms: u64, fail_streak: u32, detail: &str) -> u64 {
    if is_rate_limit_error(detail) {
        return exp_backoff(6_000.max(base_ms), fail_streak, POSITIONS_BACKOFF_MAX_MS);
    }
    if is_timeout_or_network_error(detail) {
        return exp_backoff(3_000.max(base_ms), fail_streak, POSITIONS_BACKOFF_MAX_MS);
    }
    exp_backoff(2_000.max(base_ms), fail_streak, POSITIONS_BACKOFF_MAX_MS)
}

fn print_help() {
    println!(r#"
Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬
  POLYMARKET FAST BOT Ã¢â‚¬â€ COMANDOS
----------------------------------------------------------
  MERCADOS BTC - COMPRA RAPIDA
    u5  [valor$]     BTC UP   5m  (ex: u5 10 -> compra $10 de UP 5m)
    d5  [valor$]     BTC DOWN 5m  (ex: d5 5  -> compra $5  de DOWN 5m)
    u15 [valor$]     BTC UP   15m
    d15 [valor$]     BTC DOWN 15m
    u5n [valor$]     BTC UP   5m  no proximo mercado
    d5n [valor$]     BTC DOWN 5m  no proximo mercado
    u15n [valor$]    BTC UP   15m no proximo mercado
    d15n [valor$]    BTC DOWN 15m no proximo mercado

  MERCADOS ETH / SOL / XRP - COMPRA RAPIDA (5m)
    eu5 [valor$]     ETH UP   5m    ed5 [valor$]  ETH DOWN 5m
    su5 [valor$]     SOL UP   5m    sd5 [valor$]  SOL DOWN 5m
    xu5 [valor$]     XRP UP   5m    xd5 [valor$]  XRP DOWN 5m
    Append 'n' para proximo mercado: eu5n, sd5n, xu5n, etc.

    Sem valor -> so seleciona o token ativo para usar buy/sell depois
    markets          Ver mercados carregados
    market <tid>     Definir token manualmente
    price  / p       Ver precos detalhados

  ORDENS
    buy  <$>         Compra a mercado (FOK)
    sell <shares>    Venda a mercado (FOK)
    bl <p> <s>       Limite compra (GTC)
    lv <p> <s>       Limite venda (GTC)
    Confirmacao: ordens > $300 pedem 'yes' (env: LARGE_TRADE_CONFIRM_USDC)

  STOPS (monitorados pelo feed de preÃƒÂ§o, ciclo de 300ms)
    stop  <p> <s>    Stop-loss em preÃƒÂ§o p
    tp    <p> <s>    Take-profit em preÃƒÂ§o p
    trail <s> <d>    Trailing stop com distÃƒÂ¢ncia d
    stops            Listar stops ativos
    cs <id>          Cancelar stop
    ca               Cancelar todas as ordens abertas

  COPYTRADE (multi-sessao, poll adaptativo)
    ct start <wallet> <sizing> [loss_limit] [max_market]
      sizing: 5 = $5 fixo | 50% = proporcional | 2x = 2x
      max_market: limite USDC por mercado BTC ativo (ex: 50)
    ct stop [id|all] Parar uma sessao (#id) ou todas
    ct status        Listar sessoes ativas
    Ao parar (ct stop/ctrl+c): imprime winrate e pnl da sessao

  BOT AUTÃƒâ€NOMO (Limit Order Hunter)
    bot [valor$]     Iniciar bot 24h (ex: bot 10 Ã¢â€ â€™ stake base $10, padrÃƒÂ£o $10)
    bot stop         Parar bot
    bot status       Ver estado do bot

  SNIPER MULTI-ASSET (Speed Advantage)
    sniper [valor$]  Iniciar sniper (ex: sniper 10 = $10/trade)
      Opcoes: threshold= dthreshold= down= max= window= trend= tmin= confirm= hours= vwin= vmin=
      Ex: sniper 20 threshold=0.08 dthreshold=0.15 down=off max=0.62 window=120 confirm=3
      Ex: sniper 50 hours=off          (trade all hours)
      Ex: sniper 10 hours=7-12         (skip 7-12 EST)
      Ex: sniper 10 down=on dth=0.16 vwin=3 vmin=40
    sniper stop      Parar sniper
    sniper status    Ver stats do sniper
  SNIPER2 DCA (Direcional DCA)
    sniper2 [budget$] Iniciar sniper2 linear DCA (ex: sniper2 100 = $100/candle)
      Opcoes: min= max= fbuy= minord= pmax= window= trend= tmin= cooldown= down= resolve= hours= vwin= vmin=
      Ex: sniper2 100 min=0.06 max=0.20 fbuy=15 minord=10 pmax=0.62 cooldown=5
      Ex: sniper2 50 hours=off down=on
    sniper2 stop     Parar sniper2
    sniper2 status   Ver stats do sniper2
  SNIPER3 DCA + FINAL FLIP
    sniper3 [budget$] Iniciar sniper3 (ex: sniper3 100 = $100/candle)
      Opcoes: min= max= fbuy= minord= pmax= window= trend= tmin= cooldown= down= resolve= hours= vwin= vmin=
      Flip: flipstart= freeze= revconf= revcd= revextra=
      Ex: sniper3 100 min=0.06 max=0.20 fbuy=15 pmax=0.62 flipstart=240 freeze=12 revconf=6 revcd=15
      Ex: sniper3 50 hours=off down=on revextra=0.02
    sniper3 stop     Parar sniper3
    sniper3 status   Ver stats do sniper3
  SNIPER4 DUAL DCA (Bidirecional)
    sniper4 [budget_side$] Iniciar sniper4 (ex: sniper4 50 = $50 UP + $50 DOWN)
      Opcoes: min= max= minord= pmax= window= freeze= cooldown= resolve= trend= tmin= hours= vwin= vmin=
      Ex: sniper4 50 min=0.04 max=0.15 minord=5 pmax=0.55 window=180 freeze=12 cooldown=3
      Ex: sniper4 50 resolve=close hours=7-12
    sniper4 stop     Parar sniper4
    sniper4 status   Ver stats do sniper4


  SCALPER OTM (Compra barato, vende no lucro ou deadline)
    scalp            Iniciar scalper BTC OTM
      Opcoes: budget= size= max= min= sl= tp= deadline= buywin= bank= cb=
      Ex: scalp budget=30 size=5
      Ex: scalp bank=200 budget=20 sl=0.25 tp=0.20
      Logica: compra OTM<=0.26 nos primeiros 75s, monitor ate 120s
              SL -25% | TP +20% | deadline=vende tudo (exceto 2x moonbag)
    scalp stop       Parar scalper
    scalp status     Ver stats do scalper

  CONTA
    orders / o       Ver ordens abertas
    balance / bal    Ver saldo USDC
    help / h         Este menu
    quit / q         Sair
Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬"#);
}
