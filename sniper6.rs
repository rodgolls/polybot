use std::fs::OpenOptions;
use std::io::Write as IoWrite;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{sleep, Duration};

use crate::client::ClobClient;
use crate::prices::{get_ask_bid, get_bid};
use crate::types::{Market, OrderType, PriceMap, Side};

// ── Session ID ──────────────────────────────────────────────────────────────
static SESSION_ID: OnceLock<String> = OnceLock::new();

fn session_id() -> &'static str {
    SESSION_ID.get_or_init(|| {
        let pid = std::process::id();
        let ts = Utc::now().timestamp() as u32;
        format!("{:04x}{:04x}", pid & 0xFFFF, ts & 0xFFFF)
    })
}

fn log_s6(event: &str, asset: &str, side: &str, fields: &[(&str, String)]) {
    let ts = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let sid = session_id();
    let mut parts: Vec<String> = vec![
        format!("\"ts\":\"{}\"", ts),
        format!("\"sid\":\"{}\"", sid),
        format!("\"ev\":\"{}\"", event),
        format!("\"asset\":\"{}\"", asset),
        format!("\"side\":\"{}\"", side),
    ];
    for (k, v) in fields {
        parts.push(format!("\"{}\":{}", k, v));
    }
    let line = format!("{{{}}}", parts.join(","));
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open("sniper6_log.jsonl") {
        let _ = writeln!(f, "{}", line);
    }
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn now_fmt() -> String {
    Utc::now().format("%H:%M:%S").to_string()
}

// ── ANSI colors ─────────────────────────────────────────────────────────────
const C_RST: &str = "\x1b[0m";
const C_DIM: &str = "\x1b[2m";
const C_GRN: &str = "\x1b[32m";
const C_RED: &str = "\x1b[31m";
const C_YEL: &str = "\x1b[33m";
const C_CYN: &str = "\x1b[36m";
const C_BGRN: &str = "\x1b[1;32m";
const C_BRED: &str = "\x1b[1;31m";

// ── Config ──────────────────────────────────────────────────────────────────
pub struct Sniper6Config {
    pub enabled: bool,
    pub stake_usd: Decimal,           // $ per limit order attempt
    pub limit_price: Decimal,         // price to place limit buy (e.g. 0.99)
    pub confirmation_bid: Decimal,    // winner confirmation: bid >= this (e.g. 0.98)
    pub window_secs: u64,             // seconds before close to start placing limits
    pub min_remaining_secs: u64,      // stop placing orders if < this time left
    pub max_loss_usd: Decimal,        // hard stop: total PnL <= -this → stop bot (0 = disabled)
    pub bankroll: Decimal,
    pub max_winner_spread: Decimal,   // max spread (ask-bid) no lado vencedor (0 = disabled)
    pub max_loser_bid: Decimal,       // max bid no lado perdedor (0 = disabled)
}

impl Default for Sniper6Config {
    fn default() -> Self {
        Self {
            enabled: true,
            stake_usd: dec!(5),
            limit_price: dec!(0.99),
            confirmation_bid: dec!(0.98),
            window_secs: 10,
            min_remaining_secs: 3,
            max_loss_usd: dec!(30),
            bankroll: Decimal::ZERO,
            max_winner_spread: dec!(0.03),
            max_loser_bid: dec!(0.08),
        }
    }
}

// ── Asset ───────────────────────────────────────────────────────────────────
pub struct Sniper6Asset {
    pub name: String,
    pub market_slot: Arc<Mutex<Option<Market>>>,
}

// ── Trade records ───────────────────────────────────────────────────────────
#[derive(Clone)]
struct TradeRecord {
    asset: String,
    time: String,
    side: String,
    stake: Decimal,
    fill_price: Decimal,
    shares: Decimal,
    remaining_secs: i64,
    result: String,
}

struct TradeInfo {
    idx: usize,
    up_token: String,
    down_token: String,
    side: String,
    shares: Decimal,
    spent: Decimal,
}

// ── Stats ───────────────────────────────────────────────────────────────────
#[derive(Default)]
pub struct Sniper6Stats {
    trades: u32,
    wins: u32,
    losses: u32,
    pending: u32,
    orders_placed: u32,
    orders_unfilled: u32,
    skipped_no_winner: u32,
    total_spent: Decimal,
    total_pnl: Decimal,
    history: Vec<TradeRecord>,
}

// ── Main Struct ─────────────────────────────────────────────────────────────
pub struct Sniper6 {
    pub config: RwLock<Sniper6Config>,
    stats: RwLock<Sniper6Stats>,
    running: RwLock<bool>,
    bankroll: RwLock<Decimal>,
    bankroll_initial: RwLock<Decimal>,
}

impl Sniper6 {
    pub fn new(config: Sniper6Config) -> Arc<Self> {
        let bank = config.bankroll;
        Arc::new(Self {
            config: RwLock::new(config),
            stats: RwLock::new(Sniper6Stats::default()),
            running: RwLock::new(false),
            bankroll: RwLock::new(bank),
            bankroll_initial: RwLock::new(bank),
        })
    }

    pub async fn reset_bankroll(&self) {
        let bank = self.config.read().await.bankroll;
        *self.bankroll.write().await = bank;
        *self.bankroll_initial.write().await = bank;
    }

    fn has_bankroll(&self) -> bool {
        self.bankroll_initial.try_read().map(|b| *b > Decimal::ZERO).unwrap_or(false)
    }

    async fn bank_debit(&self, amount: Decimal) -> Decimal {
        if !self.has_bankroll() { return amount; }
        let mut bal = self.bankroll.write().await;
        let available = amount.min(*bal).max(Decimal::ZERO);
        *bal -= available;
        available
    }

    async fn bank_credit(&self, amount: Decimal) {
        if !self.has_bankroll() { return; }
        let mut bal = self.bankroll.write().await;
        *bal += amount;
    }

    pub async fn get_bankroll(&self) -> Decimal {
        *self.bankroll.read().await
    }

    pub async fn is_running(&self) -> bool {
        *self.running.read().await
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;
        println!("{}[S6]{} Stop requested", C_CYN, C_RST);
    }

    // ── Status ──────────────────────────────────────────────────────────────
    pub async fn status(&self) -> String {
        let s = self.stats.read().await;
        let c = self.config.read().await;
        let running = self.is_running().await;
        let resolved = s.wins + s.losses;
        let win_rate = if resolved > 0 {
            format!("{:.1}%", (s.wins as f64 / resolved as f64) * 100.0)
        } else {
            "-".to_string()
        };
        let fill_rate = if s.orders_placed > 0 {
            format!("{:.1}%", (s.trades as f64 / s.orders_placed as f64) * 100.0)
        } else {
            "-".to_string()
        };
        let bank_tag = if self.has_bankroll() {
            format!(" | Bankroll ${:.2}", self.get_bankroll().await)
        } else {
            String::new()
        };

        let mut report = format!(
            "\n----------------------------------------------------------\n\
             [SNIPER6 LIMIT@0.99] {} | Stake ${} | Limit @{} | Conf bid >={}\n\
             Window {}s | Min remaining {}s | Spread <={} | Loser bid <={}{}\n\
             ----------------------------------------------------------\n\
             Orders placed: {} | Filled: {} | Unfilled: {} | Fill rate: {}\n\
             Trades {} | Wins {} | Losses {} | Pending {}\n\
             WR {} | Spent ${:.2} | PnL ${:.2}\n\
             Skipped: {} no-winner\n\
             ----------------------------------------------------------",
            if running { "ATIVO" } else { "INATIVO" },
            c.stake_usd,
            c.limit_price,
            c.confirmation_bid,
            c.window_secs,
            c.min_remaining_secs,
            c.max_winner_spread,
            c.max_loser_bid,
            bank_tag,
            s.orders_placed,
            s.trades,
            s.orders_unfilled,
            fill_rate,
            s.trades,
            s.wins,
            s.losses,
            s.pending,
            win_rate,
            s.total_spent,
            s.total_pnl,
            s.skipped_no_winner,
        );

        let history_len = s.history.len();
        if history_len > 0 {
            let start = if history_len > 20 { history_len - 20 } else { 0 };
            for (i, t) in s.history[start..].iter().enumerate() {
                report.push_str(&format!(
                    "\n  #{:<3} {} {:>3} | {} ${:.2}@{:.3} | {:.0}sh | {}s | {}",
                    start + i + 1,
                    t.time,
                    t.asset,
                    t.side,
                    t.stake,
                    t.fill_price,
                    t.shares,
                    t.remaining_secs,
                    t.result,
                ));
            }
            report.push_str("\n----------------------------------------------------------");
        }
        report
    }

    // ── Resolve trade ───────────────────────────────────────────────────────
    async fn resolve_trade(&self, t: &TradeInfo, market: &Market, prices: &PriceMap) {
        let wait_until = market.end_time_ms + 1_500;
        let wait_ms = wait_until - now_ms();
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms as u64)).await;
        }

        let mut winner_up: Option<bool> = None;
        for _ in 0..60 {
            let up_bid = get_bid(prices, &t.up_token).await;
            let down_bid = get_bid(prices, &t.down_token).await;
            match (up_bid, down_bid) {
                (Some(u), Some(d)) => {
                    if u > dec!(0.85) && d < dec!(0.15) { winner_up = Some(true); break; }
                    if d > dec!(0.85) && u < dec!(0.15) { winner_up = Some(false); break; }
                    if u > dec!(0.70) && u > d { winner_up = Some(true); break; }
                    if d > dec!(0.70) && d > u { winner_up = Some(false); break; }
                }
                (Some(u), None) => {
                    if u > dec!(0.85) { winner_up = Some(true); break; }
                    if u < dec!(0.15) { winner_up = Some(false); break; }
                }
                (None, Some(d)) => {
                    if d > dec!(0.85) { winner_up = Some(false); break; }
                    if d < dec!(0.15) { winner_up = Some(true); break; }
                }
                _ => {}
            }
            sleep(Duration::from_secs(1)).await;
        }

        let mut s = self.stats.write().await;
        if t.idx >= s.history.len() { return; }

        let winner_side = match winner_up {
            Some(true) => "UP",
            Some(false) => "DOWN",
            None => {
                s.pending = s.pending.saturating_sub(1);
                s.history[t.idx].result = "UNKNOWN".to_string();
                println!("{}[S6]{} {} {} #{} {}UNKNOWN{}", C_CYN, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1, C_YEL, C_RST);
                log_s6("UNKNOWN", &s.history[t.idx].asset, &t.side, &[
                    ("spent", format!("{:.2}", t.spent)),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
                return;
            }
        };

        let won = winner_side == t.side;
        let payout = if won { t.shares } else { Decimal::ZERO };
        let pnl = payout - t.spent;

        s.pending = s.pending.saturating_sub(1);
        s.total_pnl += pnl;
        self.bank_credit(payout).await;

        if won {
            s.wins += 1;
        } else {
            s.losses += 1;
        }

        let bank_tag = if self.has_bankroll() {
            format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
        } else {
            String::new()
        };

        let (tag_c, tag) = if won { (C_BGRN, "WIN") } else { (C_BRED, "LOSS") };
        s.history[t.idx].result = format!("{} {} ${:+.2}", tag, winner_side, pnl);
        println!("{}[S6]{} {} {} #{} {}{}{} {} ${:+.2}{}{}",
            C_CYN, C_RST, now_fmt(), s.history[t.idx].asset, t.idx + 1,
            tag_c, tag, C_RST, winner_side, pnl, bank_tag, C_RST);

        log_s6(if won { "WIN" } else { "LOSS" }, &s.history[t.idx].asset, &t.side, &[
            ("spent", format!("{:.2}", t.spent)),
            ("pnl", format!("{:.2}", pnl)),
            ("shares", format!("{:.2}", t.shares)),
            ("winner", format!("\"{}\"", winner_side)),
            ("slug", format!("\"{}\"", market.slug)),
        ]);

        let total_pnl = s.total_pnl;
        drop(s);

        // Max loss stop
        let max_loss = self.config.read().await.max_loss_usd;
        if max_loss > Decimal::ZERO && total_pnl <= -max_loss {
            println!("{}[S6]{} {} {}MAX LOSS ATINGIDO{} ${:.2} <= -${} — PARANDO BOT",
                C_CYN, C_RST, now_fmt(), C_BRED, C_RST, total_pnl, max_loss);
            log_s6("MAX_LOSS_STOP", "-", "-", &[
                ("total_pnl", format!("{:.2}", total_pnl)),
                ("max_loss", format!("{:.2}", max_loss)),
            ]);
            *self.running.write().await = false;
        }
    }

    // ── Snipe one market ────────────────────────────────────────────────────
    async fn snipe_market(
        self: &Arc<Self>,
        asset_name: &str,
        market: &Market,
        client: &Arc<Mutex<ClobClient>>,
        prices: &PriceMap,
    ) -> Result<Option<TradeInfo>> {
        let cfg = self.config.read().await;
        let stake_usd = cfg.stake_usd;
        let limit_price = cfg.limit_price;
        let confirmation_bid = cfg.confirmation_bid;
        let window = cfg.window_secs;
        let min_remaining = cfg.min_remaining_secs;
        let max_spread = cfg.max_winner_spread;
        let max_loser = cfg.max_loser_bid;
        drop(cfg);

        let remaining = market.end_time_ms - now_ms();
        let entry_start = (window as i64) * 1000;
        let prewarm_lead: i64 = 15_000; // pre-warm 15s antes da janela

        // Pre-warm BEFORE entry window opens
        let prewarm_at = entry_start + prewarm_lead;
        if remaining > prewarm_at {
            let wait = remaining - prewarm_at;
            let mut left = wait;
            while left > 0 && self.is_running().await {
                let chunk = left.min(2_000);
                sleep(Duration::from_millis(chunk as u64)).await;
                left -= chunk;
            }
            if !self.is_running().await { return Ok(None); }
        }

        {
            let mut c = client.lock().await;
            c.warm_order_metadata_pair(&market.up_token_id, &market.down_token_id).await;
        }

        // Wait until entry window opens
        let remaining = market.end_time_ms - now_ms();
        if remaining > entry_start {
            let wait = remaining - entry_start;
            let mut left = wait;
            while left > 0 && self.is_running().await {
                let chunk = left.min(1_000);
                sleep(Duration::from_millis(chunk as u64)).await;
                left -= chunk;
            }
            if !self.is_running().await { return Ok(None); }
        }

        let deadline = market.end_time_ms - (min_remaining as i64) * 1000;
        let mut active_order_id: Option<String> = None;
        let mut active_token: Option<String> = None;
        let mut active_side: Option<String> = None;
        let mut logged_scan = false;

        loop {
            if !self.is_running().await { break; }
            let now = now_ms();
            if now >= deadline { break; }

            // Get both sides' bids
            let (up_ask, up_bid) = get_ask_bid(prices, &market.up_token_id).await;
            let (dn_ask, dn_bid) = get_ask_bid(prices, &market.down_token_id).await;

            // Determine winner side (bid >= confirmation)
            let winner: Option<(&str, String, Decimal)> = match (up_bid, dn_bid) {
                (Some(ub), Some(db)) => {
                    if ub >= confirmation_bid && ub > db {
                        Some(("UP", market.up_token_id.clone(), ub))
                    } else if db >= confirmation_bid && db > ub {
                        Some(("DOWN", market.down_token_id.clone(), db))
                    } else {
                        None
                    }
                }
                (Some(ub), None) if ub >= confirmation_bid => Some(("UP", market.up_token_id.clone(), ub)),
                (None, Some(db)) if db >= confirmation_bid => Some(("DOWN", market.down_token_id.clone(), db)),
                _ => None,
            };

            if !logged_scan {
                logged_scan = true;
                log_s6("SCAN", asset_name, "-", &[
                    ("up_bid", up_bid.map_or("-".into(), |v| format!("{:.3}", v))),
                    ("dn_bid", dn_bid.map_or("-".into(), |v| format!("{:.3}", v))),
                    ("up_ask", up_ask.map_or("-".into(), |v| format!("{:.3}", v))),
                    ("dn_ask", dn_ask.map_or("-".into(), |v| format!("{:.3}", v))),
                    ("remaining_s", format!("{}", (market.end_time_ms - now_ms()) / 1000)),
                    ("slug", format!("\"{}\"", market.slug)),
                ]);
            }

            let (side, token, winner_bid) = match winner {
                Some(w) => w,
                None => {
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };

            // Filter 1: spread no lado vencedor (ask - bid muito grande = bid fantasma)
            if max_spread > Decimal::ZERO {
                let (w_ask, w_bid) = if side == "UP" { (up_ask, up_bid) } else { (dn_ask, dn_bid) };
                if let (Some(ask), Some(bid)) = (w_ask, w_bid) {
                    let spread = ask - bid;
                    if spread > max_spread {
                        if !logged_scan {
                            println!("{}[S6]{} {} {} SKIP spread {:.3} > {:.3}",
                                C_CYN, C_RST, now_fmt(), asset_name, spread, max_spread);
                            log_s6("SKIP_SPREAD", asset_name, side, &[
                                ("spread", format!("{:.4}", spread)),
                                ("max", format!("{:.4}", max_spread)),
                            ]);
                        }
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }

            // Filter 2: bid alto no lado perdedor (mercado nao tao decidido)
            if max_loser > Decimal::ZERO {
                let loser_bid = if side == "UP" { dn_bid } else { up_bid };
                if let Some(lb) = loser_bid {
                    if lb > max_loser {
                        if !logged_scan {
                            println!("{}[S6]{} {} {} SKIP loser_bid {:.3} > {:.3}",
                                C_CYN, C_RST, now_fmt(), asset_name, lb, max_loser);
                            log_s6("SKIP_LOSER", asset_name, side, &[
                                ("loser_bid", format!("{:.4}", lb)),
                                ("max", format!("{:.4}", max_loser)),
                            ]);
                        }
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }

            // Cancel existing order if it's on the wrong side
            if let (Some(ord_id), Some(atok)) = (&active_order_id, &active_token) {
                if atok != &token {
                    let mut c = client.lock().await;
                    let _ = c.cancel_order(ord_id).await;
                    active_order_id = None;
                    active_token = None;
                    active_side = None;
                }
            }

            // Place limit order if we don't have one on the correct side
            if active_order_id.is_none() {
                let stake = self.bank_debit(stake_usd).await;
                if stake < dec!(1) {
                    self.bank_credit(stake).await;
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }

                let shares = (stake / limit_price).round_dp(2);
                let remaining_secs = (market.end_time_ms - now_ms()) / 1000;

                let result = {
                    let mut c = client.lock().await;
                    c.limit_order(&token, Side::Buy, limit_price, shares, OrderType::Gtc).await
                };

                match result {
                    Ok(resp) => {
                        self.stats.write().await.orders_placed += 1;

                        // Check if filled immediately
                        let fill_price = resp.fill_price.unwrap_or(limit_price);
                        let filled_usdc = resp.filled_usdc.unwrap_or(Decimal::ZERO);
                        let filled_shares = resp.filled_shares.unwrap_or(Decimal::ZERO);

                        if filled_shares > Decimal::ZERO && filled_usdc > Decimal::ZERO {
                            // Filled immediately (taker fill against existing ask)
                            if filled_usdc < stake {
                                self.bank_credit(stake - filled_usdc).await;
                            }

                            let idx;
                            {
                                let mut s = self.stats.write().await;
                                s.trades += 1;
                                s.pending += 1;
                                s.total_spent += filled_usdc;
                                idx = s.history.len();
                                s.history.push(TradeRecord {
                                    asset: asset_name.to_string(),
                                    time: now_fmt(),
                                    side: side.to_string(),
                                    stake: filled_usdc,
                                    fill_price,
                                    shares: filled_shares,
                                    remaining_secs,
                                    result: "PENDING".to_string(),
                                });
                            }

                            let bank_tag = if self.has_bankroll() {
                                format!(" {}bal ${:.2}{}", C_DIM, self.get_bankroll().await, C_RST)
                            } else {
                                String::new()
                            };

                            println!("{}[S6]{} {} {} FILL {} ${:.2}@{:.3} = {:.0}sh | bid {:.3} | {}s left{}",
                                C_CYN, C_RST, now_fmt(), asset_name, side, filled_usdc, fill_price, filled_shares,
                                winner_bid, remaining_secs, bank_tag);

                            log_s6("FILL", asset_name, side, &[
                                ("stake", format!("{:.2}", filled_usdc)),
                                ("price", format!("{:.4}", fill_price)),
                                ("shares", format!("{:.2}", filled_shares)),
                                ("winner_bid", format!("{:.3}", winner_bid)),
                                ("remaining_s", format!("{}", remaining_secs)),
                                ("slug", format!("\"{}\"", market.slug)),
                            ]);

                            return Ok(Some(TradeInfo {
                                idx,
                                up_token: market.up_token_id.clone(),
                                down_token: market.down_token_id.clone(),
                                side: side.to_string(),
                                shares: filled_shares,
                                spent: filled_usdc,
                            }));
                        } else {
                            // Order placed but not filled yet — track it
                            if let Some(oid) = resp.order_id {
                                active_order_id = Some(oid.clone());
                                active_token = Some(token.clone());
                                active_side = Some(side.to_string());

                                println!("{}[S6]{} {} {} LIMIT {} @{:.3} {:.0}sh | bid {:.3} | {}s left",
                                    C_CYN, C_RST, now_fmt(), asset_name, side, limit_price, shares,
                                    winner_bid, remaining_secs);

                                log_s6("LIMIT", asset_name, side, &[
                                    ("price", format!("{:.3}", limit_price)),
                                    ("shares", format!("{:.2}", shares)),
                                    ("order_id", format!("\"{}\"", oid)),
                                    ("winner_bid", format!("{:.3}", winner_bid)),
                                    ("remaining_s", format!("{}", remaining_secs)),
                                ]);
                            } else {
                                // No order_id and no fill → refund and log
                                self.bank_credit(stake).await;
                                println!("{}[S6]{} {} {} LIMIT FAIL {} @{:.3} | no order_id",
                                    C_CYN, C_RST, now_fmt(), asset_name, side, limit_price);
                                log_s6("LIMIT_FAIL", asset_name, side, &[
                                    ("price", format!("{:.3}", limit_price)),
                                    ("reason", "\"no_order_id\"".to_string()),
                                ]);
                            }
                        }
                    }
                    Err(e) => {
                        self.bank_credit(stake).await;
                        println!("{}[S6]{} {} {} LIMIT ERR {} @{:.3} | {}",
                            C_CYN, C_RST, now_fmt(), asset_name, side, limit_price, e);
                        log_s6("LIMIT_ERR", asset_name, side, &[
                            ("err", format!("\"{}\"", e)),
                        ]);
                    }
                }
            }

            sleep(Duration::from_millis(200)).await;
        }

        // Cancel any remaining unfilled order
        if let Some(oid) = active_order_id {
            let mut c = client.lock().await;
            let _ = c.cancel_order(&oid).await;
            self.stats.write().await.orders_unfilled += 1;
            self.bank_credit(stake_usd).await;
            let side_str = active_side.unwrap_or_default();
            println!("{}[S6]{} {} {} CANCEL {} @{}", C_CYN, C_RST, now_fmt(), asset_name, side_str, limit_price);
            log_s6("CANCEL", asset_name, &side_str, &[
                ("order_id", format!("\"{}\"", oid)),
                ("reason", "\"deadline\"".to_string()),
            ]);
        } else {
            self.stats.write().await.skipped_no_winner += 1;
        }

        Ok(None)
    }

    // ── Run ─────────────────────────────────────────────────────────────────
    pub async fn run(self: &Arc<Self>, assets: Vec<Sniper6Asset>, client: Arc<Mutex<ClobClient>>, prices: PriceMap) {
        *self.running.write().await = true;
        let names: Vec<_> = assets.iter().map(|a| a.name.clone()).collect();
        println!("{}[S6]{} Started -- watching {}", C_CYN, C_RST, names.join(", "));

        let mut handles = Vec::new();
        for asset in assets {
            let sn = Arc::clone(self);
            let asset_client = {
                let c = client.lock().await;
                match c.clone_fresh() {
                    Ok(fresh) => Arc::new(Mutex::new(fresh)),
                    Err(e) => {
                        println!("{}[S6]{} {} {}clone_fresh failed{}: {}", C_CYN, C_RST, asset.name, C_RED, C_RST, e);
                        Arc::clone(&client)
                    }
                }
            };
            let pr = Arc::clone(&prices);
            handles.push(tokio::spawn(async move { sn.run_asset_loop(&asset, &asset_client, &pr).await; }));
        }
        for h in handles { let _ = h.await; }
        println!("{}", self.status().await);
    }

    async fn run_asset_loop(self: &Arc<Self>, asset: &Sniper6Asset, client: &Arc<Mutex<ClobClient>>, prices: &PriceMap) {
        let mut last_condition_id = String::new();
        let mut last_log_ms: i64 = 0;

        loop {
            if !self.is_running().await { break; }
            if !self.config.read().await.enabled {
                sleep(Duration::from_secs(5)).await;
                continue;
            }

            let market = { asset.market_slot.lock().await.clone() };
            let market = match market {
                Some(m) => m,
                None => {
                    let now = now_ms();
                    if now - last_log_ms >= 120_000 {
                        println!("{}[S6] {} aguardando mercado{}", C_DIM, asset.name, C_RST);
                        last_log_ms = now;
                    }
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            if now_ms() >= market.end_time_ms {
                sleep(Duration::from_secs(2)).await;
                continue;
            }

            if market.condition_id == last_condition_id {
                let remaining = market.end_time_ms - now_ms();
                sleep(Duration::from_millis(remaining.max(1000).min(5000) as u64)).await;
                continue;
            }
            last_condition_id = market.condition_id.clone();

            let trade_info = match self.snipe_market(&asset.name, &market, client, prices).await {
                Ok(info) => info,
                Err(e) => {
                    println!("{}[S6]{} {} {}error{}: {:#}", C_CYN, C_RST, asset.name, C_RED, C_RST, e);
                    None
                }
            };

            if let Some(t) = &trade_info {
                self.resolve_trade(t, &market, prices).await;
            }

            // Always wait until market resolves before moving to next
            let wait_until = market.end_time_ms + 2_000;
            let mut left = wait_until - now_ms();
            while left > 0 && self.is_running().await {
                let chunk = left.min(2_000);
                sleep(Duration::from_millis(chunk as u64)).await;
                left = wait_until - now_ms();
            }
        }
    }
}
