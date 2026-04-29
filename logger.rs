/// Fill quality logger — appends each order event to fills.csv
///
/// Columns: timestamp_utc, event, timeframe, token_side, bid_price, shares,
///          stake_usdc, btc_price, order_id, market_id, size_matched, size_remaining

use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::json;
use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

pub struct FillRecord {
    pub market_id: String,
    pub timeframe: String,
    pub token_side: String,     // "UP" or "DOWN"
    pub bid_price: Decimal,
    pub shares: Decimal,
    pub stake_usdc: Decimal,
    pub btc_price: f64,
    pub order_id: String,
    pub timestamp_utc: String,
    pub event: String,          // "PLANTED", "FILLED", "PARTIAL", "CANCELLED", "EXPIRED"
    pub size_matched: Decimal,  // how many shares were actually filled
}

/// Append one record to fills.csv (creates header on first write).
pub fn log_fill(record: &FillRecord) {
    let line = format!(
        "{},{},{},{},{},{},{:.2},{},{},{},{}",
        record.timestamp_utc,
        record.event,
        record.timeframe,
        record.token_side,
        record.bid_price,
        record.shares,
        record.stake_usdc,
        record.btc_price,
        record.order_id,
        record.market_id,
        record.size_matched,
    );
    append_csv_line(
        Path::new("fills.csv"),
        "timestamp_utc,event,timeframe,token_side,bid_price,shares,stake_usdc,btc_price,order_id,market_id,size_matched",
        &line,
    );
}

static LOGGER_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();
static SNIPER_SESSION_ID: OnceLock<String> = OnceLock::new();

fn process_lock() -> &'static Mutex<()> {
    LOGGER_MUTEX.get_or_init(|| Mutex::new(()))
}

fn sniper_session_id() -> &'static str {
    SNIPER_SESSION_ID.get_or_init(|| {
        let pid = std::process::id();
        let ts = Utc::now().timestamp() as u32;
        format!("{:04x}{:04x}", pid & 0xFFFF, ts & 0xFFFF)
    })
}

struct FileLockGuard {
    path: PathBuf,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn acquire_file_lock(lock_path: &Path, timeout: Duration) -> Option<FileLockGuard> {
    let start = Instant::now();
    loop {
        match OpenOptions::new().write(true).create_new(true).open(lock_path) {
            Ok(_) => {
                return Some(FileLockGuard {
                    path: lock_path.to_path_buf(),
                });
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                // Best-effort stale lock recovery in case a process crashed.
                if let Ok(meta) = std::fs::metadata(lock_path) {
                    if let Ok(modified) = meta.modified() {
                        if let Ok(age) = modified.elapsed() {
                            if age > Duration::from_secs(120) {
                                let _ = std::fs::remove_file(lock_path);
                            }
                        }
                    }
                }
                if start.elapsed() >= timeout {
                    eprintln!(
                        "[logger] timeout acquiring lock {}",
                        lock_path.display()
                    );
                    return None;
                }
                thread::sleep(Duration::from_millis(4));
            }
            Err(e) => {
                eprintln!(
                    "[logger] cannot create lock {}: {}",
                    lock_path.display(),
                    e
                );
                return None;
            }
        }
    }
}

fn append_csv_line(path: &Path, header: &str, line: &str) {
    let _guard = process_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let lock_path = PathBuf::from(format!("{}.lock", path.display()));
    let _file_lock = match acquire_file_lock(&lock_path, Duration::from_secs(2)) {
        Some(lock) => lock,
        None => return,
    };

    let mut file = match OpenOptions::new().create(true).append(true).open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("[logger] cannot open {}: {}", path.display(), e);
            return;
        }
    };

    let needs_header = file.metadata().map(|m| m.len() == 0).unwrap_or(false);
    if needs_header {
        let _ = writeln!(file, "{}", header);
    }

    let _ = writeln!(file, "{}", line);
}

fn append_line(path: &Path, line: &str) {
    let _guard = process_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let lock_path = PathBuf::from(format!("{}.lock", path.display()));
    let _file_lock = match acquire_file_lock(&lock_path, Duration::from_secs(2)) {
        Some(lock) => lock,
        None => return,
    };

    let mut file = match OpenOptions::new().create(true).append(true).open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("[logger] cannot open {}: {}", path.display(), e);
            return;
        }
    };

    let _ = writeln!(file, "{}", line);
}

/// Generic logger for sniper2/sniper3 events.
/// Creates `<strategy>_log.jsonl` in the current working directory.
pub fn log_sniper_event(
    strategy: &str,
    event: &str,
    asset: &str,
    market_slug: &str,
    timeframe: &str,
    side: &str,
    move_pct: Option<Decimal>,
    price: Option<Decimal>,
    stake_usd: Option<Decimal>,
    total_stake_usd: Option<Decimal>,
    pnl_usd: Option<Decimal>,
    note: &str,
) {
    let file_name = format!("{}_log.jsonl", strategy.to_ascii_lowercase());
    let payload = json!({
        "ts": Utc::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        "sid": sniper_session_id(),
        "ev": event,
        "strategy": strategy,
        "asset": asset,
        "market": market_slug,
        "tf": timeframe,
        "side": side,
        "mv": move_pct.map(|d| d.to_string()),
        "price": price.map(|d| d.to_string()),
        "stake": stake_usd.map(|d| d.to_string()),
        "total": total_stake_usd.map(|d| d.to_string()),
        "pnl": pnl_usd.map(|d| d.to_string()),
        "note": note,
    });

    if let Ok(line) = serde_json::to_string(&payload) {
        append_line(Path::new(&file_name), &line);
    } else {
        eprintln!(
            "[logger] failed to serialize sniper event: strategy={} event={} asset={}",
            strategy, event, asset
        );
    }
}
