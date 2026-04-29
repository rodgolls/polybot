#!/usr/bin/env python3
"""
Statistical analysis of trading bot session 57b49592
from sniper4_log.jsonl
"""
import json
from datetime import datetime
from collections import defaultdict

LOG_FILE = r"C:\Users\Paulo\Downloads\bot-rs\sniper4_log.jsonl"
OUT_FILE = r"C:\Users\Paulo\Downloads\bot-rs\session_analysis.txt"
SID = "57b49592"

# ── Load & filter ────────────────────────────────────────────────────
rows = []
with open(LOG_FILE, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("sid") == SID:
            rows.append(obj)

# Parse timestamps
for r in rows:
    r["_dt"] = datetime.strptime(r["ts"], "%Y-%m-%d %H:%M:%S")

# Separate by event type
buys   = [r for r in rows if r["ev"] == "BUY"]
hedges = [r for r in rows if r["ev"] == "HEDGE"]
wins   = [r for r in rows if r["ev"] == "WIN"]
losses = [r for r in rows if r["ev"] == "LOSS"]
dones  = [r for r in rows if r["ev"] == "DONE"]

trades = sorted(wins + losses, key=lambda r: r["_dt"])  # chronological

out_lines = []

def emit(s=""):
    out_lines.append(s)

# ═══════════════════════════════════════════════════════════════════
# 1. Event counts
# ═══════════════════════════════════════════════════════════════════
emit("=" * 72)
emit("  SESSION ANALYSIS — sid 57b49592")
emit("=" * 72)
emit()
emit("1. EVENT COUNTS")
emit("-" * 40)
ev_counts = defaultdict(int)
for r in rows:
    ev_counts[r["ev"]] += 1
for ev in ["BUY", "HEDGE", "WIN", "LOSS", "DONE"]:
    emit(f"   {ev:8s}: {ev_counts.get(ev, 0):>6d}")
emit(f"   {'TOTAL':8s}: {len(rows):>6d}")

# ═══════════════════════════════════════════════════════════════════
# 2. Time range
# ═══════════════════════════════════════════════════════════════════
emit()
emit("2. TIME RANGE")
emit("-" * 40)
first_ts = rows[0]["ts"]
last_ts  = rows[-1]["ts"]
first_dt = rows[0]["_dt"]
last_dt  = rows[-1]["_dt"]
duration = last_dt - first_dt
hours = duration.total_seconds() / 3600
emit(f"   First event : {first_ts}")
emit(f"   Last event  : {last_ts}")
emit(f"   Duration    : {duration}  ({hours:.1f} hours)")

# ═══════════════════════════════════════════════════════════════════
# 3. Overall performance
# ═══════════════════════════════════════════════════════════════════
emit()
emit("3. OVERALL PERFORMANCE")
emit("-" * 40)
total_trades = len(trades)
n_wins  = len(wins)
n_losses = len(losses)
winrate = (n_wins / total_trades * 100) if total_trades else 0

total_pnl = sum(t["pnl"] for t in trades)
avg_pnl   = total_pnl / total_trades if total_trades else 0

gross_profit = sum(t["pnl"] for t in trades if t["pnl"] > 0)
gross_loss   = sum(t["pnl"] for t in trades if t["pnl"] < 0)
profit_factor = (gross_profit / abs(gross_loss)) if gross_loss != 0 else float("inf")

total_spent = sum(t["spent"] for t in trades)
total_hedge = sum(t.get("hedge", 0) for t in trades)

emit(f"   Total trades     : {total_trades}")
emit(f"   Wins             : {n_wins}")
emit(f"   Losses           : {n_losses}")
emit(f"   Win rate         : {winrate:.1f}%")
emit(f"   Total PnL        : ${total_pnl:+.2f}")
emit(f"   Avg PnL/trade    : ${avg_pnl:+.4f}")
emit(f"   Gross profit     : ${gross_profit:.2f}")
emit(f"   Gross loss       : ${gross_loss:.2f}")
emit(f"   Profit factor    : {profit_factor:.3f}")
emit(f"   Total spent      : ${total_spent:.2f}")
emit(f"   Total hedge recv : ${total_hedge:.2f}")

# ═══════════════════════════════════════════════════════════════════
# 4. Per-asset breakdown
# ═══════════════════════════════════════════════════════════════════
emit()
emit("4. PER-ASSET BREAKDOWN")
emit("-" * 72)
emit(f"   {'Asset':6s} {'Trades':>7s} {'Wins':>6s} {'Losses':>6s} {'WR%':>7s} "
     f"{'PnL':>10s} {'AvgPnL':>10s} {'PF':>8s} {'Spent':>10s}")
emit("   " + "-" * 68)

for asset in ["BTC", "ETH", "SOL", "XRP"]:
    at = [t for t in trades if t["asset"] == asset]
    aw = [t for t in at if t["ev"] == "WIN"]
    al = [t for t in at if t["ev"] == "LOSS"]
    n  = len(at)
    nw = len(aw)
    nl = len(al)
    wr = (nw / n * 100) if n else 0
    pnl = sum(t["pnl"] for t in at)
    apnl = pnl / n if n else 0
    gp = sum(t["pnl"] for t in at if t["pnl"] > 0)
    gl = sum(t["pnl"] for t in at if t["pnl"] < 0)
    pf = (gp / abs(gl)) if gl != 0 else float("inf")
    sp = sum(t["spent"] for t in at)
    pf_str = f"{pf:.3f}" if pf != float("inf") else "inf"
    emit(f"   {asset:6s} {n:>7d} {nw:>6d} {nl:>6d} {wr:>6.1f}% "
         f"${pnl:>+9.2f} ${apnl:>+9.4f} {pf_str:>8s} ${sp:>9.2f}")

# ═══════════════════════════════════════════════════════════════════
# 5. Win/loss streaks
# ═══════════════════════════════════════════════════════════════════
emit()
emit("5. WIN/LOSS STREAKS")
emit("-" * 40)

max_w_streak = 0
max_l_streak = 0
cur_w = 0
cur_l = 0
for t in trades:
    if t["ev"] == "WIN":
        cur_w += 1
        cur_l = 0
        max_w_streak = max(max_w_streak, cur_w)
    else:
        cur_l += 1
        cur_w = 0
        max_l_streak = max(max_l_streak, cur_l)

emit(f"   Max consecutive wins   : {max_w_streak}")
emit(f"   Max consecutive losses : {max_l_streak}")

# ═══════════════════════════════════════════════════════════════════
# 6. BUY fill distribution
# ═══════════════════════════════════════════════════════════════════
emit()
emit("6. BUY FILL PRICE DISTRIBUTION")
emit("-" * 60)

buckets = [
    (0.00, 0.30), (0.30, 0.40), (0.40, 0.50), (0.50, 0.60),
    (0.60, 0.70), (0.70, 0.80), (0.80, 0.90), (0.90, 1.00),
]
bucket_counts = [0] * len(buckets)
bucket_stakes = [0.0] * len(buckets)

for b in buys:
    fill = b["fill"]
    for i, (lo, hi) in enumerate(buckets):
        if lo <= fill < hi or (i == len(buckets)-1 and fill >= lo and fill <= 1.0):
            bucket_counts[i] += 1
            bucket_stakes[i] += b["stake"]
            break

total_buys = len(buys)
emit(f"   {'Bucket':14s} {'Count':>7s} {'%Buys':>7s} {'TotalStake':>12s} {'AvgStake':>10s}")
emit("   " + "-" * 54)
for i, (lo, hi) in enumerate(buckets):
    c = bucket_counts[i]
    s = bucket_stakes[i]
    pct = (c / total_buys * 100) if total_buys else 0
    avg = s / c if c else 0
    emit(f"   {lo:.2f} - {hi:.2f}   {c:>7d} {pct:>6.1f}% ${s:>11.2f} ${avg:>9.2f}")
emit(f"   {'TOTAL':14s} {total_buys:>7d}")

# ═══════════════════════════════════════════════════════════════════
# 7. Share baixa analysis (fill <= 0.50)
# ═══════════════════════════════════════════════════════════════════
emit()
emit("7. LOW-FILL ANALYSIS (fill <= 0.50)")
emit("-" * 40)
low_buys = [b for b in buys if b["fill"] <= 0.50]
n_low = len(low_buys)
stake_low = sum(b["stake"] for b in low_buys)
pct_low = (n_low / total_buys * 100) if total_buys else 0
avg_fill_low = (sum(b["fill"] for b in low_buys) / n_low) if n_low else 0
emit(f"   BUYs with fill <= 0.50 : {n_low}")
emit(f"   Total stake (low-fill) : ${stake_low:.2f}")
emit(f"   % of all BUYs          : {pct_low:.1f}%")
emit(f"   Avg fill (low-fill)    : {avg_fill_low:.4f}")
high_buys = [b for b in buys if b["fill"] > 0.50]
n_high = len(high_buys)
stake_high = sum(b["stake"] for b in high_buys)
avg_fill_high = (sum(b["fill"] for b in high_buys) / n_high) if n_high else 0
emit(f"   BUYs with fill > 0.50  : {n_high}")
emit(f"   Total stake (high-fill): ${stake_high:.2f}")
emit(f"   Avg fill (high-fill)   : {avg_fill_high:.4f}")

# ═══════════════════════════════════════════════════════════════════
# 8. Hedge analysis
# ═══════════════════════════════════════════════════════════════════
emit()
emit("8. HEDGE ANALYSIS")
emit("-" * 40)
n_hedges = len(hedges)
total_recovered = sum(h["recovered"] for h in hedges)
avg_recovered = total_recovered / n_hedges if n_hedges else 0
avg_fill_hedge = sum(h["fill"] for h in hedges) / n_hedges if n_hedges else 0
avg_shares_hedge = sum(h["shares"] for h in hedges) / n_hedges if n_hedges else 0
emit(f"   Total hedges          : {n_hedges}")
emit(f"   Total recovered       : ${total_recovered:.2f}")
emit(f"   Avg recovered/hedge   : ${avg_recovered:.2f}")
emit(f"   Avg fill on hedge     : {avg_fill_hedge:.4f}")
emit(f"   Avg shares per hedge  : {avg_shares_hedge:.1f}")

# Per-asset hedge breakdown
emit()
emit("   Per-asset hedge breakdown:")
emit(f"   {'Asset':6s} {'Count':>7s} {'Recovered':>12s} {'AvgRecov':>10s}")
emit("   " + "-" * 40)
for asset in ["BTC", "ETH", "SOL", "XRP"]:
    ah = [h for h in hedges if h["asset"] == asset]
    n = len(ah)
    rec = sum(h["recovered"] for h in ah)
    avg = rec / n if n else 0
    emit(f"   {asset:6s} {n:>7d} ${rec:>11.2f} ${avg:>9.2f}")

# ═══════════════════════════════════════════════════════════════════
# 9. Budget overrun analysis
# ═══════════════════════════════════════════════════════════════════
emit()
emit("9. BUDGET OVERRUN ANALYSIS (up > 55 or dn > 55 in DONE events)")
emit("-" * 60)

overrun_dones = [d for d in dones if d.get("up", 0) > 55 or d.get("dn", 0) > 55]
normal_dones  = [d for d in dones if d.get("up", 0) <= 55 and d.get("dn", 0) <= 55]

emit(f"   Total DONE events       : {len(dones)}")
emit(f"   Overrun DONE events     : {len(overrun_dones)}")
emit(f"   Normal DONE events      : {len(normal_dones)}")

# Match DONE events to WIN/LOSS on same asset+timestamp
def match_done_to_trade(done_ev, all_trades):
    """Find the WIN/LOSS event that matches this DONE (same asset, same timestamp)."""
    for t in all_trades:
        if t["asset"] == done_ev["asset"] and t["ts"] == done_ev["ts"]:
            return t
    # fallback: closest timestamp on same asset
    same_asset = [t for t in all_trades if t["asset"] == done_ev["asset"]]
    if not same_asset:
        return None
    done_dt = done_ev["_dt"]
    return min(same_asset, key=lambda t: abs((t["_dt"] - done_dt).total_seconds()))

overrun_trades = []
normal_trades_from_done = []

for d in overrun_dones:
    t = match_done_to_trade(d, trades)
    if t:
        overrun_trades.append(t)

for d in normal_dones:
    t = match_done_to_trade(d, trades)
    if t:
        normal_trades_from_done.append(t)

# Stats for overrun trades
ow = [t for t in overrun_trades if t["ev"] == "WIN"]
ol = [t for t in overrun_trades if t["ev"] == "LOSS"]
o_wr = (len(ow) / len(overrun_trades) * 100) if overrun_trades else 0
o_pnl = sum(t["pnl"] for t in overrun_trades)
o_avg = o_pnl / len(overrun_trades) if overrun_trades else 0

# Stats for normal trades
nw = [t for t in normal_trades_from_done if t["ev"] == "WIN"]
nl_n = [t for t in normal_trades_from_done if t["ev"] == "LOSS"]
n_wr = (len(nw) / len(normal_trades_from_done) * 100) if normal_trades_from_done else 0
n_pnl = sum(t["pnl"] for t in normal_trades_from_done)
n_avg = n_pnl / len(normal_trades_from_done) if normal_trades_from_done else 0

emit()
emit(f"   {'Metric':25s} {'Overrun':>12s} {'Normal':>12s}")
emit("   " + "-" * 52)
emit(f"   {'Matched trades':25s} {len(overrun_trades):>12d} {len(normal_trades_from_done):>12d}")
emit(f"   {'Wins':25s} {len(ow):>12d} {len(nw):>12d}")
emit(f"   {'Losses':25s} {len(ol):>12d} {len(nl_n):>12d}")
emit(f"   {'Win rate':25s} {o_wr:>11.1f}% {n_wr:>11.1f}%")
emit(f"   {'Total PnL':25s} ${o_pnl:>+11.2f} ${n_pnl:>+11.2f}")
emit(f"   {'Avg PnL':25s} ${o_avg:>+11.4f} ${n_avg:>+11.4f}")

# Show which assets had overruns
if overrun_dones:
    emit()
    emit("   Overrun details:")
    emit(f"   {'Asset':6s} {'TS':20s} {'UP$':>8s} {'DN$':>8s} {'Total':>8s} {'Result':>6s} {'PnL':>10s}")
    emit("   " + "-" * 68)
    for d in sorted(overrun_dones, key=lambda x: x["_dt"]):
        t = match_done_to_trade(d, trades)
        result = t["ev"] if t else "?"
        pnl_val = t["pnl"] if t else 0
        emit(f"   {d['asset']:6s} {d['ts']:20s} ${d['up']:>7.2f} ${d['dn']:>7.2f} "
             f"${d['total']:>7.2f} {result:>6s} ${pnl_val:>+9.2f}")

# ═══════════════════════════════════════════════════════════════════
# 10. Hourly distribution
# ═══════════════════════════════════════════════════════════════════
emit()
emit("10. HOURLY DISTRIBUTION (WIN/LOSS events)")
emit("-" * 60)

hourly = defaultdict(lambda: {"total": 0, "wins": 0, "losses": 0, "pnl": 0.0})
for t in trades:
    h = t["_dt"].hour
    hourly[h]["total"] += 1
    if t["ev"] == "WIN":
        hourly[h]["wins"] += 1
    else:
        hourly[h]["losses"] += 1
    hourly[h]["pnl"] += t["pnl"]

emit(f"   {'Hour':6s} {'Trades':>7s} {'Wins':>6s} {'Losses':>6s} {'WR%':>7s} {'PnL':>10s}")
emit("   " + "-" * 45)
for h in sorted(hourly.keys()):
    d = hourly[h]
    wr = (d["wins"] / d["total"] * 100) if d["total"] else 0
    emit(f"   {h:02d}:00  {d['total']:>7d} {d['wins']:>6d} {d['losses']:>6d} {wr:>6.1f}% ${d['pnl']:>+9.2f}")

# ═══════════════════════════════════════════════════════════════════
# 11. Average trade size (spent)
# ═══════════════════════════════════════════════════════════════════
emit()
emit("11. TRADE SIZE ANALYSIS (from WIN/LOSS 'spent' field)")
emit("-" * 50)
spents = [t["spent"] for t in trades]
avg_spent = sum(spents) / len(spents) if spents else 0
min_spent = min(spents) if spents else 0
max_spent = max(spents) if spents else 0
median_spent = sorted(spents)[len(spents)//2] if spents else 0

emit(f"   Avg spent/trade   : ${avg_spent:.2f}")
emit(f"   Median spent      : ${median_spent:.2f}")
emit(f"   Min spent         : ${min_spent:.2f}")
emit(f"   Max spent         : ${max_spent:.2f}")
emit(f"   Total spent       : ${sum(spents):.2f}")

# Per-asset avg spent
emit()
emit("   Per-asset avg spent:")
emit(f"   {'Asset':6s} {'AvgSpent':>10s} {'MinSpent':>10s} {'MaxSpent':>10s}")
emit("   " + "-" * 40)
for asset in ["BTC", "ETH", "SOL", "XRP"]:
    at = [t["spent"] for t in trades if t["asset"] == asset]
    if at:
        emit(f"   {asset:6s} ${sum(at)/len(at):>9.2f} ${min(at):>9.2f} ${max(at):>9.2f}")

# ═══════════════════════════════════════════════════════════════════
# BONUS: Additional insights
# ═══════════════════════════════════════════════════════════════════
emit()
emit("=" * 72)
emit("  ADDITIONAL INSIGHTS")
emit("=" * 72)

# ROI
emit()
emit("   ROI (PnL / Total Spent):")
roi = (total_pnl / total_spent * 100) if total_spent else 0
emit(f"   Overall ROI       : {roi:+.2f}%")
for asset in ["BTC", "ETH", "SOL", "XRP"]:
    at = [t for t in trades if t["asset"] == asset]
    a_spent = sum(t["spent"] for t in at)
    a_pnl = sum(t["pnl"] for t in at)
    a_roi = (a_pnl / a_spent * 100) if a_spent else 0
    emit(f"   {asset:6s} ROI       : {a_roi:+.2f}%")

# Side analysis (winning side)
emit()
emit("   Side analysis (UP vs DOWN wins):")
for side in sorted(set(t["side"] for t in trades)):
    st = [t for t in trades if t["side"] == side]
    sw = [t for t in st if t["ev"] == "WIN"]
    s_wr = (len(sw) / len(st) * 100) if st else 0
    s_pnl = sum(t["pnl"] for t in st)
    emit(f"   {side:8s}: {len(st):>4d} trades, {len(sw):>4d} wins ({s_wr:.1f}%), PnL ${s_pnl:+.2f}")

# Avg PnL for wins vs losses
emit()
avg_win_pnl  = (gross_profit / n_wins) if n_wins else 0
avg_loss_pnl = (gross_loss / n_losses) if n_losses else 0
emit(f"   Avg winning trade : ${avg_win_pnl:+.2f}")
emit(f"   Avg losing trade  : ${avg_loss_pnl:.2f}")
emit(f"   Win/loss ratio    : {abs(avg_win_pnl / avg_loss_pnl):.3f}" if avg_loss_pnl else "   Win/loss ratio    : inf")

# Equity curve extremes
emit()
cumul = []
running = 0
for t in trades:
    running += t["pnl"]
    cumul.append(running)
peak = max(cumul) if cumul else 0
trough = min(cumul) if cumul else 0
# Max drawdown from peak
max_dd = 0
running_peak = 0
for c in cumul:
    running_peak = max(running_peak, c)
    dd = running_peak - c
    max_dd = max(max_dd, dd)
emit(f"   Peak equity       : ${peak:+.2f}")
emit(f"   Trough equity     : ${trough:+.2f}")
emit(f"   Max drawdown      : ${max_dd:.2f}")
emit(f"   Final equity      : ${cumul[-1]:+.2f}" if cumul else "")

emit()
emit("=" * 72)
emit(f"  Analysis complete — {len(rows)} events processed for session {SID}")
emit("=" * 72)

# ── Write output ─────────────────────────────────────────────────
report = "\n".join(out_lines) + "\n"
with open(OUT_FILE, "w", encoding="utf-8") as f:
    f.write(report)

print(report)
print(f"\nResults written to: {OUT_FILE}")
