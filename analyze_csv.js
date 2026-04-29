const fs = require('fs');

const data = fs.readFileSync('sniper3_events.csv', 'utf8');
const lines = data.split('\n');

let wins = 0;
let losses = 0;
let totalPnl = 0;

let flips = 0;
let flipNoBuy = 0;

let byAsset = {};

for (let i = 1; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line) continue;
    const parts = line.split(',');
    if (parts.length < 13) continue;

    // timestamp_utc,pid,strategy,event,asset,market_slug,timeframe,side,move_pct,price,stake_usd,total_stake_usd,pnl_usd,note
    const event = parts[3];
    const asset = parts[4];
    const side = parts[7];
    const pnlStr = parts[12];

    if (!byAsset[asset]) {
        byAsset[asset] = { wins: 0, losses: 0, pnl: 0 };
    }

    if (event === 'RESULT_WIN') {
        wins++;
        let pnl = parseFloat(pnlStr);
        if (!isNaN(pnl)) {
            totalPnl += pnl;
            byAsset[asset].wins++;
            byAsset[asset].pnl += pnl;
        }
    } else if (event === 'RESULT_LOSS') {
        losses++;
        let pnl = parseFloat(pnlStr);
        if (!isNaN(pnl)) {
            totalPnl += pnl;
            byAsset[asset].losses++;
            byAsset[asset].pnl += pnl;

            if (side === 'FLIP-NOBUY') {
                flipNoBuy++;
            }
        }
    } else if (event === 'FLIP_EXECUTED') {
        flips++;
    }
}

console.log('--- SNIPER3 CSV ANALYSIS ---');
console.log(`Total Wins: ${wins}`);
console.log(`Total Losses: ${losses}`);
console.log(`Win Rate: ${((wins / (wins + losses)) * 100).toFixed(2)}%`);
console.log(`Total PnL: $${totalPnl.toFixed(2)}`);
console.log(`Flips Executed: ${flips}`);
console.log(`Flips resulting in NOBUY loss: ${flipNoBuy}`);
console.log('\n--- BY ASSET ---');
for (const asset in byAsset) {
    if (asset && byAsset[asset].wins + byAsset[asset].losses > 0) {
        const stats = byAsset[asset];
        const wr = ((stats.wins / (stats.wins + stats.losses)) * 100).toFixed(2);
        console.log(`${asset}: ${stats.wins}W ${stats.losses}L (${wr}%) | PnL: $${stats.pnl.toFixed(2)}`);
    }
}
