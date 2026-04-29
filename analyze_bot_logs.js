const fs = require('fs');

function analyzeCSV(filepath, strategyName) {
    if (!fs.existsSync(filepath)) {
        console.log(`${filepath} not found.`);
        return;
    }
    const data = fs.readFileSync(filepath, 'utf8');
    const lines = data.split('\n');

    let wins = 0;
    let losses = 0;
    let totalPnl = 0;

    let flips = 0;
    let flipNoBuy = 0;

    let totalSpent = 0;
    let byAsset = {};
    let upTrades = 0;
    let downTrades = 0;
    let upWins = 0;
    let downWins = 0;
    let upPnl = 0;
    let downPnl = 0;

    for (let i = 1; i < lines.length; i++) {
        const line = lines[i].trim();
        if (!line) continue;
        const parts = line.split(',');
        if (parts.length < 13) continue;

        // timestamp_utc,pid,strategy,event,asset,market_slug,timeframe,side,move_pct,price,stake_usd,total_stake_usd,pnl_usd,note
        const event = parts[3];
        const asset = parts[4];
        const side = parts[7] ? parts[7].replace('FLIP-NOBUY', 'DOWN') : ''; // FLIP-NOBUY implies DOWN tried typically, or just side
        const pnlStr = parts[12];
        const spentStr = parts[11]; // total_stake_usd

        let normalizedSide = (parts[7] && parts[7].includes('UP')) ? 'UP' : 'DOWN';

        if (!byAsset[asset]) {
            byAsset[asset] = { wins: 0, losses: 0, pnl: 0 };
        }

        if (event === 'RESULT_WIN') {
            wins++;
            let pnl = parseFloat(pnlStr);
            let spent = parseFloat(spentStr);
            if (!isNaN(pnl)) {
                totalPnl += pnl;
                byAsset[asset].wins++;
                byAsset[asset].pnl += pnl;

                if (normalizedSide === 'UP') { upTrades++; upWins++; upPnl += pnl; }
                else { downTrades++; downWins++; downPnl += pnl; }
            }
            if (!isNaN(spent)) { totalSpent += spent; }
        } else if (event === 'RESULT_LOSS') {
            losses++;
            let pnl = parseFloat(pnlStr);
            let spent = parseFloat(spentStr);
            if (!isNaN(pnl)) {
                totalPnl += pnl;
                byAsset[asset].losses++;
                byAsset[asset].pnl += pnl;

                if (parts[7] === 'FLIP-NOBUY') {
                    flipNoBuy++;
                }

                if (normalizedSide === 'UP') { upTrades++; upPnl += pnl; }
                else { downTrades++; downPnl += pnl; }
            }
            if (!isNaN(spent)) { totalSpent += spent; }
        } else if (event === 'FLIP_EXECUTED') {
            flips++;
        }
    }

    console.log(`\n\n=== ${strategyName} ANALYSIS ===`);
    const totalTrades = wins + losses;
    console.log(`Total Trades: ${totalTrades}`);
    console.log(`Wins: ${wins} | Losses: ${losses}`);
    console.log(`Win Rate: ${totalTrades > 0 ? ((wins / totalTrades) * 100).toFixed(1) : 0}%`);
    console.log(`Total PnL: $${totalPnl.toFixed(2)}`);
    console.log(`Total Invested: $${totalSpent.toFixed(2)}`);
    console.log(`Flips Executed: ${flips}`);
    console.log(`Flips resulting in NOBUY loss: ${flipNoBuy}`);

    console.log('\n--- BY DIRECTION ---');
    console.log(`UP:   ${upWins}W / ${upTrades} Trades (${upTrades > 0 ? ((upWins / upTrades) * 100).toFixed(1) : 0}%) | PnL: $${upPnl.toFixed(2)}`);
    console.log(`DOWN: ${downWins}W / ${downTrades} Trades (${downTrades > 0 ? ((downWins / downTrades) * 100).toFixed(1) : 0}%) | PnL: $${downPnl.toFixed(2)}`);

    console.log('\n--- BY ASSET ---');
    for (const asset in byAsset) {
        if (asset && byAsset[asset].wins + byAsset[asset].losses > 0) {
            const stats = byAsset[asset];
            const wr = ((stats.wins / (stats.wins + stats.losses)) * 100).toFixed(1);
            console.log(`${asset}: ${stats.wins}W ${stats.losses}L (${wr}%) | PnL: $${stats.pnl.toFixed(2)}`);
        }
    }
}

analyzeCSV('sniper2_events.csv', 'SNIPER 2 (Moderate)');
analyzeCSV('sniper3_events.csv', 'SNIPER 3 (Aggressive/Linear)');
