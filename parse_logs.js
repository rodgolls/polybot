const fs = require('fs');
const readline = require('readline');

async function processLog(file, strategy) {
    const stats = {};
    // stats: { asset: { wins: 0, losses: 0, pnl: 0 } }

    const fileStream = fs.createReadStream(file);
    const rl = readline.createInterface({
        input: fileStream,
        crlfDelay: Infinity
    });

    for await (const line of rl) {
        if (!line.trim()) continue;
        try {
            const data = JSON.parse(line);
            
            let isWin = false;
            let isLoss = false;
            let pnl = 0;

            if (strategy === 'sniper3') {
                if (data.ev === 'RESULT_WIN') isWin = true;
                if (data.ev === 'RESULT_LOSS') isLoss = true;
                if ((isWin || isLoss) && data.pnl != null) {
                    pnl = parseFloat(data.pnl);
                }
            } else if (strategy === 'sniper4') {
                if (data.ev === 'WIN') isWin = true;
                if (data.ev === 'LOSS') isLoss = true;
                if ((isWin || isLoss) && data.pnl != null) {
                    pnl = parseFloat(data.pnl);
                }
            }

            if (isWin || isLoss) {
                const asset = data.asset;
                if (!stats[asset]) {
                    stats[asset] = { wins: 0, losses: 0, pnl: 0 };
                }
                if (isWin) stats[asset].wins++;
                if (isLoss) stats[asset].losses++;
                stats[asset].pnl += pnl;
            }
        } catch (e) {
            // ignore bad lines
        }
    }

    console.log(`\n=== Results for ${strategy.toUpperCase()} ===`);
    const sortedAssets = Object.keys(stats).sort((a, b) => stats[b].pnl - stats[a].pnl);
    
    for (const asset of sortedAssets) {
        const s = stats[asset];
        const total = s.wins + s.losses;
        const winRate = total > 0 ? ((s.wins / total) * 100).toFixed(2) : 0;
        console.log(`${asset.padEnd(5)} | PnL: $${s.pnl.toFixed(2).padStart(8)} | Wins: ${s.wins.toString().padStart(3)} | Losses: ${s.losses.toString().padStart(3)} | WinRate: ${winRate}%`);
    }
}

async function main() {
    await processLog('C:\\Users\\Paulo\\Downloads\\New-wallet\\novo teste\\bot-rs\\sniper3_log.jsonl', 'sniper3');
    await processLog('C:\\Users\\Paulo\\Downloads\\New-wallet\\novo teste\\bot-rs\\sniper4_log.jsonl', 'sniper4');
}

main();
