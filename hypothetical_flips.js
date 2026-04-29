const fs = require('fs');

const data = fs.readFileSync('sniper3_events.csv', 'utf8');
const lines = data.split('\n');

let originalLoss = 0;
let hypotheticalLoss = 0;
let recoveredAmount = 0;
const budget = 150;
const flipPrice = 0.80; // Assumed price since it was rejected by max_price > 0.72

for (let i = 1; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line) continue;
    const parts = line.split(',');
    if (parts.length < 13) continue;

    const event = parts[3];
    const side = parts[7];
    const pnlStr = parts[12];

    if (event === 'RESULT_LOSS' && side === 'FLIP-NOBUY') {
        const sunkCost = Math.abs(parseFloat(pnlStr));
        originalLoss += sunkCost;

        let remainingBudget = budget - sunkCost;
        if (remainingBudget < 0) remainingBudget = 0;

        // Buy using remaining budget at assumed high price
        const payout = remainingBudget / flipPrice;

        // Hypothetical PnL: payout - total spent (sunkCost + remainingBudget)
        const totalSpent = sunkCost + remainingBudget;
        const pnl = payout - totalSpent;

        hypotheticalLoss -= pnl; // It will still be negative
        recoveredAmount += (pnl + sunkCost); // How much better than total loss
    }
}

console.log(`Original Loss from 23 FLIP-NOBUYs: $${originalLoss.toFixed(2)}`);
console.log(`Hypothetical Loss if it bought at $0.80: $${hypotheticalLoss.toFixed(2)}`);
console.log(`Money saved by flipping: $${recoveredAmount.toFixed(2)}`);
