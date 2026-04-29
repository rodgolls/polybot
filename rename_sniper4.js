const fs = require('fs');
let code = fs.readFileSync('src/sniper4.rs', 'utf8');

code = code.replace(/Sniper3/g, 'Sniper4');
code = code.replace(/sniper3/g, 'sniper4');

fs.writeFileSync('src/sniper4.rs', code);
console.log('Renamed Sniper3 -> Sniper4 in src/sniper4.rs');
