const fs = require('fs');
let code = fs.readFileSync('src/main.rs', 'utf8');

// Mod
if (!code.includes('mod sniper4;')) {
    code = code.replace('mod sniper3;', 'mod sniper3;\nmod sniper4;');
}
// Use
if (!code.includes('use crate::sniper4')) {
    code = code.replace('use crate::sniper3::{Sniper3, Sniper3Config, Sniper3Asset};', 'use crate::sniper3::{Sniper3, Sniper3Config, Sniper3Asset};\nuse crate::sniper4::{Sniper4, Sniper4Config, Sniper4Asset};');
}
// Arc logic initialization
if (!code.includes('let sniper4: Arc<Sniper4>')) {
    code = code.replace('let sniper3: Arc<Sniper3> = Sniper3::new(Sniper3Config::default());', 'let sniper3: Arc<Sniper3> = Sniper3::new(Sniper3Config::default());\n    let sniper4: Arc<Sniper4> = Sniper4::new(Sniper4Config::default());');
}

fs.writeFileSync('src/main.rs', code);
console.log('main.rs patched with base sniper4 imports!');
