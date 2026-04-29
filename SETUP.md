# Polymarket Fast Bot — Setup

## 1. Instalar Rust

Acesse https://rustup.rs e baixe o instalador, ou rode no PowerShell:

```powershell
winget install Rustlang.Rustup
```

Depois feche e reabra o terminal para o PATH ser atualizado.

Verifique com:
```
rustc --version
cargo --version
```

## 2. Configurar variáveis de ambiente

Copie o `.env` existente ou crie um na raiz `bot-rs/`:

```env
# Obrigatório
PRIVATE_KEY=0xSUA_CHAVE_PRIVADA_AQUI

# Opcional — use se tiver conta POLY_PROXY (funder wallet)
# FUNDER=0xENDERECO_FUNDER

# Opcional — credenciais L2 (derivadas automaticamente se ausentes)
# POLY_API_KEY=...
# POLY_API_SECRET=...
# POLY_API_PASSPHRASE=...

# Opcional — modo paper trading (não envia ordens reais)
# PAPER_TRADING=1
```

O bot também lê o `../.env` (pasta pai) automaticamente.

## 3. Compilar e rodar

```bash
cd bot-rs

# Build de desenvolvimento
cargo run

# Build otimizado (mais rápido)
cargo run --release
```

## 4. Comandos do CLI

```
market <token_id>        — Define o token ativo e assina feed de preços
price                    — Mostra bid/ask/mid do token ativo

buy   <dollars>          — Compra a mercado por $N
sell  <shares>           — Vende a mercado N shares

bl    <price> <shares>   — Limite de compra (GTC)
sl    <price> <shares>   — Limite de venda (GTC)  [não confundir com stop-loss!]

stop  <price> <shares>   — Stop-loss: vende quando preço cair até <price>
tp    <price> <shares>   — Take-profit: vende quando preço subir até <price>
trail <shares> <amount>  — Trailing stop: segue o preço, dispara ao cair <amount>

stops                    — Lista stops ativos
cancel-stop <id>         — Cancela um stop pelo ID
cancel-all               — Cancela todas as ordens abertas no CLOB

orders                   — Mostra ordens abertas
balance                  — Mostra saldo USDC
help                     — Ajuda
quit                     — Sair
```

## 5. Exemplo de uso

```
# Definir o token ativo (token_id vem da URL do mercado ou Gamma API)
> market 71321045679252212594626385532706912750332728571942532289631379312455583992563

# Ver preço atual
> price
  Token: 71321045679252
  Bid (sell): 0.4850
  Ask (buy):  0.4900
  Mid:        0.4875

# Comprar $10 a mercado
> buy 10

# Adicionar stop-loss em 0.40 para 20 shares
> stop 0.40 20

# Adicionar take-profit em 0.70 para 20 shares
> tp 0.70 20

# Ver stops ativos
> stops
ID    Type  Token                Outcome  Size       Trigger
─────────────────────────────────────────────────────────────────
1     SL    71321045679252       position 20         0.40
2     TP    71321045679252       position 20         0.70
```

## Vantagens do bot Rust vs Python

- **Latência sub-milissegundo**: ordens executadas 10-50x mais rápido
- **WebSocket nativo**: preços atualizados em tempo real sem polling
- **Stop manager assíncrono**: monitora preços a cada 500ms sem bloquear
- **Sem GIL**: threads reais para máxima concorrência
- **Binário único**: sem dependências Python para instalar
