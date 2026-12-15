# Zero-Docker Coinbase Exchange → Local JSON Files Example

This example uses **100% real-world live market data** from Coinbase Exchange with **no Docker containers and no external databases**:
- **Upstream Source:** Live Coinbase Exchange WebSocket (`wss://ws-feed.exchange.coinbase.com`, `ticker` channel) + public Coinbase REST API (`GET /products`, `/v2/exchange-rates`, `/products/{id}/ticker`), zero API keys.
- **Ripple Views Model (`asset-market-summary`):**
  - 1-hop `direct-pair`: `TradingPair -> Asset` (`asset-pairs`)
  - 3-hop `quote-fx`: `AnchorPair (BTC-USD, ETH-USD) -> QuoteCurrency -> TradingPair -> Asset` (`quote-anchor-pair` → `pair-quote-currency` → `asset-pairs`)
  - `stability_period = 3000ms`, `max_latency = 8000ms` coalesces high-frequency WebSocket bursts into rate-limit-friendly REST refreshes.
- **Materialization Target:** Atomic local JSON files (`./examples/coinbase-files/views/<project>/<incarnation>/<ASSET>.json`) written by `worker.lua` using a POSIX `O_CREAT | O_EXCL` lockfile (`<target>.json.lock`), a `coveredThroughMs` CAS check, and atomic `os.rename(...)`.

## Quick Start

Run all commands from the repository root (3 terminals):

### 1. Start Ripple Views Server

```sh
nix develop --command cargo run -p ripple-views-server -- --config examples/coinbase-files/server.toml
```

### 2. Start the LuaJIT Worker

```sh
nix develop --command cargo run -p ripple-views-lua-worker -- --config examples/coinbase-files/worker.toml
```

### 3. Stream Live Coinbase Ticks & Verify Materialized Files

```sh
nix develop --command python3 examples/coinbase-files/stream.py --duration 30
```
