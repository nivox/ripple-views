# MongoDB + Elasticsearch End-to-End Example

This example demonstrates a complete `Product -> Variant -> Price` pipeline:
- **MongoDB** (`ecommerce` database) stores three collections:
  - `products` (`productId`)
  - `variants` (`variantId`, linked to `Product` via `productId`, and to `Price` via `sku`)
  - `prices` (`priceId`, linked to `Variant` via `sku`)
- **Ripple Views** (`ripple-views-server`) tracks source impact and view refresh demand for `product-catalog`.
- **LuaJIT Worker** (`ripple-views-lua-worker`) resolves relationships directly from MongoDB using [`lua-mongo`](https://github.com/neoxic/lua-mongo) (`require("mongo")`) and materializes `product-catalog` into **Elasticsearch** via `_bulk` with `external_gte` versioning.
- **Simulator** (`simulate.py`) generates concurrent mutations across multiple projects at different rates (default: 5 minutes), waits for `GET /v1/stats` to drain to zero pending/in-flight work, and verifies 100% consistency between MongoDB and Elasticsearch.

## Quick Start

Run all commands from the repository root.

### 1. Start MongoDB & Elasticsearch

```sh
docker compose -f examples/mongo-es/docker-compose.yml up -d
```

### 2. Build `lua-mongo` (`examples/mongo-es/lib/mongo.so`)

```sh
nix develop --command ./examples/mongo-es/build-lua-mongo.sh
```

### 3. Start Ripple Views Server

```sh
nix develop --command cargo run -p ripple-views-server -- --config examples/mongo-es/server.toml
```

### 4. Start the LuaJIT Worker (in a second terminal)

```sh
nix develop --command cargo run -p ripple-views-lua-worker -- --config examples/mongo-es/worker.toml
```

### 5. Run the Multi-Project Simulation & Consistency Check (in a third terminal)

Default 5-minute run (`shop-high:15/s`, `shop-medium:5/s`, `shop-low:1/s`):

```sh
nix develop --command python3 examples/mongo-es/simulate.py
```

Quick 15-second smoke run:

```sh
nix develop --command python3 examples/mongo-es/simulate.py --duration 15 --initial-products 20
```

### Tear Down

```sh
docker compose -f examples/mongo-es/docker-compose.yml down -v
```
