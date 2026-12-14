# Ripple Views

Ripple Views is a Rust workspace for coordinating materialized views, containing:

- [`crates/ripple-views`](crates/ripple-views/src/lib.rs): core coordination library (ingestion data model, SQLite/batched entity stores, change ingestion, dependency resolution, view refresh, garbage collection, demand & lifecycle task coordinators, and control-plane reconciler).
- [`crates/ripple-views-proto`](crates/ripple-views-proto/src/lib.rs): gRPC protobuf wire contracts for external demand and lifecycle workers.
- [`crates/ripple-views-server`](crates/ripple-views-server/src/lib.rs): single-instance four-role server executable (`control-plane`, `ingestor`, `scheduler`, `housekeeper`) exposing REST and gRPC APIs.

See the [system design](docs/design.md) for the overall architecture and invariants:

- [Ingestion data model](docs/ingestion-model.md) ([`crates/ripple-views/src/model.rs`](crates/ripple-views/src/model.rs)):
  source relationships, validated view dependency paths, project view
  selections, and separate source impact and view refresh demand.
- [Entity state stores](docs/storage.md) ([`crates/ripple-views/src/store.rs`](crates/ripple-views/src/store.rs),
  [`crates/ripple-views/src/sqlite/`](crates/ripple-views/src/sqlite/mod.rs), [`crates/ripple-views/src/batching/`](crates/ripple-views/src/batching/mod.rs)):
  SQLite-backed durable state with CAS updates and optional opportunistic batching.
- [API specification](docs/api.md): REST control-plane, change ingestion, diagnostics, and gRPC worker contracts.
- [Distributed architecture](docs/distributed-architecture.md):
  target four-role multi-instance topology, open design points, and single-instance guardrails.
- [Benchmarks](benchmarks/README.md): standalone crate for store, ingestion, and
  end-to-end pipeline benchmarks.

Current design decisions belong in [`docs/`](docs/README.md).

## Quick Start (Local Server)

Start the server with the sample catalog (`Price` → `Variant` → `Product`, `Store` → `Product`, and recursive `Category` → `Product`) in [`examples/`](examples/server.toml):

```sh
nix develop --command cargo run -p ripple-views-server -- --config examples/server.toml
```

To enable OpenTelemetry OTLP trace and metric export, build with `--features opentelemetry` and pass `--otlp-endpoint` (or set `observability.otlp_endpoint` in `server.toml`):

```sh
nix develop --command cargo run -p ripple-views-server --features opentelemetry -- \
  --config examples/server.toml \
  --otlp-endpoint http://127.0.0.1:4317
```

With the server running on `127.0.0.1:8080` (HTTP) and `127.0.0.1:50051` (gRPC):

```sh
# 1. Health check and compiled catalog
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/v1/catalog

# 2. Create a project and enable a view instance
curl -s -X POST http://127.0.0.1:8080/v1/projects \
  -H 'content-type: application/json' \
  -d '{"project_id":"shop"}'

curl -s -X POST http://127.0.0.1:8080/v1/projects/shop/views/products-everything/instances/main/enable

# 3. Inspect queued lifecycle tasks (e.g. InitializeViewIncarnation)
curl -s 'http://127.0.0.1:8080/v1/lifecycle/tasks?project_id=shop'

# 4. Ingest source entity changes (epoch milliseconds)
curl -s -X POST http://127.0.0.1:8080/v1/changes \
  -H 'content-type: application/json' \
  -d '{"changes":[{"project_id":"shop","entity_type":"Price","entity_id":"price-1","changed_at":1700000000000}]}'

# 5. Inspect coordinator and index statistics
curl -s http://127.0.0.1:8080/v1/stats
```

## Development & Verification

Run from the repository root:

```sh
nix develop --command cargo check --workspace --locked
nix develop --command cargo test --workspace --locked
nix develop --command cargo test --workspace --features opentelemetry --locked
nix develop --command cargo fmt --all -- --check
nix develop --command cargo clippy --workspace --all-targets --locked -- -D warnings
```
