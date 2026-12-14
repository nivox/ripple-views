# Ripple Views

Ripple Views is a Rust library for coordinating materialized views. See the
[system design](docs/design.md) for the overall architecture and invariants:

- [Ingestion data model](docs/ingestion-model.md) ([`crates/ripple-views/src/model.rs`](crates/ripple-views/src/model.rs)):
  source relationships, validated view dependency paths, project view
  selections, and separate source impact and view refresh demand.
- [Entity state stores](docs/storage.md) ([`crates/ripple-views/src/store.rs`](crates/ripple-views/src/store.rs),
  [`crates/ripple-views/src/sqlite/`](crates/ripple-views/src/sqlite/mod.rs), [`crates/ripple-views/src/batching/`](crates/ripple-views/src/batching/mod.rs)):
  SQLite-backed durable state with CAS updates and optional opportunistic batching.
- [Distributed architecture](docs/distributed-architecture.md):
  target four-role multi-instance topology, open design points, and single-instance guardrails.
- Configuration ([`crates/ripple-views/src/config/`](crates/ripple-views/src/config/mod.rs)), entity manager
  ([`crates/ripple-views/src/entities/`](crates/ripple-views/src/entities/mod.rs)), and task coordination
  ([`crates/ripple-views/src/tasks/`](crates/ripple-views/src/tasks/mod.rs), including `DemandTaskCoordinator` and
  `LifecycleTaskCoordinator`): change ingestion, dependency resolution,
  view refresh, garbage collection, and pull-first partition scheduling.
- [Benchmarks](benchmarks/README.md): standalone crate for store, ingestion, and
  end-to-end pipeline benchmarks.

Current design decisions belong in [`docs/`](docs/README.md).

Run from the repository root:

```sh
nix develop --command cargo check --workspace --locked
nix develop --command cargo test --workspace --locked
nix develop --command cargo fmt --all -- --check
nix develop --command cargo clippy --workspace --all-targets --locked -- -D warnings
```
