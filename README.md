# Ripple Views

Ripple Views is a Rust library for coordinating materialized views. See the
[system design](docs/design.md) for the overall architecture and invariants:

- [Ingestion data model](docs/ingestion-model.md) ([`src/model.rs`](src/model.rs)):
  source relationships, validated view dependency paths, project view
  selections, and separate source impact and view refresh demand.
- [Entity state stores](docs/storage.md) ([`src/store.rs`](src/store.rs),
  [`src/sqlite/`](src/sqlite/mod.rs), [`src/batching/`](src/batching/mod.rs)):
  SQLite-backed durable state with CAS updates and optional opportunistic batching.
- Configuration ([`src/config/`](src/config/mod.rs)), engine
  ([`src/engine/`](src/engine/mod.rs)), and task coordination
  ([`src/tasks/`](src/tasks/mod.rs), including `DemandTaskCoordinator` and
  `LifecycleTaskCoordinator`): change ingestion, dependency resolution,
  view refresh, garbage collection, and pull-first partition scheduling.
- [Benchmarks](benchmarks/README.md): standalone crate for store, ingestion, and
  end-to-end pipeline benchmarks.

The previous code, tests, benchmarks and design are preserved in
[`prototype/`](prototype/README.md) as reference. Its
[component walkthrough](prototype/docs/component-walkthrough.md) describes the
archived architecture. Current design decisions belong in [`docs/`](docs/README.md).

Run from the repository root:

```sh
nix develop --command cargo check --locked
nix develop --command cargo test --locked
nix develop --command cargo fmt --check
nix develop --command cargo clippy --all-targets --locked -- -D warnings
```

Check the reference implementation with:

```sh
nix develop --command cargo check --manifest-path prototype/Cargo.toml --locked
```
