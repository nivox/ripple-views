# Ripple Views

A fresh Rust library starting with the [ingestion data model](docs/ingestion-model.md)
in [`src/model.rs`](src/model.rs): source relationships, validated view dependency
paths, project view selections, and separate source impact and view refresh demand.
The dependency set and pinned
development shell are retained from the previous implementation.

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
