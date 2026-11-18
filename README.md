# Ripple Views

The previous implementation, documentation, experiments and tests are preserved
in [`prototype/`](prototype/README.md) as reference for a fresh implementation.

Use the pinned development shell from the repository root:

```sh
nix develop --command cargo check --manifest-path prototype/Cargo.toml
nix develop --command cargo test --manifest-path prototype/Cargo.toml
```

The archived [component walkthrough](prototype/docs/component-walkthrough.md)
describes the prototype interfaces and execution flow.
