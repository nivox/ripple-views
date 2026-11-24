# Fresh implementation

This directory is authoritative for the fresh implementation. Start with the
[ingestion data model](ingestion-model.md) for source relationships, validated
named view dependency paths, recursive relationships, project selections, and
separate source/view demand.

The current library exposes these serializable models in
[`src/model.rs`](../src/model.rs), plus a dependency builder and helpers for
timestamp bounds and source pending-demand detection. The
[entity state store traits](storage.md) define storage access for the future
ingestion controller, with a [SQLite adapter](storage.md#sqlite-targets) and
[opportunistic batching](storage.md#opportunistic-batching).

The previous implementation and design are preserved under
[`prototype/`](../prototype/README.md). They are reference material for new design
decisions; accepted contracts for the fresh implementation belong in this directory.
