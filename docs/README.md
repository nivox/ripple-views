# Fresh implementation

This directory is authoritative for the fresh implementation.

- [System design](design.md): architecture, domain/routing model, coverage and
  cycle termination invariants, scheduling, and storage concurrency.
- [Ingestion data model](ingestion-model.md) ([`src/model.rs`](../src/model.rs)):
  source relationships, validated named view dependency paths, recursive
  relationships, project selections, and separate source/view demand.
- [Entity state storage](storage.md) ([`src/store.rs`](../src/store.rs),
  [`src/sqlite/`](../src/sqlite/mod.rs), [`src/batching/`](../src/batching/mod.rs)):
  durable entity state store traits, `LifecycleTaskStore` /
  `SqliteLifecycleTaskStore`, SQLite adapters, and opportunistic batching.
- [Distributed architecture](distributed-architecture.md): target four-role
  multi-instance topology (`control-plane`, `ingestor`, `scheduler`,
  `housekeeper`), multi-instance prerequisites and open design points, and
  single-instance guardrails.

The entity manager ([`src/entities/`](../src/entities/mod.rs)), configuration
([`src/config/`](../src/config/mod.rs)), and task coordination
([`src/tasks/`](../src/tasks/mod.rs): `DemandTaskCoordinator` and
`LifecycleTaskCoordinator`) implement change ingestion, resolution,
refresh, garbage collection, and partition scheduling on top of these contracts.
