# Fresh implementation

This directory is authoritative for the fresh implementation.

- [System design](design.md): architecture, domain/routing model, coverage and
  cycle termination invariants, scheduling, and storage concurrency.
- [Ingestion data model](ingestion-model.md) ([`crates/ripple-views/src/model.rs`](../crates/ripple-views/src/model.rs)):
  source relationships, validated named view dependency paths, recursive
  relationships, project selections, and separate source/view demand.
- [Entity state storage](storage.md) ([`crates/ripple-views/src/store.rs`](../crates/ripple-views/src/store.rs),
  [`crates/ripple-views/src/sqlite/`](../crates/ripple-views/src/sqlite/mod.rs), [`crates/ripple-views/src/batching/`](../crates/ripple-views/src/batching/mod.rs)):
  durable entity state store traits, `LifecycleTaskStore` /
  `SqliteLifecycleTaskStore`, SQLite adapters, and opportunistic batching.
- [Distributed architecture](distributed-architecture.md): target four-role
  multi-instance topology (`control-plane`, `ingestor`, `scheduler`,
  `housekeeper`), multi-instance prerequisites and open design points, and
  single-instance guardrails.
- [API & wire contracts](api.md) ([`crates/ripple-views-proto/`](../crates/ripple-views-proto/)):
  external worker gRPC services (`DemandWorkerService`, `LifecycleWorkerService`)
  and REST endpoints.
- [Workers: Rust SDK & LuaJIT worker](workers.md) ([`crates/ripple-views-worker-sdk/`](../crates/ripple-views-worker-sdk/),
  [`crates/ripple-views-lua-worker/`](../crates/ripple-views-lua-worker/)):
  custom Rust worker SDK, shared-stream routing, and LuaJIT script worker.

The entity manager ([`crates/ripple-views/src/entities/`](../crates/ripple-views/src/entities/mod.rs)), configuration
([`crates/ripple-views/src/config/`](../crates/ripple-views/src/config/mod.rs)), and task coordination
([`crates/ripple-views/src/tasks/`](../crates/ripple-views/src/tasks/mod.rs): `DemandTaskCoordinator` and
`LifecycleTaskCoordinator`) implement change ingestion, resolution,
refresh, garbage collection, and partition scheduling on top of these contracts.
