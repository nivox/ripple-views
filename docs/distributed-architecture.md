# Ripple Views: Distributed Architecture, Open Design Points, and Single-Instance Guardrails

Ripple Views is built **single-instance first, multi-instance ready**: the initial server executable runs all coordination roles in a single process over SQLite, while enforcing explicit role, trait, and storage boundaries so roles can later be deployed on separate nodes and partitioned horizontally (e.g., on Kubernetes over a distributed store such as MongoDB) without rewriting core coordination flows.

This document defines the target four-role multi-instance topology, catalogs the concrete codebase prerequisites and open design decisions for scaling out, and establishes the **single-instance guardrails** that all server implementation phases must uphold. See [`design.md`](design.md) for core invariants, [`ingestion-model.md`](ingestion-model.md) for domain models, and [`storage.md`](storage.md) for storage contracts and SQLite adapters.

---

## 1. Target Four-Role Topology & Ownership Boundaries

The system separates coordination into four internal server roles plus external domain workers:

```mermaid
flowchart LR
    Admin["Operator / Admin Client"] -->|REST| CP["control-plane (Singleton / Active-Passive)"]
    Producers["Upstream Change Producers"] -->|REST POST /v1/changes| Ing["ingestor (Stateless Active-Active)"]

    CP -->|Catalog snapshots| Ing
    CP -->|Catalog snapshots| Sched["scheduler (Partitioned)"]
    CP -->|Catalog snapshots| HK["housekeeper (Periodic + Cleanup Worker)"]

    CP <-->|CAS R/W| PStore["ProjectStore"]
    CP <-->|CAS R/W| LStore["LifecycleTaskStore"]

    Ing -->|Read| PStore
    Ing -->|CAS Demand Writes| EStore["SourceEntityStore & ViewEntityStore"]

    Sched -->|Read| PStore
    Sched <-->|Hydrate / Settle / Reactive GC| EStore
    Ing -.->|DemandObserver / Wakeup Hint| Sched

    HK -->|scan_settled & Batch Delete| EStore
    HK <-->|Internal gRPC (multi-instance) / In-Process| CP

    DWorkers["Demand Workers (Resolvers & Materializers)"] <-->|gRPC Bidi Streams| Sched
    LWorkers["External Lifecycle Workers (Init / Backfill / Reclaim)"] <-->|gRPC Unary| CP
```

### Role Ownership Matrix

| Role | Owned Durable State | Reconstructible In-Memory State | Inbound / Outbound Seams | Scaling Characteristics | Single-Instance vs. Multi-Instance Deployment |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`control-plane`** | `ProjectStore` (R/W CAS), `LifecycleTaskStore` (R/W CAS) — in `control.sqlite` in single-instance mode — plus static catalog files (`source_types`, `relationships`, `views`) | `CatalogManager` (`CompiledCatalog`), `DurableLifecycleTaskCoordinator` mirror (`records`, `last_revisions`, `breakers`), `LifecycleReconciler` loop | **In:** Admin REST sub-router (`/v1/projects`, `/v1/catalog`, `/v1/lifecycle/tasks`), external `LifecycleWorkerService` gRPC (strictly `Initialize`/`Backfill`/`Reclaim`), and (in multi-instance mode) a separate internal node-to-node gRPC endpoint for `housekeeper`. **Out:** `CatalogProvider` snapshots to sibling roles. **Never opens or touches `SourceEntityStore` or `ViewEntityStore` (`sources.sqlite` / `views.sqlite`) and never serves `/failed`.** | Low-QPS admin & coarse-grained lifecycle traffic; single-writer `DurableLifecycleTaskCoordinator` | **Single:** In-process module mounting its own `axum` sub-router on `http_addr`. **Multi:** Pragmatic default is a **singleton K8s Deployment (`replicas: 1`, `strategy: Recreate`)**; optional active-passive HA (`replicas: 2+` with leader election + lease self-fencing). |
| **`ingestor`** | None (writes `SourceEntityStore` & `ViewEntityStore` via CAS) | `DefaultChangeIngestor` + `DemandWriter` (`KeyedCoalescer` single-flight state), `CompiledCatalogHandle` | **In:** `POST /v1/changes` sub-router directly from upstream change producers (never proxied through `control-plane`). **Out:** `ProjectStore` reads, entity-store writes, `DemandObserver` / wakeup hints to `scheduler`. | High-QPS data plane; horizontally scalable stateless replicas | **Single:** In-process module sharing `DemandWriter` & `DemandObserverHub` with `scheduler`. **Multi:** Stateless active-active Deployment behind an L7 load balancer (or optionally colocated per partition). |
| **`scheduler`** | None (reads/settles `SourceEntityStore` & `ViewEntityStore` via CAS) | `BoundedHorizonCoordinator` (`PendingIndex` per owned partition, `InFlight` set, group circuit breakers), active `ResolutionLease` / `RefreshLease` map, in-process `GcCandidate` channel | **In:** `DemandWorkerService` gRPC bidi streams (`ResolveStream`, `RefreshStream`), `DemandObserver` / wakeup hints, and diagnostics REST sub-router (`GET /v1/projects/{project_id}/failed` via store traits + demand stats). **Out:** `ProjectStore` reads, entity-store hydration/target-apply/settlement, in-process reactive `GcCandidate` pruning. | Horizontally scalable by partition ownership; single owner per partition | **Single:** In-process module owning all keys. **Multi:** Partitioned StatefulSet or Deployment; each instance owns a disjoint set of virtual partitions. |
| **`housekeeper`** | None (deletes expired/retired rows in `SourceEntityStore` & `ViewEntityStore`) | Periodic sweep timers, active cleanup task leases/checkpoints | **In:** Periodic timers; internal lifecycle task claims (`LifecycleCapabilities::Internal`: `CleanupViewIncarnationEntities`, `CleanupProjectEntities`). **Out:** `scan_settled` CAS deletes, bounded `delete_incarnation_batch` / `delete_project_batch` deletes on both stores. | Periodic DB sweeps (singleton or partitioned) + horizontally scalable cleanup workers via `LifecycleTaskCoordinator::acquire` | **Single:** In-process loops using `LifecycleTaskCoordinator` directly. **Multi:** 1–K replicas connecting to `control-plane` over a dedicated internal node-to-node gRPC endpoint for cleanup tasks; TTL sweeps singleton/CronJob or partition-scoped. |

> **Note on `EntityManager` bundling in single-instance mode:** Today, [`EntityManager`](../crates/ripple-views/src/entities/mod.rs) bundles `DefaultChangeIngestor`, `DefaultResolutionCoordinator`, `DefaultRefreshCoordinator`, and `DefaultGarbageCollector` behind one shared `DemandWriter`, `DemandObserverHub`, and `GcCandidate` channel. In single-instance mode, sharing `DemandWriter` between `ingestor` and `scheduler` is an intentional in-process optimization (coalescing concurrent `ingest_changes` and `apply_resolution_targets` on hot keys). In multi-instance mode, `ingestor`, `scheduler`, and `housekeeper` instantiate only their own role's components and communicate solely across durable stores and explicit network seams.

---

## 2. Multi-Instance Prerequisites & Open Design Points

### 2.1 Partitioning & Sharding Model

- **Current Codebase State:**
  - [`EntityStateStore::scan_pending`](../crates/ripple-views/src/store.rs) and [`EntityStateStore::scan_settled`](../crates/ripple-views/src/store.rs) are global (no partition or project filter).
  - [`BoundedHorizonCoordinator::start`](../crates/ripple-views/src/tasks/demand/bounded_horizon/mod.rs) populates one global `PendingIndex` for sources and one for views at startup and has no dynamic partition acquire/evict lifecycle.
  - SQLite already defines per-project eligibility indexes (`source_entities_by_project_eligibility` in [`crates/ripple-views/src/sqlite/source.rs`](../crates/ripple-views/src/sqlite/source.rs) and `view_entities_by_project_eligibility` in [`crates/ripple-views/src/sqlite/view.rs`](../crates/ripple-views/src/sqlite/view.rs)), while `source_entities_by_settled_at` and `view_entities_by_settled_at` are global `(settled_at)` partial indexes.
  - [`LifecycleTaskStore::list_all`](../crates/ripple-views/src/store.rs) loads all lifecycle task records globally (acceptable for a single-leader `control-plane`).
- **Why It Matters for Multi-Instance Mode:**
  - Multiple `scheduler` instances must own disjoint entity sets so `InFlight` exclusivity and `PendingIndex` horizons do not overlap or waste work.
  - A `scheduler` owning hundreds or thousands of projects cannot efficiently run `WHERE project_id IN (...) ORDER BY eligible_at, pending_since` as a single index range scan using `*_by_project_eligibility`.
- **Candidate Options & Tradeoffs:**
  1. **Primary path — Fixed virtual partitions hashed by `project_id`** (`partition_id = hash(project_id) % N`, e.g., `N = 256` or `1024`, persisted on entity rows and indexed as `(partition_id, eligible_at, pending_since, <pk>)`):
     - *Pros:* `scan_pending(partition_id, after, limit)` is a single `O(log N)` index range scan regardless of project count; rebalancing moves virtual partitions across `scheduler` pods without rewriting rows; because relationships and view dependencies never cross `project_id`, **all `apply_resolution_targets` writes stay 100% intra-partition** (no `scheduler → scheduler` cross-partition propagation).
     - *Cons:* A single "whale" project cannot exceed one `scheduler` pod's capacity.
  2. **Whale-project extension — `(project_id, shard)` partitioning** (`partition_id = hash(project_id, entity_id) % N`):
     - *Pros:* Scales a single massive project across multiple `scheduler` pods.
     - *Cons:* Introduces **`scheduler → scheduler` cross-partition writes** during `apply_resolution_targets` (target entities may hash to a different shard), requiring cross-node demand discovery for both `ingestor → scheduler` and `scheduler → scheduler`, and making `DemandWriter` coalescing node-local rather than partition-global.
  3. **Per-project cursor merge** (using existing `*_by_project_eligibility` indexes):
     - *Pros:* Zero schema change.
     - *Cons:* Poor fan-out when a node owns thousands of projects.
- **Single-Instance Guardrail:** Keep `BoundedHorizonCoordinator` and `EntityStateStore` traits clean so adding a `partition_id` scope to `scan_pending` / `scan_settled` and dynamic `acquire_partition` / `evict_partition` commands on the coordinator actor does not require rewriting domain ingestion, resolution, or refresh logic.

---

### 2.2 Cluster Membership, Partition Assignment & Control-Plane HA

- **Current Codebase State:**
  - [`DurableLifecycleTaskCoordinator`](../crates/ripple-views/src/tasks/lifecycle/durable.rs) loads all records once via `LifecycleTaskStore::list_all()` at startup and maintains an in-memory mirror (`records`, `last_revisions`, `breakers`) updated only on local `cas_update` calls. It is strictly **single-writer** today.
  - `ProjectStore` ([`crates/ripple-views/src/config/store.rs`](../crates/ripple-views/src/config/store.rs)) is currently read-only; Phase 2 introduces CAS-guarded `MutableProjectStore` and intermediate cleanup states (`ViewInstanceState::FinalizingMigration`, `ViewInstanceState::Disabling`, `ProjectStatus::Deleting`).
- **Why It Matters for Multi-Instance Mode:**
  - Two `control-plane` pods running `DurableLifecycleTaskCoordinator` concurrently would diverge in memory and race on `acquire`/`heartbeat`/`ack_terminal`.
  - `scheduler` pods need a consistent, non-overlapping assignment of virtual partitions.
- **Candidate Options & Tradeoffs:**
  - **Control-Plane HA:**
    1. **Pragmatic default — Singleton K8s Deployment (`replicas: 1`, `strategy: Recreate`):** Because `ingestor`, `scheduler`, and in-flight lifecycle workers survive control-plane restarts (using cached `CompiledCatalog` and `DurableLifecycleConfig::reattach_grace`), a 10–30s pod restart causes zero data-plane outage. Must use `strategy: Recreate` (never default `RollingUpdate`) so two pods never overlap, and tune `lease_ttl` / `reattach_grace` above expected restart time.
    2. **Optional HA upgrade — Active-Passive (`replicas: 2+` with leader election):** Only the elected leader passes the K8s readiness probe and runs `LifecycleReconciler` + `DurableLifecycleTaskCoordinator`; reduces node-death failover from K8s pod-eviction timeout (~1–5 min) to lease TTL (~10–15s) and prevents accidental overlap, at the cost of a lease backend and lease-loss self-fencing (exiting cleanly if renewal fails).
  - **Internal Control-Plane Split (applies to both modes):**
    - Keep REST handlers (`ProjectLifecycleController`) as pure `ProjectStore` CAS writers + in-process `tokio::sync::Notify` wake, with `LifecycleReconciler` as the **sole writer** to `DurableLifecycleTaskCoordinator`. Intermediate states (`FinalizingMigration`, `Disabling { incarnations: Vec<DisablingIncarnation> }` with `CancellingInit` / `Reclaiming { destination }`, and `ProjectStatus::Deleting`) make `ProjectStore` the single atomic commit point—closing the two-store crash-safety gap without cross-table transactions. Finished `Disabling` instances are automatically removed from `Project.views` (pruning empty `ProjectViewConfig` entries).
  - **Scheduler Partition Assignment (open decision):**
    - *DB-backed leases* (no extra infrastructure beyond the shared DB) vs. *external coordination* (Kubernetes `coordination.k8s.io/v1` Leases, etcd, or Consul).
- **Single-Instance Guardrail:** All `ProjectStore` mutations use `StoreRevision` CAS from day one; `ProjectLifecycleController` never writes directly to `LifecycleTaskCoordinator`; `control-plane` never touches `SourceEntityStore` or `ViewEntityStore`.

---

### 2.3 Cross-Node Demand Discovery (`ingestor` → `scheduler` and `scheduler` → `scheduler`)

- **Current Codebase State:**
  - [`EntityManager::attach_demand_observer`](../crates/ripple-views/src/entities/mod.rs) wires [`BoundedHorizonCoordinator`](../crates/ripple-views/src/tasks/demand/bounded_horizon/mod.rs) to an in-process [`DemandObserverHub`](../crates/ripple-views/src/entities/observer.rs).
  - `SourceDemandUpdate` and `ViewDemandUpdate` already carry `StoreRevision` to fence out-of-order observer updates.
  - [`BoundedHorizonConfig::periodic_reconcile_interval`](../crates/ripple-views/src/tasks/demand/bounded_horizon/mod.rs) (default `30s`) already provides a periodic DB `scan_pending` safety net.
- **Why It Matters for Multi-Instance Mode:**
  - When `ingestor` runs in a separate process from `scheduler`, `DemandObserver` notifications do not cross process boundaries.
  - Under `project_id` virtual partitions, `apply_resolution_targets` stays intra-partition, so cross-node discovery is **only `ingestor → scheduler`**. Under `(project_id, shard)` partitioning, cross-node discovery is required for **both `ingestor → scheduler` and `scheduler → scheduler`**, and `DemandWriter` coalescing becomes node-local (relying on CAS retries across nodes).
- **Candidate Options & Tradeoffs:**
  1. **Best-effort `StoreRevision`-fenced wakeup hint RPC + `periodic_reconcile_interval` DB fallback:** Low-latency wakeups without requiring durable message queues; dropped hints self-heal on the next reconcile tick.
  2. **Database Change Streams (e.g., MongoDB Change Streams):** Zero direct `ingestor → scheduler` RPC mesh and naturally handles both `ingestor` and cross-shard `scheduler` writes, at the cost of DB-specific cursor management and stream overhead.
  3. **Colocating `ingestor` + `scheduler` per partition (with partition-aware routing at the ingress/gateway):** Keeps `DemandObserver` and `DemandWriter` coalescing in-process under `project_id` partitioning, at the cost of coupling ingress scaling to scheduler partition placement.
- **Single-Instance Guardrail:** Never bypass `DemandObserver` with direct calls from `ingestor` into `BoundedHorizonCoordinator` internals; always keep `StoreRevision` on `SourceDemandUpdate` / `ViewDemandUpdate` and preserve `periodic_reconcile_interval` as the authoritative fallback.

---

### 2.4 Authoritative Catalog & Project Config Propagation (`control-plane` → All Roles)

- **Current Codebase State:**
  - [`CatalogManager`](../crates/ripple-views/src/config/manager.rs) compiles static `CatalogStores` (`SourceTypeStore`, `RelationshipStore`, `ViewDefinitionStore`) into monotonic-epoch `Arc<CompiledCatalog>` snapshots exposed via [`CompiledCatalogHandle`](../crates/ripple-views/src/config/manager.rs), failing closed on validation errors.
  - `DefaultChangeIngestor`, [`WorkHydrator`](../crates/ripple-views/src/tasks/demand/hydrator.rs), and `DefaultGarbageCollector` read `ProjectStore::get_projects` directly without a local cache (already amortized by Layer-1 `DefaultChangeIngestor` coalescing and per-batch hydration).
- **Why It Matters for Multi-Instance Mode:**
  - Only `control-plane` should load authoritative catalog definitions so sibling roles never drift on stale local files.
  - Adding a local TTL cache on `ProjectStore` inside `scheduler` introduces a consistency race: a stale cache entry can dispatch a `RefreshLease` for a retired incarnation *after* `control-plane` transitioned it to `Disabling` / `FinalizingMigration` and started `ReclaimViewIncarnation`.
- **Candidate Options & Tradeoffs:**
  - **Catalog distribution:** Streaming gRPC/SSE watch from `control-plane` (instant propagation) vs. periodic HTTP/ETag epoch polling (`GET /v1/catalog`); fail-closed on startup if unreachable, retain last valid `CompiledCatalog` snapshot during transient control-plane restarts.
  - **`ProjectStore` reads:** Keep **direct authoritative reads** by default; if DB read QPS ever requires caching in `scheduler`, pair it with push invalidation from `control-plane` or a brief grace delay before external `ReclaimViewIncarnation` drops destinations.
- **Single-Instance Guardrail:** Only `control-plane` reads static catalog JSON files; `ingestor`, `scheduler`, and `housekeeper` consume catalog snapshots exclusively through `CatalogProvider` / `CompiledCatalogHandle`.

---

### 2.5 External Worker Routing, Stream Stickiness & Rebalancing

- **Current Codebase State:**
  - Demand workers pull typed [`ResolutionLease`](../crates/ripple-views/src/tasks/demand/lease.rs) / [`RefreshLease`](../crates/ripple-views/src/tasks/demand/lease.rs) batches via `DemandTaskCoordinator` (`acquire_resolution` / `acquire_refresh`), where the server holds the Rust lease in memory and abandons on drop.
  - Lifecycle workers use serializable [`LifecycleLeaseToken`](../crates/ripple-views/src/tasks/lifecycle/mod.rs) fencing tokens with unary `acquire` / `reattach` / `heartbeat` / `complete` / `fail` / `abandon` backed by `DurableLifecycleTaskCoordinator`.
- **Why It Matters for Multi-Instance Mode:**
  - Demand leases are stateful in-memory objects tied to the `scheduler` owning that partition; partition handovers must drain or cleanly abandon in-flight batches.
  - Lifecycle workers (and remote `housekeeper` cleanup workers) must reach the active `control-plane` and survive restarts/failover without losing long-running `Backfill` or `Cleanup` checkpoints.
- **Candidate Options & Tradeoffs:**
  - **Demand workers (`ResolveStream` / `RefreshStream`):** Because demand workers are **pull-based** and each `scheduler` only indexes its own partitions, workers do **not** need a stateful proxy or redirect layer—they can discover active `scheduler` pods (headless K8s Service DNS or control-plane topology watch) and **maintain one bidi stream per active `scheduler`**, issuing worker-driven long-poll `Pull { request_id, wait_timeout_ms }` requests (`Assigned { request_id, batch }` replies; workers pipeline concurrent `Pull` requests up to a per-stream cap for multi-batch concurrency, and `scheduler` tracks zero worker credit/capacity state). `ApplyTargets` is lean and server-authoritative (worker sends `(source_entity_id, target_entity_ids)` and server populates `project_id`/`entity_type`/`relationship_id`/`continuations`/`bounds` from the active `ResolutionLease`, also resetting the lease watchdog timer alongside explicit `Heartbeat`). Watchdog timeouts and unexpected worker disconnects with active leases record durable `lease.fail(...)` backoff (preventing OOM-kill poison-pill storms), whereas server-initiated `Drain`/shutdown uses neutral `Drop::abandon()`. On partition handover, the losing `scheduler` sends `Drain` and evicts the partition's `PendingIndex`; the gaining `scheduler` populates from `scan_pending(partition_id, ...)`.
  - **External lifecycle workers (`LifecycleWorkerService`) vs. remote `housekeeper`:** External `LifecycleWorkerService` exposes strictly external tasks (`Initialize`/`Backfill`/`Reclaim`) with bounded long-poll `Acquire(wait_timeout_ms)` and rejects internal task keys on all RPCs; unary RPCs route through a standard K8s Service straight to the singleton (or active-passive leader) `control-plane`, surviving restarts via `reattach_grace` and `Reattach(token)`. Remote `housekeeper` cleanup workers (and other node-to-node RPCs in multi-instance mode) connect over a separate internal gRPC endpoint.
- **Single-Instance Guardrail:** Use worker-driven long-poll `Pull` + server-to-worker `Drain` on `ResolveStream` / `RefreshStream` from day one; record durable failure on unexpected disconnect/watchdog timeout while keeping server `Drain`/shutdown neutral; document that `Settle` errors release the lease; keep `LifecycleWorkerService` strictly external-only with bounded long-poll `Acquire`; preserve `Running` lifecycle tasks across graceful shutdown so `Reattach` works identically on restart and failover.

---

### 2.6 Distributed Storage & Clock Prerequisites (SQLite → Distributed DB)

- **Current Codebase State:**
  - [`StoreRevision::initial()`](../crates/ripple-views/src/store.rs) seeds new 8-byte revisions from local `SystemTime::now().duration_since(UNIX_EPOCH).as_nanos()`, and `StoreRevision::next()` increments `rev + 1`.
  - [`SourceClock`](../crates/ripple-views/src/model.rs) / [`WallClockSourceClock`](../crates/ripple-views/src/model.rs) drive `eligible_at` scheduling and exclusive coverage (`covered_through > latest`), while [`WallClock`](../crates/ripple-views/src/model.rs) (`SystemWallClock`) drives `settled_at`, GC TTL horizons, and `DurableLifecycleTaskCoordinator` `lease_expires_at` / `reattach_grace`.
- **Why It Matters for Multi-Instance Mode:**
  - Across multiple nodes writing to a shared DB (e.g., MongoDB), wall-clock skew between Node A and Node B can violate `StoreRevision`'s strict monotonicity across delete/recreate cycles (`Node A deletes at t=100; Node B with clock behind recreates at t=90`).
  - Cross-node `WallClock` skew affects `lease_expires_at` persisted by an old `control-plane` leader and checked by a new leader after failover.
  - `ViewDefinition.stability_period` and `max_latency` (`LogicalDuration`) must use the same unit as `Timestamp` (`WallClockSourceClock::millis`).
- **Candidate Options & Tradeoffs:**
  - **Distributed `StoreRevision`:** Replace `StoreRevision::initial()` with a backend-native monotonic/cluster-time token (e.g., MongoDB cluster time / `$currentDate`, hybrid logical clock + node ID, or per-key monotonic version).
  - **Clocks & units:** Standardize all REST/gRPC timestamps and `ViewDefinition` durations (`stability_period`, `max_latency`) on **epoch milliseconds**; configure `reattach_grace` strictly larger than `max_clock_skew + restart_time`; rely on NTP/chrony bounds for `SourceClock` / `WallClock`.
- **Single-Instance Guardrail:** Keep `StoreRevision` completely opaque outside storage adapters; enforce mandatory epoch-ms `changed_at` on ingest and millisecond units for `ViewDefinition` timing parameters.

---

### 2.7 GC & Maintenance Split (`scheduler` ↔ `housekeeper` ↔ `control-plane`)

- **Current Codebase State:**
  - [`DefaultGarbageCollector`](../crates/ripple-views/src/entities/gc.rs) and [`start_gc_background`](../crates/ripple-views/src/entities/gc.rs) currently bundle **both** reactive `GcCandidateReceiver` pruning (`wait_and_prune_candidates`) and periodic TTL sweeps (`sweep_settled_sources` / `sweep_settled_views`) into one background loop.
  - [`WorkHydrator`](../crates/ripple-views/src/tasks/demand/hydrator.rs) does **not** currently hold a `GcCandidateObserver`: `hydrate_refresh_batch` drops retired view rows (`destination.is_none()`) from `PendingIndex` without emitting `GcCandidate::View`, and `evaluate_source_entity` returns `Deferred` with `eligible_at <= now` when all pending continuations belong to disabled views (risking a hot spin-loop).
  - `source_entities_by_settled_at` and `view_entities_by_settled_at` are global `(settled_at)` indexes.
- **Why It Matters for Multi-Instance Mode:**
  - `GcCandidate` hints are produced solely inside `scheduler` (`WorkHydrator`, `DefaultResolutionCoordinator`, `DefaultRefreshCoordinator`) over an in-process channel and emit `DemandObserver` clears back to the local `PendingIndex`. Shipping them over the network to `housekeeper` adds unnecessary coupling.
  - Bulk entity cleanup for retired incarnations and deleted projects must be crash-safe without giving `control-plane` direct access to `SourceEntityStore` / `ViewEntityStore` or introducing an ad-hoc retirement table.
- **Candidate Options & Tradeoffs:**
  - **Reactive GC (`scheduler`):** Keep in-process reactive `GcCandidate` pruning inside `scheduler` (`start_reactive_gc_background`), and fix `WorkHydrator` in Phase 2 to emit `GcCandidate::View` / `GcCandidate::Source` (returning `NotPending` when no active continuations remain).
  - **Entity Cleanup Lifecycle Tasks (`housekeeper`):** Model `CleanupViewIncarnationEntities` (run in parallel with external `ReclaimViewIncarnation` during `FinalizingMigration` / `Disabling`) and `CleanupProjectEntities` (run during `ProjectStatus::Deleting`, sweeping both `source_entities` and `view_entities` via `delete_project_batch`) as durable internal lifecycle tasks with a typed `LifecycleTaskScope` (`Incarnation` vs. `Project`) and `LifecycleCapabilities::Internal`, executed by `housekeeper`. Zero extra tables; `control-plane` stays isolated from entity stores; multi-million-row purges inherit heartbeats, checkpoints, retries, and `reattach_grace`. Stale keys in `scheduler`'s `PendingIndex` are evicted lazily by `WorkHydrator` (which always re-reads entity + `ProjectStore` before assigning a lease).
  - **Periodic TTL Sweeps (`housekeeper`):** Run `start_ttl_sweep_background` in `housekeeper`. In multi-instance mode, TTL sweeps can run as a singleton/CronJob (CAS deletes are conflict-safe), add `partition_id`-prefixed `*_by_settled_at` indexes for partitioned sweeps, or evaluate native DB TTL indexes (noting native un-CAS'd TTL deletes must be vetted against concurrent settled→pending re-activation).
- **Single-Instance Guardrail:** Split reactive pruning (`scheduler`) from periodic TTL sweeps + cleanup lifecycle workers (`housekeeper`) from day one; never couple `control-plane` to `SourceEntityStore` or `ViewEntityStore`.

---

### 2.8 Distributed Observability

- **Current Codebase State:**
  - Optional `opentelemetry` feature hooks already exist on `EntityManagerDeps::with_meter`, `DemandTaskCoordinatorDeps::with_meter`, and `BatchedSourceEntityStore::new_with_tracer` / `BatchedViewEntityStore::new_with_tracer`.
  - `EntityDiagnosticReporter` ([`crates/ripple-views/src/entities/observer.rs`](../crates/ripple-views/src/entities/observer.rs)) surfaces non-fatal routing/config diagnostics out-of-band.
- **Why It Matters for Multi-Instance Mode:**
  - Debugging latency, CAS contention, or stuck partitions across separate `control-plane`, `ingestor`, `scheduler`, `housekeeper`, and worker pods requires consistent correlation attributes.
- **Candidate Options & Tradeoffs:**
  - Standardize OpenTelemetry resource/span attributes (`service.name`, `node_id`, `role`, `partition_id`, `project_id`, `view_id`, `relationship_id`, `lease_id`) and W3C trace-context propagation across REST (`ingestor`) → wakeup hints / DB → gRPC (`scheduler` ↔ workers).
- **Single-Instance Guardrail:** Emit structured `tracing` spans and real `EntityDiagnosticReporter` logs with `role` and entity/project identifiers from Phase 5 onward, and wire OTLP exporters cleanly in Phase 8.

---

## 3. Single-Instance Guardrails (Design Contract for Phases 1–7)

Every server implementation phase must uphold these boundaries so multi-instance deployment can be layered on without rewriting core flows:

1. **Strict role & storage isolation:** `control_plane`, `ingestor`, `scheduler`, and `housekeeper` communicate only through explicit trait/service seams and mount separate `axum` sub-routers on `http_addr`. In single-instance mode, SQLite defaults to separate files in `data_dir` (`control.sqlite`, `sources.sqlite`, `views.sqlite`) so writers overlap and `control_plane` never opens or touches `SourceEntityStore` or `ViewEntityStore` (or `/failed`).
2. **Control-plane catalog authority:** Only `control_plane` reads static catalog JSON files; sibling roles consume `CompiledCatalogHandle` exclusively via `CatalogProvider`.
3. **CAS & level-triggered reconciliation:** All `ProjectStore` mutations use `StoreRevision` CAS. `ProjectLifecycleController` only CAS-mutates `ProjectStore` (using `FinalizingMigration`, `Disabling { incarnations: Vec<DisablingIncarnation> }`, and `Deleting` as atomic commit points) and wakes `LifecycleReconciler`, which is the sole writer to `DurableLifecycleTaskCoordinator`.
4. **Cleanup via internal lifecycle tasks:** `housekeeper` executes `CleanupViewIncarnationEntities` and `CleanupProjectEntities` (both `source_entities` and `view_entities`) using `LifecycleCapabilities::Internal` (mutually exclusive with `LifecycleCapabilities::External`), alongside periodic `scan_settled` TTL sweeps. `scheduler` owns in-process reactive `GcCandidate` pruning.
5. **Epoch-ms wire & config contract:** All external REST/gRPC timestamps and `ViewDefinition` durations (`stability_period`, `max_latency`) use epoch milliseconds (`u64`); `changed_at` is mandatory on ingest.
6. **Rebalance- and restart-ready worker protocols:** Demand gRPC streams use worker-driven long-poll `Pull`, lean server-authoritative `ApplyTargets` (resetting watchdog alongside `Heartbeat`), `Drain` semantics, durable `lease.fail` on unexpected disconnect/watchdog timeout, and neutral `Drop::abandon` on server `Drain`/shutdown. External `LifecycleWorkerService` exposes only external tasks with bounded long-poll `Acquire(wait_timeout_ms)` and `LifecycleLeaseToken`, preserving `Running` tasks across graceful shutdown for `Reattach`.
7. **Ordered graceful shutdown:** Drain REST/gRPC intake → close demand worker streams → stop `scheduler` reactive GC, `housekeeper` TTL sweeps + cleanup worker, and `control_plane` reconciler → shut down `BoundedHorizonCoordinator` and `DurableLifecycleTaskCoordinator` → shut down `BatchedSourceEntityStore` and `BatchedViewEntityStore` last.
