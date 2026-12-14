# Ripple Views: System Design, Assumptions, and Invariants

Ripple Views coordinates incremental maintenance of materialized views from upstream source change notifications. It tracks pending source impact, traverses configured dependency paths, schedules view refreshes, and records proven freshness boundaries. External workers execute upstream relationship lookups and assemble view outputs; the coordination engine stores compact demand and coverage state rather than mirroring upstream business data.

This document defines the authoritative system-level assumptions and invariants for the implementation. See [`ingestion-model.md`](ingestion-model.md) for the concrete domain structures and [`storage.md`](storage.md) for the storage contracts, SQLite adapter, and batching wrappers.

---

## 1. Architectural Separation

Coordination state is divided into independent concerns so entity records never carry worker leases, task claims, or cross-entity locks:

| Concern | Responsibility | Authority & Durability |
| :--- | :--- | :--- |
| **Source impact demand** | Pending relationship lookups and per-route change time bounds on upstream entities | Durable single-record state (`SourceEntityStore`), mutated atomically per entity |
| **View refresh demand & coverage** | Pending refresh time bounds, proven freshness watermarks, and deletion tombstones per output identity | Durable single-record state (`ViewEntityStore`), isolated from intermediate source churn |
| **Task scheduling & execution** | Admission, eligibility ordering, in-flight deduplication, worker dispatch, and retry pacing | Exclusive per-partition runtime owner backed by durable entity state (and optional partition journals for checkpointed multi-page work) |
| **Lifecycle task coordination** | Incarnation onboarding, backfill, and reclamation (`InitializeViewIncarnation`, `BackfillViewIncarnation`, `ReclaimViewIncarnation`), checkpoints, and unacked terminal outbox | Durable single-record CAS (`LifecycleTaskStore`) driven by `DurableLifecycleTaskCoordinator` |

Source entities (`EntityRef: (project_id, entity_type, entity_id)`) and materialized view outputs (`ViewEntityRef: (project_id, view_id, instance_id, incarnation, entity_id)`) occupy separate identity domains. Unrelated records never share a multi-record transaction; cross-entity propagation relies on ordered single-record durability barriers and idempotent retries.

Ingestion maintains a two-signal boundary: external change callers receive acknowledgment (`Ok(())`) once all valid active routes are durably persisted (or safely ignored when no active routes apply), and receive an error only when durability cannot be established for valid configuration. Strictly after confirmed durable writes, internal observers receive batched demand updates (for scheduling), while non-fatal operational/configuration diagnostics (`EntityDiagnosticReporter`) and dangling-demand cleanup hints (`GcCandidateObserver`) are reported out-of-band without failing hot-path callers. Under the optional `opentelemetry` feature, callers can also supply an `opentelemetry::metrics::Meter` via `EntityManagerDeps::with_meter` to expose entity management observability counters (such as GC outcomes/errors and diagnostic counts).

---

## 2. Domain and Routing Model

1. **Role-aware source relationships:** Each `SourceRelationship` declares an ownership dependency (`owner_type -> related_type`) under a stable behavior ID. Impact resolution runs in reverse (`related_type -> affected owner_type`). Distinct relationships between the same endpoint types remain separate lookups unless they share the same relationship ID.
2. **Relationship-scoped recursion:** Self-referential relationships (`owner_type == related_type`) may be marked `recursive`. A recursive resolver returns only immediate targets; the engine repeats the relationship lookup on returned targets while also advancing the path.
3. **Global views and named dependency paths:** `ViewDefinition` is global and static, anchored to one `root_entity_type` (one output record per root source entity ID), with `stability_period` and `max_latency` scheduling parameters. Each `ViewDependency` names an explicit sequence of relationship IDs from a contributing `input_type` to `root_entity_type`, where no relationship ID repeats within the same path.
4. **Shared lookups with independent route bounds:** Source impact demand groups work by `relationship_id` so one resolver invocation serves all dependent views, while tracking `Bounds { earliest, latest }` independently per `ImpactContinuation { view_id, view_dependency_id }`. Advancing one view or merging new changes into another view never widens unrelated continuations' bounds.

---

## 3. Environmental and Operational Assumptions

Correctness relies on explicit contracts with upstream sources, configuration management, workers, and output destinations:

### Upstream sources and notifications
- **Unique project instances:** Every `project_id` identifies a unique project instance. Deleting and recreating a project assigns a new `project_id`; upstream notifications from a retired project cannot collide with a new one.
- **Original source timestamps:** Every change carries its upstream source `Timestamp`, which travels unchanged through every propagation hop. Arrival order and worker execution wall-clock times never replace original source time.
- **Read-after-event-time visibility:** Upstream APIs expose a committed mutation to direct reads and relationship queries before emitting its event, and strictly before the source clock advances past that mutation's timestamp. By any freshness boundary `C > T`, all upstream mutations with timestamp `T` are visible to workers (assuming negligible clock skew relative to timestamp resolution).
- **Complete unlink visibility without mandatory metadata:** When an upstream relationship is removed or moved, either the upstream API exposes historical/soft-deleted links or an independent change notification is emitted for affected owners so resolvers querying live state remain complete even without event metadata.
- **Resumable relationship queries:** External resolvers can traverse arbitrarily large target sets deterministically (e.g., via keyset pagination). Links created or removed concurrently with pagination emit their own upstream change events.

### Optional hint metadata
- **Efficiency-only contract:** `Metadata` supplied with a change is opaque to the engine and strictly optional. Missing or evicted metadata must **never** prevent a worker from producing a complete, accurate result; workers may only exploit metadata to avoid broader upstream queries.
- **Same-bound equivalence:** Because metadata is strictly an optimization hint, receiving additional metadata for a timestamp range whose source mutations are already covered does not invalidate prior worker execution or require a monotonic `pending_revision` counter.
- **Bounded causal semilattice:** Because notifications arrive out of order and consolidate across `[earliest, latest]`, metadata merges associatively, commutatively, and idempotently as bounded, timestamp-tagged value sets scoped to the entity's active pending bounds. Entries older than an entity's remaining pending obligations (or already below its proven coverage watermark) are opportunistically pruned, and per-entity metadata capacity is bounded to prevent unbounded record growth under burst load.

### Workers and destinations
- **Trusted freshness reporting:** Materializers and impact resolvers conservatively report `covered_through` as the minimum freshness boundary (request start timestamp or verified upstream snapshot timestamp) across all contributing reads, traversed pages, and confirmed absences. Failed or incomplete reads establish no coverage. In particular, a worker serving demand with `bounds = [earliest, latest]` must ensure its upstream read snapshot/checkpoint satisfies `covered_through > latest` (waiting for the source clock to advance past `latest` under coarse timestamp units if needed) so the returned `covered_through` actually settles `[earliest, latest]`.
- **Destination write ordering:** Materializers publish outputs ordered by `covered_through` per output identity `(project_id, view_id, instance_id, incarnation, entity_id)` (or verify the destination already holds newer data) before reporting completion, preventing delayed workers from overwriting fresher outputs after lease or ownership changes.

### Configuration and view lifecycle
- **Bootstrapped static baseline & authoritative `CatalogProvider`:** Under normal operation, relationships and `view_dependency_id` paths are immutable for a given ID; changing resolver semantics requires a new `relationship_id`, and `view_dependency_id`s never mutate their path meaning in place. The `control-plane` role is the sole loader of static catalog files and exposes compiled snapshots (`CatalogSnapshot` + `CompiledCatalogHandle`) to sibling roles through the `CatalogProvider` (`LocalCatalogProvider`) boundary.
- **View instances & incarnation-based lifecycle:** A project enables a view through one or more named instances (`instance_id`, e.g., `main`, `ab-test`). `ProjectLifecycleController` performs pure `MutableProjectStore` CAS transitions (waking the level-triggered `LifecycleReconciler`, which is the sole writer to `LifecycleTaskCoordinator`):
  - **Onboarding:** `Disabled` / absent → `enable_instance` → `Active { current: Initializing }` → (`InitializeViewIncarnation` completes) → `Active { current: Refreshing { destination } }` → (`BackfillViewIncarnation` completes) → `Active { current: Ready { destination } }`.
  - **Live migration:** `Active { current: Ready }` → `migrate_instance` → `Migrating { current, target: Initializing }` → `Migrating { current, target: Refreshing }` → (`Backfill` completes) → `FinalizingMigration { current: Ready(target), retired: current }` → (parallel `ReclaimViewIncarnation` + `CleanupViewIncarnationEntities` both complete) → `Active { current }`.
  - **Disabling:** `Active` / `Migrating` / `FinalizingMigration` → `disable_instance` → `Disabling { incarnations: Vec<DisablingIncarnation> }` (`Initializing` → `CancellingInit`, `Refreshing`/`Ready` → `Reclaiming { destination }`). Active `Initialize`/`Backfill` tasks are cancelled, `ReclaimViewIncarnation` + `CleanupViewIncarnationEntities` run in parallel for each reclaiming incarnation, and once all entries finish the instance is automatically removed from `Project.views` (pruning empty `ProjectViewConfig` entries).
  - **Project deletion:** `delete_project` rejects deletion unless all instances are `Disabled` or absent, CAS-transitions to `ProjectStatus::Deleting` (idempotent on repeat, immediately hiding the project from read-only `ProjectStore`), and hard-deletes the project once `CleanupProjectEntities` completes.
  - Logical `incarnation` scopes `ViewEntityRef` and `covered_through` freshness watermarks, while physical `destination` is an opaque worker-assigned routing target surfaced on `RefreshLease`, `BackfillViewIncarnation`, and `ReclaimViewIncarnation`.
- **Idempotent lifecycle workers & per-run destination naming:** Lifecycle workers (`InitializeViewIncarnation`, `BackfillViewIncarnation`, `ReclaimViewIncarnation`) must be idempotent for a given `(project_id, view_id, instance_id, incarnation)`. `InitializeViewIncarnation` uses the JSON schema `{ "destination": "<non-empty string>" }` for both its `heartbeat` checkpoint (persisted before creating destination resources) and its required `complete()` output (validated by the coordinator with `LifecycleError::InvalidOutput`). If `InitializeViewIncarnation` completes or is cancelled with a checkpointed `destination` while the instance is `Disabling` (`CancellingInit`), `LifecycleReconciler` CAS-upgrades `CancellingInit` → `Reclaiming { destination }` (or submits `ReclaimViewIncarnation` directly if the instance/project is already gone) strictly before calling `ack_terminal`.
- **View definition changes:** Changing `ViewDefinition` routing does not invalidate existing `RefreshDemand` or `ViewCoverage`; an out-of-band maintenance refresh (or incarnation migration) refreshes affected entities while new changes are naturally routed, and retired `view_dependency_id` continuations are pruned gracefully from persisted source demand. Inactive incarnations are reclaimed via bulk deletion / GC.

---

## 4. Coverage, Tombstones, and Cycle Termination

### Exclusive freshness coverage
Coverage is **strictly exclusive**:

```text
A source change at timestamp T is covered if and only if covered_through > T.
```

Strict inequality protects coarse timestamp units: if a mutation occurs at tick `10` and a worker starts reading during tick `10` (`covered_through = 10`), a second mutation can still occur later within tick `10` without changing `Bounds [10, 10]`. Requiring `covered_through > 10` ensures only workers whose reads started at `>= 11`—after tick `10` closed—can clear `[10, 10]`. Both view refreshes and source impact resolutions obey this rule:
- If `covered_through > pending.latest`, pending demand for that obligation is cleared.
- Otherwise, `pending.earliest` advances monotonically to `max(pending.earliest, covered_through)`, narrowing the uncovered window without losing newer changes.

### Idle coverage retention (live & deleted entities)
Satisfying demand—whether for a live entity or a confirmed upstream deletion—transitions the coordination record to a settled state that retains its `covered_through` watermark and `settled_at` wall-clock timestamp until a configurable garbage-collection horizon elapses:
1. **Settled coverage retention:** When all pending obligations on a coordination record are satisfied (`covered_through > latest`), the record clears its pending demand (removing it from pending discovery indexes) while retaining `covered_through` and `settled_at`. Retaining `covered_through` suppresses delayed/out-of-order notifications, multi-path diamond propagation (e.g., a slow multi-hop path delivering `[10, 10]` after a direct root change already refreshed the view through `12`), and late pre-deletion events after a confirmed upstream deletion (`covered_through > T`) without needing a separate tombstone state. If an entity ID is later recreated at `T >= covered_through`, incoming demand naturally re-activates it. Garbage collection sweeps expired settled records via `scan_settled` and cleans up dangling demand reactively via `GcCandidateObserver`, avoiding full-table scans.
2. **Record generation fencing:** Full eviction (garbage collection) followed by later recreation assigns a fresh, non-repeating `generation`, ensuring any straggling worker results captured from an evicted incarnation are rejected.

### Instance-level recursive termination
Type-level self-relationships (`Category -> Category`) can encounter accidental instance-level cycles (`A <-> B`) in upstream data during non-atomic edits. Because:
1. Recursive propagation preserves the original source `Bounds` (`[10, 10]`), and
2. Settled continuations retain their proven `covered_through` watermark (`> 10`) across the retention horizon,

any cyclic edge propagating `[10, 10]` back to an already-resolved ancestor satisfies `incoming.latest < covered_through` and terminates immediately, while genuinely newer changes (`T >= covered_through`) still traverse the component once.

---

## 5. Scheduling, Partition Ownership, and Storage Concurrency

### Propagation vs. refresh eligibility
- **Impact resolution** is eligible immediately upon demand arrival so change timestamps reach terminal views without artificial hop delays.
- **View refresh** coalesces rapid bursts while bounding maximum staleness using original source timestamps:

```text
eligible_at = min(bounds.latest + stability_period, bounds.earliest + max_latency)
```

### Single-owner partitions, task coordination, and bounded-horizon discovery
- Deterministic partitioning maps entity identities to logical partitions, with at most one active scheduling owner per partition making admission and dispatch decisions. Cross-partition propagation writes directly to durable target entity state without requiring synchronous target-owner coordination.
- Entity-level demand scheduling (`DemandTaskCoordinator`, with `BoundedHorizonCoordinator` as the event-driven bounded-horizon policy) and incarnation-level control-plane lifecycle tasks (`LifecycleTaskCoordinator`, e.g., `InitializeViewIncarnation` / `BackfillViewIncarnation` / `ReclaimViewIncarnation`) are cleanly separated surfaces that share retry/circuit-breaker primitives without cross-coordinator coupling: `DemandTaskCoordinator` schedules whatever tracked incarnations exist in `ViewEntityStore`, while `LifecycleTaskCoordinator` drives coarse-grained onboarding, backfill, and reclamation.
- **Durable lifecycle tasks & restart survival:** `DurableLifecycleTaskCoordinator` persists every lifecycle task state transition (`Pending`, `Running`, `Completed`, `Cancelled`) in `LifecycleTaskStore` using single-record CAS, with all liveness and retry timestamps on `WallClock`. Workers receive a serializable `LifecycleLeaseToken { key, worker_id, run_id, attempt, lease_id }` (or an ergonomic `LifecycleTaskLease` wrapper with `detach()`), and may persist size-bounded opaque `checkpoint`s on `heartbeat` / `fail`. On engine shutdown, `Running` tasks remain `Running` in the store; on restart, the coordinator loads all non-terminal and unacknowledged terminal records and grants `Running` tasks a `reattach_grace` window so surviving workers can `reattach`, `heartbeat`, or `complete` without losing work. A background lease reaper expires overdue `Running` tasks as failures (incrementing `consecutive_failures`, applying `RetryPolicy` backoff and per-group circuit breakers, and preserving `checkpoint`). Concurrent re-submissions support `SubmitPolicy::Idempotent`, `SubmitPolicy::Supersede` (cancel active worker and restart without checkpoint), and `SubmitPolicy::Repeat` (coalesce follow-up runs after the active worker finishes). Terminal `Completed` / `Cancelled` records act as a durable outbox until the control plane calls `ack_terminal(key, run_id)`.
- Durable entity stores remain authoritative across restarts, while the `BoundedHorizonCoordinator` drives normal scheduling from a compact, event-driven in-memory pending index populated once on startup and updated as durable writes complete via `EntityManager::attach_demand_observer`.
- **Entity-level `InFlight` exclusivity:** Both `SourceEntityState` (`EntityRef`) and `ViewEntityState` (`ViewEntityRef`, already separate per `(instance_id, incarnation)`) allow at most one `InFlight` task per row. This keeps `scan_pending` refills 100% index-only (skipping `InFlight` keys in `O(1)` in memory without decoding JSON payloads) and prevents same-row CAS conflicts when a source entity has multiple pending relationships (remaining relationships re-queue immediately upon settlement).
- **Durable `FailureState` & group circuit breakers:** Persistent per-relationship / per-view `FailureState` (`consecutive_failures`, `retry_after`, `last_error`) is updated via normal CAS writes, shifting `eligible_at = max(domain_eligible_at, retry_after)` (and `min` across pending relationships on source entities so one failing relationship never blocks healthy ones) and indexing `failed = 1` via partial indexes for fast failure analytics. In-memory per-group circuit breakers protect the store from failure-write storms during systemic outages.
- **Bounded memory under backlog:** Because extreme load can accumulate millions of pending entities, the in-memory discovery index enforces a bounded capacity over the oldest/earliest-eligible horizon `H`:
  - Pending entities beyond `H` when at capacity are left solely in durable storage and tracked via an overflow flag.
  - Out-of-order arrivals older than `H` preempt the newest `Ready` (non-in-flight) entry in memory so older deadlines are never stranded behind the horizon cursor.
  - Stateless transient head-to-fill background store scans (`scan_pending(after, limit)` starting from the index head) proactively refill the index below a low watermark without persistent cursor drift.

- **Backlog shedding & multi-instance scaling:** See [`distributed-architecture.md`](distributed-architecture.md) for how these scheduling, partition-ownership, lifecycle, and GC boundaries map onto the target four-role multi-instance deployment topology (`control-plane`, `ingestor`, `scheduler`, `housekeeper`) and the single-instance guardrails that keep them cleanly separable.

### Single-record concurrency and delta coalescing
- **Storage revisions (`StoreRevision`):** Every durable mutation uses single-record optimistic concurrency: creation requires absence, and replacement or deletion requires an exact match on the record's opaque `StoreRevision`. Tokens from deleted records never match subsequently recreated records at the same key, including across process restarts.
- **Target-before-source settlement:** When resolving a source impact, all resulting target demands (repeated recursive steps, next-hop source demands, and terminal view demands) must be durably committed before settling the source continuation. Interruption repeats idempotent target merges rather than dropping impact.
- **Domain-level keyed single-flight demand coalescing:** Additive demand mutations (`Bounds::merge`, continuation union via `BTreeMap<ImpactContinuation, Bounds>`, and bounded timestamped `Metadata::merge`) form a commutative join-semilattice and are coalesced **in the domain layer** over pure CAS storage (`EntityStateStore` / `BatchedEntityStore`), using a shared zero-linger single-flight `KeyedCoalescer` in two layers:
  - **Layer 1 (`DefaultChangeIngestor`):** Coalesces concurrent incoming `Change` notifications by `EntityRef` prior to `ProjectStore::get_projects` and `plan_ingestion`, amortizing project lookups and route expansion on hot keys without a `ProjectStore` cache.
  - **Layer 2 (`DemandWriter`):** Coalesces concurrent `SourceDemandDelta`s (by `EntityRef`) and `ViewDemandDelta`s (by `ViewEntityRef`) across both `ingest_changes` and `apply_resolution_targets`.
  - **Backpressure & CAS isolation:** `CoalescerConfig` (`enabled`, `max_tracked_keys`, `max_wave_keys`) bounds distinct tracked keys (`in_flight ∪ pending`) with automatic chunking across a per-caller tracker, while existing in-flight/pending keys always merge in-place. Waves run on spawned tasks with RAII panic guards, and CAS retries use fixed deltas while immediately releasing non-conflicted keys per attempt. State-dependent settlements (`settle_resolutions`, `settle_view_refreshes`), failure recording, and GC bypass the coalescer entirely and remain strictly guarded by `(generation, StoreRevision)` CAS.

---

## 6. Core Invariants Summary

| Invariant | Enforcing Rule |
| :--- | :--- |
| **No acknowledged demand is lost** | Persist source/view demand before acknowledging ingestion; keep source continuations pending until all downstream target demands are durable; treat in-memory indexes as reconstructible projections. |
| **Coarse-timestamp and concurrent changes are never silently cleared** | Require strict `covered_through > latest` (derived from minimum worker read-start boundaries) for both resolution and refresh settlement rather than comparing `Bounds` equality. |
| **Out-of-order and diamond arrivals converge without redundant churn** | Merge `Bounds` via `(min earliest, max latest)`, merge optional metadata via bounded timestamped set-union, and retain `covered_through` watermarks and deletion tombstones across a bounded GC horizon. |
| **Instance cycles in recursive relationships terminate** | Preserve original `Bounds` across hops and suppress incoming continuation bounds already below the target continuation's retained `covered_through` watermark. |
| **Deleted or evicted incarnations cannot suffer ABA corruption** | Assign fresh `generation` tokens on record recreation and guarantee `StoreRevision` uniqueness across record deletions and store reopens. |
| **View definition changes cannot inherit invalid coverage** | Scope `ViewEntityRef` and `covered_through` watermarks to `(instance_id, incarnation)`; prune retired continuation paths gracefully during reconciliation and reclaim inactive incarnations via bulk GC. |
| **Backlog shedding never starves older pending work** | Bound in-memory discovery by an upper timestamp horizon, preempt newest `Ready` entries on older out-of-order arrivals, and refill monotonically from durable storage starting at the earliest unindexed timestamp. |
