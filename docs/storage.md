# Entity State Storage

This document describes the durable entity state storage contracts, the SQLite
adapter, and the optional opportunistic batching wrappers. See
[`design.md`](design.md) for system-level invariants and
[`ingestion-model.md`](ingestion-model.md) for the source and view domain
records stored here.

## Entity state stores

[`EntityStateStore<K, E>`](../crates/ripple-views/src/store.rs) defines the shared storage contract.
`SourceEntityStore` uses `EntityRef` and `SourceEntityState`.
`ViewEntityStore` uses `ViewEntityRef` and `ViewEntityState`. The ingestion
controller can use separate backends or one backend that implements both traits.

Point and bulk reads (`read` and `read_many`) are authoritative and return each
record as `Versioned<E>` alongside its opaque backend-managed `StoreRevision`.
Bulk reads return `ReadManyOutcome<K, E>`—unordered key and result pairs,
including one entry per input occurrence and `None` for confirmed absences.
`scan_settled(cutoff: WallTime, limit: usize)` returns up to `limit` settled
`(K, StoreRevision)` pairs whose `settled_at <= cutoff`, ordered by `settled_at ASC`,
for CAS-guarded TTL eviction without extra point reads.
`scan_pending(after: Option<&PendingEntry<K>>, limit: usize)` performs a stateless,
index-only keyset scan of pending records ordered by `(eligible_at, pending_since, key)`
without reading or decoding `payload` JSON.

Conditional writes (`write` and `write_many` with `ConditionalWrite<K, E>`)
create only on absence (`expected: None`) and replace or delete only on a
matching revision (`expected: Some(revision)`). `WriteOutcome::Success(revision)`
confirms durability and returns the committed `StoreRevision`; `WriteOutcome::Conflict`
confirms the precondition failed and no change was made. Store errors can leave
the commit status uncertain.

Revisions for a given key must be strictly monotonically increasing in `Ord`
(lexicographical byte order) across committed mutations—including replacements
and deletes, which must produce a revision strictly greater than `expected`, and
a deleted key's revision must never match or precede a later record at the same
key. `StoreRevision::initial` and `StoreRevision::next` provide the reference
8-byte big-endian `u64` implementation.

Adapters implement both bulk methods using backend batching. Each bulk write
accepts at most one mutation per key. `BulkWriteOutcome<K>` groups results into
`successes` (`Vec<(K, StoreRevision)>`), `conflicts`, and `store_errors`. An outer
error from `write_many`
guarantees that no item was attempted; once any item may have been attempted,
the adapter returns a grouped outcome that preserves confirmed results and
associates unresolved keys with their errors. Atomicity applies per record.

## SQLite targets

[`SqliteEntityStore`](../crates/ripple-views/src/sqlite/mod.rs) opens one database target. Build a
source store, a view store, and a lifecycle task store from the same handle to
share a database, or open a handle for each role to select separate files or
in-memory databases. Each builder initializes its own table and indexes. For
example:

```rust
let db = SqliteEntityStore::open("state.sqlite").await?;
let source = db.source_builder().build().await?;
let view = db.view_builder().build().await?;
let lifecycle = db.lifecycle_builder().build().await?;
let projects = db.project_builder().build().await?;
```

File targets use a configurable pool of read-only connections (defaulting to 4
via `SqliteEntityStore::DEFAULT_READ_POOL_SIZE`, or configured with
`SqliteEntityStore::open_with_read_pool_size` and inspected via
`read_pool_size`) alongside a dedicated WAL writer configured with
`synchronous=FULL`. SQLite serializes writes to the same file; writers to
separate files can overlap. Each in-memory target (`SqliteEntityStore::memory`)
uses one private connection for reads and writes, and its data lasts for the
lifetime of its handles.

The adapter reads keys in chunks (`256` keys per query)—wrapping multi-chunk
`read_many` calls in a `DEFERRED` read transaction so all chunks share one WAL
snapshot—using precomputed power-of-two padded `VALUES` queries (`1..=256`,
padding unused slots with `NULL` keys) to avoid prepared-statement cache
thrashing, and executes a nonempty bulk write in one transaction.

Both `source_entities` and `view_entities` intentionally remain standard `rowid`
tables rather than `WITHOUT ROWID`. Because rows carry variable-size JSON
payloads (`payload TEXT`, often exceeding 200 bytes with `Metadata` and
`impacts`), inlining payloads into the composite-key B-tree under `WITHOUT ROWID`
lowers B-tree fan-out, increases page splits on random-key inserts, and dirties
more WAL pages under `synchronous=FULL`—which reduced write throughput in
benchmarks without improving reads.

Storage revisions use the reference `StoreRevision::initial` / `StoreRevision::next`
8-byte big-endian `u64` tokens allocated with zero per-write SQL or atomics:
`Put { expected: None }` (create) seeds the revision from wall-clock nanoseconds
since `UNIX_EPOCH`, and `Put { expected: Some(rev) }` / `Delete { expected: rev }`
increment `rev + 1` while checking `WHERE <pk> AND revision = ?expected`. This
removes any per-instance epoch state and assumes negligible wall-clock skew
across delete/recreate cycles.

Each put updates the indexed `pending_since`, `eligible_at`, `failed`, and `settled_at`
columns in the same conditional statement as the state and revision.
Timestamps are encoded as order-preserving signed 64-bit `INTEGER`s
(`(ts ^ (1 << 63)) as i64`) to preserve full unsigned `u64` order. Both
`source_entities` and `view_entities` index `(eligible_at, pending_since, <pk>)`
globally and per-project (`WHERE eligible_at IS NOT NULL`) to power `scan_pending`,
maintain partial indexes on `failed = 1` for trait-level `SourceEntityStore::scan_failed`
and `ViewEntityStore::scan_failed`, and maintain a partial index on `settled_at`
(`WHERE settled_at IS NOT NULL`) to power `scan_settled`. Bounded bulk cleanup
(`SourceEntityStore::delete_project_batch`, `ViewEntityStore::delete_incarnation_batch`,
and `ViewEntityStore::delete_project_batch`) deletes up to `limit` rows per call
using the leading primary-key prefix (`DELETE FROM <table> WHERE rowid IN (SELECT rowid FROM <table> WHERE ... LIMIT ?)`).

## Project & lifecycle task storage

[`MutableProjectStore`](../crates/ripple-views/src/config/store.rs) extends
`ProjectStore` with CAS-guarded `read_versioned`, `list_projects`, and `write`
(`Put`/`Delete` with `StoreRevision`). [`SqliteProjectStore`](../crates/ripple-views/src/sqlite/project.rs),
built via `SqliteEntityStore::project_builder()`, persists projects in the
`projects (project_id TEXT PRIMARY KEY, revision BLOB NOT NULL, payload TEXT NOT NULL)`
table using the same 8-byte `StoreRevision` CAS scheme and WAL writer + read-pool
layout. Read-only `ProjectStore::get_project` and batched `get_projects` filter
out `ProjectStatus::Deleting` rows while `MutableProjectStore` exposes them for
reconciliation and cleanup.

[`LifecycleTaskStore`](../crates/ripple-views/src/store.rs) provides durable single-record CAS storage (`read`, `write`, `list_all`) for `LifecycleTaskRecord`s keyed by `LifecycleTaskKey { kind, scope: LifecycleTaskScope }`. [`SqliteLifecycleTaskStore`](../crates/ripple-views/src/sqlite/lifecycle.rs), built via `SqliteEntityStore::lifecycle_builder()`, persists records in the `lifecycle_tasks` table using the same 8-byte `StoreRevision` CAS scheme, encoding `LifecycleTaskScope::Incarnation { project_id, view_id, instance_id, incarnation }` directly and `LifecycleTaskScope::Project { project_id }` with empty strings `""` for `view_id`, `instance_id`, and `incarnation`.

## Opportunistic batching

[`BatchedSourceEntityStore` and `BatchedViewEntityStore`](../crates/ripple-views/src/batching/mod.rs)
wrap any implementation of the corresponding role. Read and write combining can
be enabled independently via `BatchingOptions`.

- **Writes (`BatchLimits`):** Configured with `queue_capacity`, `max_items`,
  `max_in_flight` (defaulting to `BatchLimits::DEFAULT_MAX_IN_FLIGHT = 1`), and
  `max_deferred` (defaulting to `2 * queue_capacity`).
- **Reads (`ReadBatchLimits`):** Configured independently with `queue_capacity`,
  `max_items`, `max_in_flight` (defaulting to
  `ReadBatchLimits::DEFAULT_MAX_IN_FLIGHT = 4`), `max_deferred` (defaulting to
  `2 * queue_capacity`), and `direct_threshold` (defaulting to `max_items`).
  Setting `direct_threshold = 0` bypasses all non-empty `read_many` calls while
  still batching point `read` calls.

Both lanes run as a 3-phase concurrent pipeline:

1. **Prepare:** Drains the bounded inbox and combines requests up to
   `max_items`. When an executor is idle, the batch is handed off immediately;
   while all executors are busy, preparation keeps coalescing arriving requests
   until an executor requests the next batch or the batch fills.
   - For **reads**, keys are deduplicated across combined callers against
     `max_items` unique keys; requests whose new unique keys would exceed
     remaining capacity are postponed into the bounded deferred queue (capped at
     `max_deferred`) and seed the next batch first. Explicit `read_many` calls
     larger than `direct_threshold` bypass the pipeline and go directly to the
     backend.
   - For **writes**, disjoint-key writes are combined up to `max_items`; a write
     whose key overlaps the current batch (or that does not fit the remaining
     capacity) is postponed into the bounded deferred queue rather than blocking
     subsequent disjoint writes, and deferred writes seed the next batch first
     to prevent starvation. Explicit `write_many` calls larger than `max_items`
     bypass the pipeline and go directly to the backend.
2. **Execute:** Up to `max_in_flight` concurrent executor tasks pull prepared
   batches on demand, invoke `read`/`read_many` or `write`/`write_many` on the
   underlying store, drop the request payloads, and forward outcomes to
   dispatch. If a combined `read_many` fails with a record-level decode error
   (`StoreErrorKind::CorruptRecord`), the executor splits the batch at caller
   boundaries and retries smaller read groups to isolate failing callers;
   backend/transport errors (`StoreErrorKind::Backend`) fail the combined batch
   in a single call.
3. **Dispatch:** For reads, validates and fans out cloned results per requested
   key to each caller. For writes, routes each backend outcome using the
   key-to-caller map built during preparation, sends each caller its own result,
   and surfaces uncertain writes for the caller to reconcile.

Once a request enters the queue it still runs if its caller drops the reply.
`shutdown` closes intake and waits for accepted queued work and direct calls to
finish. The wrappers have independent lanes for each role and use the
connection layout of the underlying stores. `scan_settled` and `scan_pending` bypass the read/write
lanes and delegate directly to the underlying store.

The optional `opentelemetry` feature lets applications inject a tracer into
either wrapper with `new_with_tracer`. Both read and write pipelines record a
span per native call (`store.read_batch` and `store.write_batch`), with batch
size and remaining queue depth at dispatch. The span marks collection start,
batch preparation, backend start/finish, and reply dispatch, and ends after
replies are sent. Applications own the tracer provider and collection policy.
