# Concurrent single-instance coordinator

Ephemeral callers can enable a [fixed ready queue](ready-queue.md). Its bounded
control mailbox remains responsive to worker pulls while the I/O budget is full.
The concurrent ephemeral batch driver uses this queue by default; direct
admission and checkpointed execution remain comparison profiles.

Queued ephemeral inputs are invalidated when owner-registered ingestion or resolver
target-demand writes supersede their source. Pending mutation scopes block affected
batches while unrelated batches remain claimable; already assigned inputs keep
their frozen contract. Admission watches cover updates racing selected reads and
installation. No cancellation journal entry or per-pull backend read is needed.
The exact registration boundary, conservative conflict/unknown handling, bounded
tracking and cancellation counters are in [source-change invalidation](ready-queue.md#source-change-invalidation).

Default **ephemeral** execution performs no task-journal operations. Explicit
**checkpointed** execution adds creation/progress/completion/settlement durability;
see [execution modes](task-execution.md). Journal-specific barriers below describe
that mode. Both modes retain outcomes until guarded source reconciliation settles.

`ConcurrentCoordinator` owns the live task registry and reservations on one
Tokio actor. It serializes short memory transitions; it does not hold an engine
mutex while waiting on the coordination store or journal. Independent ingestion,
result application, and admission can perform I/O concurrently. The original
`Engine` and `ScenarioRunner` remain available as a sequential comparison profile.
The storage and journal protocols in [batching.md](batching.md) still apply.
Current worker tasks are [multi-input `TaskBatch` envelopes](multi-input-tasks.md).
The fixed four-worker experiment runs each task's inputs sequentially with zero
mocked processing delay. Configurable-worker singleton runners remain older
controls and do not define that experiment's task granularity or capacity.

## Ownership and ordering

The runtime drives `TaskController`, composed behind the public `Engine` facade.
Its `TaskStore` owns the private execution registry and journal. Accepted I/O
uses `operation_snapshot` with a task-store snapshot/selected subset, sharing
the terminal fence but not mutable live state. Completion uses explicit
`merge_reserved`, `install_new_from`, or `install_selected_from` transfers; the
actor never inserts/removes raw execution-map records. Ready inventory belongs
to the controller, and private `WorkerSession` maps expose claim/receipt methods.
Source mutations run through `IngestionController`; scheduling policy remains
internal to `Scheduler`. See [the component map](component-map.md) for interfaces.

`ConcurrentOptions.max_operations` limits active I/O operations independently of
worker parallelism (default 8; allowed 1–1024). `mailbox_capacity` bounds queued
requests (default 64; allowed 1–4096). A cloneable `CoordinatorHandle` accepts
changes and results from multiple producers. Backpressure waits for mailbox
capacity. Task/result payload limits and the cap of 1,024 live inputs also apply;
these are count and serialized-size budgets, not a fixed RSS guarantee.
The input cap includes completed-but-unreconciled responsibility and admission
reservations. It is not a limit of 1,024 multi-input tasks. Snapshots expose live
input IDs/counts through the retained `active_task_*` field names, live group
IDs/counts through `active_batch_*`, and pending admission capacity separately
through `reserved_task_count` and `reserved_batch_count`.

The owner reserves all input IDs in a result batch before starting its operation.
A second result for a reserved ID is rejected. Each operation gets its reserved
execution state and immutable configuration, uses the existing engine protocol,
and returns its updated continuation/outcome to the owner. Only those reserved
IDs are merged back; an operation cannot overwrite another input's progress.
The actor retains occupied slots while operations are pending, including
completed inputs awaiting source reconciliation in either execution mode.
Dispatch snapshots omit busy input callbacks and omit a whole batch from the
batch view while one of its inputs is reserved. The in-process task driver also
keeps one worker assigned to a batch until its members settle. These reservations
do not implement a remote executor claim, lease, or transport protocol.

Admission has one exclusive discovery reservation. It snapshots all occupied
slots, reserves its requested capacity, reads pending demand, revalidates
selected candidate records, and installs ephemeral inputs in memory or appends
checkpointed creations before returning dispatchable tasks. Ready-queue pulls
instead claim already prepared ephemeral batches.
Other operations continue during those awaits. A concurrent schedule call during
this discovery returns an empty list and may poll again. The discovery snapshot
conservatively excludes slots released while it was running; the next scan can
find them. Concurrent result jobs never reconcile that admission snapshot or
reinstall its old executions. This keeps admission bounded without requiring
several simultaneous scans of the same pending index.

Concurrent operations may race on the same entity. Every write still uses the
record lifetime and storage version. A conflict or unknown acknowledgement causes
an authoritative reread and recomputation, never a blind retry of a replacement.
Successful peers stay applied. A result call attempts each mutation at most
three times before returning `Deferred`; the driver retains and resubmits the
original output. Captured resolver revisions, lifetime checks, original bounds,
and strict refresh coverage are unchanged. No cross-record transaction is
required by the public storage contract.

Checkpointed operations retain these durability dependencies:

1. Durable `TaskBatchCreated` with complete frozen membership before task
   dispatch, or legacy `TaskCreated` for the singleton API.
2. Durable target merges before advancing a resolver continuation or completion.
3. Durable `InputCompleted` before source reconciliation.
4. Durable source reconciliation before `Reconciled` and slot release.

An ambiguous journal append sets a shared terminal fence. Other operations check
that fence after awaited reads/writes and before further decisions. An already
issued CAS can finish, but its result cannot cause another completion, cursor
advance, or fresh retry after the fence is observed. A successful sibling never
clears the fence. Reopen reconstructs the surviving sequential journal prefix.
The journal remains append-only during execution and retains no historical index.

## Automatic read and write combining

`BatchedStore` and `BatchedJournal` wrap the backend traits. Their async single
write and explicit batch methods use bounded Tokio mailboxes and per-request
oneshot replies. One writer drains requests already available and calls the
inner backend's native batch primitive. There is no collection timer or wait
for a full batch. Native backend batching is what shares a SQLite commit or
journal sync; the portable sequential fallback remains correct.

`BatchedStore` also has a separate bounded point-read worker. It combines already
queued `get`/`multi_get` requests, routes independent replies and splits failed
or oversized groups at caller boundaries. Scans bypass combining. File storage
uses separate serialized write/point-read/scan connections, allowing those roles
to overlap; memory storage retains one private connection. See the
[read/write lane contracts](batching.md#storage-batches).

Physical batches respect the existing 256-item/8 MiB limits. A repeated entity
key starts another CAS batch in FIFO order: whole replacement states from
independent callers are never merged. Outcomes are sliced back to their callers
in request order, including conflicts and unknown results. A journal batch
returns each caller's own byte offsets. Any uncertain journal result fences
queued and future appends instead of guessing which prefix survived.

Acceptance transfers ownership to the actor or writer. Cancelling a caller's
reply does not cancel an accepted operation. Work not yet accepted can be
cancelled while waiting for capacity. `ConcurrentCoordinator::shutdown` closes
acceptance, drains accepted mailbox requests and I/O, and joins the owner.
Combiner `shutdown` methods likewise drain and release their writer's backend
references. Dropping the final sender also lets its writer drain. The caller must
await shutdown/close before reopening the file backend; an ordinary object drop
is not an async completion barrier. Backend calls that never return can still
prevent a graceful drain; production timeout and supervision policy is open.

## Scenario and measurement API

`BatchScenarioRunner` is the current four-task-worker profile. Select
`BatchCoordinatorMode::Concurrent { operations: N }` for this owner with storage
read/CAS and journal combiners, or `Sequential` for the original engine without automatic
cross-request combining. Both modes keep the same task packing, input order,
four worker slots, and zero callback delay. `BatchRunOptions` defaults to 32
inputs and 1 MiB per task. Its reports and preloaded/live-arrival APIs are
documented in [the task guide](multi-input-tasks.md#four-worker-experimental-profile).

The following example is the earlier singleton compatibility runner. Its
`RunOptions.parallelism` and optional worker delay are control settings,
independent of coordinator operation concurrency:

```rust
use ripple_views::{concurrent::ConcurrentOptions, scenario::*};

async fn run(backend: &dyn BackendFactory) -> ripple_views::Result<RunReport> {
    let fixture = commerce_scenario(64);
    let changes = fixture.changes.clone();
    let mut runner = ConcurrentScenarioRunner::open(backend, fixture,
        ConcurrentOptions { max_operations: 8, ..Default::default() }).await?;
    runner.ingest(changes).await?;
    let report = runner.run_with_options(100, RunOptions {
        parallelism: 16, result_batch: 16,
        ..Default::default()
    }).await?;
    runner.close().await?;
    Ok(report)
}
```

Both concurrent scenario profiles install the combiners. Direct users of
`ConcurrentCoordinator::open` can inject wrapped or raw backend handles; raw
handles retain correctness and omit automatic cross-request combining. Ingestion
uses a bounded number of producers. A separate result pump takes already-ready
worker results, forms explicit batches, and submits several operations while the
legacy driver awaits admission. Running callbacks, results waiting for application, and
deferred outputs share the worker invocation cap. A task's next resolver page
cannot start until its previous page settles.

`reconcile()` retries unreserved completed inputs. A deferred result can
be settled by that explicit pass. Worker clients retry the accepted submission
ID and receive an explicit completion response from the bounded
[receipt registry](worker-protocol.md), without a live-ID snapshot. Arbitrary
unknown IDs remain errors. `is_idle()` observes no live tasks, active operations, pending
mailbox requests, or pending durable demand; it is not a barrier against later
producers. Shutdown drains accepted operations, not all unscheduled demand.

Legacy `RunReport` values identify `coordinator_mode` and distinguish:

| Metric | Concurrent interpretation |
| --- | --- |
| `coordination_busy_seconds`, `coordinator_occupancy` | Time handling synchronous actor transitions, excluding waits for I/O; not OS CPU utilization |
| `coordination_operation_seconds` | Sum of overlapping operation intervals including I/O; can exceed elapsed time |
| `peak_coordination_operations` | Maximum active operation count during the drain interval |
| `coordination_queue_wait_seconds` | Sum of request send-to-owner-start waits, including mailbox backpressure |
| `result_wait` | Worker return to first result-pump submission |
| `result_apply` | First submission through durable acceptance, including actor queueing, backend waits, and deferred retries |
| `result_batch_apply` | Submitted batch-call durations; calls can overlap, so totals are not owner busy time |
| `worker_execution` | Resolver/materializer callback plus configured artificial latency |

Sequential occupancy includes awaited I/O and must not be compared directly with
concurrent owner occupancy. The sum of concurrent batch durations divided by
accepted inputs is an amortized operation duration, not serialized service cost.
Resetting actor metrics requires no active operations; the driver resets after
ingestion to measure the drain interval separately.

The legacy `backends` benchmark defaults to the concurrent profile. Set
`RIPPLE_BENCH_COORDINATOR=sequential` for the original owner and
`RIPPLE_BENCH_COORDINATION_PARALLELISM=4` to set the operation budget. Run separate
invocations with different integer budgets to vary it independently of
`RIPPLE_BENCH_PARALLELISM=1,2,4,8,16` (worker sweep). Preserve revision labels and
separate artifact files for each operation budget. Timing is preload-and-drain,
not continuous-arrival overload qualification. Both profiles keep fixture
sources and materialized documents in RAM; the file profile makes only the
coordination store and execution journal durable.

The current `task_batches` benchmark uses four sequential task workers and no
synthetic callback delay in every row. Its mode sweep varies the sequential
owner or actor operation budget without changing external worker capacity.
The [multi-input experiment](benchmarks/multi-input-four-workers/README.md)
records actual durable group sizes and per-input journal verification; its
numbers are separate from the singleton worker-delay controls above.

For a coordinator-only sweep, a fixed worker setting such as
`RIPPLE_BENCH_PARALLELISM=16` is supported. No one-worker speedup is computed when
that control is absent. The [doubling experiment](benchmarks/coordinator-doubling/README.md)
compares limits 1/2/4/8/16/32 across five repetitions and retains a separate
sequential-architecture control; limit one is not assumed to reproduce its performance.

The pending scan, SQLite lane queues/commits, journal writer, snapshot cloning,
and actor transitions can each limit throughput. A low actor busy fraction with
high result-application latency points to I/O/queueing rather than saturation of
short ownership decisions. Commit/sync counters indicate grouping, not device
latency attribution. Further tuning requires direct backend queue/service
instrumentation and representative contention, payload, and arrival patterns.

The [sustained mixed-source report](benchmarks/sustained-mixed/README.md)
supplies a repeated-update experiment with bounded open-loop ingress and an
independent publication-debt oracle. It identified first-fit starvation and
candidate revalidation read amplification. Admission now uses configurable
[round-robin or max-latency policies](scheduling.md); only the exclusive admission
job installs their volatile cursor state. Selected validation now avoids rereading
unused candidates. The [ephemeral ready-queue rerun](benchmarks/sustained-mixed/policy-comparison/ephemeral-ready-comparison.md)
measures fewer reads and lower publication latency, with more SQLite commits and
actor work. The historical report predates these changes and separates the
workload-specific validated rate from ingestion-only throughput and retains the
failing upper points; do not substitute an earlier preload drain number for
sustained capacity.

File-backed scenario factories retain an exclusive local journal handle for
ownership; only checkpointed execution reads/appends task history. Direct ephemeral
constructors require no journal and leave exclusion to the caller. All profiles
use one engine instance. The actor is concurrency within that owner, not distributed
ownership. Live promotion, remote claims/leases, dynamic reassignment,
snapshot/GC publication, source deletion ordering, and live configuration
migration remain outside the implemented profile.
