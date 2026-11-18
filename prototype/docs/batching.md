# Storage and result batching

Default **ephemeral** task execution uses no task journal. The journal-specific
barriers below apply to explicit **checkpointed** execution. Both modes retain
target/publication-before-source-reconciliation and per-record CAS; see
[execution modes](task-execution.md) for the current contracts.

Explicit batching reduces repeated coordination-store commits and journal
synchronizations while preserving the per-record CAS contract and durability ordering in
[data-model.md](data-model.md). The same primitives support the sequential engine
and the implemented [concurrent coordinator and automatic write combiners](concurrency.md).
They introduce no cross-record transaction requirement for future backends.

The [prototype guide](prototype.md) describes the surrounding engine and scenario
framework. The [decision log](prototype-decisions.md) records the provisional
choices. Three different groupings now coexist:

- A `TaskBatch` owns compatible frozen inputs, journals creation in checkpointed mode,
  and preserves each input's progress and completion. This is the current
  [worker-task API](multi-input-tasks.md), not just a transport optimization.
- An explicit CAS or journal append batch shares backend call/commit costs.
  Journal appends can contain several independent complete event frames.
- A result batch applies ready per-input worker answers together. Its members
  retain their input IDs and may come from one or several admitted tasks.

The legacy `Task` type remains the input snapshot; old singleton APIs treat one
such input as a task. Combining backend calls alone does not turn those legacy
singletons into a durable multi-input task.

## Storage batches

`BatchedStore` has independent bounded read and CAS-write mailboxes/workers.
Both collect only requests already waiting, with no batch-fill delay. Reads use
`get`/`multi_get`; writes retain the existing independent version-CAS outcomes.
Scans bypass both combiners. With file-backed SQLite the routes are:

```mermaid
flowchart LR
    C[Callers] --> W[CAS write combiner]
    C --> R[Point-read combiner]
    C --> S[Scans: no batching]
    W --> WC[One write connection]
    R --> RC[One point-read connection]
    S --> SC[One scan connection]
```

Each connection is separately serialized; the three roles can overlap in WAL
mode. Initialization, conditional deletion and schema changes also use the write
connection, but are not coalesced into CAS requests. Full and pending scans share
the scan connection. Auxiliary connections are read-only/query-only and are
opened after schema migration commits. There is no cross-lane total ordering:
await a write's durable reply before issuing a dependent authoritative read.
Overlapping reads may observe the earlier committed version. CAS guards remain
responsible for races between reading and writing.

The point-read worker combines scalar and bulk requests up to 256 keys/8 MiB of
encoded keys, preserving duplicates, missing records, caller order and response
offsets. It does not cache or promise a cross-key/cross-caller snapshot. On a
merged backend error, malformed result or oversized response it splits at caller
boundaries and rereads; healthy sibling callers can succeed independently. A
single oversized bulk request still returns `ReadBatchTooLarge`; a scalar `get`
whose key or response exceeds bulk limits retains its existing semantics and
executes alone. Errors
are never converted into missing records. Queue capacity is per read/write lane;
inputs are cloned only after queue acceptance. Caller cancellation does not
misroute sibling responses. Flush/shutdown drain the accepted queues, without
creating a transaction or snapshot across lanes. Scans bypass those barriers.

`BatchedStore::new` always enables both combiners. `SqliteStore::open` and
`SqliteFileBackend::new` always use separated file connections. The temporary
shared-connection and direct-read experiment switches have been removed.
The private in-memory database aliases all roles to one connection; opening
separate ordinary memory connections would create different databases.

Optional SQLite timings retain aggregate counters and add `by_lane` write,
point-read and scan executor/connection/operation spans. Aggregate operation time
now sums work across concurrent connections and can exceed elapsed wall time.
Commit spans remain inside write-operation spans, not additional CPU/device time.

`CoordinationStore::compare_and_set_batch(&[CasWrite])` returns one `CasOutcome`
per request, in input order. Each `CasWrite` contains the expected optional
lifetime/version and the complete replacement `EntityState`:

| Outcome | Required interpretation |
| --- | --- |
| `Applied` | This record's replacement is known durable |
| `Conflict` | Its expected identity/version did not match; reread before computing another mutation |
| `Unknown(error)` | This record may have committed; reread authoritatively before deciding what remains |

A successful sibling is not rolled back merely because another item conflicts
or fails. The portable contract requires atomicity only within one entity
record. An adapter implementing only the existing single-record methods can use
the default batch method, which validates the request and calls each CAS in
sequence. Native batch support is an optimization, not a new backend
qualification requirement.

The native SQLite adapter performs the bounded set of independent conditional
statements in one local transaction. This shares the commit cost while retaining
per-item outcomes. A failed item can coexist with applied siblings when SQLite
keeps the transaction valid. If an error aborts the transaction or the adapter
cannot confirm the final commit, it returns uncertain outcomes rather than
claiming durability. Entity payload, version, and pending-index membership are
still updated together by each conditional statement.

CAS requests contain at most 256 items and 8 MiB of serialized `CasWrite` values,
including expected tokens and replacements. A request cannot repeat an entity;
the engine combines compatible changes for the same entity within each bounded
mutation phase before writing.
Request-level limits are checked before effects. Invalid individual versions
are reported per item by the native adapter. Unknown outcomes can conservatively
represent failures known not to have committed; callers must use the same safe
reread procedure rather than infer absence from the error category.

## Journal batches

`Journal::append_batch(&[JournalEntry])` appends ordered complete records and
returns their physical byte offsets in input order. Its portable fallback calls
single append methods sequentially. The native file adapter encodes and
validates the complete request, holds one writer lock, writes the individual
RVJ1 frames, and calls `sync_all` once. The memory adapter uses the same frames
and physical cursors without a file synchronization cost.

The limit is 256 entries and 8 MiB of summed serialized JSON payloads. Bounded
per-frame headers are additional. Empty batches have no write or sync effect.
Count and byte rejection happens before the first frame is written. There is no
atomic batch envelope and no new frame format: a failed or interrupted append
can leave any complete prefix followed by an incomplete trailing frame.

An uncertain journal result stops fresh engine decisions. Reopen validates the
surviving complete prefix, repairs an incomplete tail, and reconstructs execution
before proceeding. Never blindly resend the batch or reinterpret its error as
rollback. The exclusive writer generates fresh task/entry identities; the
journal does not build historical lookup or deduplication indexes.

## Engine result batches

Workers return a reusable `TaskResult`:

```rust
use ripple_views::engine::TaskResult;

let refresh = TaskResult::Refresh {
    task_id: "admitted-input-id".into(),
    covered_through: 100,
};
```

`TaskResult::Resolution { task_id, page }` carries one resolver page;
`TaskResult::Refresh { task_id, covered_through }` carries coverage already
established by publication or destination verification. Coverage remains a
trusted worker contract, not evidence created by batching.
The retained field name `task_id` addresses the frozen input's `Task.id`, not its
containing `TaskBatch.id`. Completion and reconciliation records use that same
input identity.

`Engine::apply_results(&[TaskResult]) -> Result<Vec<ApplyResult>>` applies a
set of at most 256 distinct input results through the same serialized owner.
All inputs are validated before effects. Each resolver page retains its existing
1,024-target and 8 MiB limits. On a successful call,
outcomes correspond to inputs in the original order:

| Outcome | Caller action |
| --- | --- |
| `Applied { finished: false }` | The page is durably applied and its continuation advanced; the next page may now be requested |
| `Applied { finished: true }` | Exhaustion or refresh completion is durably reconciled; release this invocation and input slot |
| `Deferred { reason }` | Retain this original result and resubmit when its reason is resolved; do not rerun the worker or request its next page |

The engine reads current records, groups mutations by entity, and submits bounded
CAS requests. Conflicts or uncertain writes are recomputed from fresh reads;
an old replacement is never blindly retried. A mutation gets at most three
attempts per call before remaining deferred. Target deltas are grouped in
phases of at most 256 deltas and 8 MiB before bounded serialized CAS requests;
large valid pages can require several phases. Shared target writes can serve
multiple result inputs, but each input advances only after all its own target
merges are known durable. Successful independent siblings can settle while
others remain deferred. A whole-call error is different from a deferred item;
in particular, journal uncertainty requires stopping and reopening the engine.
Duplicate input IDs, unknown or settled inputs, invalid pages/scopes, and invalid
protocol transitions are whole-call errors rather than storage deferrals.

The existing `apply_resolution_page` and `complete_refresh` methods remain
single-input entry points. Applications using explicit result batches must keep
deferred worker outputs until accepted or until recovery deliberately restarts
their ephemeral tasks. A durable completion whose entity reconciliation is
deferred does not need another source lookup, assembly, or publication. The
single-input methods report a deferred outcome as an error and stop immediately
on an uncertain mutation instead of making the explicit batch path's unknown
write retries.

`schedule` or another reconciliation pass may settle a previously deferred
completion. Low-level coordinator callers can check `has_task(task_id)` for a
known previously attempted result; arbitrary unknown IDs remain errors. Worker
drivers use the [submission protocol](worker-protocol.md) instead: the coordinator
retains the accepted answer and explicitly acknowledges settlement on receipt
retry. Workers never inspect live IDs or infer completion from absence.

The checkpointed ordering is:

1. `schedule_batches` journals `TaskBatchCreated` with full frozen membership
   before returning a task for dispatch. Legacy `schedule` journals singleton
   `TaskCreated` records. Every input retains its own metadata, original bounds,
   subscription scope, resolver/definition contract, revision, and lifetime.
2. Resolver target merges become durable before advancing that input's cursor
   or journaling its exhaustion. Partial success repeats merges instead of
   skipping the failed target.
3. Verified refresh coverage or resolver exhaustion is journaled before any
   corresponding source-record completion reconciliation.
4. Reconciliation rereads current state and applies lifetime/revision checks or
   monotonic coverage merging. Grouping never permits an older completion to
   erase newer demand, and coverage equality still leaves a change pending.
5. A `Reconciled` marker follows durable entity reconciliation before the slot
   is released. A crash can repeat reconciliation safely.

These steps use separate coordination-store and journal commits. A crash between
them may repeat work; batching does not promise exactly-once execution or an
atomic multi-entity output snapshot.

## Current task driver and legacy result collection

The current `BatchScenarioRunner` reserves four task-worker slots and executes
each task's inputs sequentially with zero mocked processing time. One pass
produces a page or materialization result for each still-unfinished input, then
submits those ready results together. Deferred answers remain in coordinator-owned
receipts, and the worker polls its submission IDs for explicit acknowledgements;
accepted nonfinal inputs alone get another callback. Successful final inputs
are removed independently, while the worker slot remains until every member
settles. The sequential mode uses explicit native backend batches; concurrent
mode additionally installs the actor and async write combiners. Both use the
same task selection and four-worker capacity. See
[multi-input-tasks.md](multi-input-tasks.md) for its options and reports.

The following `RunOptions` behavior belongs to the older singleton
`ScenarioRunner` control rather than that four-task-worker profile.

`RunOptions.result_batch` defaults to 16 and must be within `1..=256`. The driver
waits for a first worker result only when it has no deferred result to retry,
then calls `try_join_next` to drain additional results already ready. It adds no
collection delay and never waits for a full batch. This makes a size of one a
useful control while allowing shared commits when workers finish together.
Collection also observes an approximately 8 MiB result-size budget using target
identity/metadata, cursor, and task overhead estimates. One first result is
always allowed so a valid maximum-size page can progress; this estimate is
separate from the exact serialized byte limits enforced by storage/journal
requests and from each page's validation limit.

The sequential coordinator applies one explicit result batch at a time. Deferred
submission IDs remain in the driver's bounded ready queue and their inputs stay
assigned, blocking worker redispatch. A retry asks the coordinator to apply its
retained original answers while rereading current records. Running workers, completed results, and
deferred inputs share the configured invocation-capacity accounting; paging
cannot overlap an input's previous invocation.
Ready and deferred results share a FIFO: after a deferred attempt it goes to
the back, and newly ready workers are collected before selecting the next batch.
A persistently conflicting input cannot monopolize a size-one batch. Admission
counts all engine executions, including journal-completed but unreconciled
inputs; `tasks()` alone is only a dispatch view and cannot enforce that cap.

```rust
use ripple_views::scenario::{RunOptions, ScenarioRunner};

async fn drain(runner: &mut ScenarioRunner) -> ripple_views::Result<()> {
    let report = runner.run_with_options(100, RunOptions {
        parallelism: 16,
        result_batch: 16,
        ..RunOptions::default()
    }).await?;
    assert!(report.max_result_batch <= 16);
    Ok(())
}
```

The step budget still bounds a scenario that repeatedly defers. It reports pending
submission status instead of claiming convergence. The driver does not
install automatic backend writers or a new retry backoff policy. The concurrent
scenario profile does install the combiners; neither profile waits on a
timer to collect a full write batch.

## Metrics and comparison controls

The following `RunReport` definitions describe the legacy sequential control;
the current task runner has a separate `BatchRunReport`, and the
[concurrent owner metrics](concurrency.md#scenario-and-measurement-api) distinguish
overlapping operation time from short ownership transitions.

`result_apply` measures each accepted invocation from its first application
attempt until settlement, including deferred retries. Inputs sharing a batch
overlap in that interval. Its summed duration is not coordinator busy time.
`result_batch_apply` measures actual serialized calls, including calls returning
deferred outcomes. `amortized_result_apply_ms` divides the total batch-call time
by the number of accepted invocations, counting a page or materialization once
when it settles. It is an amortized service cost, not a latency percentile.

Reports also include `application_batches`, `result_application_attempts`,
`max_result_batch`, `average_result_batch_size`, and
`deferred_result_attempts`. Repeated attempts can make average batch membership
different from the number of distinct completed invocations. Read these beside
dispatch/result wait, worker utilization, coordinator occupancy, and wall time.
Occupancy still includes awaited I/O rather than measuring CPU utilization.

Backend factories may provide `BackendDiagnostics` through optional handles.
The supplied profiles expose known applied SQLite CAS writes and known committed
CAS transactions containing writes. These counters exclude configuration,
migration, deletion, and uncertain commits; they are not SQLite or filesystem
fsync counts. File-journal diagnostics count validated nonempty append attempts,
successfully synchronized entries, and attempted append `sync_all` calls,
including a failed sync call. They are shared by clones, reset on open, and
exclude startup or tail-repair synchronization. The memory profile reports zero
physical journal syncs, with file-specific append counters absent. Optional
diagnostics do not extend the backend correctness traits.

For the legacy `backends` benchmark, `RIPPLE_BENCH_RESULT_BATCH` controls the
result cap and defaults to 16. `RIPPLE_BENCH_REVISION` labels saved rows; its
current default is `concurrent-coordinator`.
Keep all workload, worker-delay, and parallelism settings identical when
comparing controls. Preserve earlier baseline artifacts. A fresh pre-batching
control using the sequential, index-free journal separates journal-index removal
from explicit batching; a result-size-one run helps isolate ready-result grouping
but still includes other explicit batching changes such as task admission.
The current `task_batches` benchmark instead varies durable task input/byte
limits with four sequential workers and zero injected callback delay. Its
[saved experiment](benchmarks/multi-input-four-workers/README.md) is a separate
comparison; earlier singleton-delay results are not its baseline.

This document records protocols and comparison controls, not benchmark results.
See [the validation record](validation.md) for runs actually performed. A
concurrent coordinator actor and automatic writer queues are now implemented;
their ordering, ownership, cancellation, and measurement rules are in
[concurrency.md](concurrency.md).
The [sustained mixed-source report](benchmarks/sustained-mixed/README.md)
documents unresolved first-fit class starvation and selection revalidation read
amplification. Commit sharing does not by itself fix either selection policy.
