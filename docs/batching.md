# Explicit batching with a sequential coordinator

This stage groups work already visible to one serialized engine owner. It
reduces repeated coordination-store commits and journal synchronizations while
preserving the per-record CAS contract and the durability ordering in
[data-model.md](data-model.md). It does not introduce a concurrent coordinator,
an automatic background CAS writer queue, or a cross-record transaction
requirement for future backends. Those remain a separate stage.

The [prototype guide](prototype.md) describes the surrounding engine and scenario
framework. The [decision log](prototype-decisions.md) records the provisional
choices. A task still contains one frozen input; an explicit batch groups
operations on several such inputs without changing task identity or ownership.

## Storage batches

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
    task_id: "admitted-task-id".into(),
    covered_through: 100,
};
```

`TaskResult::Resolution { task_id, page }` carries one resolver page;
`TaskResult::Refresh { task_id, covered_through }` carries coverage already
established by publication or destination verification. Coverage remains a
trusted worker contract, not evidence created by batching.

`Engine::apply_results(&[TaskResult]) -> Result<Vec<ApplyResult>>` applies a
set of at most 256 distinct task results through the same serialized owner.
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
Duplicate task IDs, unknown or settled inputs, invalid pages/scopes, and invalid
protocol transitions are whole-call errors rather than storage deferrals.

The existing `apply_resolution_page` and `complete_refresh` methods remain
single-input entry points. Applications using explicit result batches must keep
deferred worker outputs until accepted or until recovery deliberately restarts
their restartable tasks. A durable completion whose entity reconciliation is
deferred does not need another source lookup, assembly, or publication. The
single-input methods report a deferred outcome as an error and stop immediately
on an uncertain mutation instead of making the explicit batch path's unknown
write retries.

`schedule` or another reconciliation pass may settle a previously deferred,
journal-backed completion. Before resubmitting that known deferred result,
check `has_task(task_id)`; absence means that deferred input has already settled.
This check does not make an arbitrary unknown task ID a successful result. The
scenario driver keeps this distinction and acknowledges only previously
attempted deferred inputs through that path.

The ordering remains:

1. `schedule` journals grouped `TaskCreated` records before returning work for
   dispatch. Every input retains its own frozen metadata, original bounds,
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

## Scenario driver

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

The coordinator applies one explicit result batch at a time. Deferred results
remain in its bounded ready queue and their task IDs remain in-flight, blocking
worker redispatch. A retry submits their original pages/coverage while the engine
rereads current coordination records. Running workers, completed results, and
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

The step budget still bounds a scenario that repeatedly defers. It fails with
the latest deferred reason instead of claiming convergence. The driver does not
add an automatic backend writer, timer-based collection, or a new retry backoff
policy.

## Metrics and comparison controls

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

`RIPPLE_BENCH_RESULT_BATCH` controls the benchmark result cap and defaults to 16.
`RIPPLE_BENCH_REVISION` labels saved rows; it defaults to `explicit-batching`.
Keep all workload, worker-delay, and parallelism settings identical when
comparing controls. Preserve earlier baseline artifacts. A fresh pre-batching
control using the sequential, index-free journal separates journal-index removal
from explicit batching; a result-size-one run helps isolate ready-result grouping
but still includes other explicit batching changes such as task admission.

This document records protocols and comparison controls, not benchmark results.
See [the validation record](validation.md) for runs actually performed. A
concurrent coordinator actor or automatic CAS writer queue would introduce
additional ordering and cancellation questions and remains deferred to the next
stage.
