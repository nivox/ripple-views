# Single-instance engine prototype

The default execution mode is **ephemeral**: task state is memory-only and durable
entity demand drives recovery with fresh task identities. Explicit **checkpointed**
constructors journal creation, applied-page continuations, completion and settlement.
[Task execution modes](task-execution.md) defines APIs, barriers and mode-switching
limits. The journal-specific protocol and historical experiments below describe
checkpointed controls, not task-journal traffic in default scenario runs.

The Rust library implements durable demand with ephemeral or checkpointed execution
of [the system design](design.md) and [data model](data-model.md). Its initial
deployment is one engine process, one logical partition, SQLite coordination
storage, and a local append-only journal. It is a prototype for exercising
correctness boundaries and comparing backend implementations, not qualification
of the full distributed design.

The implementation choices and items needing review are recorded in the
[prototype decision log](prototype-decisions.md). These choices scope the
prototype; they do not remove the broader contracts or unresolved boundaries
from the other authoritative documents.

[Explicit batching](batching.md) defines the storage, journal, and worker-result
protocols. [Concurrent coordination](concurrency.md) adds bounded overlapping
operations and automatic write combiners while retaining the sequential profile
for comparison.
The [multi-input task API](multi-input-tasks.md) implements compatible
entity groups with per-input progress. Its `BatchScenarioRunner` fixes four
worker slots and sequential callbacks with zero simulated delay. The original
singleton APIs and examples below remain usable for compatibility and controls.

| Profile | Worker unit and execution | Coordination |
| --- | --- | --- |
| `BatchScenarioRunner` | Durable `TaskBatch`; four task workers, each processing frozen inputs sequentially, zero injected delay | Selectable sequential `Engine` or concurrent actor with write combiners |
| `ScenarioRunner` | Legacy singleton inputs; configurable worker count and optional synthetic delay | Sequential `Engine` |
| `ConcurrentScenarioRunner` | Legacy singleton inputs; configurable worker count and optional synthetic delay | Concurrent actor with write combiners |

The current task experiment uses the first profile. The configurable singleton
profiles remain controls; their earlier worker-delay settings do not describe
the current four-worker experiment. The [sustained mixed-source report](benchmarks/sustained-mixed/README.md)
records the separate repeated-update load test and its unresolved selection
fairness and read-amplification findings.

## Components and execution

| Component | Implementation | Responsibility |
| --- | --- | --- |
| Coordination storage | `CoordinationStore`, `SqliteStore` | Authoritative demand, routing metadata, record lifetimes/revisions, and proven coverage |
| Task entity storage | `TaskStore`, optional `Journal`/`FileJournal` | Private execution state, checkpoint transitions and replay; frozen inputs, outcomes, and settlement markers |
| Ingestion and entity mutations | `IngestionController` | Shared ingress/propagated demand merges, source CAS retries and guarded coverage/revision settlement |
| Scheduler | `Scheduler`, internal `AdmissionPolicy` | Discovery, eligibility, authoritative validation and compatible admission plans |
| Impact lookup | `ImpactResolver` | One bounded relationship page using an opaque continuation |
| Output assembly | `Materializer` | Fetch contributing source data and publish or verify ordered output before returning coverage |
| Task lifecycle | `TaskController`, `WorkerSession`, `ReadyQueue` | Admission installation, worker assignments/receipts, target-before-progress and source-settlement ordering |
| Public sequential facade | `Engine` | Compatible API delegating to the composed task controller |
| Concurrent owner | `ConcurrentCoordinator`, `CoordinatorHandle` | Short serialized reservations with bounded overlapping I/O operations |
| Read/write combining | `BatchedStore`, `BatchedJournal` | Independent point-read/CAS queues, journal batches and per-caller replies |
| Scenario framework | `BackendFactory`, `Scenario`, scenario runners, `FixtureWorkers` | Reusable inputs, explicit source freshness, controlled execution, and inspectable outputs |

`Engine` mutating methods require `&mut self`; this API remains the sequential
profile. The [component map](component-map.md) defines implementation ownership
and exact internal interfaces. `ConcurrentCoordinator` serializes reservations while independent
ingestion and result operations perform I/O concurrently. Blocking SQLite and journal I/O
run on Tokio's blocking pool. Worker traits are asynchronous and independent of
the storage adapters. The scenario driver runs a configurable number of workers
through a Tokio `JoinSet`. `ScenarioRunner` applies results serially;
`ConcurrentScenarioRunner` submits batches concurrently through its result pump.
Both permit at most one outstanding invocation per task, so a
resolver's next page starts only after the previous page's targets are durable.
In those legacy APIs `Task` is the frozen input. In the current API a
`TaskBatch { id, inputs: Vec<Task> }` is the durable worker task, with independent
input identities and progress. The four-worker driver owns each batch until all
its inputs settle; it does not create an extra worker lane for each input.

The explicit phases are:

1. `ingest(change)` merges original change bounds, routing evidence, relevant
   resolver subscriptions, and direct refresh demand using record CAS. Return
   success only after the required state commit.
2. `schedule_batches(now, max_batches, max_inputs, max_bytes)` packs eligible
   compatible inputs and installs their execution state. Checkpointed execution
   appends `TaskBatchCreated` before dispatch; ephemeral execution uses memory.
   No timer waits for a full batch. The legacy `schedule(now, limit)` uses
   singleton inputs and journals `TaskCreated` only in checkpointed mode.
3. `batches()` exposes unfinished inputs under stable batch IDs; `tasks()` is
   the flat legacy input view. A resolver receives one input and
   `continuation(input_id)`. `apply_resolution_page` validates the page and commits
   every target's demand before advancing the in-memory cursor. The final page
   records resolver exhaustion in memory or the checkpointed journal.
4. A materializer publishes or verifies its destination, then
   `complete_refresh(task_id, covered_through)` records the reported outcome.
5. `reconcile()` applies outcomes to current entity records by guarded CAS and
   releases settled input slots. Checkpointed execution journals completion
   before CAS and `Reconciled` before release; ephemeral outcomes remain in
   memory until CAS settles. Completion methods invoke reconciliation themselves.

Checkpointed scheduling APIs commit creations before dispatch; ephemeral APIs install memory-only tasks. `apply_results` accepts
explicit `TaskResult::Resolution` and `TaskResult::Refresh` inputs and returns
ordered per-input `Applied { finished }` or `Deferred { reason }` outcomes.
Retain and resubmit a deferred result while the engine recomputes from fresh
coordination reads; rerunning the worker is unnecessary. Successful siblings can
settle independently. Checkpointed completion journaling precedes reconciliation,
and every resolver target must be durable before its source cursor advances.
The result field named `task_id` addresses `Task.id`, the input identity, rather
than `TaskBatch.id`. `InputCompleted` and `Reconciled` also remain per input.

Task creation never changes a pending revision or attaches execution state to an
entity. Exact duplicates do not advance an already-pending resolver revision;
changed routing evidence, bounds, or subscription scope do. Reopening cleared
resolver demand always advances its revision. A completion with an older
revision or record lifetime cannot erase newer demand.

Refresh coverage merges monotonically against current bounds, including changes
arriving after task creation. Coverage must be strictly greater than the latest
outstanding timestamp to clear demand. Equality leaves work pending. Each
materializer must derive coverage from its least fresh required input, including
relationship pages and confirmed absence, as specified in [the design](design.md).

An input's eligibility is
`min(latest + stability_period, earliest + max_latency)`. Resolver work has no
stability delay. Direct, cache-disabled admission uses rotating bounded keyset scans over
pending records; it is
not the globally deadline-aware, project-fair scheduler described for the full
system. An empty `schedule` result is not a quiescence guarantee. `is_idle()`
accounts for admitted work and probes the authoritative pending-demand index.
The [configurable admission policies](scheduling.md) now provide round robin
(default) and greatest outstanding age (max latency), shared by both scheduling
APIs and both coordinators. Selection is local to the bounded discovery window.
The previous first-fit selector's starvation is recorded in the historical
[sustained-load analysis](benchmarks/sustained-mixed/README.md#outstanding-bottlenecks-and-recommended-order).
Those measurements do not qualify the new policies. The subsequent
[policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md)
records their per-change publication latency at 150 changes/s, with one
five-minute run each; it does not establish a production latency bound.
Ready queues can opt into a bounded [oldest-known storage cache
profile](storage-cache-profiles.md), excluding locally occupied work and repairing
observations through independent population passes. Selected candidate entities
are authoritatively refreshed before admission. Direct engines can opt in to the
same profile; caching is disabled by default and authoritative idle checks always
bypass it. These optimizations do
not establish a global scheduling or capacity guarantee.

## Backend contracts and recovery

`CoordinationStore` requires authoritative reads, conditional creation,
lifetime-and-version CAS, conditional deletion, bounded ordered record scans,
and complete pending-demand discovery through `scan_pending`.
Failure must not be returned as absence. File SQLite uses separately serialized
write, point-read and scan connections, checks WAL and `synchronous=FULL` for
writes, and commits entity
mutations separately from journal writes. Records are JSON payloads indexed by
full serialized identity. A `pending` flag is updated in the same SQL statement
as every entity CAS, and a partial index contains only keys with `pending=1`.
Deletion removes its index membership atomically. Discovery therefore does not
scan settled history, and the engine revalidates each candidate before freezing
it. SQLite schema version 1 migrates to version 2 in one transaction, computing
the flag from existing JSON records in bounded 128-record pages. Invalid records
fail and roll back migration. The memory profile retains one shared SQLite
connection and loses all state on process loss.
The [read/write combiners](batching.md#storage-batches) batch point reads and CAS
writes outside SQLite; scans are not batched. The shared file-connection mode
remains an explicit control. Read-only auxiliary connections do not retain
transactions between requests, so later reads can see newly committed writes.

`compare_and_set_batch` preserves independent per-record conditional writes and
ordered `Applied`, `Conflict`, or `Unknown` outcomes. Its default implementation
uses existing single-record methods, so another backend needs no cross-record
transaction. SQLite natively groups the statements into a local commit as an
optimization. Requests have at most 256 distinct entities and 8 MiB of serialized
`CasWrite` values; uncertain outcomes require fresh reads. See
[the batching contract](batching.md#storage-batches) for partial success semantics.

The single-instance `Journal` contract is an exclusive append stream with bounded
sequential replay. `append` returns the physical byte offset of its complete
frame. `read(from, limit)` starts at zero or a known frame boundary and returns
`JournalPage { entries, next_offset }`; feed that offset into the next read.
`len()` is a scalar count of physical records for diagnostics, not a seek cursor.
The `replay()` convenience method collects all pages and is intended only for
small diagnostic/test histories; engine recovery discards consumed pages.
The file adapter holds an exclusive OS lock for its lifetime. Each frame contains
a format marker, payload length, header checksum, payload checksum, and JSON
payload. File and parent-directory synchronization protect journal creation;
append acknowledgement follows file synchronization. Startup truncates only an
incomplete final frame. Complete invalid headers, checksums, or JSON fail closed.
The file adapter retains only its file handle, committed end offset, record
count, health status, and fixed-size append counters. There is no journal lookup
or deduplication index.
Reads advance using frame lengths and obey both the requested entry count and an
8 MiB returned-payload budget. For the current API, file open performs one
bounded sequential validation/counting pass and engine startup performs a second
bounded sequential reconstruction pass. This preserves fail-closed file-open
validation; neither pass constructs historical lookup state.

`append_batch` writes bounded independent RVJ1 frames and returns their physical
offsets. The native file path shares one writer lock and append synchronization
across up to 256 records and 8 MiB of JSON payloads; headers are additional.
Validation precedes effects, and empty batches perform no sync. It is not an
atomic envelope: failure may leave a complete prefix. The engine stops and
reopens after journal uncertainty instead of blindly retrying a batch.

Startup validates immutable configuration and the database identity recorded in
the journal. An existing journal cannot be paired with a different database or
configuration. Replay reads at most 64 entries per page, also subject to the
adapter byte budget, and reconstructs unfinished tasks and occupied input slots,
then reconciles completed outcomes before serving new work. Unfinished resolver
inputs restart from their frozen creation snapshot and first page; intermediate
progress is deliberately volatile. Repeated target application can cause extra
work but cannot advance past an unapplied page. Recovery rejects duplicate live
task/input IDs, occupied work slots, and invalid transitions. Writers generate fresh
UUID batch, input, and entry identities; the adapter does not maintain a global history
of retired identities to check or deduplicate arbitrary ID reuse. Consumed
settled payloads and IDs do not accumulate in the recovered engine's heap.

Without snapshots, retained journal size and startup work still grow with
history. Live execution and bounded page/frame buffers determine the journal
recovery working set independently of settled-history length. There are no
temporary historical indices to build or retain. The explicit `MemoryJournal`
comparison profile retains framed journal bytes in RAM with the same physical
cursor and append semantics. Scenario source/output fixtures also use memory
proportional to their supplied data.

A failed journal transition requires reopening before fresh decisions.
Cancelling a sequential `Engine` future during its journal await also fails it
closed. In the actor and writer queues, cancellation of a reply cannot cancel
an already accepted operation: that work drains and installs its outcome.
Actual journal uncertainty sets the shared terminal fence across concurrent
operations. An already issued CAS can finish, but cannot authorize another
transition or retry after the fence is observed.
An append can have committed even when its acknowledgement was
lost; reopening resolves this from the surviving sequential journal prefix.
An append is not an idempotent historical-ID lookup operation: callers must never
blindly repeat one whose result is unknown. If a creation survived, recovery
restores its input; otherwise durable entity demand is still discoverable. If a
completion survived, recovery reconciles it; otherwise unfinished execution may
repeat. Thus the local profile handles ambiguity without arbitrary historical
append retries or lookup. Other worker or storage errors
leave the obligation discoverable. The caller chooses when to retry; automatic
backoff is not included. A partially applied resolver page is retried before its
continuation advances.

`SqliteFileBackend` acquires the journal lock before opening coordination state.
Callers constructing adapters themselves must preserve one engine owner and pair
the correct files. Cloning handles does not authorize an additional scheduler.
File durability covers local committed-state restart under the documented storage
assumptions; it does not cover permanent host or disk loss.

## Current scenario framework

Use `BatchScenarioRunner` for multi-input tasks with the fixed
four-worker, sequential-callback, zero-simulated-delay profile:

```rust
use ripple_views::scenario::*;

async fn commerce_tasks(backend: &dyn BackendFactory) -> ripple_views::Result<()> {
    let fixture = commerce_scenario(64);
    let changes = fixture.changes.clone();
    let mut runner = BatchScenarioRunner::open(backend, fixture,
        BatchCoordinatorMode::Concurrent { operations: 4 }).await?;
    runner.ingest(changes, 16).await?;
    let report = runner.run_with_options(BatchRunOptions {
        max_inputs_per_task: 32,
        ..Default::default()
    }).await?;
    assert_eq!(report.completed_inputs, 256);
    assert_eq!(runner.workers.outputs().await.len(), 128);
    assert!(report.worker_peak <= 4 && report.entity_execution_peak <= 4);
    runner.close().await?;
    Ok(())
}
```

Select `BatchCoordinatorMode::Sequential` to keep task packing and worker
capacity identical while serializing coordination through the original engine.
`run_with_arrivals` overlaps bounded producers with execution; its finite offered
schedule is distinct from the sustained repeated-update generator. The
[multi-input task guide](multi-input-tasks.md) explains batching limits,
per-input recovery, reports, and the two workload forms.

## Legacy singleton scenario APIs

The examples below use the sequential `ScenarioRunner`. Use
`ConcurrentScenarioRunner` for overlapping coordinator I/O and automatic write
combining; its options and ownership rules are in [concurrency.md](concurrency.md).

`Scenario::new(configuration)` accepts changes, relationships, source documents,
and assembly input lists through builder methods or public fields. A relationship
fixture is keyed by rule ID and full source reference; its targets include their
own routing metadata. An assembly fixture is keyed by subscription ID and output
reference and lists all contributing source references. This makes lookup and
materialization independently controllable without embedding source business
data in the engine.

Each fixture source carries a JSON value and an explicit freshness boundary.
`FixtureWorkers` computes the minimum boundary, publishes the assembled values,
and retains the output with the greatest coverage in its subscription/definition
namespace. Missing relationship or assembly fixtures, missing source inputs, and
empty freshness evidence are errors. An explicitly empty relationship list means
successful traversal exhaustion. These fixture semantics are a test model, not a
general source API or deletion protocol.

The commerce generator builds Price → Variant → Product relationships, independent
Price and Product subscriptions, and Product assemblies reading their original
Product, Variant, and Price sources. A basic integration test is:

```rust
use ripple_views::scenario::{commerce_scenario, ScenarioRunner, SqliteFileBackend};

#[tokio::test]
async fn commerce_converges() -> ripple_views::Result<()> {
    let directory = tempfile::tempdir()?;
    let scenario = commerce_scenario(100);
    let changes = scenario.changes.clone();
    let backend = SqliteFileBackend::new(directory.path());
    let mut runner = ScenarioRunner::open(&backend, scenario).await?;
    runner.ingest(changes).await?;
    let report = runner.run_until_idle(100, 1_000).await?;
    assert_eq!(runner.workers.outputs().await.len(), 200);
    assert!(runner.engine.is_idle().await?);
    assert!(report.materializations >= 200);
    Ok(())
}
```

Opening a runner does not ingest `scenario.changes` automatically. This allows
tests to interleave batches, schedule inputs, modify source freshness, and submit
worker results in a chosen order. For example, to stop after one resolver page:

```rust
use ripple_views::{ImpactResolver, WorkKind};

async fn apply_one_page(
    runner: &mut ripple_views::scenario::ScenarioRunner,
) -> ripple_views::Result<()> {
    runner.engine.schedule(100, 16).await?;
    if let Some(task) = runner.engine.tasks().into_iter()
        .find(|task| matches!(task.kind, WorkKind::Resolve { .. }))
    {
        let cursor = runner.engine.continuation(&task.id);
        let page = runner.workers.resolve(&task, cursor.as_deref()).await?;
        runner.engine.apply_resolution_page(&task.id, page).await?;
    }
    Ok(())
}
```

`run_with_options(now, options)` uses a fixed logical time and configurable
worker concurrency, admission batch size, total admitted-task cap, coordinator
step budget, and optional simulated worker delay:

```rust
use ripple_views::scenario::{RunOptions, ScenarioRunner};
use std::time::Duration;

async fn run_concurrently(runner: &mut ScenarioRunner) -> ripple_views::Result<()> {
    let report = runner.run_with_options(100, RunOptions {
        parallelism: 4,
        admission_batch: 128,
        result_batch: 16,
        max_admitted_tasks: 128,
        max_steps: 10_000,
        worker_delay: Duration::from_millis(10),
    }).await?;
    assert!(report.peak_worker_concurrency <= 4);
    assert!(report.peak_result_backlog <= 4);
    Ok(())
}
```

Defaults are one worker, admission batches and admitted-task capacity of 128,
a result-batch cap of 16, 100,000 coordinator steps, and no simulated delay.
Validation requires positive budgets,
`parallelism <= max_admitted_tasks <= 1024`, and `result_batch <= 256`.
The coordinator takes a first available result or retained deferred input, then
drains only already-ready workers with `try_join_next` up to that cap. It adds no
collection delay or full-batch barrier. An approximately 8 MiB estimated result
budget also limits collection, allowing one first maximum-size page to progress.
Completed and deferred results retain
their in-flight slots, bounding running/ready/deferred invocation count by
parallelism and preventing worker redispatch while a result awaits acceptance.
The coordinator applies one result batch at a time and retries original deferred
outputs from fresh coordination reads. Paginated tasks never overlap their own invocations. An error
aborts and joins sibling async workers before returning; cancellation cannot undo
external writes already issued.

`run_until_idle(now, max_rounds)` remains a compatibility entry point with one
worker and a budget of 128 coordinator steps per former batch round. Reports'
`rounds` now count coordinator loop iterations. Both methods fail explicitly
when their budget is exhausted. Neither advances logical time to future
eligibility nor invents newer source freshness. Tests must advance `now` or
update fixture source boundaries when convergence depends on them.

Implement `BackendFactory` to return a new pair of `Arc<dyn CoordinationStore>`
and `Arc<dyn Journal>` handles. The same scenario runner and assertions can then
exercise another backend. Implement the resolver/materializer traits directly
when the source or destination needs behavior beyond the fixtures, then pass
their `Arc<dyn ImpactResolver>` and `Arc<dyn Materializer>` implementations to
`run_with_workers(now, options, resolver, materializer)`. Fixture output
is in memory and survives an engine reopen only when the worker is retained;
process-restart destination tests require a durable test destination.

## Reading legacy execution metrics

`RunReport` separates worker time from coordination. The definitions below
describe the sequential profile; [concurrent metrics](concurrency.md#scenario-and-measurement-api)
distinguish short owner transitions from overlapping operation time. Its
latency summaries contain count, total seconds, mean, p50, p95, p99, and maximum.
Fixed-size histograms use eight buckets per power of two in nanoseconds;
percentiles are approximate bucket upper bounds rather than retained samples.

| Metric | Interval and interpretation |
| --- | --- |
| `admission` | One direct scheduling call, including discovery and frozen inputs; journal durability applies in checkpointed mode. Ready-queue reports separate background refill and pull spans. |
| `dispatch_wait` | First observed readiness after admission or previous-page application to worker start; includes capacity wait and coordinator/runtime dispatch delay |
| `worker_execution` | Worker start to return, including async waits and optional simulated API delay; separate resolver/materializer summaries cover each kind |
| `result_wait` | Worker return to the coordinator beginning to process its result; exposes completed results waiting behind other coordination work |
| `result_apply` | Per-invocation time from first application attempt to settlement, including deferred retries; inputs in a shared batch overlap |
| `result_batch_apply` | Actual serialized batch-call duration, including deferred attempts, target/entity commits, journal appends, and reconciliation |
| `idle_check` | Coordinator quiescence check |
| `task_lifetime` | First runner observation after admission to final durable reconciliation |

The task observation timestamp is recorded after the admission call returns,
or when the driver first observes a recovered task. It excludes time waiting as
unscheduled entity demand and time spent inside that admission call.
`dispatch_wait` and `task_lifetime` are therefore not end-to-end change-to-output
latency metrics. Source timestamps are logical coverage evidence and are not
subtracted from monotonic execution clocks.

`coordinator_occupancy` is time spent in coordinator work divided by run wall
time, including awaited backend I/O and excluding waiting for workers. It is not
CPU utilization. `worker_utilization` is the sum of worker elapsed durations
divided by `parallelism * elapsed_seconds`; simulated delay and async I/O count
as occupied worker capacity. `ideal_worker_seconds` divides total worker time
by worker capacity and is a workload lower bound, not a convergence prediction.
Concurrent worker durations overlap each other and coordination, so duration
totals must not be added together to reconstruct wall time. Peak worker count,
result backlog, and admitted-task count show which configured bounds were reached.

`application_batches`, `result_application_attempts`, `max_result_batch`,
`average_result_batch_size`, and `deferred_result_attempts` expose actual grouping
and retries. `amortized_result_apply_ms` is total serialized batch time divided by
accepted worker invocations; it is not a per-input latency percentile. Do not sum
overlapping `result_apply` intervals to estimate coordinator work. Optional
`BackendDiagnostics` reports known SQLite CAS write commits and file-journal
append-sync attempts. SQLite commits are not fsync counts; file counters exclude
startup and repair. Detailed definitions are in
[the batching metrics guide](batching.md#metrics-and-comparison-controls).

## Validation and benchmarking

Run developer commands from the repository root using the pinned Nix shell:

```sh
nix develop --command cargo test
nix develop --command cargo fmt --check
nix develop --command cargo clippy --all-targets -- -D warnings
```

The test suites exercise backend CAS/configuration/reopen behavior, journal
framing and recovery, engine revision/coverage rules, and end-to-end commerce
outputs. The commerce oracle enumerates expected source values directly rather
than deriving expected outputs through the impact graph. The same scenario runs
against both supplied backend profiles. These tests provide reproducible evidence;
passing a finite suite is not proof for every possible history or scale.
The [validation record](validation.md) lists the exercised workloads and benchmark
smoke samples separately from the configurable larger defaults.

The explicit scale test defaults to 10,000 products and can be resized:

```sh
nix develop --command env RIPPLE_SCALE_ENTITIES=10000 cargo test --release --test end_to_end scale_commerce -- --ignored --exact
```

`RIPPLE_SCALE_ENTITIES` counts generated products. Each has its own Price and
Variant sources and two output documents. The qualification workload includes
deterministically permuted changes and older duplicate arrivals, then validates
every final output and coverage boundary.

The current `task_batches` benchmark fixes four Tokio runtime threads and four
sequential task workers, with no callback sleep. It sweeps actual compatible
task sizes and verifies the output oracle and per-input journal responsibility
outside timing:

```sh
nix develop --command env RIPPLE_TASK_BENCH_BACKLOGS=64 RIPPLE_TASK_BENCH_INPUTS=1,8,32 RIPPLE_TASK_BENCH_MODES=sequential,concurrent:4 RIPPLE_TASK_BENCH_BACKENDS=file cargo bench --bench task_batches
```

See the [multi-input experiment](benchmarks/multi-input-four-workers/README.md)
for its saved finite-backlog/arrival controls, and the
[sustained mixed-source experiment](benchmarks/sustained-mixed/README.md) for
measured repeated-update stability, output debt, and remaining bottlenecks.
These results describe their recorded workloads and source revisions; they do
not remove the scheduler limitations or qualify arbitrary production traffic.

The legacy `backends` benchmark defaults to 128 products, three repetitions per profile, a worker
parallelism sweep of `1,2,4,8,16`, and 10 ms simulated latency per worker invocation:

```sh
nix develop --command env RIPPLE_BENCH_ENTITIES=128 RIPPLE_BENCH_REPETITIONS=3 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_BACKENDS=memory,file cargo bench --bench backends
```

`RIPPLE_BENCH_ENTITIES` counts generated products. `RIPPLE_BENCH_BACKENDS` selects
`memory`, `file`, or both. `RIPPLE_BENCH_WORKER_MS=0` removes synthetic source/API
latency to expose coordinator/backend costs. `RIPPLE_BENCH_OUTPUT` optionally
names a JSON-lines artifact path in addition to stdout output. A parallelism
sweep must stay within `1..=1024`; a single fixed worker count is also accepted.
Without a one-worker sample, normalized worker speedup is null. Benchmark runs use the
engine's 1,024-input admission capacity and the default 128-input admission batch.
`RIPPLE_BENCH_RESULT_BATCH` defaults to 16; `RIPPLE_BENCH_REVISION` supplies an
artifact label and defaults to `concurrent-coordinator`.
`RIPPLE_BENCH_COORDINATOR=concurrent` is now the benchmark default; select
`sequential` for the earlier owner. `RIPPLE_BENCH_COORDINATION_PARALLELISM`
sets the concurrent operation budget independently of workers (default 8).
Preserve earlier artifacts
and compare against a fresh sequential-journal control to distinguish index
removal from batching. Result-size-one controls still include grouped admission.

Every backend/repetition/parallelism combination starts with fresh backend state
and uses identical source inputs. Rows name the profile and concurrency, retain
the report's execution breakdown, and normalize speedup against that backend's
single-worker drain time within the same repetition. `parallel_efficiency`
divides that speedup by worker count. Worker dispatch refills available capacity rather than using
whole-batch completion barriers. Compare drain wall time, worker occupancy,
dispatch delay, result wait, and result-application time together to distinguish
insufficient concurrency from serialized coordination or storage limits.

Rows separate fresh startup, ingestion, and execution time. The combined timing
ends after the drain, before output verification and administrative measurements.
Each run then checks every output's content and coverage against the commerce
oracle. Retained record/entry counts, engine-only replay time using existing
adapter handles, and file restart time including sequential validation and SQLite reopen
are reported separately; the memory profile has no file-restart measurement.

Inputs are preloaded and then drained. This benchmark does not model a continuous
arrival stream, measure stable queue behavior under sustained overload, or
establish a production concurrency setting. Its in-memory profile has different
durability costs from the file profile. Use the scale suite's full output oracle
alongside timing runs when qualifying a new adapter. Known SQLite CAS commit and
file-journal append-sync counters are reported where diagnostics are available;
device flush counts, bytes written, and exact peak memory are not instrumented.

## Current limits and extension boundaries

Admission is capped at 1,024 live inputs, including journal-completed inputs
whose reconciliation is pending. It is not a cap of 1,024 multi-input tasks.
`active_batch_count()` separately counts groups with live input responsibility.
Discovery reads at most 256 pending records per window. `BatchScenarioRunner`
defaults to at most 32 inputs and 1 MiB per envelope, with four worker slots. The legacy
singleton scenario runner defaults to an admitted-input cap and admission batch
size of 128 through `RunOptions`; its ready-result batch defaults to 16 and is
capped at 256. Storage and journal
requests independently enforce 256-item and 8 MiB serialized-byte limits.
Resolver pages permit at most 1,024 targets and 8 MiB of encoded target identity,
metadata, and continuation data. Routing metadata is limited to 1 MiB per record;
continuations are limited to 64 KiB. A journal entry is limited to 8 MiB. Limits
fail explicitly rather than dropping required work. Journal reads are also
bounded by an 8 MiB returned-payload budget. Retained entity and journal
disk use remain unbounded over the lifetime of the prototype; settled history
is not retained in the file profile's Rust heap.

The prototype does not implement live project/subscription changes, bootstrap,
graph/definition migration, live promotion or durable remote claims,
remote executor claims or leases, a production worker retry/backoff policy, dynamic partition
assignment, snapshots, or history garbage collection. Fixed configuration is
checked on reopen rather than reinterpreting old inputs. Instance-level impact
cycles still require the source-level termination assumptions from the design.

Materializers remain trusted to report only verified publication coverage.
General destination deletion ordering and resurrection protection are unresolved
as described in [the design](design.md#lifecycle-bootstrap-and-remaining-design-boundaries).
The fixture destination does not qualify those protocols. Process interruption
tests, local file recovery, and SQLite durability also do not qualify filesystem
power-loss behavior, replicated storage, or distributed ownership transitions.

`tests/process_recovery.rs` terminates a separate process without destructors
after ingestion, task creation, a nonfinal page, durable output publication,
journal completion, and entity reconciliation. Each restart checks final output
content using a durable test destination and then reopens again to verify
quiescence. Fault adapters separately exercise partial page failure, lost append
acknowledgements, and cancellation while a journal acknowledgement is pending.
