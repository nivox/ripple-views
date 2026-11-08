# Single-instance engine prototype

The Rust library implements the durable-demand and restartable-execution subset
of [the system design](design.md) and [data model](data-model.md). Its initial
deployment is one engine process, one logical partition, SQLite coordination
storage, and a local append-only journal. It is a prototype for exercising
correctness boundaries and comparing backend implementations, not qualification
of the full distributed design.

The implementation choices and items needing review are recorded in the
[prototype decision log](prototype-decisions.md). These choices scope the
prototype; they do not remove the broader contracts or unresolved boundaries
from the other authoritative documents.

[Explicit batching](batching.md) describes the current grouping of storage
writes, journal appends, and ready worker results under the same sequential
coordinator. A concurrent coordinator actor and automatic CAS writer queue are
deferred to the next stage.

## Components and execution

| Component | Implementation | Responsibility |
| --- | --- | --- |
| Coordination storage | `CoordinationStore`, `SqliteStore` | Authoritative demand, routing metadata, record lifetimes/revisions, and proven coverage |
| Task history | `Journal`, `FileJournal` | Frozen input snapshots, durable outcomes, and reconciliation markers |
| Impact lookup | `ImpactResolver` | One bounded relationship page using an opaque continuation |
| Output assembly | `Materializer` | Fetch contributing source data and publish or verify ordered output before returning coverage |
| Serialized owner | `Engine` | Relevance, demand merging, admission, target application, and completion reconciliation |
| Scenario framework | `BackendFactory`, `Scenario`, `ScenarioRunner`, `FixtureWorkers` | Reusable inputs, deterministic execution, source freshness evidence, and inspectable outputs |

`Engine` mutating methods require `&mut self`; callers serialize one owner through
an actor, a Tokio mutex, or the scenario coordinator. Blocking SQLite and journal I/O
run on Tokio's blocking pool. Worker traits are asynchronous and independent of
the storage adapters. The scenario driver runs a configurable number of workers
through a Tokio `JoinSet` while its single coordinator admits work and applies
results serially. It permits at most one outstanding invocation per task, so a
resolver's next page starts only after the previous page's targets are durable.

The explicit phases are:

1. `ingest(change)` merges original change bounds, routing evidence, relevant
   resolver subscriptions, and direct refresh demand using record CAS. Return
   success only after the required state commit.
2. `schedule(now, limit)` discovers demand and appends a frozen `TaskCreated`
   before returning an input for execution. Each prototype task has one input.
3. `tasks()` exposes unfinished inputs. A resolver receives the task and
   `continuation(task_id)`. `apply_resolution_page` validates the page and commits
   every target's demand before advancing the in-memory cursor. The final page
   journals resolver exhaustion.
4. A materializer publishes or verifies its destination, then
   `complete_refresh(task_id, covered_through)` journals the reported coverage.
5. `reconcile()` applies journaled outcomes to the current entity record by CAS,
   then journals `Reconciled` and releases the input slot. Completion methods
   invoke reconciliation themselves.

`schedule` groups creation appends before dispatch. `apply_results` accepts
explicit `TaskResult::Resolution` and `TaskResult::Refresh` inputs and returns
ordered per-input `Applied { finished }` or `Deferred { reason }` outcomes.
Retain and resubmit a deferred result while the engine recomputes from fresh
coordination reads; rerunning the worker is unnecessary. Successful siblings can
settle independently. Completion journaling still precedes entity reconciliation,
and every resolver target must be durable before its source cursor advances.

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
stability delay. Prototype admission uses rotating bounded keyset scans over
pending records; it is
not the globally deadline-aware, project-fair scheduler described for the full
system. An empty `schedule` result is not a quiescence guarantee. `is_idle()`
accounts for admitted work and probes the authoritative pending-demand index.

## Backend contracts and recovery

`CoordinationStore` requires authoritative reads, conditional creation,
lifetime-and-version CAS, conditional deletion, bounded ordered record scans,
and complete pending-demand discovery through `scan_pending`.
Failure must not be returned as absence. SQLite uses a shared connection per
adapter, checks WAL and `synchronous=FULL` for file databases, and commits entity
mutations separately from journal writes. Records are JSON payloads indexed by
full serialized identity. A `pending` flag is updated in the same SQL statement
as every entity CAS, and a partial index contains only keys with `pending=1`.
Deletion removes its index membership atomically. Discovery therefore does not
scan settled history, and the engine revalidates each candidate before freezing
it. SQLite schema version 1 migrates to version 2 in one transaction, computing
the flag from existing JSON records in bounded 128-record pages. Invalid records
fail and roll back migration. The memory profile retains one shared SQLite
connection and loses all state on process loss.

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
count, and health status. There is no journal lookup or deduplication index.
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
task IDs, occupied work slots, and invalid transitions. Writers generate fresh
UUID task and entry identities; the adapter does not maintain a global history
of retired identities to check or deduplicate arbitrary ID reuse. Consumed
settled payloads and IDs do not accumulate in the recovered engine's heap.

Without snapshots, retained journal size and startup work still grow with
history. Live execution and bounded page/frame buffers determine the journal
recovery working set independently of settled-history length. There are no
temporary historical indices to build or retain. The explicit `MemoryJournal`
comparison profile retains framed journal bytes in RAM with the same physical
cursor and append semantics. Scenario source/output fixtures also use memory
proportional to their supplied data.

A failed or cancelled journal transition requires reopening the engine before
fresh decisions. An append can have committed even when its acknowledgement was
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

## Scenario framework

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

## Reading execution metrics

`RunReport` separates worker time from the serialized coordinator's work. Its
latency summaries contain count, total seconds, mean, p50, p95, p99, and maximum.
Fixed-size histograms use eight buckets per power of two in nanoseconds;
percentiles are approximate bucket upper bounds rather than retained samples.

| Metric | Interval and interpretation |
| --- | --- |
| `admission` | One scheduling call, including discovery, frozen task creation, and journal durability |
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

The benchmark defaults to 128 products, three repetitions per profile, a worker
parallelism sweep of `1,2,4,8,16`, and 10 ms simulated latency per worker invocation:

```sh
nix develop --command env RIPPLE_BENCH_ENTITIES=128 RIPPLE_BENCH_REPETITIONS=3 RIPPLE_BENCH_PARALLELISM=1,2,4,8,16 RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_BACKENDS=memory,file cargo bench --bench backends
```

`RIPPLE_BENCH_ENTITIES` counts generated products. `RIPPLE_BENCH_BACKENDS` selects
`memory`, `file`, or both. `RIPPLE_BENCH_WORKER_MS=0` removes synthetic source/API
latency to expose coordinator/backend costs. `RIPPLE_BENCH_OUTPUT` optionally
names a JSON-lines artifact path in addition to stdout output. A parallelism
sweep must include one worker and stay within `1..=1024`. Benchmark runs use the
engine's 1,024-task admission capacity and the default 128-task admission batch.
`RIPPLE_BENCH_RESULT_BATCH` defaults to 16; `RIPPLE_BENCH_REVISION` supplies an
artifact label and defaults to `explicit-batching`. Preserve earlier artifacts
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

Admission is capped at 1,024 active tasks. Discovery reads at most 256 pending
records per window. The scenario runner defaults to an admitted-task cap and
admission batch size of 128, both configurable through `RunOptions`.
Its ready-result batch defaults to 16 and is capped at 256. Storage and journal
requests independently enforce 256-item and 8 MiB serialized-byte limits.
Resolver pages permit at most 1,024 targets and 8 MiB of encoded target identity,
metadata, and continuation data. Routing metadata is limited to 1 MiB per record;
continuations are limited to 64 KiB. A journal entry is limited to 8 MiB. Limits
fail explicitly rather than dropping required work. Journal reads are also
bounded by an 8 MiB returned-payload budget. Retained entity and journal
disk use remain unbounded over the lifetime of the prototype; settled history
is not retained in the file profile's Rust heap.

The prototype does not implement live project/subscription changes, bootstrap,
graph/definition migration, multi-input task batches, promoted/checkpointed work,
remote executor claims or leases, automatic retry policy, dynamic partition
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
