# Multi-entity tasks in the single-instance prototype

Tasks use [ephemeral or checkpointed execution](task-execution.md).
Scenario runners default to ephemeral. Checkpointed mode retains frozen task
membership and acknowledged continuations through replay. Journal-specific
creation/recovery descriptions below apply to that explicit mode; saved
experiments describe the earlier journaled protocol.

The current task API implements the bounded compatible-input task contract in
[design.md](design.md#scheduling-and-bounded-execution). A `TaskBatch` has one
stable execution identity and multiple independently frozen inputs. The legacy
`Task` Rust type is retained as the input representation to keep existing worker
adapters and single-input callers usable; its `id` is the input identity when
inside a batch. It is not a second worker slot.

| Identity or view | Current meaning |
| --- | --- |
| `TaskBatch.id` | Worker-task/group identity; durable in checkpointed mode |
| `Task.id` inside `TaskBatch.inputs` | Stable frozen input identity |
| `TaskResult.task_id` | Input identity, despite the retained field name |
| `InputCompleted.task_id`, `Reconciled.task_id` | Per-input outcome and settlement identity |
| `batches()` | Dispatchable unfinished inputs grouped under their original batch IDs |
| `tasks()` | Legacy flat view of dispatchable unfinished inputs |
| `active_batch_count()` | Groups with any live input responsibility, including completed inputs awaiting reconciliation |

`schedule` and old `TaskCreated` journals remain singleton compatibility APIs.
An append batch of several singleton creation records is not a durable
multi-input task; `TaskBatchCreated` freezes membership explicitly.

## Creation, compatibility and recovery

`Engine::schedule_batches(now, max_batches, max_inputs, max_bytes)` discovers
currently eligible demand and returns at most `max_batches` newly admitted tasks.
`CoordinatorHandle::schedule_batches` exposes the same operation through the
concurrent owner. Inputs in a task share project/incarnation, source namespace,
entity type, work kind and frozen rule or subscription/view contract. Each input
retains its own entity, lifetime, revision, original bounds, routing metadata,
subscription scope, and independent in-memory continuation. Grouping never
widens those scopes, and frozen membership does not acquire later inputs.

The engine uses bounded lookahead through the pending index before packing
compatible inputs. Looking ahead is distinct from reserving or journaling work:
incompatible candidates that do not fit a returned task remain ordinary durable
demand. This lets a free worker receive a fuller compatible task even when
candidate records alternate between several work kinds. The scan window can
still limit fill in sparse or heterogeneous demand; the configured maximum is
not a promise that every eligible input is searched before dispatch.

Count is configurable within 1–256 inputs. Serialized `TaskBatch` JSON must fit
the configured task-byte budget, itself at most 8 MiB. Exact journal-envelope
space is reserved in checkpointed mode so creation fits the journal record budget.
A single input that cannot fit fails explicitly. No timer waits for a full task:
sparse demand can immediately produce a singleton task. The active input cap
remains 1,024 live inputs, including completed-but-unreconciled inputs, rather
than 1,024 batches. Active group count is separately observable. Pending durable
entity demand that has not yet been admitted is not an active task input.

Checkpointed creation writes one `TaskBatchCreated` record containing the frozen task and all
its inputs before dispatch. Existing `TaskCreated` records replay as singleton
tasks, with their original ID. New readers preserve the durable grouping and
input ordering across restart. Old readers do not understand the new event and
must not be used to reopen journals written through the multi-input API.
There is no journal format rewrite or historical lookup index.
The journal remains one exclusive append stream. Returned read cursors are
physical frame-boundary byte offsets, not input or group numbers. A creation
append whose acknowledgement is uncertain may have survived; reconstruct its
complete prefix before making new decisions instead of resending the group.

Completion and reconciliation remain per input. `TaskResult` carries the input
ID; applying several results can combine compatible entity mutations before
conditional writes. Every target merge still precedes that input's continuation
or completion. Checkpointed completion is journaled before current-source
reconciliation; ephemeral outcomes remain in memory until source CAS settles.
The storage batch API returns an ordered `Applied`, `Conflict`, or `Unknown`
outcome for each independent entity mutation. Conflicts and uncertain application
are recomputed from authoritative current records, with at most three mutation
attempts per explicit result call. Successful inputs settle
independently while original deferred results remain reusable. A failed member
does not undo or rerun successful members. Inputs whose completion is journaled
but reconciliation is deferred retain their responsibility and task membership.

`batches()` exposes unfinished dispatchable inputs under their stable task IDs.
`active_batch_count()` includes unreconciled completed responsibility. Recovery
restores unfinished checkpointed inputs and settles journaled outcomes without
requiring another worker callback. Ephemeral recovery instead rediscovers demand
with fresh identities and volatile cursors. Checkpointed mode journals applied-page
continuations before acknowledging them.

The actor reserves input-result ownership while I/O runs. Actual journal
uncertainty sets the shared terminal fence across operations; a peer's successful
write cannot clear it. An already issued CAS may finish, but cannot authorize a
new cursor/completion transition or retry after the fence is observed.
Cancelling a caller reply does not cancel an accepted actor/writer job; await
shutdown or runner close to drain accepted work before reopening files. The
sequential engine instead fails closed if its future is cancelled inside a
journal transition. These policies preserve responsibility without a
cross-record transaction guarantee. See [concurrency.md](concurrency.md).

## Four-worker experimental profile

`BatchScenarioRunner` provides the comparison selected by the user:

- Exactly four available task slots in both coordinator designs.
- Each worker processes its task's entity callbacks sequentially, in frozen input
  order, with no internal entity fan-out or artificial processing delay.
- A task slot stays occupied during result application, retries and remaining
  pages. It is released only after all its inputs settle.
- Concurrent ephemeral runs prepare a bounded [ready queue](ready-queue.md)
  independently of free workers, then assign tasks atomically. Sequential,
  checkpointed and explicit direct-admission controls admit when a slot is free.
- Each round processes one page per still-unfinished input and submits the ready
  results together using [submission receipts](worker-protocol.md). The coordinator
  retains deferred answers; workers retry receipt IDs and advance only on explicit
  completion/continuation acknowledgements. Resume cursors arrive in assignments.
  Fixture lookup/assembly cost is measured
  separately; zero simulated delay is not literally zero CPU instructions.

The sequential profile serializes owner operations through one Tokio mutex.
The concurrent profile uses the bounded actor and both async backend write
combiners. The native SQLite batch primitive shares one local commit; the native
file journal shares synchronization across independent frames. The wrappers
opportunistically combine already-queued requests from different operations
without a collection timer. Raw future backends can retain their portable
single-record fallbacks, with the same correctness contract and less grouping.
Both coordinator profiles use the same task packing, immutable fixture workers, worker slot count,
input cap, byte cap and configurable ingress producer limit. This compares
coordination designs rather than changing external worker capacity.

```rust
use ripple_views::scenario::*;

async fn experiment(backend: &dyn BackendFactory) -> ripple_views::Result<BatchRunReport> {
    let fixture = commerce_scenario(64);
    let changes = fixture.changes.clone();
    let mut runner = BatchScenarioRunner::open(backend, fixture,
        BatchCoordinatorMode::Concurrent { operations: 4 }).await?;
    let report = runner.run_with_arrivals(changes, 0, 16, BatchRunOptions {
        max_inputs_per_task: 32,
        ..Default::default()
    }).await?;
    assert!(report.worker_peak <= 4);
    assert!(report.entity_execution_peak <= 4);
    runner.close().await?;
    Ok(report)
}
```

`run_with_options` drains preloaded demand. `run_with_arrivals` overlaps a bounded
producer set with task execution; rate zero means an unpaced burst. Positive
rates are offered logical changes per second on an absolute schedule, with
backpressure when producer capacity fills. These finite tests are not a claim
of sustained arrival capacity. Logical source time remains explicit `now=100`
in this scenario profile.

The separate [sustained mixed-source experiment](benchmarks/sustained-mixed/README.md)
uses repeated Price, Variant, and Product updates, an open-loop ingress queue,
and a publication-version oracle. Its scheduling setup makes demand immediately
eligible and is distinct from the finite commerce fixture's logical-time defaults.
Use that report for the measured stability boundary and observed output debt;
neither profile establishes a universal production rate or latency SLO.

## Measurements

`BatchRunReport` distinguishes admitted/completed task envelopes from admitted/
completed entity inputs. Its task-input histogram records actual durable task
sizes, so a larger configured cap cannot masquerade as actual batching. Callback
and task-slot peak counters prove that neither design adds hidden worker lanes.

Callback time sums the sequential entity callback intervals. Result-application
time sums call intervals including queueing and I/O; concurrent intervals can
overlap and must not be interpreted as serialized CPU time. Admission time is
separate. Live-arrival reports count acknowledged changes and sum ingestion call
latencies; the sequential ingestion mutex-wait counter is specific to that
profile, not proof that actor requests have zero queueing. End-to-end elapsed
wall time is the primary comparable metric.

Native diagnostics distinguish known applied entity CAS writes, known CAS commits,
journal records and journal sync calls. Compatible mutation coalescing can
change applied entity-write count even when logical input work is equal. No
portable multi-record transaction guarantee is introduced. SQLite commit counters
are not device/fsync counters and exclude configuration, migration, deletion, and
uncertain commits. Journal counters exclude startup and tail-repair syncs.

The `task_batches` benchmark fixes Tokio runtime threads and worker slots at four,
adds no callback sleep, and verifies complete output identities/content/coverage,
actual durable compatible task groups, per-input completion and reconciliation,
and an empty pending index outside timing. Source fixtures and destination output
remain in RAM in both backend profiles.

Provisional defaults are a maximum of 32 inputs and 1 MiB per task in the scenario
API. Result retention is bounded by task-input count and existing per-page limits;
large fan-out can still consume substantial memory. Automatic splitting of worker
outputs, deadline fairness across heterogeneous backlogs, real worker transports,
and a production retry/backoff policy need further qualification.

The [configurable selector](scheduling.md) now supports round robin (one task
per ready type before moving projects) and max latency (greatest outstanding
age). Both retain compatible full-task lookahead. Their decisions are local to
the candidate window, rather than global fairness guarantees. Selection still
revalidates only provisionally selected entities with bounded bulk reads,
recomputing selection after stale or missing records. The historical
[sustained-load bottleneck analysis](benchmarks/sustained-mixed/README.md#outstanding-bottlenecks-and-recommended-order)
measured the previous first-fit policy; its saved results do not qualify the new
policies. The executable fairness probe now checks both configured policies.
The subsequent [policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md)
measures both at 150 changes/s using exact per-change publication latency.

Future work still includes live promotion protocols, remote worker claims
and transports, lifecycle/graph migrations, dynamic partition ownership,
snapshots and safe history GC, and destination deletion ordering. Current
checkpointed per-input cursor recovery resumes its acknowledged continuation; live promotion and durable remote claims remain unimplemented.
Local SQLite/file recovery does not qualify replicated or permanent-host-loss
storage, and fixture source/output data remain in memory.
