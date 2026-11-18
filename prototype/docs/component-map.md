# Component map and interfaces

The implementation separates five components inside one process and one logical
partition. `Engine` is the public compatibility facade. `TaskController` composes
the components; `ConcurrentCoordinator` supplies bounded mailboxes, serialized
reservations, operation scheduling and shutdown. These are module boundaries,
not independent services or a new distributed ownership protocol.

For a guided view of each interface and its callers, start with the
[component walkthrough](component-walkthrough.md).

The contracts in [design](design.md), [data model](data-model.md),
[execution modes](task-execution.md), [worker protocol](worker-protocol.md),
[ready queue](ready-queue.md) and [concurrency](concurrency.md) remain authoritative.
The [original extraction proposal](../specs/component-boundaries.md) is retained
as design history; this document describes the implemented boundaries.

## Responsibilities and owned state

| Component | Implementation | Owns | Does not own |
| --- | --- | --- | --- |
| Source entity store | `CoordinationStore` (`src/traits.rs`), `SqliteStore` (`src/storage.rs`) | Authoritative entity demand, metadata, lifetimes/storage versions, resolver revisions/scopes, refresh coverage, atomic pending projection; configuration persistence | Business documents, task identities, task transitions, scheduling decisions |
| Task entity store | `TaskStore` (`src/task_store.rs`) | Private execution registry, frozen input/batch membership, continuation/outcome, mode-specific persistence, streaming checkpoint replay/validation, append poison/failure fence | Source demand mutation, publication, worker receipts, admission policy |
| Ingestion controller | `IngestionController` (`src/ingestion.rs`) | Demand relevance/scope/metadata rules; shared entity mutation builder and CAS executor; guarded source settlement transformations; demand-change invalidation | Task transitions, worker assignment, journal writes, scheduling |
| Task scheduler | `Scheduler` and private `Planner` (`src/scheduling.rs`), internal `AdmissionPolicy` (`src/scheduling/policy.rs`) | Discovery cursor/cache registration, eligibility, occupied-slot exclusion, authoritative selected reads, policy position, compatible count/byte packing | Task installation, worker execution, outcome reconciliation, journal access |
| Task controller | `TaskController` (`src/task_controller.rs`), worker protocol implementation (`src/worker.rs`) | Admission/result lifecycle orchestration, `WorkerSession` claims/receipts, `ReadyQueue` inventory, configuration/cache wiring, source watches crossing preparation | Raw execution-map mutation, journal encoding/replay, source CAS/relevance algorithms, policy selection algorithms |

`Task` is the legacy name for one frozen **input**; `TaskBatch` groups compatible
inputs under a worker task identity. `TaskResult.task_id`, journal progress,
completion and settlement address input IDs. Successful siblings settle
independently while the remaining batch identity survives.

`IngestionController` also provides the shared entity mutation executor used for
source reconciliation. That internal settlement path accepts a frozen lifetime,
work kind and outcome; it is not part of the producer-facing change API. The task
controller decides when settlement is allowed, and the ingestion component
computes and persists the guarded entity transformation.

## Component connections

Solid arrows show calls and responses. Dotted arrows show the synchronous
source-watch/mutation protocol. Workers fetch business data and publish outputs
outside the coordination stores.

```mermaid
flowchart TB
    Producer[Change producers]
    Worker[External workers]
    Business[Business sources and output destination]
    Facade[Engine / CoordinatorHandle / WorkerHandle]
    subgraph Runtime[Partition runtime: serialized reservations and bounded I/O]
        Control[TaskController]
        Ingest[IngestionController]
        Tasks[TaskStore]
        subgraph Scheduling[Scheduler]
            Plan[Discovery / validation / packing]
            Policy[AdmissionPolicy: select / admitted]
        end
        Queue[ReadyQueue and WorkerSession]
        Tracker[SourceTracker: scopes and epochs]
    end
    Source[Source entity store: CoordinationStore]
    History[Optional checkpoint Journal]
    Producer -->|Change| Facade
    Worker -->|pull / submit / retry / acknowledge receipt| Facade
    Facade --> Control
    Control -->|ingest / propagated demand / guarded settlement| Ingest
    Ingest -->|get / conditional writes / independent outcomes| Source
    Control -->|context / budget / occupied inputs| Plan
    Plan -->|pending discovery / selected multi_get| Source
    Plan --> Policy
    Plan -->|plans / tentative policy state| Control
    Control -->|create / progress / outcome / settled| Tasks
    Tasks -->|append / bounded replay| History
    Control -->|read-only execution views| Tasks
    Control -->|prepare / assign / retain receipts| Queue
    Control -->|assignments / explicit acknowledgements| Worker
    Worker -->|relationship reads / ordered publication| Business
    Ingest -.->|changed or uncertain demand writes| Tracker
    Plan -.->|watch before authoritative reads| Tracker
    Tracker -.->|block claims / reject stale preparation| Queue
```

In the sequential profile, `Engine` delegates directly to `TaskController`.
The concurrent profile converts the facade to the same controller and drives
isolated operation snapshots. Direct scheduling supports both execution modes;
background ready inventory supports ephemeral execution. Cache and batching
adapters remain optional storage optimizations, not extra domain controllers.

## Interfaces and contact points

The component types and ports below are crate-internal. Existing public `Engine`,
coordinator and worker APIs remain compatible; no backend trait, persisted schema
or journal format change is required.

| Contact | Implemented interface | Contract |
| --- | --- | --- |
| Producers → ingestion | `Engine::ingest` / `CoordinatorHandle::ingest` → `IngestionController::ingest(Change)` | Acknowledge only after required demand commits; irrelevant changes and exact duplicates may require no write. |
| Controller → entity mutations | `IngestionController::apply_mutations(&[MutationGroup], retry_unknown)` | Shared `Mutation::Demand` and `Mutation::Reconcile` execution returns independent per-entity outcomes; controller retains group-to-input failure attribution. Ingress preserves point CAS/unbounded conflict retries; result groups retain bounded retries and deferred outcomes. |
| Controller → scheduler | `Scheduler::plan(AdmissionContext, now, AdmissionBudget, watches, report)` | Immutable configuration/occupied input views, storage access and shared fence; returns `PlannedBatch` with tentative policy state. No task writes. Watches precede authoritative selected reads. |
| Controller → admission policy | `Scheduler::commit_policy` | Commit tentative policy state only for installed inputs. Failed checkpoint creation retains policy for the acknowledged prefix. Policy remains internal to the scheduler. |
| Controller → task lifecycle | `TaskStore::create_tasks`, `create_batches`, `record_progress`, `record_outcomes`, `record_settled` | Store validates transitions and owns journaling/memory installation. Controller enforces external-effect prerequisites. The live registry is private; no mutable map view is exposed. |
| Runtime → task state views | `get`, `contains`, `iter`, `values`, `keys`, `len` | Read-only execution views support reservations, diagnostics and worker decisions. |
| Runtime → operation snapshots | `TaskController::operation_snapshot`, `TaskStore::snapshot/select` | Independent live-state subset with shared failure fence and append authority; controller snapshots omit ready inventory and receipt history. |
| Runtime → operation completion | `TaskStore::merge_reserved`, `install_new_from`, `install_selected_from`, `discard_prepared` | Merge only reserved result IDs, install only new acknowledged inputs, or install preparation surviving epoch checks. Admission snapshots never reinstall old executions; discards do not clear demand or journal cancellation. |
| Runtime → worker session | `WorkerSession::claim`, `submission`, `install_submission`, `merge_submission_from` | Claims/receipts have private maps and remain volatile in both modes. Only successful assignment delivery claims inputs; completed receipts are explicitly released. |
| Workers → task controller | `request_work`, `take_ready`, `submit_results`, `retry_submission`, `acknowledge_submission` | Assignments carry frozen inputs/resume cursors; receipts return `Pending`, `Continue`, or `Complete`. Workers do not inspect execution snapshots to infer settlement. |

## Ordering across boundaries

1. The runtime reserves capacity/input IDs and registers mutation scopes before
   accepted I/O starts. Operations survive caller cancellation. Independent I/O
   may overlap; decisions on the same responsibility remain serialized.
2. Scheduler discovery is advisory. Selected authoritative reads rebuild inputs;
   source epochs protect the interval from those reads through ready installation
   and claim delivery. Prepared inputs may be discarded; assigned inputs retain
   their frozen lifetime, revision, scope and bounds.
3. The task controller installs admission through `TaskStore`. Checkpointed
   creation is durable before dispatch; ephemeral task state is memory-only.
   Prepared, assigned, completed-but-unreconciled and reserved inputs share the
   existing 1,024-input cap, independently of batch count.
4. Resolver target demand must commit before recording/acknowledging progress or
   final exhaustion. Original bounds and captured subscription scope survive
   propagation. Successful target effects and sibling inputs are not rolled back.
5. Materializers publish or verify ordered destination output before reporting
   coverage. The controller records an outcome, then invokes guarded source
   settlement against current demand. Coverage clears demand only when strictly
   greater than the latest outstanding timestamp.
6. The task store marks an input settled/releases its slot only after source
   reconciliation. Checkpointed outcomes precede source CAS, and `Reconciled`
   precedes release. Final worker acceptance waits for settlement.
7. An ambiguous append poisons the operation and sets the shared terminal fence;
   reopen streams the surviving journal prefix. A successful sibling cannot clear
   that fence. No transaction spans entity storage and task history.

`SourceTracker` is a shared runtime mechanism, not an eventually delivered event
bus. Its scope registration and epoch/claim checks share a short synchronization
boundary. Pending scopes block affected prepared batches; ambiguous/conflicting
writes invalidate conservatively. Unrelated batches may proceed. Cache snapshots
remain advisory; authoritative idle probes bypass the discovery cache.

## Regression coverage

The component regressions check that discarded admission plans leave demand and
policy unchanged, ingress and propagated demand share merge semantics without
expanding captured scope, and task transition validation precedes journaling.
Integration suites cover both owners, both execution modes, compatible batches,
partial outcomes, journal prefix recovery, worker receipts, ready-queue races,
cache invalidation and durable source settlement. These checks preserve existing
contracts; this refactor makes no new throughput or distributed-safety claim.
