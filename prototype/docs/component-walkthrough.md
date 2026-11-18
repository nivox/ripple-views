# Component interface walkthrough

Start with the dependency picture, then follow one change through ingestion,
admission, execution and settlement. This is a simplified view of the current
implementation. Interface sketches select real methods and omit visibility,
implementation bodies and most setup methods. They do not propose new traits.
The [component map](component-map.md) has the complete ownership and ordering
context.

## 1. Dependency picture

An arrow means **the caller depends on the provider and invokes the labelled
methods**. Returning a result does not introduce a reverse dependency. Shared
model types, constants, diagnostics and storage decorators are omitted here.

```mermaid
flowchart TB
    API[Engine / coordinator and worker handles]
    Controller[Task controller]
    Ingestion[Ingestion controller]
    subgraph Scheduling[Task scheduler]
        Planner[Scheduler]
        Policy[AdmissionPolicy]
    end
    Tasks[Task entity store]
    Source[Source entity store]
    Journal[Optional checkpoint Journal]
    API -->|ingest / schedule_batches / request_work / results| Controller
    Controller -->|ingest / apply_mutations| Ingestion
    Controller -->|plan / commit_policy| Planner
    Controller -->|create_batches / record_progress / record_outcomes / record_settled| Tasks
    Controller -->|initialize: startup| Source
    Ingestion -->|get / compare_and_set / compare_and_set_batch| Source
    Planner -->|scan_pending / multi_get| Source
    Planner -->|select / admitted| Policy
    Tasks -->|len / read / append_batch| Journal
```

The controller is the orchestration point. The scheduler does **not** call the
task store: the controller supplies occupied input snapshots to `plan`. Likewise,
ingestion receives a shared failure fence, rather than calling task-store methods.
The task store does not call the source store; the controller orders operations
across those two stores.

## 2. Source entity store: demand and coverage

Implementation: [`CoordinationStore`](../src/traits.rs), backed by
[`SqliteStore`](../src/storage.rs). It stores coordination records, not business
source documents.

```rust
// Selected methods of the existing CoordinationStore trait.
async fn initialize(&self, configuration: &Configuration) -> Result<String>;
async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>>;
async fn multi_get(&self, entities: &[EntityRef])
    -> Result<Vec<Option<EntityState>>>;
async fn scan_pending(&self, after: Option<&str>, limit: usize)
    -> Result<Vec<EntityState>>;
async fn compare_and_set(&self, expected: Option<&Version>, state: &EntityState)
    -> Result<bool>;
async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome>;
```

| Depending component | Methods it calls | Why |
| --- | --- | --- |
| Task controller | `initialize` | Persist/verify immutable configuration and obtain storage identity at startup. |
| Ingestion controller | `get`, `compare_and_set` | Merge an incoming change against current demand. |
| Ingestion controller | `get`, `compare_and_set_batch` | Apply propagated target demand or guarded source settlement, preserving independent outcomes. |
| Task scheduler | `scan_pending`, `multi_get` | Discover candidates, then authoritatively refresh selected records. |

CAS means conditional write against the expected storage version. A conflict
requires a fresh read and recomputation. A shared backend commit does not make
multiple entity writes one atomic domain transaction.

Optional `ProfiledStore` discovery uses `scan_with_profile`; the cache wrapper
owns population/observation calls and still requires authoritative selected
reads. Authoritative idle probes use `scan_pending` through
`Scheduler::observed_scan`, bypassing cached discovery. The full store trait also
has general scans, age scans, upper-bound queries and conditional deletion.

## 3. Ingestion controller: source mutations

Implementation: [`IngestionController`](../src/ingestion.rs).

```rust
async fn ingest(&self, change: Change) -> Result<()>;
async fn apply_mutations(
    &self,
    groups: &[MutationGroup],
    retry_unknown: bool,
) -> Result<Vec<Option<Error>>>;
```

| Depending component | Method it calls | Input and result |
| --- | --- | --- |
| Task controller, via producer-facing `ingest` | `ingest` | A source reference, original change time and metadata; success means required demand is durable. |
| Task controller, applying resolver results | `apply_mutations` with `Mutation::Demand` | Target references, original bounds, metadata and captured subscriptions; one optional error per entity group. |
| Task controller, settling completed inputs | `apply_mutations` with `Mutation::Reconcile` | Frozen lifetime/work kind and outcome; guarded changes to current demand and coverage. |

`None` in the outcome vector means that group's source-state transformation
succeeded or required no write. An error can defer its associated inputs while
successful siblings remain applied. `MutationGroup.inputs` lets the controller
associate an entity failure with the relevant worker answers.

This component depends on the source store. It computes relevance, merges demand
and performs source CAS; it never installs tasks or advances task progress.
Settlement uses the same entity mutation executor, while the task controller
controls when it may run.

## 4. Task scheduler: turn demand into plans

Implementation: [`Scheduler`](../src/scheduling.rs), with internal
[`AdmissionPolicy`](../src/scheduling/policy.rs).

```rust
async fn plan(
    &mut self,
    context: AdmissionContext<'_>,
    now: Timestamp,
    budget: AdmissionBudget,
    watches: &mut BTreeMap<EntityRef, SourceWatch>,
    report: &mut Option<Admission>,
) -> Result<Vec<PlannedBatch>>;
fn commit_policy(&mut self, policy: AdmissionPolicy);
```

| Depending component | Method it calls | Input and result |
| --- | --- | --- |
| Task controller | `plan` | Configuration, source-store access, occupied input snapshots, source tracker/fence, logical time and capacity/byte budgets; returns frozen batches and tentative policy state. |
| Task controller | `commit_policy` | Install the policy state associated with a batch that the task store actually installed. |

Inside the scheduler, the policy interface is deliberately small:

```rust
fn select(&self, candidates: &Candidates, now: Timestamp) -> Option<GroupKey>;
fn admitted(&mut self, key: GroupKey);
```

`Planner` calls `select` to choose an eligible compatible group, packs it, and
calls `admitted` on a tentative policy copy. Policy does not perform I/O.
`PlannedBatch::into_parts` gives the controller the batch and its policy state.
If checkpoint creation succeeds only for a prefix, only that installed prefix
advances committed policy state.

The scheduler depends on source-store reads and its internal policy. Occupied
inputs are **data supplied by the controller**, not a scheduler-to-task-store
method call. Planning leaves source demand and live task state unchanged;
discovery cursors and watches may change.

## 5. Task entity store: execution state and recovery

Implementation: [`TaskStore`](../src/task_store.rs).

```rust
async fn create_tasks(&mut self, tasks: &[Task]) -> Result<()>;
async fn create_batches(&mut self, batches: &[TaskBatch]) -> Result<()>;
async fn record_progress(&mut self, progress: Vec<(String, String)>) -> Result<()>;
async fn record_outcomes(&mut self, outcomes: Vec<(String, Outcome)>) -> Result<()>;
async fn record_settled(&mut self, ids: Vec<String>) -> Result<()>;

fn get(&self, id: &str) -> Option<&Execution>;
fn values(&self) -> impl Iterator<Item = &Execution>;
fn contains(&self, id: &str) -> bool;
fn len(&self) -> usize;
```

| Depending component | Methods it calls | Why |
| --- | --- | --- |
| Task controller | `create_batches` / legacy `create_tasks` | Install frozen inputs and execution responsibility; checkpoint creation before dispatch when enabled. |
| Task controller | `get`, `values`, `contains`, `len` | Read occupied inputs, resume cursors, completed outcomes and capacity. |
| Task controller | `record_progress` | Advance a resolver cursor after every target in the page is durable. |
| Task controller | `record_outcomes` | Retain completion before attempting source settlement. |
| Task controller | `record_settled` | Release execution responsibility after source settlement; checkpoint the release when enabled. |

The task store depends on `Journal` only in checkpointed mode: `len`/`read`
recover the committed prefix, and `append_batch` persists transitions. In
ephemeral mode these task transitions remain in memory. Both modes retain
durable source demand in the source store.

`TaskStore::open` performs bounded replay; `ready`, `is_poisoned` and `fence`
provide operation health/failure coordination. No caller gets a mutable execution
map or performs raw journal writes on behalf of this component.

## 6. Task controller: compose the workflow

Implementation: [`TaskController`](../src/task_controller.rs), with worker
protocol methods in [`worker.rs`](../src/worker.rs). `Engine` delegates its
compatible public methods to this component.

```rust
async fn ingest(&mut self, change: Change) -> Result<()>;
async fn schedule_batches(
    &mut self, now: Timestamp,
    max_batches: usize, max_inputs: usize, max_bytes: usize,
) -> Result<Vec<TaskBatch>>;
async fn request_work(&mut self, request: WorkRequest) -> Result<WorkOffer>;
async fn submit_worker_results(
    &mut self, id: &str, results: &[TaskResult],
) -> Result<SubmissionStatus>;
async fn retry_worker_submission(&mut self, id: &str) -> Result<SubmissionStatus>;
fn acknowledge_submission(&mut self, id: &str) -> Result<()>;
async fn reconcile(&mut self) -> Result<()>;
```

| Caller | Surface | Controller work |
| --- | --- | --- |
| Change producer | `Engine::ingest` / `CoordinatorHandle::ingest` | Delegate demand persistence to ingestion. |
| Supervisor or sequential driver | `schedule_batches`, `reconcile` | Plan/install work or retry outstanding source settlement. |
| Worker | `WorkerHandle::request_work` / `take_ready` | Return an assignment with frozen inputs and initial/resume cursors. |
| Worker | `WorkerHandle::submit_results`, `retry_submission`, `acknowledge_submission` | Retain/retry answers and return explicit per-input acknowledgements; release completed receipts. |

`WorkerHandle` is an asynchronous message facade: its `submit_results` maps to
controller `submit_worker_results`, and `retry_submission` maps to
`retry_worker_submission`. `take_ready` is a concurrent runtime command over the
controller's prepared queue; it is not a method on the concrete controller.
Raw `apply_results` and singleton scheduling APIs remain available for existing
drivers. See [worker protocol](worker-protocol.md) for the full public surface.

The controller depends on ingestion, scheduler and task store, plus source-store
initialization. It owns ready inventory and worker sessions. Their runtime
coordination and helper methods are shown after the main workflow below.

## 7. Follow one change through the system

The happy path below uses one resolver input. Actual admission groups compatible
inputs and each input may produce multiple pages.

```mermaid
sequenceDiagram
    participant P as Producer
    participant C as TaskController
    participant I as IngestionController
    participant S as Source store
    participant Q as Scheduler
    participant T as TaskStore
    participant W as Worker
    P->>C: ingest(Change)
    C->>I: ingest(Change)
    I->>S: get / compare_and_set
    S-->>I: demand durable
    I-->>C: success
    C-->>P: acknowledge
    C->>T: values / len: occupied inputs
    C->>Q: plan(context, now, budget, watches, report)
    Q->>S: scan_pending / multi_get
    Q-->>C: PlannedBatch
    C->>T: create_batches
    T-->>C: installed (checkpointed if enabled)
    C->>Q: commit_policy(installed policy state)
    W->>C: request_work
    C-->>W: assignment
    W->>C: submit_worker_results
    C->>I: apply_mutations(target Demand groups)
    I->>S: get / compare_and_set_batch
    S-->>I: target effects durable
    I-->>C: per-group outcomes
    alt Nonfinal page
        C->>T: record_progress(next cursor)
        C-->>W: Continue(next cursor)
    else Final page
        C->>T: record_outcomes(Resolved)
        C->>I: apply_mutations(source Reconcile groups)
        I->>S: get / compare_and_set_batch
        S-->>I: source settled
        I-->>C: success
        C->>T: record_settled(input IDs)
        C-->>W: Complete
    end
```

Scheduling can happen during the worker pull itself or in background preparation;
the separate admission and pull in this illustration show the dependency order.
For a refresh input, the worker publishes/verifies output before returning
coverage. There is no target-demand phase: the controller records the refresh
outcome, settles source coverage through ingestion, then releases the input.
An unsettled result remains `Pending`; retry uses the retained submission ID.

## 8. Runtime and supporting interfaces

These helpers sit underneath the five components. The actor drives short owner
transitions, retains reservations across I/O and invokes these existing methods.

| Caller | Provider | Methods used | Purpose |
| --- | --- | --- | --- |
| Concurrent runtime | Task controller | `operation_snapshot`, admission/result/settlement methods | Run accepted I/O against isolated state while retaining ownership reservations. |
| Concurrent runtime | Task store | `snapshot`, `select`, `merge_reserved` | Copy an occupied/selected execution view; merge only the IDs reserved for that operation. |
| Concurrent runtime | Task store | `install_new_from`, `install_selected_from`, `discard_prepared` | Install acknowledged new inputs, retain only fresh preparation, discard superseded unassigned work. |
| Runtime and worker protocol | `WorkerSession` | `snapshot_claims`, `claim`, `submission`, `install_submission`, `merge_submission_from` | Preserve local assignment ownership and bounded result receipts. |
| Concurrent runtime | `ReadyQueue` | `push`, `pop`, `invalidate`, `restore_position`, `wake` | Manage prepared inventory, reject stale inputs and restore delivery when a worker reply is cancelled. |
| Concurrent runtime | `SourceTracker` | `begin`, `lock` | Register accepted mutations before I/O and serialize source checks with assignment. Dropping the mutation scope unblocks claims. |
| Scheduler | `SourceTracker` | `watch` | Observe selected sources before awaiting authoritative reads. |
| Ingestion controller | `SourceTracker` | `invalidate` | Mark changed or uncertain demand writes before scopes are released. |
| Queue/runtime | `SourceWatch` | `stale`, `blocked` | Compare preparation with source epochs and pending mutation scopes. |

`Journal`, `SourceTracker`, `ReadyQueue`, and `WorkerSession` are supporting
interfaces, not additional top-level domain controllers. Storage batching/cache
wrappers implement or decorate the same source/journal ports. Resolver and
materializer callbacks read business sources and publish destinations outside
these stores.
