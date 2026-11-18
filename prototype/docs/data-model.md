# Ripple Views: data model and durability

The engine separates durable **demand and coverage** from **execution state**. Entity records say what still needs to happen; memory organizes ephemeral execution, while partition journals preserve checkpointed inputs and authoritative outcomes. This separation implements the [design invariants](design.md#invariants-and-the-rules-that-preserve-them) without task reservations on entity records or transactions spanning all affected entities.

The structures below are logical contracts, not a finalized database schema or wire format. This document consolidates [engine-spec.md](../specs/engine-spec.md), [storage-requirements.md](../specs/storage-requirements.md), and [price-flow-example.md](../specs/price-flow-example.md). Assignment authority and journal version filtering are detailed in [partitioing.md](partitioing.md).

See the [implemented SQLite/file-journal profile](prototype.md) and its
[provisional decisions](prototype-decisions.md) for concrete schema, framing,
recovery, and scenario-testing boundaries.
The current implementation covers fixed configuration, ephemeral and checkpointed task batches,
per-input outcomes, and local process recovery. The control-plane lifecycle,
richer checkpoints, adoption, and snapshot structures below also describe
future protocols; their presence here does not imply implementation.

## Three state layers

| Layer | Contents | Recovery responsibility |
| --- | --- | --- |
| Durable coordination/control records | Entity bounds, metadata, revisions, coverage; project subscriptions and lifecycle; dynamic assignment configuration | Preserve unscheduled demand, isolate lifetimes, and condition concurrent changes |
| Durable partition journal and snapshots | Frozen tasks, completions, promoted execution state, adoption boundaries, reconciliation progress | Reconstruct unfinished work and replay settled effects safely |
| Partition owner's memory | Task map, in-flight slots, reservations, claims, retries, pages, scheduling indexes | Serialize ownership transitions and accelerate discovery while independent I/O overlaps; reconstruct or discard after loss according to task mode |

No internal broker, separate durable task table, per-task durable ownership record, or entity-to-task attachment is required. The logical journal remains necessary even if a backend stores its entries in a table. Source business data and published view documents live outside these layers.

## Identity and concurrency tokens

| Field | Meaning; what it must not be confused with |
| --- | --- |
| `incarnationId` | One project registration lifetime; external `projectId` may later be reused |
| `subscriptionId` | One continuous view enablement; re-enablement creates a new identity |
| `definitionVersion` / resolver contract identity | Exact interpretation of work; outstanding tasks cannot silently use a different contract |
| `recordLifetimeId` | Non-repeating entity coordination-record lifetime, protecting deletion/recreation |
| `storageVersion` | Single-record compare-and-set token, protecting concurrent mutations |
| `pendingRevision` | Monotonically advancing revision of one rule's pending impact demand within a record lifetime |
| `capturedRevision` | Pending revision frozen into an input; timestamps/storage versions cannot replace it |
| `taskId`, `inputId` | Stable batch ownership and per-input identities across retry, restart, and promotion; completion remains per input |
| `claimId` | Unique worker attempt/page claim, replaced on a new attempt |
| `entryId` | Unique journal transition identity; the backend's append/ambiguity contract determines whether duplicate handling is needed |
| `partitionId` | Stable source partition, independent of engine count |
| `assignmentVersion`, `instanceId` | Authorization generation and unique process incarnation |

## Durable entity coordination records

```text
EntityCoordinationState:
  identity: (projectId, incarnationId, sourceSystem, entityType, entityId)
  recordLifetimeId
  storageVersion
  metadata
  impactResolutions[impactResolutionId]:
    pendingRevision
    pendingBounds?: {earliestChangedAt, latestChangedAt}
    pendingSubscriptionIds
  viewRefreshes[(subscriptionId, viewId, definitionVersion)]:
    pendingBounds?: {earliestChangedAt, latestChangedAt}
    coveredThrough?
    bootstrapDemand?       # exact bootstrap protocol remains open
```

`metadata` contains opaque routing information, including deletion routing where
required. It is not business data. The prototype uses bounded additive sets of
routing values; a general domain merge/conflict/size contract remains an open
prerequisite. See [the provisional metadata decision](prototype-decisions.md).

Each relevant incoming change merges bounds by minimum earliest and maximum latest, merges routing information and subscription scope, and adds direct view demand unless strictly covered already. Use conditional creation or authoritative read plus atomic CAS. Retry conflicts only while authorized. A change with no relevant enabled subscription needs no entity write.

Advance a rule's `pendingRevision` for work-relevant changes to bounds, routing, or subscriptions. An exact duplicate adding nothing to already-pending demand does not advance it. **Reopening cleared demand always advances it**, even for a delayed duplicate. Never reset revisions on completion, and never advance them merely for scheduling. This distinguishes two obligations with identical timestamps but different routing or demand lifetimes.

These records contain **no task IDs, claims, reservations, execution status, or ownership fences**. Concurrent cross-partition demand writes use the same single-record CAS protocol as ingestion.

## Durable project and assignment control

```text
ProjectRegistration:
  projectId, incarnationId
  configurationRevision, storageVersion
  lifecycle: registered | deleting | deleted
  subscriptions[viewId]:
    subscriptionId, definitionVersion
    desired: enabled | disabled
    observed: provisioning | backfilling | active | retiring | retired
    bootstrapCheckpoint?
  reconciliationNeeded
```

Registration and view selection replace a desired set. Persist mutation idempotency information atomically with the control mutation, and specify its bounded retention horizon. Configuration revisions support conditional updates such as `If-Match`. An asynchronous acceptance means desired state and reconciliation responsibility are durable, not that scans or cleanup have finished.

Expose scan progress, emitted outstanding work, blocked reasons, and cleanup separately. Retain compact project tombstones and retired subscription identities for the retry horizon. Keep customer metadata in the external management system.

Dynamic assignment adds a CAS-controlled configuration record containing active/pending versions, engine-to-partition mappings, process-slot claims, authority deadlines, and release/readiness acknowledgments. This is cluster control state, not per-task state. Static assignment initially uses operational exclusion instead.

## Tasks and memory indexes

A task creation snapshot contains fixed bounded membership and complete per-input data:

```text
Task:
  taskId, partitionId, project incarnation, sourceSystem
  work kind, compatible capability/contract, createdAt
  inputs[]:
    inputId, entity identity, recordLifetimeId
    capturedRevision?               # impact resolution
    capturedBounds, capturedMetadata, capturedSubscriptionIds
    view/definition or impact-resolution contract identity
    eligibility/deadline
```

In the implemented format, `TaskBatch { id, inputs: Vec<Task> }` is the durable
worker ownership unit and `TaskBatchCreated` records its full membership. The
compatibility type `Task` holds one frozen input, so its `id` is the logical
`inputId`; `TaskBatch.id` is the logical `taskId`. The existing `task_id` fields in
`InputCompleted` and `Reconciled` name that input ID. Legacy `TaskCreated(Task)`
records recover as singleton batches whose batch ID equals their input ID. This
mapping preserves old journals without reinterpreting historical inputs.

An input can finish and release its slot independently of its siblings. The
remaining inputs keep their original batch ID, input IDs, order, frozen bounds,
and contracts after partial reconciliation or restart. A worker slot belongs to
the batch; issuing several independent single-input worker calls concurrently
does not create a multi-input task. See [multi-input tasks](multi-input-tasks.md)
for the implemented admission and worker interfaces.

Ephemeral ready-queue membership is provisional until assignment. Changed source
demand can remove individual unassigned inputs without a journal event; clean
siblings keep their identities and order, and durable entity demand remains.
Assigned input snapshots are never rewritten by this mechanism. See
[source-change invalidation](ready-queue.md#source-change-invalidation).

The owner maintains an index `(recordLifetimeId, work slot) -> unfinished input`,
scoped to the corresponding entity identity. A work slot identifies the rule or
subscription/view/version. Short serialized admission reservations plus this
reconstructed index prevent duplicate local admission while creation I/O runs.
Reservations consume bounded capacity. Checkpointed dispatch waits for creation
durability; ephemeral admission is memory-only. Completed-but-unreconciled inputs
retain their slots until durable source settlement (and, for checkpointed inputs,
its journal marker).

Other in-memory indexes locate current claims, due retries, blocked work, accepted pages being applied, and outcomes awaiting reconciliation. They need no independently indexed durable task rows. Demand queries discover entities never admitted to a task; notifications only reduce latency. Bounded scans must eventually expose all pending work, and stale candidates must be revalidated.

Independent operation-local state may perform ingestion or result I/O in parallel;
the owner reserves affected input IDs and installs returned transitions without
interleaving another operation on those inputs. Shared entity records still use
CAS, including when two resolver pages reach the same target. The prototype's
sequential `Engine` remains a baseline, while `ConcurrentCoordinator` implements
this overlap; neither requires a lock spanning the whole durable operation.

| Execution state | Ephemeral | Checkpointed |
| --- | --- | --- |
| Frozen creation and per-input completion | Memory only | Journaled |
| In-process ownership | Memory only | Memory only; remote durable claims are future work |
| Intermediate pages/continuations | Memory only | Applied-page continuation journaled |
| Short retries and intermediate diagnostics | Memory only | Memory only; durable retry state is future work |
| Recovery | Rediscover demand with fresh identities | Restore frozen inputs, acknowledged continuation and final outcomes |

Loss of memory never removes the only work obligation. It may lose progress.
Both modes are implemented; their exact barriers and migration limits are in
[execution modes](task-execution.md). The term “restartable” is retired. Durable
claims, accepted-but-unapplied pages, live promotion and restored absolute expiry
remain future protocols. Current workers run in
process with input reservations; an external claim/renewal/lease protocol is not
implemented.

## Journal records and commit ordering

Each stable partition has an ordered stream. The distributed protocol carries
`entryId`, `partitionId`, physical position, `assignmentVersion`, `instanceId`,
type, and payload. The implemented exclusive local stream has a fixed owner and
does not yet encode assignment/adoption metadata. Its `Initialized` record binds
the stream to the database identity and immutable configuration; frame positions
provide replay cursors.

| Event | Required meaning | Implemented profile |
| --- | --- | --- |
| `Initialized` | Bind a local stream to its coordination database and configuration | Implemented |
| `PartitionAdopted` | Authorized assignment/owner boundary for replay | Future distributed protocol |
| Task creation | Stable task identity, creation age, fixed membership, full frozen inputs | `TaskBatchCreated`; legacy singleton `TaskCreated` remains supported |
| `TaskPromoted` | Atomic bounded snapshot of remaining execution, including preserved claims and any partially applied page | Future checkpointed protocol |
| `ClaimGranted`, `ClaimRenewed` | Checkpointed attempt identity and absolute expiry | Future checkpointed protocol |
| `PageAccepted` | Checkpointed input/claim/page IDs, bounded targets, continuation, final-page flag | Future checkpointed protocol |
| `PageApplied` | All accepted page target merges are durable; continuation may advance | Future checkpointed protocol |
| `InputProgress` | Applied-page continuation for checkpointed execution | Implemented per input |
| `InputCompleted` | Resolver exhaustion or verified view coverage for checkpointed execution | Implemented per input |
| `InputFailed`, `InputBlocked` | Checkpointed retry and diagnostic state | Future checkpointed protocol |
| `InputCanceled` | Durable cancellation/supersession of checkpointed work; no successful coverage, live demand preserved | Future lifecycle protocol; ephemeral preparation cancellation has no journal event |
| `Reconciled` | One input's outcome is settled; its slot can be released | Implemented per input |
| `ReconciliationCheckpoint` | Fully settled prefix of outcome reconciliation, optionally batched | Future compact checkpoint protocol |

The journal ordering below applies to checkpointed execution. Ephemeral execution
uses the same target/publication-before-source-reconciliation barriers without
task journal events; see [execution modes](task-execution.md).

```text
commit entity demand                         → acknowledge ingestion
commit task creation snapshot                → dispatch work
checkpointed page: commit all target merges  → commit InputProgress → advance continuation
commit TaskPromoted                          → rely on detailed journaling
checkpointed page: commit PageAccepted       → apply targets durably → commit PageApplied
publish/verify view output                   → commit InputCompleted
finish resolver traversal and target merges  → commit InputCompleted
commit InputCompleted                       → reconcile entity by CAS → commit settlement → release input slot
```

A nonfinal resolver page needs a usable continuation; a final page must have none. Continuation advancement never precedes durable target application. Reapplying a partially applied page is safe under demand merging and revision rules, although it can cause redundant work.

These are per-input barriers. Independent inputs can share a CAS batch or journal
flush without waiting for unrelated siblings to settle. A whole task creation
snapshot occupies one complete record; an append batch containing several such
records may leave any complete-record prefix. A surviving `TaskBatchCreated`
restores its full frozen membership, never a partially decoded batch.

The future promotion protocol reserves the affected task's transitions and queues
its concurrent answers while capturing a consistent bounded snapshot; independent
tasks may continue. Prefer a fully applied page boundary; otherwise include the
accepted partial page for replay. Preserve captured claim IDs and absolute
expiries. Commit promotion before recording transitions that depend on it. If
promotion is lost or filtered out at reassignment, unfinished work restarts.
Preserve original task creation age so repeated crashes cannot indefinitely defer
promotion. Policies may use duration, fan-out, memory, backoff/blocking, or a
planned move; thresholds remain unqualified.

An append timeout is not rollback. Resolve the surviving history before making
dependent decisions; do not blindly resend an uncertain transition. The exclusive
single-writer file profile stops and reconstructs state through sequential replay,
so it needs no historical lookup or append-deduplication index. Other journal
backends must qualify their own ambiguity-resolution protocol. Group commit is
allowed, but dependent acknowledgment or dispatch waits for known durability.
Independent complete records may share a synchronization without an atomic batch
envelope: every surviving prefix must be safe to replay.

In the implemented concurrent owner, uncertainty fences fresh coordinator work
across all operation fragments sharing that journal, including append-dependent
transitions. A successful sibling cannot clear that fence. Already-issued physical
writes may finish, but fresh decisions require closing and reopening through the
surviving prefix. Canceling a caller's
wait after the actor accepts a request is different: the owned operation continues
and shutdown drains accepted work. The sequential API must likewise stop if an
actual journal transition future is interrupted. See [concurrency](concurrency.md)
for acceptance, cancellation, and shutdown boundaries.

## Completion reconciliation

Before any mutation, validate entity record lifetime, work/contract identity, project/subscription applicability, and current storage version. Never recreate a missing record merely to reconcile an old outcome. Authoritative absence is different from a read failure.

For impact resolution, after all targets are durable:

```text
if current.pendingRevision == input.capturedRevision:
    clear represented impact demand
else:
    preserve current demand
# Do not reset pendingRevision.
```

The completed input can retire even on a revision mismatch: remaining entity demand will produce a fresh snapshot. Never clear unrelated subscription demand.

For view refresh, merge coverage monotonically and reevaluate **current**, not merely captured, bounds using the formula in [design.md](design.md#time-coverage-why-independently-refreshed-views-converge). A concurrent revision/change does not force another refresh when verified coverage already exceeds it. Equality still leaves demand pending.

Reconciliation is idempotent. In checkpointed mode it follows journal completion; ephemeral
outcomes remain in memory until source settlement. Keep a slot until its outcome
is reconciled or authoritatively inapplicable. Ephemeral source CAS establishes
durable settlement; checkpointed execution also writes `Reconciled` before recycling the slot;
otherwise replay could see two live inputs for it. A reconciliation watermark may
pass only a fully settled prefix, never an unresolved outcome. The prototype
retains history rather than implementing snapshot or prefix-checkpoint retention.

CAS batches report success, conflict, or uncertainty per entity. Reconciliation
can settle successful siblings while retaining outcomes (journal-backed in checkpointed mode) for
unresolved inputs. Retry only unresolved mutations from authoritative current
state; do not resend stale replacement records or rerun a materializer merely
because reconciliation conflicted. Several outcomes affecting one entity may be
merged into one CAS while preserving each input's lifetime, revision, subscription,
and coverage predicates. Deferred result handling is specified in
[the batching contract](batching.md).

An already-issued old-owner CAS may safely succeed after reassignment if its original lifetime/version/revision predicates still match. On conflict, the expired owner must stop rather than reread and recompute. Its completion journal entry might be filtered out while the CAS succeeds; this remains safe because target effects/publication preceded completion and the CAS cannot erase newer demand. Recovery may repeat execution.

## Worked example: state transitions

Use the [design example](design.md#shared-example-a-price-change-reaches-two-views): `shop-a/i1`, subscriptions `s-price` and `s-product`, Price `p1`, Variant `v1`, Product `product1`, and first change time 10. Let Price belong to partition A and Variant to B. Record lifetimes `LP`, `LV`, and `LProduct` below are illustrative. Revision 7 is an illustrative next revision, not an initialization requirement.

### 1. Ingest and discover

CAS/create Price state, committing all relevant demand together:

```text
Price p1, lifetime LP:
  metadata: {sku: sku1}
  price-variant:
    pendingRevision: 7
    pendingBounds: [10,10]
    pendingSubscriptionIds: [s-product]
  (s-price, prices, 1):
    pendingBounds: [10,10]
    coveredThrough: absent
```

Only after commit may ingestion acknowledge. A crash before acknowledgment may cause duplicate delivery; an exact duplicate while this demand is pending adds no new revision. A crash before scheduling loses nothing: pending queries rediscover the record.

### 2. Freeze and dispatch propagation

A's owner reserves the slot and journals a task creation snapshot containing
`T / p-input`, `LP`, revision 7, bounds `[10,10]`, SKU, rule contract, and
`[s-product]`. In the implemented multi-input format this is
`TaskBatchCreated(T, inputs=[p-input])`; a larger compatible batch follows the
same per-input ordering. Dispatch follows known journal durability. Price state
has no task pointer and its revision remains 7.

A crash after creation restores the task and index. This trace uses checkpointed execution; in-process ownership is reconstructed and frozen inputs resume from any acknowledged continuation. An ambiguous creation append must be resolved rather than blindly creating another task.

### 3. Apply the Price-to-Variant page

The resolver returns `v1`. A durably CAS/create merges into Variant:

```text
Variant v1, lifetime LV:
  variant-product:
    pendingRevision: rV
    pendingBounds: [10,10]
    pendingSubscriptionIds: [s-product]
```

Only then may A advance the continuation. B need not be online: shared durable demand is discoverable later. There is no Variant view slot in this example.

After the final page, A commits `InputCompleted(p-input, impactResolutionExhausted)`
against the frozen revision-7 input, then CAS-clears Price's matching impact
demand, retaining revision 7. A durable `Reconciled(p-input)` releases the slot.
Its independent Price refresh slot remains pending. If a new change already
advanced the rule to revision 8, revision 7 completion preserves that demand.

A crash after the target merge but before completion repeats resolution. A crash after journaled completion but before CAS repeats reconciliation only. A delayed duplicate after clearing reopens demand at a revision greater than 7, so replaying the old completion cannot clear it.

### 4. Propagate to Product and schedule views

B similarly journals Variant work, durably merges `[10,10]` into Product's `(s-product, products, 1)` refresh slot, journals exhaustion, and reconciles Variant.

With stability 2 and maximum latency 30, the refresh eligibility for `[10,10]` is `min(12,40) = 12`. Price and Product owners independently journal eligible refresh snapshots. If propagation reaches Product after 12, it is already eligible; no hop resets the deadline.

### 5. Reconcile independent coverage and a concurrent change

Price publication proves coverage 13. Its owner journals that completion and CASes Price coverage to 13, clearing `[10,10]` because `13 > 10`.

Product assembly's oldest contributing boundary is 12, so its result proves only coverage 12. Before reconciliation, the price change at 14 has propagated and Product bounds are now `[10,14]`:

```text
Before reconciliation: pending=[10,14], coveredThrough=absent
After coverage 12:     pending=[12,14], coveredThrough=12
After later coverage 18:
                        pending=absent, coveredThrough=18
```

The first result cannot clear time 14, even if publication finishes after 14. A subsequent result of exactly 14 would still leave `[14,14]`. Coverage 18 clears it. If the second event arrives only after coverage 18 has been stored, direct refresh demand for time 14 is already covered; required propagation still follows its own rules.

Price separately receives and refreshes its time-14 demand. Successful Product output does not clear Price coverage state. A crash after output publication but before completion may repeat publication; destination ordering or verification protects the existing result. A crash after completion only repeats reconciliation.

### 6. Reclaim only settled state

When all relevant entity demand is complete, lifetime/version CAS may delete a coordination record. Later old outcomes targeting that lifetime become inapplicable and must not recreate it. Removing retained coverage can cause redundant delayed work; that is allowed. Task history and snapshots must still preserve unfinished siblings and unreconciled outcomes, regardless of whether one entity record has been deleted.

## Failure tolerance and its assumptions

| Failure/race | Recovery behavior | Required assumption |
| --- | --- | --- |
| Lost notifications or unavailable target owner | Discover committed pending demand later | Discovery cannot permanently hide work; target store remains durable |
| Crash midway through target page | Rediscover ephemeral demand, or resume checkpointed applied-page continuation | Idempotent CAS merges; advance only after durable targets |
| Relationship set changes between traversals | A repeated lookup may return different targets | Additions/removals have complete independent events and deletion routing |
| Missing intermediate entity | End only the path covered independently by its deletion | Confirmed absence and sufficient routing; errors block/retry |
| Concurrent ingestion and completion | CAS retry under valid authority; revisions or coverage preserve newer demand | Atomic single-record mutations and non-repeating lifetimes/revisions |
| Partial or uncertain CAS batch | Keep successes; reread and recompute unresolved entities while retaining their input obligations | Ordered independent per-item outcomes; uncertainty is not a failed write guarantee |
| Uncertain journal append or append batch | Fence fresh dependent decisions and reconstruct the surviving complete-record prefix | One qualified append order; never blindly resend an ambiguous transition |
| Lost promotion | Restart unfinished inputs | Creation and obligations survive; no transition depends on uncommitted promotion |
| Owner replacement or late append | Replay around authorized adoption marker; stale post-marker entries ignored | Total partition append order and qualified assignment authorization |
| Late materializer result | Reject obsolete claim; independently order destination writes | Worker lease is not an output fence; deletion resurrection remains unresolved |
| Lost committed authoritative storage | Outside the promised profile if no replica/recovery guarantee covers it | Backend durability must match the deployment's fault model |

Retries need not return the same relationship snapshot. For example, first finding A and B and later only A is safe only if B's removal has its own propagation path. Neither journaling nor retries repairs incomplete source events.

## Storage layer contracts and deployment profiles

**Coordination/control storage** must support conditional creation, authoritative point reads, atomic single-record CAS, and lifetime/version-checked deletion. Control reads beginning after a completed update must observe it or newer state; per-session read-your-writes is insufficient. Demand indexes may be eventually visible only if discovery remains complete and candidates are revalidated. Cross-record transactions and ownership-conditioned entity writes are not required.

Batch CAS preserves that per-record contract and reports an ordered outcome for
each mutation: known durable application, conflict, or uncertain application.
Independent successes may survive other items' failures. Conflicting and
uncertain mutations are recomputed from authoritative current state; callers
retain each input's obligation until its required effects are satisfied. Native
bulk commits are an adapter optimization, and the portable fallback may issue
individual CAS calls. [The explicit batching contract](batching.md) defines the
prototype's bounds, partial-result handling, and durability phases.

**Journal storage** must provide durable complete-record append and total order within each partition, including overlapping stale appends. Replay sees a consistent committed prefix: an append racing adoption must appear before the marker in its prefix or after it, never retroactively in an already-consumed prefix. Stable IDs, bounded payloads, safe snapshot lookup, and explicit append-ambiguity handling are required. No global cross-partition order or ownership-conditioned append is necessary.

The implemented exclusive file journal uses sequential frame-boundary replay and
stops after append uncertainty. It does not maintain historical entry-ID or task-ID
lookup/deduplication indexes. Writers generate unique identities and do not retry
ambiguous appends. Recovery streams bounded pages, retains live task/input state
and unreconciled outcomes, and rejects invalid live transitions; it does not load
settled history into memory. Assignment-version filtering and snapshots remain
requirements for a future distributed profile.

**Memory** may disappear on process loss. Local reservations and transition
installation must be serialized, capacity bounded, and indexes reconstructed
before serving. Independent I/O operations can overlap under those reservations;
CAS handles shared records and each input retains its durability barriers. Do not
treat volatile ephemeral claims as recoverable promises. Derived relevance
caches must use graph version/selection keys, and caches containing entity data
must be tenant-scoped.

| Profile | Promise and boundary |
| --- | --- |
| SQLite in memory | Ephemeral interruption tests; terminating the database loses state. Use one shared connection to avoid separate `:memory:` databases. |
| SQLite file-backed | One-host committed-state restart recovery. Verify WAL and `synchronous=FULL` at startup; acknowledge after commit. No replicated host-loss guarantee. |
| Shared coordination store plus accessible partition journals | Multi-engine operation if durability, discovery, assignment, replay, and maintenance contracts are qualified. Host-local journals require explicit transfer/reattachment. |

Use short transactions and separate entity/control commits from journal commits even in SQLite, so tests exercise portable recovery boundaries. Existing [backend assessments](../specs/storage-requirements.md#backend-assessment-scope) predate the journal model and do not qualify distributed adapters or establish capacity.
SQLite may commit several independently conditional entity writes in one native
transaction, but the public batch API promises independent per-record outcomes,
not a cross-entity transaction. Likewise, one journal sync may cover several
complete records without making their append batch atomic. The single-instance
profile's configuration and stream pairing are fixed; it does not implement the
shared-store assignment/control protocols described above.

## Snapshots, retention, and validation

A recoverable snapshot includes physical journal position, active assignment/adoption identity, every unfinished task and mode, authoritative checkpointed progress/claims, unreconciled outcomes, and reconciliation progress. Restore it and replay the suffix with version filtering. Never select snapshots merely by upload arrival time. Immutable tagged snapshots still need authorized publication/selection and GC; defer journal deletion until that protocol is qualified.
Snapshots and journal retention/GC are not currently implemented. Full sequential
replay remains proportional to retained history even though live recovery memory
is bounded; pending-demand discovery and live execution do not require loading
that history.

Retirement prevents new admission for retired identities. Cancellation preserves live demand and grants no coverage. Late unknown executor responses cannot recreate tasks. Logical retirement and physical cleanup remain separate.

Qualification of the full system must exercise real file-backed process restart
at creation, promotion, page acceptance/application, completion, reconciliation,
and snapshot boundaries; ambiguous responses; revision reopening; record
recreation; absolute expiry; subscription retirement; delayed appends on both
sides of adoption; stale snapshots; and overlapping entity CAS. The
[validation guide](validation.md) distinguishes current execution-mode and profile tests
from these future protocol requirements. Measure bytes/writes/flushes per input,
replay time, repeated work, promotion rate, memory, discovery lag, and
cross-partition fan-out. Correct contracts alone do not establish throughput.
