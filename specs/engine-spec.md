# Ripple Views — engine architecture

Status: background full-system architecture draft. Authoritative contracts live
in [system design](../docs/design.md), [data model](../docs/data-model.md), and
[partitioning](../docs/partitioing.md). The implemented single-instance subset is
documented in [the prototype guide](../docs/prototype.md),
[multi-input tasks](../docs/multi-input-tasks.md),
[concurrency](../docs/concurrency.md), and [batching](../docs/batching.md).
HTTP APIs, remote claims/leases, runtime project lifecycle, checkpoint promotion,
assignment markers, and snapshot/GC protocols below remain future work.

## Purpose and deployment

The intended full-system engine follows [the background requirements draft](design-spec.md). It would load platform entity types, propagation rules, and view definitions, manage runtime project registrations, accept project-scoped changes, and lease tasks to external impact resolver and materializer processes. Entity IDs and metadata are opaque domain data. The engine does not fetch source APIs or assemble documents.

The target architecture schedules directly from storage. Entity coordination records hold only demand and coverage. Partition owners would manage task state in memory backed by hybrid task journals: creation/completion for all tasks, detailed progress after promotion. There is no required internal broker, outbox publication marker, or notification queue. HTTP polling is a proposed worker transport; the current library uses in-process asynchronous Rust worker traits.

The implemented Rust prototype uses in-memory or file-backed SQLite and a local journal. A proposed distributed profile would use shared coordination-state storage and accessible partition journals, with configured source partitions and task operations routed to their assigned owners. Any authorized engine could merge entity demand across partitions. Process-local state must never carry the only copy of a work obligation. The authoritative storage contract is in [the data model](../docs/data-model.md); [storage-requirements.md](storage-requirements.md) retains background requirements and historical backend candidates.

## Platform startup specification

The following YAML illustrates the proposed full-system configuration. The
prototype instead persists an immutable Rust `Configuration` including projects
and subscriptions, and rejects incompatible reopen attempts.

```yaml
sourceSystem: catalog
entityTypes: [Category, Product, Variant, Price, Store]
impactResolutions:
  category-children: {from: Category, to: Category}
  category-products: {from: Category, to: Product}
  variant-product: {from: Variant, to: Product}
  price-variant: {from: Price, to: Variant}
  store-products: {from: Store, to: Product}
defaults:
  stabilityPeriod: 2s
  maxLatency: 30s
views:
  products: {entityType: Product, definitionVersion: 1}
  prices: {entityType: Price, definitionVersion: 1}
  stores: {entityType: Store, definitionVersion: 1}
```

Projects are not part of this static specification. Impact resolution IDs identify capabilities, including distinct relationships with the same endpoint types. View IDs and exact definition versions identify worker capabilities. Validate identifiers, entity references, scheduling settings, and compatibility with outstanding tasks.

Initially there is one source-system namespace and one entity type/reference per materializer invocation. Multiple source systems need namespaced declarations. Hot graph/impact resolver migration is unspecified; a restart cannot silently reinterpret a task's graph or worker contract.

## Target components

- **Project API:** manage runtime subscriptions, bootstrap, and retirement.
- **Partition runtime:** discover entity demand and serialize task admission, claims, answers, promotion, and reconciliation in memory.
- **Task journal:** durably record transitions and rebuild authoritative execution state through versioned replay.
- **Assignment controller:** static placement initially; versioned cooperative release/expiry and activation for dynamic rebalancing.
- **External executors:** resolve relationships or fetch, assemble, and publish view documents.

## Proposed runtime project API

```http
PUT    /api/projects/{projectId}
GET    /api/projects/{projectId}
PUT    /api/projects/{projectId}/views
DELETE /api/projects/{projectId}
```

Registration and selection replacement accept a desired set, for example `{"views":["products","prices"]}`. Validate against platform definitions. Updates use configuration revisions (`If-Match`) and mutation idempotency keys. Persist idempotency information with the same control-record mutation; a bounded retention window must be specified. An unchanged desired set is a no-op.

```text
ProjectRegistration:
    projectId
    incarnationId
    configurationRevision
    storageVersion
    lifecycle: registered | deleting | deleted
    subscriptions[viewId]:
        subscriptionId
        definitionVersion
        desired: enabled | disabled
        observed: provisioning | backfilling | active | retiring | retired
        bootstrapCheckpoint?
    reconciliationNeeded
```

The API can return `202 Accepted`: desired state and its reconciliation obligation are durable, not necessarily fully applied. GET exposes desired/observed state, scan progress, outstanding bootstrap work, blocked reasons, and cleanup status separately.

An external management system owns customer metadata. The engine owns only coordination identity, subscriptions, and trusted configuration references. Empty selections create no entity work. Unknown/deleted projects reject events; events never register projects implicitly. Reusing an external project ID allocates a new incarnation. Retain compact control tombstones and retired subscription identities for the required retry horizon.

Reverse reachability from enabled subscriptions determines relevant entity types/edges. Cache this derived graph by platform graph version and selected set; never share tenant entity data without tenant-scoped cache keys.

## Entity coordination state and task state

```text
EntityCoordinationState:
    identity: (projectId, incarnationId, sourceSystem, entityType, entityId)
    recordLifetimeId / storageVersion
    metadata
    impactResolutions[impactResolutionId]:
        pendingRevision
        pendingBounds?
        pendingSubscriptionIds
    viewRefreshes[(subscriptionId, viewId, definitionVersion)]:
        pendingBounds?
        coveredThrough?
        bootstrapDemand?             # refresh protocol still open
```

Entity coordination records contain no task IDs, reservations, claims, owner tokens, or execution status. Pending revisions are never reused within a coordination-record lifetime, including after clearing and reopening demand. Input changes advance revisions; scheduling does not.

Each partition owner reconstructs an in-memory task map and an index `(coordination-record lifetime, work slot) -> unfinished input`. Tasks are bounded fixed batches within one partition and compatible project/capability/contract. Inputs hold entity identity/coordination-record lifetime, captured revision/bounds/metadata/subscriptions, definition/contract identity, and eligibility/deadline. Claims, continuation, retry/blocked state, accepted pages, and outcomes evolve per input. Siblings complete independently.

## Partition assignment

This is the future multi-partition profile. The prototype has one logical
partition and operational single-process exclusion, without assignment versions.

Entity identity maps deterministically to a stable logical partition. Engines host multiple partitions; changing engine count does not change entity hashing. Changing the partition count/hash requires a separate migration. Journals/snapshots belong to partitions and must be accessible to their replacement owners. Batches never span partitions.

Static startup configuration is sufficient for the initial profile:

```yaml
assignmentVersion: 1
partitionCount: 4
assignments:
  engine-a: [0, 1]
  engine-b: [2, 3]
```

Validate unique complete assignment and engine identity. Deployment must prevent duplicate active processes in this profile. For reassignment, stop old engines, resolve their outstanding writes or use the versioned late-write rules below, publish the new version, and restart with access to the assigned journals. Executor processes need not stop.

For cooperative rebalancing, configuration becomes a durable CAS-controlled record containing active/pending assignment versions, engine-to-partition maps, process-incarnation slot claims, authority deadlines, and release/readiness acknowledgments. One authorized coordinator advances transitions; coordinator recovery must use CAS against the same transition rather than invent a competing version. This is control-plane state, not per-task ownership state.

1. Publish the next pending assignment. Participants are identified by engine identity and unique instanceId.
2. Old owners stop new decisions for relinquished partitions and acknowledge release. Failed refresh deadlines also stop fresh decisions. Journal writes already issued may finish later under their original version.
3. Authorize activation only after required releases or expiry of the old authority. A new process may claim a slot only under the configuration's replacement rules, not merely because it shares an engine identity.
4. Each new owner durably appends PartitionAdopted for its authorized version, restores the partition through that boundary, then announces readiness and begins processing. Readiness cannot be inferred from merely loading the configuration.

Every owner replacement, including restart with unchanged partition membership, allocates a newer assignment version. Startup during a transition must follow the replacement/expiry path; a new instance cannot acknowledge the old one's release merely by asserting the same identity. Duplicate slot claims are resolved by CAS before processing; a CAS conflict must be reread to distinguish another claimant from an unrelated update.

Refresh uses authoritative reads, a conservative deadline anchored to request start, monotonic elapsed time, and a qualified clock margin. Late responses cannot extend expired old authority. On expiry, stop admission, dispatch, claim renewal, result transitions, journal decisions, and entity-state reconciliation retries; resume only under valid authority. Timeouts end decision authority, not all in-flight effects. Exact activation predicates and clock parameters remain prerequisites for automatic timeout-based rebalancing.

## Partition journal and replay

This section describes the proposed distributed/checkpointed journal. Current
local event names, framing, byte-cursor replay, and fail-closed ambiguity handling
are specified in [the prototype guide](../docs/prototype.md) and
[multi-input task guide](../docs/multi-input-tasks.md).

The journal is an ordered durable stream. Each event has a unique entryId, partitionId, physical position, assignmentVersion, instanceId, type, and payload. Complete records have a well-defined append order; replay after an acknowledged append includes its committed prefix. A late old append must be ordered before or after an adoption marker, never inserted retroactively into an already-consumed prefix.

| Event | Contents / purpose |
| --- | --- |
| PartitionAdopted | Authorized assignment version and owner incarnation |
| TaskCreated | Task identity, creation time, fixed membership, complete frozen input snapshots |
| TaskPromoted | Bounded consistent snapshot of remaining execution, including active claims/expiries and pages if needed |
| ClaimGranted / ClaimRenewed | Input attempt and absolute expiry, checkpointed mode only |
| PageAccepted | Input/claim/page IDs, bounded targets, continuation and final-page flag, checkpointed mode |
| PageApplied | Accepted page's target merges are durable; advance continuation |
| InputCompleted | Impact resolution exhaustion or verified view coverage, both modes |
| InputFailed / InputBlocked | Checkpointed retry/diagnostic state |
| InputCanceled | Durable terminal cancellation/supersession, preserving live entity demand |
| ReconciliationCheckpoint | Settled prefix of outcome reconciliation, optionally batched |

The physical journal can contain stale entries. Authoritative task state is its version-filtered interpretation:

```text
restore snapshot state, position, activeAssignmentVersion
for entry in committed journal suffix:
    if entry is PartitionAdopted:
        validate assignment authorization and unique owner incarnation
        if entry.version > activeAssignmentVersion:
            activeAssignmentVersion = entry.version
            reset unfinished restartable execution to fresh-claim recovery
            preserve authoritative checkpointed state and valid claims
        elif entry.version == activeAssignmentVersion:
            accept only an idempotent repeat of the same adoption identity
        else:
            ignore stale marker
    elif entry.version < activeAssignmentVersion:
        ignore stale entry
    elif entry.version == activeAssignmentVersion:
        apply valid task state transition, deduplicating entryId
    else:
        stop recovery: newer-version event lacks its adoption boundary
```

The first active version is established by an authorized marker or snapshot. Do not filter all history by the latest version: valid entries before a later marker still establish state. Invalid/conflicting equal-version markers are errors, not permission to choose a writer arbitrarily. A marker must precede that version's execution decisions, not merely be written eventually after rebalance.

The new owner appends its marker before serving and replays through it to capture any old entries ordered before it. A pre-marker promotion survives; an old promotion arriving afterward is ignored. Reconstructed checkpointed claims retain their IDs and absolute expiries. New events about those claims carry the current engine assignment version, not the version that created the claim.

This provides logical fencing through replay. Storage need not reject stale appends, provide conditional append, or maintain a fenced partition-head record. It must serialize possible overlapping late appends without corrupting record order. Ambiguous appends must be resolved by entry identity/readback; do not dispatch or acknowledge a dependent durable transition until its commit is known. Group commit may amortize writes without weakening acknowledgment boundaries.

## Ingestion, scheduling, and cross-partition propagation

`POST /api/projects/{projectId}/changes` validates project incarnation and authoritative configuration, then CAS/create merges entity routing metadata, original bounds, relevant impact resolution demand/revisions, and direct view refresh demand not already strictly covered. Acknowledge only after durable demand. No relevant subscription means no coordination-state write.

Only the assigned partition owner schedules work for its entities. It discovers bounded pending candidates, excludes in-flight entity/work slots, captures immutable inputs, and serializes admission locally. Persist TaskCreated before dispatch; there is no entity-state attachment or creation-confirmation phase. Entity coordination state may change between capture and dispatch: the captured snapshot stays fixed and later reconciliation preserves newer demand. Revalidate coordination-record lifetime, lifecycle, and applicability where necessary; a read error is not absence.

Task creation is the coalescing boundary. View refreshes must already be eligible under design-spec.md. Bound batch input count, bytes, assembly time, and in-memory capacity. Fairness accounts for inputs/work rather than task count. Independent partitions execute concurrently; no global ordering or internal broker is required.

Engine A may CAS demand into an entity coordination record in B's partition. Its merge uses the original captured bounds and captured subscriptions intersected with currently enabled relevant subscriptions. It waits for target demand durability, not B's execution. B discovers pending demand even if notification is lost or its owner was unavailable. Cross-partition coordination-state writes remain concurrent CAS operations.

## Executor protocol

```http
POST /api/tasks/claim
POST /api/tasks/{taskId}/renew
POST /api/tasks/{taskId}/answer
```

Requests/answers identify partitionId, taskId, inputId, and claimId as applicable. Capabilities and bounded worker capacity govern dispatch. Route both modes to the partition owner; engine addresses are not stable task identities. Each attempt/page gets a unique claimId. Validate current unexpired claims, entity/project lifecycle, and the owner's current authority. Expiry is absolute; replay does not restart its duration. Serialize claim replacement, answer acceptance, and promotion locally.

Restartable claims/renewals are memory-only. Checkpointed grants/renewals are journaled before acknowledgment/dispatch. Exact recognizable answer retries can be acknowledged; they cannot overwrite accepted state. Recovery rejects old restartable claims and accepts restored checkpointed claims only while current, applicable, and unexpired.

Acknowledgment semantics:

- **received:** restartable page received in memory; entity demand guarantees replay if it is lost.
- **journaled:** the transition was durably appended under the responding assignment. Version filtering may discard it if it lands after a newer adoption marker; this is not an unconditional exact-response guarantee.
- **completed:** required effects and entity-state reconciliation are durable.

The public guarantee is durable work responsibility and eventual convergence, not preservation of every old response across reassignment. Authoritative checkpointed entries survive expiry/restart, but physical append success alone does not establish authority relative to a racing marker. Exact HTTP fields/statuses remain open. View refresh success is acknowledged after journaled verified completion or completed reconciliation, not mere receipt.

## Execution and promotion

Impact resolvers enumerate bounded pages. `done:false` requires a usable continuation; `done:true` requires null. API errors are not absence; missing required deletion routing blocks rather than returning empty success. Received targets are merged using the input snapshot and captured subscription scope.

Restartable mode applies pages and maintains progress in memory. Checkpointed mode journals PageAccepted before acknowledging it, applies its target merges, then journals PageApplied. Both modes advance continuation only after all targets are durable. Replay can repeat partial target application. A final impact resolution outcome is journaled as InputCompleted only after final-page application and complete traversal.

Materializers fetch/publish externally for one entity reference per invocation, even in a batch. They report verified coverage only after ordered publication or destination verification. Journal InputCompleted in either mode before entity-state reconciliation. Namespace is `(projectId,incarnationId,viewId,subscriptionId)` plus output identity, with `(definitionVersion,dataVersion)` ordering. Minimum input freshness strictly later than the change proves coverage. Destination lifecycle isolation and the stale-resurrection limitation remain unchanged.

Promote long/expensive work by elapsed time, pages/targets, memory, durable creation age, blocked/prolonged-backoff state, or planned moves. Renewal/page boundaries are convenient policy checks; there is no batch ownership lease to renew. Pause task transitions, capture a bounded snapshot, append TaskPromoted durably, then journal subsequent transitions. Queue concurrent answers until the boundary is resolved. Active claims can be preserved with exact IDs/absolute expiries; promotion does not persist executor computation.

Prefer boundaries after fully applied pages. Otherwise include the accepted page and replay it conservatively. An absent or stale promotion restarts unfinished inputs from their creation snapshots. Promotion should fit one atomic journal event initially; larger multi-part promotions need a separate commit protocol. Persist blocked/backoff diagnostics through promotion before promising their retention under the active history. Preserve creation age so crashes cannot reset promotion thresholds indefinitely.

## Entity-state reconciliation and in-flight old writes

Both modes reconcile journaled completion using coordination-record lifetime, work/contract identity, and captured subscription applicability. Entity coordination records have no matching task reference to check. Never clear unrelated subscriptions or infer completion from cancellation.

Impact resolution entity-state CAS:

```text
if pendingRevision == input.capturedRevision:
    clear represented impact resolution demand
else:
    preserve current demand
```

View refresh entity-state CAS:

```text
coverage = max(storedCoverage, input.reportedCoverage)
if pending bounds exist:
    if coverage > latestChangedAt:
        clear pending bounds
    else:
        earliestChangedAt = max(earliestChangedAt, coverage)
```

Coordination-state mutation checks its current storageVersion and lifetime. Reopening impact resolution demand always advances revision; old equal-revision completion cannot clear a later obligation. Coverage merges are monotonic within subscription/definition. A missing/recreated coordination record or retired scope makes an outcome inapplicable; authoritative reads distinguish that from errors. Reconciliation is idempotent and may replay after a crash.

An old write issued under valid authority can still succeed after reassignment. If its original predicates match, its effects remain valid. If it conflicts, the old engine checks authority before any reread/recompute/retry and stops if expired. Never transplant a queued decision to a newer version. Late demand merges may duplicate work; late destination writes require destination ordering.

A late completion entry may be ignored even if its corresponding entity-state CAS succeeded. This is safe only because impact resolution targets/publication were durable before completion, and coordination-record lifetime/revision/coverage checks prevent erasing new work. Recovery can perform redundant execution when its journal lacks that outcome; it cannot recreate a deleted coordination record merely to reconcile it.

Keep completed-but-unreconciled inputs in the in-flight index until settled. Batch reconciliation checkpoints may record a contiguous settled outcome prefix; non-outcome/ignored entries are not new obligations. Never advance past an unresolved outcome. Alternatively retain all history and repeat reconciliation in the initial prototype.

## Recovery, snapshots, cleanup, and lifecycle

Before scheduling or serving answers, restore the partition journal and in-flight index. Restart unfinished restartable inputs with fresh claims; restore checkpointed state, accepted pages, retry times, and valid claims. Reconcile outstanding completions before releasing their slots. Entity demand queries find work never admitted to the journal. Notifications are dispensable.

Snapshots record physical journal position, active assignment/adoption identity, all unfinished tasks and their modes, checkpointed progress/claims, unreconciled outcomes, and reconciliation progress. Do not snapshot volatile restartable claims as recoverable promises. Replay the suffix with version filtering. Retain journal history until a durable authorized snapshot and retention policy cover every outstanding obligation.

Snapshot publication/selection and garbage collection are privileged maintenance operations: a late upload cannot supersede a newer assignment's snapshot based on wall-clock arrival, and an old process cannot delete needed segments. Use immutable tagged snapshots and a qualified current-version publication/GC protocol; defer deletion until that protocol is implemented. Snapshot/head publication is not needed per task transition.

Delete entity coordination records with lifetime/version CAS only when their demand is complete. In-memory unfinished tasks may later find their coordination record absent; they must not recreate it during reconciliation. Removing retained coverage allows redundant delayed work. Journal retirement must prevent unknown late executor responses from recreating tasks.

Subscription retirement and project deletion durably stop admission for their identities and trigger scoped cleanup. Shared impact resolution inputs preserve captured subscriptions still enabled; no old work is reassigned to new lifetimes. Cancellation/supersession is journaled, preserves live demand, and cannot claim successful coverage. Publication already in progress needs namespace or destination lifecycle fencing. Physical cleanup and logical retirement remain separate.

## Local profile and qualification

Use Rust and one SQLite adapter for file-backed durable operation and ephemeral in-memory tests. File-backed mode uses WAL and synchronous=FULL, checked at startup; acknowledge after commit. Keep entity-state/control CAS and journal append as separate commits, even when one database could combine them. One shared connection avoids independent `:memory:` databases. Local SQLite is not a replicated distributed backend.

Test crash/lost response at creation, promotion, accepted page, target application, completion, reconciliation, and snapshot boundaries. Exercise delayed old-version entries on both sides of an adoption marker, stale markers/snapshots, overlapping in-flight entity-state CAS, absolute claim expiry, duplicate instance claims, and failure during rebalance. Measure append groups, bytes/writes per input, replay time, promotion rate, repeated work, discovery lag, and cross-partition fan-out.

## Open implementation choices

Static assignment and hybrid journal execution describe the broader target in this draft. The implemented prototype has one logical partition, restartable tasks, concrete local journal framing and payload limits, and stop/reopen handling for ambiguous append outcomes; see [the decision log](../docs/prototype-decisions.md). Cooperative rebalancing still needs exact configuration activation/CAS predicates, authority deadlines, coordinator recovery, incarnation claims, and clock margins. Checkpoint promotion, snapshot publication/GC, and remote transport responses remain unimplemented.

The prototype's additive routing-metadata policy is provisional. Generic metadata conflict policies, bootstrap refresh/coverage, graph/definition migration, remote cancellation quiescence, destination deletion ordering, and cluster capacity remain open. None requires restoring task bookkeeping in entity coordination state.
