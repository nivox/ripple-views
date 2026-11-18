# Ripple Views: partitioning and cooperating engines

Execution uses [ephemeral or checkpointed modes](task-execution.md). Ephemeral
replacement owners rediscover durable demand with fresh task identities;
checkpointed recovery retains frozen inputs and acknowledged continuations.
Journal adoption and remote claims below remain future distributed contracts.
The local implementation supports neither remote leases nor live promotion.

Stable source partitions distribute scheduling and execution coordination among engine instances. Entity demand is shared durable state; task history belongs to the partition. Moving a partition changes its authorized scheduler without changing entity identities, task identities, or the meaning of previously completed work.

This document complements [the design](design.md) and [the data model](data-model.md), consolidating the partition protocols in [engine-spec.md](../specs/engine-spec.md), [design-spec.md](../specs/design-spec.md), [storage-requirements.md](../specs/storage-requirements.md), and [price-flow-example.md](../specs/price-flow-example.md). Static assignment with full-stop reassignment is the initial profile. Cooperative versioned reassignment is the selected extension; its exact activation, timing, and maintenance protocols still require qualification.

The implemented [single-instance profile](prototype.md) has one logical partition
and an exclusive local journal. It supports bounded concurrent I/O under one
owner, but it does not implement the assignment records, adoption markers,
distributed claims, or reassignment protocol described below. Those sections
remain full-system design contracts. See [concurrency](concurrency.md) and
[multi-input tasks](multi-input-tasks.md) for current local behavior.

## Placement and load sharing

A deterministic function maps full entity identity—including project incarnation and source namespace—to a stable logical `partitionId`. The partition count/hash does not change merely because engines join or leave. Changing that function or partition count requires a separate migration protocol.

Configuration assigns each partition to one engine identity. Each active engine slot additionally identifies a unique process incarnation, `instanceId`. An engine may host several partitions; a large project's entities can span partitions. Example static placement:

```text
assignment version 11
engine-a: partitions A, B
engine-b: partitions C, D
```

Within an owned partition, the runtime serializes the short ownership transitions
for admission reservations, claims, response acceptance, promotion, and committed
state installation. It reserves admission capacity or affected input ownership
before releasing independent operations to perform I/O, then validates and
installs their outcomes. Ingestion, target application, and reconciliation for
independent inputs may therefore
overlap within the same partition. Entity CAS resolves shared-record conflicts;
the journal establishes append order. Operations on one input and its durability
barriers remain ordered. An owner mutex spanning an entire storage operation is
not required.

The owner rebuilds its task map and in-flight index from the journal before
serving. Batches never cross partitions or project incarnations; their membership
and identities survive partial completion and restart, while inputs finish
independently. Parallelism comes from bounded workers and independent I/O within
an owner as well as from independent partitions. There is no required global
task-completion order.

Work fairness accounts for inputs and their cost rather than only batch count. Scheduling prioritizes deadlines while maintaining project fairness. Impact resolution and view refresh have separate capacity controls. The specs do not yet choose a load metric, placement optimizer, autoscaling threshold, or hot-partition splitting protocol.
These are policy requirements, not a claim that the prototype's admission policy
has qualified fairness or sustained capacity; current behavior and validation
boundaries belong in the [implementation guide](prototype.md) and
[validation guide](validation.md).

## Crossing a partition boundary

Suppose Price `p1` belongs to A, Variant `v1` to B, and Product `product1` to C. A's resolver can durably merge the original Price change bounds and captured applicable subscriptions into Variant's coordination record. B's owner later discovers and schedules that demand, then merges Product demand into C.

A waits for **durable target demand**, not for B's execution. Any authorized engine may perform such cross-partition merges using ordinary entity CAS. The target owner can be temporarily offline, and lost notifications do not lose work. No internal broker, cross-partition journal order, or atomic transaction across the source task and target records is needed: target durability precedes source continuation/completion, so a crash repeats work rather than skipping targets.

All execution operations—claim, renew, answer, and checkpointed responses—route
to the current owner of the task's partition. Worker messages identify partition,
task batch, input, and claim as applicable; an engine address is not a stable task
identity. A batch ID does not replace per-input identity or turn a sibling's
success into coverage for the whole batch. External executor processes need not
stop when scheduling ownership moves.

## Assignment authority and adoption

Three identities serve different purposes:

| Identity | Role |
| --- | --- |
| Engine identity | Configured participant receiving partitions |
| `instanceId` | One process incarnation; distinguishes restart and duplicate processes |
| `assignmentVersion` | Increasing authorization generation under which decisions are made |

Every owner replacement, including restart with unchanged partition membership, receives a fresh assignment version. Two process incarnations cannot share an active slot. Polling configuration or reusing an engine name is not sufficient exclusion.

Dynamic placement uses a durable CAS-controlled configuration record with active/pending mappings and versions, process-slot claims, authority deadlines, and release/readiness acknowledgments. One authorized coordinator advances a transition. If it restarts, it resumes through CAS against that transition rather than creating a competing version.

A cooperative transition has four stages:

1. **Publish pending placement.** Identify the participating engine and process incarnations and proposed ownership.
2. **Quiesce relinquished partitions.** Old owners stop fresh decisions and acknowledge release. They may promote expensive work before relinquishing authority. Writes already issued retain their original assignment version and may finish later.
3. **Authorize activation.** Wait for required releases or qualified expiry of old authority. Claim replacement process slots through authoritative CAS. On a conflict, reread: it may be an unrelated control update rather than another claimant.
4. **Adopt and recover.** Each new owner durably appends `PartitionAdopted(version, instanceId)`, restores state through that marker, announces readiness, and then serves. Loading configuration alone does not establish readiness.

A restarting process cannot acknowledge a predecessor's release merely by claiming the same engine identity. Startup during a rebalance follows the same replacement/expiry authorization path.

## Freshness expiry stops decisions, not physical effects

Owners refresh assignment authority on a fixed interval using authoritative reads. The required time policy uses a conservative deadline anchored to request start, monotonic elapsed time, and a qualified clock margin. Delayed responses cannot renew authority after its deadline.

Once freshness expires, stop admission, dispatch, claim renewal, result transitions, new journal decisions, and entity reconciliation retries. Resume only under valid authority. Automatic expiry-based progression must bound old-authority renewal and serialize activation with configuration CAS. Exact predicates, deadline values, and coordinator recovery details remain prerequisites for dynamic deployment.

Expiry cannot retract network requests or disk operations already in flight. Correctness therefore also depends on version-filtered journal replay, entity-state CAS predicates, and independent destination ordering. An old decision must never be relabeled with a new assignment version.

## Journal order defines authoritative history

For distributed reassignment, each partition journal provides a total physical
append order and every entry carries its assignment version and process
incarnation. The physical log may contain late old-owner entries that do not
affect authoritative execution state. The current exclusive-writer local profile
does not yet encode these generations; it prevents another live owner from
opening its journal and reconstructs state before serving after restart.

Replay follows these rules:

1. Restore a qualified snapshot and its physical position and active adoption identity, or start from an authorized initial marker.
2. For a newer `PartitionAdopted`, validate assignment authorization and unique process ownership, then advance the active version. Reset unfinished ephemeral execution to demand rediscovery; preserve authoritative checkpointed state and still-valid claims.
3. An equal-version marker is valid only as an idempotent repeat of the same adoption identity. Conflicting ownership is an error. Older markers never move replay backward.
4. Apply valid task transitions for the active version under the backend's qualified entry-identity and append-retry contract. A backend that permits duplicate physical copies of a transition must keep their logical effect idempotent. Ignore lower-version task entries after adoption.
5. A higher-version task entry without its adoption marker is a protocol error; stop recovery rather than guessing authority.

Do not discard all history except the latest version. Valid entries **before** a later adoption marker still establish tasks, outcomes, progress, and claims.

The new owner appends its marker before serving and replays through it, capturing any old entries ordered ahead of it. A racing append must be ordered before the marker and visible in that prefix or after it. It cannot appear retroactively at a position already consumed. The journal must safely serialize overlapping appends, but need not reject stale writers or perform an ownership-conditioned append.

The exclusive local implementation generates unique transition IDs and never
blindly retries an ambiguous append. It fences all operation fragments sharing
that stream and reopens through the surviving sequential prefix. This profile
needs no historical entry-ID lookup or deduplication index; it does not qualify
the stale-owner and adoption races above. Group commit still preserves independent
complete records, and a failed append batch can leave a valid prefix.

## Cluster invariants and enforcing rules

| Invariant | Rule that preserves it |
| --- | --- |
| One authorized process makes fresh scheduling decisions for a partition | Unique complete placement, process-slot exclusion, release/expiry before activation, and fail-closed authority refresh. Static deployment must enforce exclusion operationally. |
| Reassignment preserves required work | Journals/snapshots belong to partitions and remain accessible; recover admitted inputs and reconcile outcomes before serving; discover unadmitted entity demand independently. |
| Late old-owner decisions cannot change authoritative execution after adoption | Journal entries retain original versions; ordered adoption markers filter stale suffix entries without discarding valid earlier history. |
| An obsolete marker cannot roll back authority | Versions advance monotonically; validate authorization and reject conflicting equal-version ownership. |
| Claims have the same meaning after recovery | Checkpointed claims retain exact IDs and absolute expiries; ephemeral claims are lost and replaced. New decisions about surviving claims carry current authority. |
| Crossing a partition never loses impact | Commit target demand before advancing the source page or completing its input. Source retries may duplicate merges. |
| In-flight entity writes cannot erase newer demand | Original lifetime/version/revision or coverage predicates remain mandatory; conflicting old owners cannot recompute without current authority. |
| Maintenance cannot destroy recoverability | Authorized snapshot publication/selection and GC preserve unfinished work, outcomes, and replay boundaries; stale processes cannot replace snapshots or delete needed history. |
| Output ordering does not depend on scheduler ownership | Destination enforces subscription/definition namespace and data-version ordering; claim expiry alone is insufficient. Deletion ordering remains unresolved. |

These invariants allow repeated execution and discarded late responses. They promise recoverable responsibility and eventual convergence, not uninterrupted service or preservation of every physically appended response.

## Example: cooperative reassignment with live work

Continue the Price example from [design.md](design.md#shared-example-a-price-change-reaches-two-views). Under version 11, process `a-1` on engine-a owns A and B; engine-b owns C and D. Price task `T` in A is traversing many related entities. Its creation is durable, and page target merges already made into B are durable independently of T's execution progress.

The controller proposes version 12 moving A to a new process `c-1` on engine-c, while B, C, and D retain their placement. Version participation and acknowledgment rules for the concrete configuration protocol must be specified during qualification.

1. The controller durably publishes the pending assignment. Process `a-1` observes it and stops admitting new A work. It may checkpoint T to avoid repeating its expensive traversal.
2. At a safe page boundary, `a-1` pauses task transitions and commits `TaskPromoted`, capturing the continuation for page 41 and claim C with absolute expiry E. A partially applied page would instead have to be finished or included for replay.
3. The old owner quiesces A and acknowledges release. If it failed, activation would wait for its qualified authority expiry. Previously issued requests may still be in flight.
4. The controller authorizes version 12 through CAS after the release/expiry conditions hold. Process `c-1` obtains its authorized slot, appends A's adoption marker, and restores through it.
5. Since promotion precedes adoption, `c-1` restores page 41 and claim C, whose expiry remains E. It announces readiness and accepts current, applicable C responses only before E. New journal transitions carry version 12.
6. Demand already merged into B is unaffected. B continues discovery and propagation. A resumes remaining work; stable task/input identities let responses route to the new owner.

A late old renewal illustrates why physical append success is not authority:

```text
position  version  entry
100       11       TaskCreated(T)
101       11       TaskPromoted(T, claim=C, expiresAt=E, nextPage=41)
102       12       PartitionAdopted(instance=c-1)
103       11       ClaimRenewed(C, expiresAt=E2)     # ignored
104       12       PageAccepted(T, C, ...)          # valid only if C is current and before E
```

Claim C survives with expiry E, not E2. Its origin in version 11 does not prevent version 12 from accepting it under the restored claim state.

Now consider a delayed promotion ordered **after** adoption:

```text
position  version  entry
100       11       TaskCreated(T)
101       12       PartitionAdopted(instance=c-1)
102       11       TaskPromoted(T, claim=C, nextPage=41)   # ignored
103       12       InputCompleted(T/input, ...)          # requires valid new execution
```

T has no authoritative promotion. The new owner restarts its unfinished input with a fresh claim and repeats traversal from the creation snapshot. Prior target merges remain durable. The repeated lookup may find different relationships; complete relationship-change/deletion events make this safe under the source assumptions. Position 103 cannot be justified by the discarded old claim alone.

Finally, an old entity reconciliation CAS may arrive after position 101. If its original predicates still match, it safely clears already-fulfilled demand, even if its completion journal entry is ignored. If newer state wins first, the CAS fails and the expired owner must stop. Durable target effects/publication before completion are what make the first case safe; the new owner may perform redundant execution.

## Recovery and maintenance across owners

Before accepting answers or dispatching work under the distributed protocol,
reconstruct all tasks and in-flight slots through the adoption marker. Restore
checkpointed accepted pages, retries, and valid claims; restart unfinished
ephemeral inputs; reconcile surviving outcomes before releasing their slots.
Restore batch ownership and frozen input identities, including batches with
settled siblings and remaining live obligations. Do not recover only the last
active worker or only tasks visible in an entity index. The implemented local
profile performs bounded sequential replay without adoption, snapshots, or
checkpointed progress; journaled unresolved outcomes remain undispatchable and
retain their slots until settlement.

Snapshots include physical journal position and active assignment/adoption identity as well as unfinished tasks, durable progress/claims, unreconciled outcomes, and reconciliation position. A late old snapshot upload cannot become current merely because it arrived last. Immutable uploads need a qualified publication/selection protocol; garbage collection additionally needs authorization to prove no needed history is deleted. Defer truncation until that protocol exists.

A worker acknowledgment may mean memory receipt, a durable append under the responding assignment, or fully durable effects and reconciliation. None makes a stale post-adoption append authoritative. View success requires journaled verified completion or completed reconciliation, never mere receipt. Exact HTTP response fields remain open.

## Assumptions and deployment limits

- Stable partition mapping is consistent across engines; mappings are complete and unique. Changing partition count/hash is outside reassignment.
- Replacement owners can access authoritative entity state, journals, snapshots, and control state. Host-local journals alone do not tolerate host loss; transfer/reattachment or shared durable storage is required.
- Journals offer ordered durable complete records and consistent prefix replay even with overlapping stale writes. Ambiguous append outcomes are resolved explicitly.
- Dynamic configuration uses authoritative reads/CAS, unique process-slot authorization, a recoverable coordinator, and qualified release/expiry/activation rules. Polling alone cannot exclude duplicate processes.
- Clock/freshness bounds and maximum renewal behavior are specified and tested. Source timestamp assumptions alone do not establish lease/control safety.
- Owners serialize local reservations and transition installation while independent I/O may overlap, stop fresh decisions on authority loss, and do not reissue conflicting entity mutations without renewed authority.
- Source propagation completeness, immutable references, deletion routing, destination ordering, and lifecycle isolation satisfy [the design assumptions](design.md#source-and-operational-assumptions).
- Work eventually receives capacity and storage/source services recover. No protocol promises bounded completion during permanent failure or overload.

For the initial static profile, validate assignment uniqueness and prevent duplicate processes operationally. Reassignment stops old engines, resolves outstanding writes or applies the versioned late-write rules, publishes a newer assignment, and restarts with access to the journals. Executors may continue, but ephemeral claims will not survive owner loss.
The current prototype is narrower: configuration and journal/database pairing are
fixed, the file journal supplies local process exclusion, and no assignment
version or moving-owner protocol is implemented. Reopening that local stream
after process loss is supported; it must not be presented as implemented
distributed reassignment or host-loss tolerance.

Before enabling automatic cooperative reassignment, qualify delayed/stale control reads, expiry and clock margins, duplicate process claims, restart during transition, coordinator failure, late journal entries on either side of markers, preserved claim expiry, stale entity CAS, and stale snapshot/GC attempts. The specs select the semantics above; they do not yet provide the complete race-tested control-plane implementation or a capacity-certified distributed backend.
