# Ripple Views: system design

Ripple Views coordinates source changes so multiple materialized views eventually reflect current source data. It records pending impact, follows configured relationships, schedules refreshes, and remembers proven coverage. External workers discover relationships and build outputs. The engine stores coordination state, not a replica of the source business data.

Read this document first, then [the data model and recovery trace](data-model.md) and [partitioning and cooperative reassignment](partitioing.md). These documents consolidate the repository specifications; they describe the intended contracts, not evidence that every protocol is implemented or qualified. Unresolved decisions are called out explicitly.

The [single-instance prototype](prototype.md) implements a bounded subset of
these contracts. Its [decision log](prototype-decisions.md) records provisional
implementation choices and the validation needed before extending that scope.
The implemented profile includes durable multi-input tasks, SQLite coordination
state, an exclusive local journal, and both a sequential coordinator and an owner
that overlaps independent I/O operations. Checkpoint promotion, distributed
assignment, and dynamic project/view lifecycle remain design targets. Concrete
interfaces and limits are described in [multi-input tasks](multi-input-tasks.md),
[concurrency](concurrency.md), and [batching](batching.md).

## Entities, relationships, and responsibilities

A **source entity** is an identifiable upstream object, such as `Price/123`. Its **entity type** defines its category. An **entity reference** locates it within `(projectId, incarnationId, sourceSystem, entityType, entityId)`. IDs are opaque. A project incarnation distinguishes successive registrations using the same external project ID.

The platform defines entity types, impact rules, resolver capabilities, and view definitions. Projects own separate source data, relationships, coordination state, and outputs. An external management system registers projects and selects their views at runtime.

| Concept | Responsibility |
| --- | --- |
| Change-propagation graph | Directed rules describing which entities a change can affect |
| Impact resolution | Finding affected references for one rule and one changed reference |
| Impact resolver | External worker implementing that lookup, including cross-API joins and resumable traversal |
| View definition | Specification of a derived representation, its source entity type, and materializer contract |
| View dependency | Registration connecting an entity type to a view definition that needs refresh when that type is affected |
| View subscription | One continuous enablement of a definition for a project |
| Materialized view / view document | Persisted collection / one addressable derived record in that collection |
| Materializer | External worker fetching contributing data, assembling a document, and publishing an update or removal |
| Entity coordination state | Engine knowledge of demand, routing metadata, revisions, and view coverage |

The propagation graph describes impact, not assembly order:

```text
Price ──price-variant──> Variant ──variant-product──> Product
  │                                                    │
  └──> Price view refresh                               └──> Product view refresh

Category ──> child Categories and assigned Products
Store ──> associated Products
```

A Product materializer can fetch Product, Variant, Price, Category, and Store source data. It does not wait for the Price materialized view. The engine does not interpret projection trees, source queries, or field-level assembly rules. Initially each materializer invocation handles one entity reference and output identity, even when several inputs share a task.

Propagation marks potential impact; it does not claim that the target source entity was physically modified. Each target receives the **original change bounds**, rather than the time a resolver ran. An entity type may have several outgoing rules and dependent views, or none.

## Selecting the work a project needs

Compute relevance by reverse reachability from entity types registered by enabled views, including a zero-edge path. An edge is relevant if its target can reach such a type. Compute a fixed point for type-level cycles; instance-level traversal must still terminate.

| Enabled views | Price | Variant | Product |
| --- | --- | --- | --- |
| Products | Propagate | Propagate | Refresh |
| Products and prices | Propagate and refresh | Propagate | Refresh |
| Prices | Refresh | No work | No work |
| None | No work | No work | No work |

A materializer's selection predicate must not suppress propagation needed by another view. Product-only projects still need temporary Price and Variant coordination records.

Each continuous enablement gets a unique subscription ID. Demand and coverage belong to that subscription and definition version. Disable/re-enable creates a new subscription; it cannot inherit the old one's coverage or results. Unchanged subscriptions retain progress when other selections change. Resolver inputs capture the subscriptions they serve; propagation retains only captured subscriptions that are still enabled and relevant. Old tasks never acquire newly enabled subscriptions.

## Time coverage: why independently refreshed views converge

A refresh must prove what changes its published data can cover. Finishing after a change is not sufficient: one contributing value might have come from an older cache entry.

Every contributing read has a **freshness boundary**, including relationship lists, every traversed page, and confirmed absence. For an uncached read, use request start time conservatively. A cached value needs its original justified boundary; cache insertion time alone proves nothing. All required reads must succeed before publication. A confirmed missing branch may be omitted; a read failure fails the attempt.

For a completed assembly:

```text
dataVersion = coveredThrough = minimum freshness boundary of all contributing inputs
change at T is covered exactly when coveredThrough > T
```

Coverage is exclusive. Equality is insufficient, including when timestamps have coarse resolution. `coveredThrough = C` means this published result is fresh enough to account for relevant changes strictly before `C`, subject to the source visibility assumptions below. It is not a snapshot of the entire source at `C`: reads can observe different, later states.

For example, a Product document whose contributing boundaries are `12`, `15`, and `16` has coverage `12`, even if publication happens at `20`. It covers a change at `10`, but not one at `12` or `14`. A Price view may already have coverage `17`. The views need not move in lockstep; each subscription tracks its own evidence.

The materializer orders output writes by `(definitionVersion, dataVersion)` within `(projectId, incarnationId, viewId, subscriptionId, output identity)`. It reports success only after publication or verification that the destination already has sufficient coverage for that subscription and definition. Lease expiry does not stop an old worker from writing; destination ordering must independently prevent older updates replacing newer ones.

The engine monotonically merges verified coverage with current demand, including events received while the refresh was running:

```text
coverage = max(storedCoverage, reportedCoverage)
if pending bounds exist:
    if coverage > latestChangedAt:
        clear pending bounds
    else:
        earliestChangedAt = max(earliestChangedAt, coverage)
```

The adjusted earliest bound is conservative; it need not equal an actual event timestamp. Failures never advance coverage. Resolver completion time and pagination cursors provide no view coverage.

This supports convergence because complete propagation eventually delivers each change's original time to every required view, durable demand survives interruption, and repeated successful refreshes eventually obtain boundaries strictly beyond the remaining changes. This requires available workers/storage/source APIs, eventual discovery and retries, and freshness that can advance. Intermediate outputs may mix read times; there is no atomic cross-view snapshot or exactly-once execution guarantee. Source deletion has an additional unresolved caveat below.

## Scheduling and bounded execution

Pending bounds summarize the earliest and latest outstanding change times. Impact resolution has no stability delay. View refresh eligibility is:

```text
eligibleAt = min(latestChangedAt + stabilityPeriod,
                 earliestChangedAt + maxLatency)
```

The stability period coalesces bursts; maximum latency prevents an endless burst from postponing admission indefinitely. Propagation consumes that same latency budget because original timestamps survive every hop. Delayed events may already be eligible.

Task creation fixes the input snapshot and ends coalescing for that input, even if a worker claims it later. Subsequent changes accumulate separately in coordination state. Retry times additionally restrict failed inputs. Admission ordering is configurable: the prototype supports round robin across projects and work types and max latency based on original outstanding age, as defined in [scheduling policies](scheduling.md). These policies share eligibility, compatibility and durability rules; additional policies may choose different admission priorities. Global fairness/deadline qualification and separate capacity controls for propagation and materialization remain broader system work. Maximum latency is a scheduling target, not a completion promise during overload or failure.

A task is a bounded batch of compatible inputs sharing execution ownership. Batches stay within a partition and project incarnation and share source system, work kind, and contract. Resolver inputs share a rule ID; refresh inputs share view definition/version and entity type. Bounds, subscriptions, progress, and completion remain per input. Bound input count, bytes, batch assembly time, and worker concurrency; do not wait indefinitely for a full batch.

Task batching is distinct from combining storage writes or journal appends. A
checkpointed task's membership survives recovery; sharing one CAS request
or journal synchronization does not give unrelated inputs shared completion or
an atomic commit. A successful input can settle while a sibling remains pending.
The implemented `TaskBatch` retains its identity and remaining input identities
through that partial progress; legacy singleton creation records remain readable.

One owner serializes short transitions that reserve admission capacity, validate
input ownership, and install committed results. Independent ingestion, discovery,
target application, and reconciliation may perform I/O concurrently within one
partition. Operations on the same input remain serialized, and overlapping writes
to the same entity use authoritative reads and CAS. Ownership serialization does
not require holding an owner lock across an entire database or journal operation.
Every input still obeys its own target-durability, publication, completion, and
reconciliation barriers.

Tasks use **ephemeral** or **checkpointed** execution. Ephemeral task state is
in memory; durable entity demand survives loss of that state. Checkpointed tasks
journal frozen creation, applied-page continuations, completion and settlement.
Both modes preserve target-before-source-settlement ordering. Live promotion,
durable claims and accepted-page recovery remain future extensions. The exact
current protocols and mode-switching limits are in [execution modes](task-execution.md).
Scheduling fairness and performance remain
qualification requirements; the [implementation guide](prototype.md) and
[validation guide](validation.md) describe current behavior and known limits.

## Invariants and the rules that preserve them

| Invariant | Enforcing rule and reason |
| --- | --- |
| Acknowledged required work remains discoverable until fulfilled | Commit entity demand before ingest acknowledgment and preserve it until required effects and guarded source reconciliation are durable. Checkpointed execution additionally journals creation before dispatch and retains outstanding history. Notifications are optional hints. |
| Propagation never skips unapplied targets | Durably merge every target of a page before advancing its continuation; reconcile exhaustion only after the final page is applied. Checkpointed execution journals applied progress and exhaustion. Partial failure repeats work. |
| Old resolver completion cannot erase new demand | Capture a non-repeating pending revision and record lifetime. Clear only the matching lifetime, rule/contract, subscription scope, and revision; preserve mismatched current demand. Scheduling does not change revisions. |
| Coverage never claims unproven freshness | Use minimum input freshness, strict `coverage > change`, and verified ordered publication before recording success. Failures and cancellations establish no coverage. |
| Coverage cannot move backward within its scope | Reconcile with `max`, and order destination updates independently of executor claims. Keep subscription/definition scopes distinct. |
| Projects and enablement lifetimes remain isolated | Carry incarnation, subscription, and contract identities through events, frozen inputs, reconciliation, cache keys, and outputs. Never repurpose old work. |
| Recovery cannot reinterpret historical work | Checkpointed inputs retain frozen contracts and identities through recovery. Ephemeral recovery creates new inputs from current demand under validated immutable configuration. Reject obsolete responses. Graph changes need a migration protocol. |
| Only the authorized partition owner makes fresh execution decisions | Serialize local reservations and transition installation, reconstruct the in-flight index before serving, and apply versioned adoption boundaries during reassignment. Independent I/O may overlap; cross-partition demand merges remain allowed. |
| Cleanup cannot remove the last work obligation | Delete only fulfilled entity demand using lifetime/version CAS; retain needed journal history and protect snapshot selection/GC against stale owners. |

These are conditional guarantees: storage, source, lifecycle, and destination contracts are part of the proof. In particular, monotonic update ordering alone does not solve deletion resurrection.

## Shared example: a price change reaches two views

Project `shop-a`, incarnation `i1`, enables `prices` as subscription `s-price` and `products` as `s-product`, both definition version 1. Price `p1` has SKU `sku1`; Variant `v1` has that SKU and belongs to Product `product1`.

1. Price `p1` changes at `T0 = 10`. Ingestion durably records routing metadata and `[10,10]` demand. It creates direct Price refresh demand and `price-variant` demand for the Product subscription before acknowledging the event.
2. The resolver maps `p1` to `v1`. It durably transfers `[10,10]` and the captured Product subscription. Variant resolution then transfers those bounds to `product1`. These transfers work across partitions and do not require target owners to be online.
3. The Price refresh and Product propagation run independently. With stability period 2 and maximum latency 30, `[10,10]` becomes refresh-eligible at time 12.
4. The Price materializer publishes coverage 13. The Product materializer fetches all contributing data and publishes coverage 12. Both cover the original change at 10, despite having different coverage and completion times.
5. While Product assembly runs, another price change at 14 propagates. Product coverage 12 clears only older demand; the change at 14 remains. A later Product refresh with coverage 18 clears it. The Price subscription independently requires sufficient coverage for that change too.
6. When changes stop and all required refreshes finish, both views reflect current source data. No ordering between Price publication and Product assembly was required.

[The storage trace](data-model.md#worked-example-state-transitions) follows these same identities and times through CAS, journal entries, and crashes.

## Source and operational assumptions

- Events carry project incarnation, reference, original change time, and sufficient routing metadata. Delivery and configured propagation collectively cover all relevant changes.
- Source APIs expose a change before its event, for direct reads and relationship queries. Clock drift is negligible relative to source timestamp resolution; lease/control timers need a separately qualified bounded-time policy.
- References and secondary keys are immutable. Movement uses deletion and recreation. Entity IDs and secondary keys are not reassigned within a source namespace; secondary-key reuse is unsupported.
- Equal timestamps can carry new routing information. Metadata must be merged and reprocessed, not deduplicated by time alone.
- Relationship traversal is resumable, for example using keyset pagination and predicates. Cross-API joins belong to resolvers.
- Relationships created behind traversal/bootstrap cursors have their own events and propagation paths. Relationships removed between retries likewise have independent removal events with sufficient routing.
- Deletion events collectively preserve routing through missing intermediate entities. Confirmed absence can end a path only when deletion independently carries its impact; API errors and missing required metadata cannot become empty successful results.
- Propagation is complete and terminates at the entity-instance level. A Category type self-edge is acceptable for an acyclic hierarchy; arbitrary entity-instance cycles require another termination design.
- Durable stores meet the contracts in [data-model.md](data-model.md), destinations enforce publication/lifecycle contracts, and pending work eventually receives execution capacity.

## Lifecycle, bootstrap, and remaining design boundaries

The lifecycle protocols in this section describe the full system. The current
prototype opens with fixed project, subscription, graph, and contract identities
and rejects incompatible persisted configuration. It does not implement runtime
registration changes, bootstrap scans, retirement, or distributed reassignment.

Project updates durably record desired configuration and reconciliation responsibility. Reads starting after a completed update must see it or newer state across engines. An unchanged selection is a no-op; events never implicitly register unknown/deleted projects.

Enable live routing **before** a resumable bootstrap scan. The scan emits refresh work while live events remain accepted. Scan exhaustion and completion of emitted work are distinct observable facts. Bootstrap must not fabricate source change timestamps; its exact demand/coverage protocol remains open. A definition change increments `definitionVersion` and requires a new scan independent of old coverage; destination rollout/cutover is external.

Disabling a subscription stops admission and retires its work while retaining shared propagation needed by other subscriptions. Deregistration rejects events and asynchronously cleans that incarnation. Physical output purge is separate. In-progress writes can race retirement, requiring namespace or destination lifecycle fencing, bounded operation lifetimes, and repeated cleanup.

Important unresolved boundaries:

- **Source deletion resurrection:** a materializer deletes output when its source is confirmed absent, but deletion can remove the version information that rejects an older late write. A destination deletion-ordering protocol is still needed; subscription isolation does not solve this within an active subscription.
- Generic metadata merge/conflict rules, payload limits, bootstrap coverage, graph/resolver migrations, definition rollout, cancellation/quiescence, and multi-reference output grouping need concrete contracts.
- Automatic reassignment, clock margins, process-slot authorization, and snapshot publication/GC need implementation and race testing. The exclusive local journal resolves append uncertainty by stopping and replaying; ambiguity handling across distributed owners remains to be qualified. Static assignment is the baseline.
- Batch/promotion/lease/retry policies and distributed capacity need measurement. Local SQLite restart durability is not replicated host-loss tolerance.

## Specification lineage

Consolidated from [design requirements](../specs/design-spec.md), [engine architecture](../specs/engine-spec.md), [storage contract](../specs/storage-requirements.md), [original vocabulary](../CONTEXT.md), [example model](../specs/example-model.md), [execution example](../specs/price-flow-example.md), and the [incorporated multi-tenant decisions](../specs/multi-tenant-proposal.md). The files in `specs/` are non-authoritative, in-progress design work to be consolidated into `docs/`; storage vendor assessments there are historical candidates, not qualified adapters.
