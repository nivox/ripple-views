# Ripple Views — design requirements

Status: background design draft. The authoritative requirements and invariants
are consolidated in [system design](../docs/design.md),
[data model](../docs/data-model.md), and
[partitioning](../docs/partitioing.md). Follow those documents if this draft
differs. The [prototype guide](../docs/prototype.md) and
[multi-input task guide](../docs/multi-input-tasks.md) describe implemented APIs
and limits. Runtime project lifecycle, remote claims/leases, checkpoint
promotion, bootstrap, and distributed reassignment below are broader design
targets, not implemented prototype features.

## Scope and boundaries

Ripple Views records source-entity changes, propagates their impact through a directed change-propagation graph, schedules view refreshes, and records view coverage. External impact resolvers identify affected source entities. External materializers fetch source data, assemble view documents, and publish them into materialized views.

The change-propagation graph describes change propagation, not document assembly. The coordinator does not interpret entity-role trees, field projections, or source API queries. Entity types can have multiple outgoing impact resolutions and dependent view definitions, or none.

This draft records broader requirements and invariants. Related background drafts describe [engine protocols](engine-spec.md), [storage requirements and candidates](storage-requirements.md), [an illustrative lifecycle trace](price-flow-example.md), and [example source/view shapes](example-model.md). Their consolidation into `docs/` takes precedence.

The target is eventual consistency. Intermediate outputs may combine data read at different times. Once changes stop and pending work completes, outputs converge to current source data, subject to the deletion limitation below. Upstream queue consumption and acknowledgment remain external to the coordinator. The engine uses database-backed scheduling; an internal message broker is not required.

## Domain vocabulary

A **source entity** is an upstream object with a stable **entity reference** and an **entity type**, such as Price/123. An **entity coordination record** persists our **entity coordination state** for that object; it does not store the object's business data. **Impact resolution** follows a change-propagation rule to find affected entity references; propagation marks potential impact, not a physical change to the target entity.

A **view definition** specifies a derived representation. A **materialized view** is the persisted collection of derived records; a **view document** is one member. A **view refresh** is the operation that updates a document. A **materializer** fetches inputs, assembles, and publishes it. An enabled view definition creates a **view subscription** for one continuous project enablement. [CONTEXT.md](../CONTEXT.md) provides background vocabulary; the authoritative documents define the contracts.

## Projects and view subscriptions

The SaaS platform defines entity types, graph edges, impact resolver capabilities, and view definitions. An external management system dynamically registers/deregisters projects and selects their view definitions through the engine API. Project membership is runtime state, not startup configuration.

Projects share definitions, not source entities, relationships, or entity coordination state. Entity identity is `(projectId, incarnationId, sourceSystem, entityType, entityId)`. A project incarnation distinguishes registration lifetimes when the same external project ID is reused. Events, tasks, and outputs must be isolated across incarnations.

Each continuous enablement of a view definition creates a subscription with a unique identity. Coverage and pending state are scoped to that subscription and definition version. Re-enablement cannot reuse old coverage or accept old task results. Unchanged subscriptions retain their identities and progress when other subscriptions change.

Track only entity types and edges that can affect an enabled view definition. Compute relevance by reverse reachability from entity types registered by enabled view definitions, including zero-edge paths. An edge is relevant when its target entity type can reach an entity type registered by an enabled view definition. Type-level cycles in this computation are handled by fixed-point reachability; this does not make entity-instance cycles safe.

| Project enables | Price work | Variant work | Product work |
| --- | --- | --- | --- |
| Products | Propagate | Propagate | Refresh Product view documents |
| Products and prices | Propagate and refresh Price view documents | Propagate | Refresh Product view documents |
| Prices | Refresh Price view documents | None | None |
| Nothing | None | None | None |

A product-only project therefore needs temporary Price and Variant bookkeeping, but no Price view refresh state. Entity filtering by materializer selection predicates must not suppress required propagation.

## Assumptions

- Events identify the project incarnation, source entity, original change timestamp, and routing information. IDs are opaque.
- Source APIs expose changes before their events, including direct reads and relationship queries.
- Clock drift is negligible relative to source timestamp resolution. Lease and reconciliation timers additionally require an explicit bounded-clock/time policy.
- References and secondary keys are immutable; entities move by deletion and recreation.
- Entity IDs and secondary keys are not reassigned within a source namespace. Secondary-key reuse is unsupported.
- Equal timestamps can still carry additional routing information that must be merged and processed.
- Source APIs support resumable relationship traversal, such as keyset pagination and predicates on queried entities. Impact resolvers implement cross-API joins.
- Newly created relationships missed behind traversal or bootstrap cursors have their own events and configured propagation paths.
- Deletion events collectively preserve sufficient routing information when intermediate entities disappear.
- Configured propagation is complete and terminates at the entity-instance level. Arbitrary instance cycles need an additional termination design.

## State ownership and identities

Entity coordination records contain demand, routing metadata, impact resolution revisions, and view coverage. They contain **no task IDs, reservations, claims, execution status, or ownership fences**.

Tasks are bounded batches of compatible inputs within one logical partition and project incarnation. Each input retains a frozen entity input snapshot and completes independently. The partition owner maintains task state and an in-flight entity/work-slot index in memory, reconstructed from its task journal.

Both execution modes journal creation and per-input completion. **Restartable** tasks keep claims, short retries, pages, and progress in memory; unfinished inputs restart after recovery. **Checkpointed** tasks additionally journal execution transitions and can recover progress and still-valid claims. Promotion records a consistent execution snapshot; there is no separate task table or durable batch lease.

- **storageVersion / recordLifetimeId:** entity-state CAS token and non-repeating coordination-record lifetime.
- **pendingRevision:** monotonically advancing impact resolution-demand revision within a coordination-record lifetime. Work-relevant changes advance it; scheduling does not. Reopening cleared demand must advance it, even for a delayed duplicate; revisions are never reused.
- **capturedRevision:** revision represented by a task input's frozen snapshot.
- **taskId / inputId:** stable task and input identities across retries, restart, and promotion.
- **claimId:** unique executor attempt identity, independent of engine identity and assignment version.
- **partitionId:** stable source partition, independent of the number of engines.
- **assignmentVersion:** increasing configuration generation identifying the authority under which an engine made a journaled decision.
- **instanceId:** unique engine process incarnation, distinct from its configured engine identity.

Exact duplicates that add nothing to already-pending demand do not advance pendingRevision. A timestamp or storageVersion cannot substitute for an impact resolution revision.

## Change propagation

An edge maps a changed entity reference to affected target references in the same project incarnation. Every target receives the original captured change bounds, creating its relevant propagation and view refresh demand just as ingestion does.

```text
Price --price-variant--> Variant --variant-product--> Product
  |                                                    |
  v                                                    v
Price materializer (if enabled)                 Product materializer
```

Impact resolution and view refresh can proceed independently. Product assembly does not wait for Price view refresh. Category changes propagate to child categories and assigned products; Store changes propagate to associated products. These directions describe impact, not fetching order.

Each impact resolution input captures the subscriptions it serves. Target merges retain only those captured subscriptions that remain enabled and for which the target is relevant. An old task must never be reassigned to a new subscription lifetime. One edge can serve several subscriptions within a project.

A confirmed missing intermediate entity may terminate a path only if its deletion independently propagates the necessary impact. Other paths must still be resolved. API errors are not absence. Missing required deletion metadata blocks work rather than successfully enumerating no targets.

## Durability and retry invariants

For every acknowledged change, each required obligation remains durably discoverable until completed. Losing execution progress is acceptable; losing responsibility for unfinished work is not.

- Ingestion acknowledges only durable entity demand. Scheduling subsequently journals TaskCreated with frozen inputs before dispatch, without modifying task bookkeeping on entity coordination records.
- The owner serializes task admission and transitions locally. Its reconstructed in-flight index prevents duplicate local admission for an entity/work slot; entity demand discovery remains durable.
- Every impact resolution continuation advances only after all page target merges are durable.
- Both modes journal completion before entity-state reconciliation. Reconciliation uses coordination-record lifetime, revision, subscription/contract identity, and coverage, never a task reference on the entity coordination record.
- Restartable execution can repeat unfinished work. Checkpointed execution replays authoritative journal history, including accepted pages and absolute claim expiries.
- Late old-version journal entries after a newer adoption marker are ignored. Earlier valid history remains effective. Physical append success alone does not guarantee exact-response preservation across reassignment.
- In-flight coordination-state writes may complete after ownership changes if their original CAS predicates still hold. Conflict retries and all fresh decisions recheck assignment authority; old decisions must never be relabeled with a new version.
- Cleanup and snapshots preserve all live obligations and the authoritative replay boundary. Stale owners cannot replace current snapshots or delete needed history.

Replay correctness follows from complete event propagation. If a first lookup finds A and B but a later lookup finds only A, B's removal must have its own event/path and sufficient deletion routing. This is also required when the first lookup is merely delayed. No historical relationship snapshot is required. API errors and missing deletion metadata remain failures.

## Batching and promotion

Group eligible inputs within one partition, project incarnation, source system, work kind, and compatible contract. Impact resolutions share an impact resolution ID; view refreshes share a view definition/version and entity type. Bounds, revisions, subscriptions, and coverage remain per input. Each materializer invocation initially handles one entity reference/output identity.

Form and freeze bounded batches in memory, then journal their creation. There is no cross-record admission/sealing protocol. Bound input count, bytes, assembly time, and worker concurrency. Do not wait indefinitely to fill a batch or admit view refreshes before eligibility.

Tasks start restartable. Promote based on duration, pages/targets processed, memory use, blocked/prolonged-backoff state, or planned reassignment. Preserve creation age across restart. Renewal/page boundaries are opportunities to evaluate policy, not durable batch-lease operations.

Promotion pauses local transitions, captures a bounded consistent snapshot, durably appends TaskPromoted, then resumes with journaled transitions. Preserve active claim IDs and absolute expiries when captured. Checkpoint only fully applied pages, or include a partially applied accepted page for replay. Lost/non-authoritative promotion falls back to restarting unfinished work. A later journal record must never depend on an uncommitted promotion.

## Impact resolution completion

After a final page's targets are durable, journal the input's impactResolutionExhausted outcome. Reconcile by entity-state CAS after validating lifetime, impact resolution/contract, and captured subscription scope:

- Equal pendingRevision and capturedRevision: clear the represented impact resolution demand.
- Different: preserve current demand; the completed input can retire and later scheduling captures a fresh snapshot.

Never reset pendingRevision on completion. Replay of an old outcome cannot clear a newer demand lifetime. A missing/recreated coordination record makes the old outcome inapplicable; read errors are not proof of absence. Completion of one input does not wait for siblings.

Impact resolver completion time and continuation are not view coverage; impact resolution results have no coveredThrough.

## Partition ownership and versioned replay

A stable function maps full entity identity to a logical partition. Configuration assigns partitions to engine identities; each active slot also identifies one process incarnation. Journals and snapshots belong to partitions, not hosts. All task operations route to the current owner, including checkpointed answers. Any authorized engine may durably merge demand across partition boundaries; it need not wait for the target owner to execute it.

Static assignment with full-stop reassignment is the initial operational profile. Cooperative rebalancing adds a versioned configuration record: publish a pending assignment, quiesce old owners, accept release/readiness acknowledgments, and authorize the new assignment after release or expiry of old authority. Engines refresh on a fixed interval and fail closed when freshness expires. This stops new decisions; it does not assert that every in-flight write has finished by the refresh deadline.

Before serving a newly authorized version, each partition owner durably appends PartitionAdopted(version, instanceId) and reconstructs state through that marker. Journal order determines validity: apply entries of the active version, ignore lower-version entries after the marker, and never let an older marker move the version backward. Newer markers must correspond to authorized assignments. A newer-version task event without its marker is a protocol error.

Pre-marker checkpointed state and valid claims survive; unresolved restartable inputs lose volatile progress/claims and restart. New decisions about surviving claims use the new assignment version. Every owner replacement, including process restart, receives a fresh assignment version; two process incarnations cannot share an active slot. Configuration claims/activation use CAS; polling alone is not duplicate-process exclusion.

The journal must provide durable ordered append and consistent replay, including ordering a marker against late old appends. Ownership-conditioned append is not required. In-flight old completion may be ignored in the journal yet already have reconciled its entity coordination state safely: durable effects and lifetime/revision/coverage checks still protect convergence. Acknowledgments promise recoverable work; exact old responses may be discarded at the version boundary.

Automatic timeout progression requires a specified freshness/clock and authorization protocol. It must bound old authority renewal, handle delayed reads, and serialize configuration transitions. It does not require blocking all late writes; versioned replay and entity-state CAS handle them.

## View refresh scheduling and coverage

For current pending entity change bounds:

```text
eligibleAt = min(
    latestChangedAt + stabilityPeriod,
    earliestChangedAt + maxLatency
)
```

Journal a view refresh input only when those bounds are eligible. Creation fixes its snapshot; later changes accumulate in entity coordination state without postponing or rewriting it. This is the start of processing for coalescing purposes, even if a worker claims it later. Retries additionally wait until the input's retry time. Delayed events may be immediately eligible; propagation consumes the latency budget.

Among available candidates, prioritize deadlines while maintaining project fairness. Scheduling is sharded, not a strict global total order. Propagation has no stability delay. Impact resolution and view refresh have separate capacity controls; capacity delay is distinguishable from failure. Maximum latency is a scheduling target, not a completion guarantee under overload or failures.

Materializers own fetching, assembly, caching, and publication. They must:

- Fetch every contributing input successfully before publication; confirmed absent branches may be omitted, but read failures fail the attempt.
- Delete the view document when its source entity is confirmed absent.
- Associate every input, including relationship lists, pagination, and absence results, with a freshness boundary.
- Conservatively use request start time for an uncached read. Cache insertion time alone is insufficient.
- Use the minimum boundary across all inputs as the output dataVersion and exclusive coverage boundary.
- Cover a change only when this boundary is strictly later than its timestamp. Equality remains pending.
- Order writes by `(definitionVersion, dataVersion)` within the appropriate project/subscription output namespace.
- Report coverage only after publication or verification of sufficient existing destination coverage for that subscription and definition.

Cached inputs may predate the task if their boundaries suffice. Attempt start or completion time is not proof of coverage. Lease expiry cannot prevent old workers from issuing destination writes; destination ordering is a separate obligation.

In both modes, verified publication/coverage is journaled as an input completion before entity-state reconciliation. Both monotonically merge coverage and evaluate current pending bounds, including changes received during execution:

```text
coverage = max(storedCoverage, input.reportedCoverage)
if coverage > latestChangedAt:
    clear pending bounds
else:
    earliestChangedAt = max(earliestChangedAt, coverage)
```

After partial coverage, earliestChangedAt is conservative and need not be an actual event timestamp. Retire the reconciled input in task state; remaining demand is scheduled again when eligible. Unlike impact resolution, a revision mismatch does not require another view refresh if proven coverage already suffices. Failures do not advance coverage.

## Project lifecycle, bootstrap, and definition changes

Registration/selection changes are durable control-record mutations reconciled asynchronously. Enable live routing before a resumable bootstrap scan of that project's view refresh inputs. Backfilling subscriptions accept live events. A scan requests view refresh rather than assembling outputs itself. Scan exhaustion and completion of emitted work are separate observable facts.

Bootstrap demand must not invent source change timestamps. Its precise refresh/coverage protocol remains an implementation prerequisite. Each definition change uses a monotonically increasing definitionVersion and requires a new scan independent of old-definition coverage. Destination rollout and cutover remain external.

Disabling a subscription stops future admission for it, retires its tasks, and prunes propagation paths serving no remaining subscription. Re-enabling creates a fresh subscription and bootstraps it. Deregistration rejects new events and asynchronously cancels/cleans the project incarnation without draining other projects. Published output retention/purge is a separate policy.

An operation already in progress can race retirement and leave obsolete records. Incarnation/subscription isolation, task cancellation, bounded operation lifetimes, and repeated cleanup must handle this; physical cleanup is not instantaneous. Old output writes must be isolated by namespace or destination-enforced lifecycle fencing.

Configuration reads starting after a completed control update must observe it or a newer value across engine instances. A read-your-own-writes session guarantee alone is insufficient. Graph/impact resolver contract migrations remain separate from dynamic project selections; outstanding tasks cannot be silently reinterpreted.

## Entity coordination state and task cleanup

Delete an entity coordination record with a lifetime/version-checked operation only when all relevant demand is complete. There are no task reservations on entity coordination records to clear. Journal outcomes targeting a deleted/recreated coordination-record lifetime become inapplicable. Deleting retained coverage/deduplication may permit redundant future work, never suppression of propagation.

Journal replay/snapshots retain unfinished tasks and unreconciled outcomes. A reconciliation watermark may cover only a fully settled prefix; do not truncate history needed by outstanding tasks merely because their coordination-state updates finished. Late executor responses cannot recreate task identities. Snapshot publication and history deletion must be protected against stale process incarnations.

## Deployment and storage boundaries

Rust with SQLite is the local prototype. File-backed operation tests actual restart durability; in-memory mode is ephemeral. Single-host SQLite does not provide replicated host-loss tolerance or distributed throughput evidence.

Distributed deployment combines shared coordination-state storage with partition journals accessible to replacement owners. Coordination/control records use conditional mutations and authoritative control reads. Journals use ordered durable append, replay, and safe snapshots; no internal broker, per-task durable lease, task marker on entity coordination state, or fenced partition-head commit is required by this design. Notifications only accelerate demand discovery. Static placement is sufficient initially; cooperative versioned rebalancing is the extension.

## Explicit limitations and open decisions

- Stale resurrection after source-entity deletion remains unresolved: deleting output can remove its version information, allowing an older write to recreate it. Subscription namespaces do not solve this within an active subscription.
- Secondary-key reuse and arbitrary entity-instance cycles remain unsupported. An acyclic category hierarchy may use a type-level self-edge.
- Repeated pages, stale input snapshots, discarded coverage, and conservative bounds may cause redundant work.
- Multiple entity types or multiple references per materializer invocation need output-identity/grouping semantics; initially each invocation uses one registered entity type and one reference.
- Domain metadata merge rules, conflicts, size limits, and missing-metadata handling need a concrete generic contract.
- Bootstrap refresh/coverage, graph migrations, impact resolver-contract transitions, and definition rollout details remain open.
- Cooperative assignment activation, refresh expiry/clock policy, duplicate-instance and restart authorization, snapshot publication/GC protection, and cancellation/quiescence need concrete race-tested protocols before dynamic deployment.
- Batch limits, promotion thresholds, journal retention, clock-skew budgets, payload limits, lease durations, and retry settings need qualification before implementation.
- Distributed backends are candidates, not capacity-certified implementations. Workload targets and failure tests are required; Cassandra is not a requirement.
