# Multi-tenant design: incorporated outcomes

Status: background consolidation summary. The authoritative project/subscription
design is incorporated into [system design](../docs/design.md),
[data model](../docs/data-model.md), and [partitioning](../docs/partitioing.md).
The [prototype guide](../docs/prototype.md) records the implemented subset:
immutable project/subscription configuration and scoped coordination state.
Runtime registration, bootstrap, retirement, checkpoint promotion, and
distributed assignment described below remain full-system design targets.

## Consolidated design boundaries

- The platform owns entity types, change-propagation graph, impact resolver capabilities, and view definitions.
- An external system dynamically registers/deregisters projects and replaces their desired sets of enabled view definitions through the engine API.
- Projects own their source data, relationships, events, and outputs. There is no shared-source event fan-out across customers.
- A project incarnation isolates registration lifetimes. A subscription ID isolates each continuous view definition enablement.
- Reverse graph reachability prunes entity/edge tracking that cannot affect an enabled view definition. Product-only customers still need Price/Variant propagation, but no Price view refresh state.
- Enable live routing before bootstrap. Removing/re-enabling a subscription does not reuse its old coverage. Output purge is separate from engine deregistration.

## Coordination outcomes

Entity coordination records retain demand, routing metadata, revisions, and coverage; they contain no task bookkeeping. Partition owners maintain execution state in memory backed by partition task journals. Compatible batches stay within one partition and project incarnation, with independent input completion.

All tasks journal creation and completion. Restartable tasks keep intermediate claims/progress in memory; promotion records a consistent snapshot and enables detailed journaling. Completion reconciles coordination-record lifetime/revision or verified coverage through CAS.

Stable partitions support static assignment first and versioned cooperative rebalancing later. Authorized adoption markers define replay boundaries: valid earlier history survives, late old-version events are ignored. Checkpointed claims can survive reassignment; new decisions carry the new assignment version. In-flight coordination-state writes may complete under original CAS predicates, but expired owners cannot recompute/retry.

The guarantee is recoverable work and convergence, not unconditional preservation of every physically appended old response. Assignment activation/timeouts, unique process-slot claims, and snapshot/GC protection need qualification before enabling automatic rebalancing. No internal broker or ownership-conditioned journal append is required.

## Further reading

- [Authoritative system design](../docs/design.md)
- [Authoritative data model and recovery](../docs/data-model.md)
- [Authoritative partitioning design](../docs/partitioing.md)
- [Implemented prototype and limits](../docs/prototype.md)
- [Requirements, invariants, and limitations](design-spec.md)
- [Records, runtime APIs, and recovery protocols](engine-spec.md)
- [Storage contract, SQLite local profiles, and distributed candidates](storage-requirements.md)
- [Price-to-Product execution trace](price-flow-example.md)
- [Domain terminology](../CONTEXT.md)
