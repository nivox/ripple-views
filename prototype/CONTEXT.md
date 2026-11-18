# Ripple Views

This is background vocabulary. The authoritative contracts live in
[docs/design.md](docs/design.md) and [docs/data-model.md](docs/data-model.md);
the [prototype guide](docs/prototype.md) describes implemented behavior. Terms
for claims, checkpointing, promotion, and assignment describe the broader design
and do not imply those protocols are implemented in the single-instance library.

Ripple Views coordinates changes to source entities so materialized views eventually reflect current source data. “Ripple” refers to incoming changes propagating through affected entities; “Views” refers to maintaining materialized views of that source data.

## Language

**Source entity**:
An identifiable upstream object in a project's source system, such as Price/123 or Product/456.
_Avoid_: Source resource; source record when referring to the upstream object

**Entity type**:
A category of source entities with a shared contract, such as Price, Variant, or Product.

**Entity reference**:
The identity that locates a source entity within a project incarnation and source system, including its entity type and ID.

**Entity coordination state**:
The coordinator's knowledge of an entity's change bounds, routing information, pending work, and view coverage. It is not the entity's business data.
_Avoid_: Source record, which conflates the entity with its coordination state

**Project**:
A customer scope with its own source entities, enabled view definitions, and materialized views. Projects share definitions, not entity data or coordination state.

**View definition**:
The specification of a derived representation to maintain, including its source entity type and materializer contract.
_Avoid_: Materialization when referring to the specification

**Enabled view definition**:
A view definition selected for a project. Its refresh progress and coverage are independent of the same definition in other projects.

**View subscription**:
One continuous enablement of a view definition for a project. Disabling and later re-enabling it starts a new subscription.

**Materialized view**:
A persisted collection of derived records or documents maintained according to a view definition.

**View document**:
One addressable derived representation in a materialized view. It may combine data from several source entities.

**View refresh**:
The operation that updates or removes a view document to reflect current source data.

**Materializer**:
The component that fetches contributing source data, assembles a view document, and publishes its update or removal.

**Change-propagation graph**:
The directed graph of entity types and rules describing how a change to one entity may affect others. Its arrows describe impact propagation, not document assembly dependencies.

**Impact resolution**:
Finding the affected entity references for a change-propagation rule and a changed entity reference.

**Impact resolver**:
The component that performs impact resolution for one change-propagation rule.

**Change propagation**:
Transferring pending impact to affected entities with the original change bounds. This does not assert that the affected entities were themselves physically modified.

**View dependency**:
The registration connecting an entity type to a view definition whose documents need refresh when entities of that type are affected.

**Assembly**:
Fetching and combining contributing source data into a view document.

**Task**:
A bounded batch of compatible impact-resolution or view-refresh inputs that shares execution ownership. Inputs complete independently; task and input identities survive recovery. The prototype implements this envelope as `TaskBatch`, as described in [multi-input tasks](docs/multi-input-tasks.md). Future promotion must preserve those identities as well.

**Task input**:
One captured obligation to resolve an entity's impact or refresh its view document using fixed inputs. Its completion does not imply completion of sibling inputs.

**Claim**:
A time-limited assignment of one task input or traversal page to a worker attempt. A replacement attempt receives a new claim identity without changing the input or task identity. This is a future remote-execution concept; the prototype has no claims or leases.

**Pending revision**:
The revision of accumulated change bounds, routing information, and subscriptions awaiting one entity's impact resolution. Scheduling alone does not change it.

**Captured revision**:
The pending revision represented by an impact-resolution input's fixed snapshot.

**Restartable task**:
A task whose unfinished inputs may restart from the beginning after execution ownership is lost. Its work obligations survive even when execution progress does not.

**Checkpointed task**:
A task whose authoritative recorded progress and claims can be reconstructed after owner loss. Late entries from an obsolete assignment may be discarded at an ownership transition. This execution mode remains a design target.
_Avoid_: Durable task when implying restartable work obligations are not durable

**Promotion**:
The one-way transition of a task from restartable to checkpointed execution. The prototype implements restartable execution only.

**Source partition**:
A stable group of source entities whose task scheduling is assigned to one engine at a time. Propagation may contribute demand to entities in other partitions. The prototype currently has one logical partition.

**Assignment version**:
One generation of the partition-to-engine assignment, distinguishing decisions made under successive ownership authorizations. Versioned distributed assignment remains a design target.

**Partition adoption**:
The boundary at which a partition begins honoring a newly authorized assignment version. Older decisions recorded after that boundary do not change authoritative execution state.
