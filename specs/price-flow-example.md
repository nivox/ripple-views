# Price changes: partition journals and versioned recovery

Status: background trace of the proposed multi-partition/checkpointed protocols.
The authoritative price-flow trace is in [the data model](../docs/data-model.md#worked-example-state-transitions),
with assignment semantics in [partitioning](../docs/partitioing.md). Current
single-instance behavior and event names are documented in
[the prototype guide](../docs/prototype.md) and
[multi-input tasks](../docs/multi-input-tasks.md). Claims, promotion, assignment
markers, and snapshot maintenance in this trace are future protocols, not
implemented prototype features.

This example follows the background [engine draft](engine-spec.md). Entity coordination records have no task references. In the proposed two-mode design, task creation/completion are journaled in both modes and intermediate progress is journaled after promotion. The prototype currently implements restartable execution only.

## Admission and cross-partition propagation

Project shop-a, incarnation i1, enables the products view definition with subscription s1. Price/price123 belongs to partition A; its affected Variant/variant123 belongs to partition B.

1. Ingestion CASes Price demand to revision 7 with bounds `[T0,T0]` and routing metadata. Only then acknowledge the event.
2. A's owner captures the coordination-record lifetime/revision and journals TaskCreated(T, input p1). Its in-memory in-flight index excludes p1 from further admission. No Price write is needed to schedule it.
3. The impact resolver's restartable claim and page are tracked in memory. The page identifies variant123.
4. A durably merges original bounds/subscription demand into Variant. B can discover that demand even if it was unavailable when the merge occurred.
5. A journals InputCompleted(p1, capturedRevision=7, impactResolutionExhausted), then CASes Price to clear demand if revision is still 7. If revision is now 8, preserve current demand for another task.

Variant impact resolution similarly creates Product view-refresh demand. The Product view refresh becomes eligible using stability/max-latency rules, publishes ordered output, journals verified coverage, then reconciles coverage into Product coordination state. Completion never waits for sibling inputs in a batch.

A crash after target application but before completion journaling repeats impact resolution. A crash after completion journaling but before entity-state reconciliation repeats only reconciliation. Reopening cleared impact resolution demand advances its revision; old completion replay cannot clear a later obligation. Deleted/recreated coordination-record lifetimes reject old outcomes.

## Promotion (future protocol)

Suppose T instead traverses many pages. After page 40's target merges are durable, the owner pauses transitions and journals TaskPromoted with the remaining inputs, continuation for page 41, and any live claims with absolute expiries. Once committed, subsequent claims, renewals, accepted pages, and application checkpoints are journaled.

If a page is partially applied at promotion, capture it for replay or finish it before taking the snapshot. Do not checkpoint past non-durable target merges. A crash before promotion commits restarts unfinished work from TaskCreated; an authoritative promotion restores progress. Persisting an executor claim does not persist its computation.

## Ownership change and late writes (future multi-owner trace)

Version 11 assigns A to one process; version 12 assigns it to another. After cooperative release or old-authority expiry, the authorized new owner appends its marker before serving the partition.

```text
position  assignment  entry
100       11          TaskCreated(T)
101       12          PartitionAdopted(instance=new)
102       11          TaskPromoted(T, claim=C, progress=P)  # delayed append
103       12          InputCompleted(T/p1, ...)
```

Replay applies position 100, adopts version 12 at 101, and ignores 102. T restarts with a fresh claim because no authoritative promotion exists. Position 103 must result from valid new-owner execution. Losing P repeats work without compromising convergence.

If the promotion is ordered before the marker instead:

```text
100       11          TaskCreated(T)
101       11          TaskPromoted(T, claim=C, expiresAt=E, progress=P)
102       12          PartitionAdopted(instance=new)
103       11          ClaimRenewed(T, C, expiresAt=E2)      # ignored
104       12          PageAccepted(T, C, ...)              # valid only before E
```

Claim C survives with expiry E, not E2. The answer is processed by the new owner and its entry carries version 12 even though C originated under version 11. A delayed version-11 adoption marker never rolls replay backward.

Physical success of position 103's stale renewal does not promise its survival. Executor acknowledgments preserve work responsibility, not every old response. Authoritative current claims/results and entity demand determine recovery.

## In-flight coordination-state writes

An old completion CAS can arrive after adoption:

- If the original lifetime/version/revision predicates still hold, it can safely clear already-fulfilled demand.
- If a newer coordination-state mutation wins first, the old CAS fails; an expired owner must not reread/recompute/retry.
- Its journal completion may be ignored while its coordination-state update succeeded. Effects were durable before completion, so recovery may repeat work but cannot lose required demand.

No task marker on entity coordination state or ownership fence is needed. Destination ordering still protects against late materializer writes; stale resurrection after deletion remains a separate limitation.

## Recovery and maintenance checks

Recover tasks/in-flight indexes through the adoption boundary before dispatching or accepting answers. Restore checkpointed state, restart unfinished restartable inputs, and reconcile surviving outcomes idempotently. Journal snapshots include their position and active version and must preserve outstanding work. Stale snapshot uploads cannot replace a newer authoritative snapshot; history deletion is deferred until its protection protocol is qualified.

Static assignment/full-stop reassignment is the broader initial deployment design. The prototype has one logical partition with local exclusive access. Refresh expiry, assignment activation, unique process claims, and crash recovery during a rebalance require explicit control-plane qualification before dynamic deployment. That qualification must exercise actual process restart and delayed old appends; current prototype validation is recorded in [docs/validation.md](../docs/validation.md).
