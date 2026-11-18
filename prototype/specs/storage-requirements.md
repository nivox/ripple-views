# Ripple Views — storage and task journal contract

Status: background full-system storage draft and historical backend assessment.
The authoritative storage/recovery contracts are in
[the data model](../docs/data-model.md); current adapter interfaces and limits
are in [the prototype guide](../docs/prototype.md) and
[batching](../docs/batching.md). Distributed assignment, promoted execution,
remote claims, snapshots, and history reclamation below remain design targets.
Vendor notes are historical candidates, not qualification of implemented adapters.

This draft supports the background [requirements](design-spec.md) and [engine](engine-spec.md) drafts. The broader durable-coordination design consists of entity demand, project/assignment control state, and partition task journals with snapshots. There are no task reservations on entity coordination records, durable per-task ownership records, or separate execution tables.

## Profiles and responsibility

| Profile | Guarantee |
| --- | --- |
| In-memory SQLite | Ephemeral interruption tests; database termination loses durability |
| File-backed SQLite | Committed-state restart recovery on one host; no replicated host-loss guarantee |
| Shared coordination-state store and partition journals | Multi-engine operation with accessible recovery history and qualified durability |

Static assignment initially guarantees one process per partition operationally. Dynamic rebalancing uses versioned assignment, authority expiry, and journal adoption markers. Old in-flight appends may complete; physical append order and replay filtering decide their authority. The store does not have to reject stale writers. This relaxation does not permit overlapping appends to corrupt the journal.

## Entity coordination and control records

Require conditional creation, authoritative point reads, atomic single-record CAS, and lifetime/version-checked deletion. Entity demand merges, coverage reconciliation, and cleanup remain safe under concurrent cross-partition writes. CAS failure is a reason to recheck assignment authority before recomputing, not permission for an expired engine to continue retrying.

Control reads beginning after completed project updates must observe them or newer state. Assignment refresh needs explicit recency/deadline rules; delayed/stale responses cannot renew old authority. Assignment activation and process-slot claims require authoritative CAS. A conflict may be an unrelated update; inspect the record rather than assuming another process won.

Entity coordination records hold bounds, metadata, revisions, and coverage, not task state. Impact resolution revisions never repeat within a lifetime, including after demand is cleared and reopened. Creation snapshots and task IDs reside in the journal. Entity-state completion is idempotent under lifetime/revision/subscription/coverage checks and does not check journal ownership atomically with the entity coordination record.

Cross-record transactions, partition-head CAS on every append, and per-entity ownership fences are not required. Durable control configuration remains necessary for dynamic placement; the initial static profile does not need it for assignment.

## Journal requirements

- Independent logical journal per stable partition, accessible to its replacement owner. Host-local history needs explicit transfer/reattachment and does not by itself tolerate host loss.
- Durable complete-record append with a well-defined total order within a partition, including overlapping late requests from old owners. No global order across partitions is required.
- Consistent replay of the committed prefix. After an adoption marker commits, previously uncommitted appends must become ordered before it and visible in its prefix, or after it; they cannot appear later at an already-consumed position.
- Stable entry identities and explicit ambiguous-outcome handling. An append timeout is not rollback. The prototype stops and reopens to reconstruct the surviving prefix, without historical ID lookup or arbitrary append deduplication. Any future retry/readback protocol must prevent duplicate transitions and be qualified separately.
- In the proposed distributed profile, every entry carries assignmentVersion and instanceId. Validate adoption authorization; ignore stale-version events after a newer marker, retain valid earlier history, and reject conflicting same-version adoption or events missing their newer marker. The current exclusive local journal has no assignment/adoption protocol.
- Bounded creation/promotion/page payloads. Promotion is one atomic event initially. Group commit can amortize durability costs; dependent dispatch/acknowledgment waits for commit.
- Recoverable snapshots and suffix replay. Snapshot state includes journal position, active assignment, unfinished tasks, modes, durable progress/claims, and unreconciled outcomes.
- Snapshot publication and deletion cannot be controlled by stale writers. Immutable tagged uploads alone do not authorize selection or garbage collection. Defer truncation until the maintenance protocol is qualified.

Conditional/fenced append and immutable-segment/head-CAS machinery are not required. Append durability is physical persistence, not a promise that an entry racing an ownership marker belongs to authoritative history. Acknowledgments promise recoverable work; exact late responses may be discarded and repeated.

## Handoffs and discovery

```text
entity demand committed -> ingestion acknowledgment
TaskCreated committed -> worker dispatch
restartable pages -> durable target merges -> in-memory continuation
TaskPromoted committed -> detailed subsequent transitions journaled
checkpointed PageAccepted -> durable target merges -> PageApplied
InputCompleted committed -> entity-state CAS reconciliation
settled reconciliation + recoverable snapshot -> eventual history reclamation
```

No task-creation coordination-state write is involved. Reconcile completion in both modes before retiring its in-memory slot. Crashes may repeat already-applied coordination-state mutations. Canceled inputs preserve live demand and do not establish coverage.

Required access paths are bounded pending-entity queries by partition/eligibility, point entity-state/control operations, journal append/replay, and snapshot lookup. In-flight, claim, retry, blocked, applying, and unreconciled indexes are rebuilt in memory from authoritative history; they do not require separately indexed task rows. Large projects span partitions; fairness/capacity must account for inputs rather than only batches.

Demand indexes must not permanently hide pending work. Stale candidates are revalidated, authoritative absence is separate from eventual discovery, and notifications only reduce latency. Cross-partition target demand is durably merged directly into shared entity coordination records; no internal message broker or atomic cross-partition commit is required.

## Local adapter and validation

Use the same entity-state/control/journal interfaces with one shared SQLite connection in memory or a file-backed database. File-backed startup verifies WAL and synchronous=FULL and acknowledges after commit. Keep transactions short; preserve independent coordination-state and journal commits to exercise portable recovery boundaries. The file and WAL are local storage, not a shared-filesystem distributed backend.

Before dynamic deployment test:

- Restart before/after creation, promotion, page acceptance/application, completion, and reconciliation.
- Reconstruction of checkpointed claims with absolute expiries; rejection of lost restartable claims.
- Delayed old TaskCreated/TaskPromoted/completion entries before and after markers; stale markers never roll back active version.
- A stale entity-state CAS that succeeds safely, one that conflicts, and no retry/new decision by an expired owner.
- Duplicate process identities, refresh stalls/delayed responses, failed rebalance participants, and coordinator restart.
- Snapshot upload races and retention: stale snapshots/deletion cannot lose authoritative work.
- Reconciliation revision reuse prevention, coordination-record deletion/recreation, subscription retirement, and changed relationships during replay.

Measure coordination-state writes, journal entries/bytes and durable flushes per completed input, group-commit latency, promotion rates, replay time, duplicate work, memory bounds, discovery lag, and cross-partition fan-out. Storage savings are a hypothesis, not established capacity.

## Backend assessment scope

The following coordination-database candidate review was performed on 2026-11-05 under the earlier record-based execution model. Its database evidence is retained for reference; it does **not** qualify these products as implementations of the new ordered journal, assignment protocol, or snapshot maintenance contract. Those adapters require separate design and failure tests. No new external documentation review is implied by this revision.

## Candidate assessment

The following are architectural judgments based on the linked primary documentation. “Candidate” means the required protocol appears implementable in the stated deployment profile; every adapter still needs correctness tests and workload benchmarks.

| Backend | Atomic coordination and discovery | Scaling path / qualification | Assessment |
| --- | --- | --- | --- |
| MongoDB | Conditional single-document updates; indexed state queries | Sharded cluster, distribution by entity identity, majority durable writes, authoritative control reads | Strong candidate |
| Amazon DynamoDB | Conditional item writes; strong base-table reads; sharded GSIs for candidate discovery | Native partitioned service; eventual GSI visibility, query-specific key design, item-size limits, and index write cost must be handled | Strong candidate, more specialized discovery adapter |
| PostgreSQL | Conditional row updates or short transactions; transactional indexes and queue-oriented queries | Multi-pod engine works directly; distributing writes beyond a primary requires an explicit sharding/distribution layer | Candidate; horizontal storage scaling is conditional |
| MySQL/InnoDB | Conditional row updates or short transactions; indexed queries and locking reads | Multi-pod engine works directly; sharding and a qualified failover/durability configuration required for distributed writes | Candidate; horizontal storage scaling is conditional |
| CockroachDB | Transactional conditional updates and SQL indexes | Native distributed ranges; account for transaction retries, contention, and distributed index cost | Strong candidate |
| Google Cloud Spanner | Serializable read-write transactions, strong reads, secondary indexes | Distributed service; partition index keys to avoid scheduling hotspots | Strong candidate |
| Azure Cosmos DB for NoSQL | ETag conditional writes; partition-local transactions and indexed queries | Partitioned service; select single-write-region profile and strong control reads, distribute large projects across partition keys | Candidate with explicit consistency/topology profile |
| Apache Cassandra | Lightweight transactions provide CAS; query-specific tables support discovery | Distributed storage, but LWT-heavy coordination and a recoverable scheduling projection add significant adapter work | Technically plausible; secondary candidate pending prototype |
| Redis OSS with standard Sentinel/Cluster replication | Atomic commands/scripts can coordinate locally | Standard replication can lose acknowledged writes on failover; WAIT does not make it strongly consistent | Exclude as the sole authoritative store under R4; optional accelerator |

These are representative major backend families, not an exhaustive catalog. Wire-protocol compatibility does not establish semantic compatibility: compatible managed services need their own assessment.

### MongoDB evidence and constraints

MongoDB documents atomic single-document writes with expected-value filters, [which directly supports versioned mutations](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/). Its [sharding architecture](https://www.mongodb.com/docs/manual/sharding/) distributes data and load; shard-key choice determines query targeting. Use the [durable majority write profile](https://www.mongodb.com/docs/manual/reference/write-concern/) and a control-read protocol meeting R5; MongoDB describes [linearizable reads with majority writes](https://www.mongodb.com/docs/manual/core/read-isolation-consistency-recency/). Avoid assuming a majority read alone proves the latest configuration. Entity demand queries need qualified index layouts; native indexing does not automatically solve every access pattern.

### DynamoDB evidence and constraints

[Conditional item writes](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/WorkingWithItems.html) support compare-and-set. [Strong reads are available on base tables, but GSIs are eventually consistent](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html). AWS documents [sharded GSI time queries](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-indexes-gsi-sharding.html). Start with a single-region coordination profile; do not assume eventually replicated global tables preserve cross-region claim exclusion. Entity coordination records contain several demand slots: design a conservative entity-demand discovery summary or recoverable projection and measure read amplification. Journal append ordering and recovery need separate qualification.

### PostgreSQL and MySQL evidence and constraints

PostgreSQL supports [row locking](https://www.postgresql.org/docs/current/explicit-locking.html) and [SKIP LOCKED for queue-like access](https://www.postgresql.org/docs/current/sql-select.html). [Synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html) provides the basis for a qualified failover profile. MySQL/InnoDB similarly supports [locking reads and SKIP LOCKED](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html); its [failover documentation](https://dev.mysql.com/doc/refman/8.4/en/replication-solutions-switch.html) explains the risk of losing transactions absent from a promoted replica. These features establish coordination primitives, not automatic distributed write scaling. Qualification must identify shard routing, replica durability, promotion rules, and primary fencing. Read replicas alone do not distribute the authoritative write load.

### Distributed SQL evidence and constraints

CockroachDB documents its [transaction layer](https://docs.cockroachlabs.com/docs/stable/architecture/transaction-layer) and [distribution across ranges](https://docs.cockroachlabs.com/docs/stable/architecture/distribution-layer). Spanner provides [external consistency with serializable transactions](https://docs.cloud.google.com/spanner/docs/true-time-external-consistency) and [secondary indexes, including hotspot considerations](https://docs.cloud.google.com/spanner/docs/secondary-indexes). Both are credible ways to preserve transactional query patterns while distributing storage. Their adapters must use the qualified isolation mode, retry contention failures, and avoid a globally hot scheduling index.

### Cosmos DB and Cassandra evidence and constraints

Cosmos DB documents [ETag concurrency control and partition-scoped transactions](https://learn.microsoft.com/en-us/azure/cosmos-db/database-transactions-optimistic-concurrency) and [consistency levels](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels). Independent engine pods cannot treat unrelated session-consistent reads as globally fresh configuration reads. The documented multi-region-write conflict behavior needs separate qualification; it is excluded from the initial profile.

Cassandra documents [linearizable lightweight transactions](https://cassandra.apache.org/doc/latest/cassandra/architecture/guarantees.html) and [query-driven data modeling](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/intro.html). Ordinary last-write-wins mutations do not implement this engine's CAS protocol. The adapter needs consistent use of LWT for authoritative state, a specified serial/read/write consistency profile, bounded partitions, and a proven recovery mechanism for scheduling projections. Its general write throughput is not evidence of the throughput of this conditional-update workload.

### Redis exclusion

Redis explicitly documents that [WAIT does not turn replication into a strongly consistent system and acknowledged writes can still be lost on failover](https://redis.io/docs/latest/manual/replication/). This assessment concerns that replication model, not every separately offered Redis-compatible product. Redis remains usable for dispensable hints or caches.

