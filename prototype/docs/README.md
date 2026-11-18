# Documentation map

`docs/` is authoritative. `specs/` contains draft or historical design material;
accepted decisions must be reflected here. General design documents describe the
system contract, including future distributed ownership and richer checkpoints. The
implementation guides identify the subset that exists in the Rust prototype.

## Current implementation

| Topic | Document |
| --- | --- |
| Deployment, adapter traits, storage and legacy APIs | [Prototype guide](prototype.md) |
| Component ownership, interfaces and connection diagram | [Component map](component-map.md) |
| Simplified interfaces, caller dependencies and an end-to-end trace | [Component walkthrough](component-walkthrough.md) |
| Ephemeral and checkpointed execution, ordering and recovery | [Task execution modes](task-execution.md) |
| Worker assignments, resume cursors and bounded submission receipts | [Worker protocol](worker-protocol.md) |
| Background ephemeral preparation and atomic worker pulls | [Fixed ready queue](ready-queue.md) |
| Multi-input task batches and four-worker scenarios | [Multi-input tasks](multi-input-tasks.md) |
| Configurable round-robin and max-latency admission | [Scheduling policies](scheduling.md) |
| Owner reservations, concurrent I/O, bounded queues, cancellation and shutdown | [Concurrent coordination](concurrency.md) |
| Independent CAS outcomes, result groups and append groups | [Batching contracts](batching.md) |
| Accepted prototype choices and items needing validation | [Decision log](prototype-decisions.md) |
| Verified behavior, current measurements and unresolved defects | [Validation](validation.md) |
| Measurement chronology and raw-data navigation | [Experiment index](benchmarks/README.md) |

The current deployment is one process and one logical partition. SQLite stores
current durable entity demand/coverage with an atomic pending projection. In
checkpointed mode an exclusive local journal is read on recovery and appended to;
it keeps no historical lookup index or full recovered history in the file
profile's RAM. No snapshots or journal GC are implemented, so disk use and
startup time grow with execution history.

A task is a bounded group of compatible inputs. Each input has its own
frozen identity, bounds, scopes, lifetime/revision, progress and completion.
The legacy Rust `Task` type represents an input inside `TaskBatch`; singleton
APIs remain available. Default ephemeral execution keeps task state in memory
and recovers from durable demand. Checkpointed execution journals creation,
applied-page continuations, completion and settlement. See [execution modes](task-execution.md).

The concurrent owner serializes short memory transitions while independent
backend operations overlap. Per-record CAS remains the portable storage
requirement. Task grouping, result mutation coalescing, and backend commit/sync
batching are different mechanisms; sharing a commit does not imply a cross-record
transaction guarantee.

## Profile settings are not interchangeable

| Setting | Current scope |
| --- | --- |
| `BatchScenarioRunner` | Four task slots; sequential input callbacks; zero injected processing delay; defaults 32 inputs/1 MiB per task |
| `ConcurrentOptions` | General actor defaults 8 active operations/64 mailbox entries; independent of worker count |
| Sustained mixed-source campaign | Four workers, cap 32/1 MiB, 16 actor operations, 128 actor mailbox entries, 64 ingress jobs, 4096 generator queue entries |
| Legacy `ScenarioRunner`/`ConcurrentScenarioRunner` and `backends` benchmark | Single-input tasks, configurable worker counts and simulated delay; retained for compatibility and historical controls |

A maximum of 1024 live input responsibilities applies, including completed but
unreconciled inputs; it is not a limit of 1024 multi-input task envelopes.
Other count/byte limits and exact API semantics are in the implementation guides.
The memory backend loses its state on process exit. The file backend makes
coordination and journal state durable; fixture source/output memory is separate.

Admission now selects configurable [round-robin or max-latency policies](scheduling.md)
over bounded discovery windows. Selected validation and bulk reads reduce read
amplification. File SQLite now separates write, point-read and scan connections;
independent external read/write combiners preserve batching while scans remain
serialized on their own connection. See [batching contracts](batching.md).
The earlier 150 changes/s five-minute point used the previous first-fit policy,
with publication lag reaching 32 s. A subsequent
[policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md)
measured per-change publication latency for round robin and max latency at the
same offered rate: average/p95 were 3.255/7.303 s and 1.329/2.355 s respectively.
Each processed 45,000 changes with zero drops and verified final outputs. One
run per policy does not establish repeatability or a production latency guarantee.
The [ephemeral ready-queue rerun](benchmarks/sustained-mixed/policy-comparison/ephemeral-ready-comparison.md)
matched that workload and measured average/p95 of 110/207 ms for round robin and
98/188 ms for max latency. Reads and journal traffic fell, but SQLite commits
and actor busy time increased. Each policy has one measured run.

## Broader system contract

- [Design, time coverage and invariants](design.md).
- [State model, storage responsibilities and recovery](data-model.md).
- [Storage cache profiles and oldest-known discovery](storage-cache-profiles.md).
- [Partition ownership and cooperative reassignment](partitioing.md).

Those documents retain future protocols for promotion and richer checkpoints,
remote worker claims, project/definition lifecycle, assignment/adoption and
snapshots/GC. Their presence is not an implementation claim. Bootstrap coverage,
destination deletion ordering and distributed qualification retain the explicit
limitations recorded there.

## Experiment history

Completed experiment methods and findings are retained in the
[experiment index](benchmarks/README.md). The former `test-plan.md` was removed
after execution; implemented protocol contracts remain in this directory.
