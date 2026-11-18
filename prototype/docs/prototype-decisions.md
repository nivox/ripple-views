# Prototype decision log

P35 supersedes P04's former execution-mode terminology and durability default.
Earlier measurements and protocol decisions remain historical evidence.

This log records implementation choices for the single-instance prototype.
“Implemented” means the prototype uses the choice; it does not mean the user has
approved it as the permanent system design. The full design and invariants in
[design.md](design.md), [data-model.md](data-model.md), and
[partitioing.md](partitioing.md) remain authoritative. See
[prototype.md](prototype.md) for APIs, commands, and current limits.

The user selected the documented commerce flow as the initial workload. The
remaining choices below avoid changing the system's core invariants and were
made to produce a concrete, reviewable prototype. Each identifies what should
be validated before extending the implementation.

P11, P12, P13, P17, and P19 have been updated after the initial prototype: their
earlier in-memory journal history, full-record discovery, sequential-worker
driver, and single-concurrency timing approach are superseded by the mechanisms
recorded below. The later historical journal lookup and task-ID indices in P19
are also superseded by sequential byte-cursor replay. Retention policy and the
single owner for short volatile transitions remain; P26–P29 describe concurrent I/O.

| ID | Implemented prototype choice | Reason and validation needed |
| --- | --- | --- |
| P01 | Rust library with Tokio and asynchronous, object-safe storage, journal, resolver, and materializer traits | Supports backend and worker replacement without a transport commitment. Review trait ergonomics against a second backend and a real source/destination integration. |
| P02 | Immutable configuration persisted in SQLite and the journal initialization record; reopen rejects changes, including reordered configuration vectors | Prevents historical tasks from acquiring different rule, subscription, or definition meanings. Validate a separate lifecycle/migration protocol before enabling runtime changes; representation ordering should eventually be canonicalized or explicitly versioned. |
| P03 | One owner for volatile transitions and one logical partition; P30 adds compatible multi-input tasks alongside the legacy singleton API | Preserves per-input ordering and durable responsibility. P26 extends the original serialized owner with concurrent I/O; partitions and remote ownership remain separate decisions. |
| P04 | Historical journaled creation/completion/settlement with volatile cursors; superseded by P35 | Original implementation used one recovery protocol for all tasks. Historical benchmarks retain this meaning. |
| P05 | Concurrent in-process workers and independent result operations, with at most one outstanding result operation per input; a task batch is the worker dispatch unit; no claims, leases, renewals, or remote answer protocol | P26 extends originally serialized result application. Remote execution or overlapping attempts for the same input need explicit attempt identity, expiry, stale-answer rejection, and cancellation semantics. |
| P06 | Routing metadata is an additive map from keys to sets of strings, capped at 1 MiB per record | Retains old and new routing evidence, including equal-time updates, without choosing a destructive winner. Domain resolvers must interpret all retained values. Validate deletion routing, key semantics, record growth, and whether applications need a configurable merge policy. This does not permit secondary-key reuse excluded by the system assumptions. |
| P07 | Source time is an unsigned integer in caller-selected consistent units; scheduling receives explicit logical `now` | Makes coverage equality, stability delay, maximum latency, and scenario interleavings deterministic. Validate source adapters' units and timestamp/visibility assumptions. Wall-clock conversion and lease-clock policies are not implemented. |
| P08 | Local journal frames use a version marker, bounded length, header CRC, payload CRC, and JSON; appends acknowledge after file sync; open synchronizes file and parent directory | Provides concrete local framing and durability boundaries. Complete corruption fails closed; incomplete trailing frames are repaired. Validate on target filesystems and under power-loss fault injection. CRC detects accidental corruption and is not an authentication mechanism. |
| P09 | The journal holds an exclusive OS lock, and its initialization record binds it to SQLite's stable database identity and exact configuration | Prevents independent file-backed owners from opening the same journal and accidental database/journal pairing. Operational exclusion and correct adapter construction remain required; cloned handles must not create another owner. Validate a versioned adoption protocol before distributed ownership. |
| P10 | Ambiguous journal appends fence the engine until reopen; canceling an accepted actor/writer caller does not cancel its operation | A lost acknowledgement does not prove rollback. Replay resolves durable outcomes before new decisions. Validate alternative backend ambiguity behavior and recovery UX before introducing in-place readback/retry. |
| P11 | Updated: retain the execution journal on disk without automatic GC or snapshots; SQLite stores current entity records rather than entity history; recovery replays sequential byte-cursor pages and retains only live execution in the file profile's heap | Supersedes retention of historical entries and IDs in RAM or derived disk indices. Engine recovery consumes pages of at most 64 entries; file reads also cap returned payload bytes. Startup time and journal disk use still grow with history. Validate replay duration and retention policy; snapshot absence alone does not require history-sized RAM. The explicit memory comparison profile remains memory-backed. |
| P12 | Updated: SQLite retains JSON entity payloads and a partial key index for pending demand, with pending status updated atomically by entity CAS/deletion; schema version 1 migrates transactionally to version 2 using bounded pages | Supersedes scanning settled records to find pending work. `scan_pending` is part of the storage adapter contract and candidates are revalidated before admission. Validate index maintenance and sparse-demand cost on each new backend; measure write amplification and migration time. The existing all-record scan remains available for administrative checks. |
| P13 | Rotating pending discovery, bounded Tokio workers, one page at a time per input; sequential and concurrent coordination profiles | At most 1,024 frozen inputs can be admitted, including completed/unreconciled responsibility. These correspond to singleton tasks in the legacy API and members of task groups in P30. Existing target and payload limits remain. Validate dependency-heavy workloads, discovery cost, and fairness before the full deadline scheduler. |
| P14 | Worker and storage errors are returned explicitly; the caller controls worker retries, with no built-in exponential backoff or worker retry policy | Avoids hiding failures or inventing coverage. Bounded in-call mutation retries and deferred result resubmission are described in P23. The concurrent driver aborts and joins sibling async workers on error before returning, while external writes can already have occurred. Validate a supervised runtime's retry, blocked-work, and observability policy. A scenario exceeding its coordinator-step budget fails instead of claiming convergence. |
| P15 | Materializers are a trusted boundary and return coverage only after ordered publication or destination verification | Matches the existing external-worker contract. The fixture uses minimum contributing freshness and monotonic per-output coverage. Validate real destination ordering, definition rollout, lifecycle fencing, and deletion tombstones separately; generic deletion resurrection remains unresolved. |
| P16 | Strict source/relationship fixtures and an independent commerce output oracle; one framework runs all backend profiles | Missing fixtures fail instead of being treated as confirmed absence. Validate richer joins, missing/deleted branches, wider fan-out, source changes during pagination, and realistic payload distributions before treating scale results as representative. |
| P17 | Historical singleton profile: repeated JSON-lines concurrency sweeps use fresh backend state and identical commerce inputs, with optional artifact output and speedup normalized against one worker per backend | Supersedes one-concurrency throughput-only comparisons. Those legacy defaults are 128 products, three repetitions, workers `1,2,4,8,16`, and 10 ms simulated latency per invocation, for both memory and file profiles. Dispatch refills capacity without whole-batch completion barriers. The workload preloads inputs and drains them; it does not qualify continuous arrival, sustained overload, or production capacity. Review variance and real source/API latency, then add bytes/flushes and exact peak-memory measurements. |
| P18 | Resolver targets retain the input's project, incarnation, and source namespace and must match the frozen rule's target type | Whole-page validation prevents accidental cross-project or cross-namespace demand. Cross-API joins remain possible inside a resolver, but routing between separately identified source namespaces needs an explicit rule contract extension. |
| P19 | Updated: exclusive single-writer journal appends complete RVJ1 frames and synchronizes before acknowledgement; bounded replay follows physical byte cursors, without historical entry-ID lookup or task-ID indices | Supersedes both disposable SQLite historical indices and the arbitrary historical append-idempotency guarantee. The writer generates fresh task/entry UUIDs, never blindly retries an ambiguous append, and stops/reopens so sequential reconstruction resolves surviving creations/completions. Recovery still rejects duplicate live task IDs, occupied slots, and invalid transitions; global retired-ID uniqueness is a writer contract rather than a scan-time index. `len()` remains a scalar physical-record diagnostic. File open validates/counts the prefix before engine reconstruction, currently two bounded sequential passes. Review combining those passes and adapting ambiguity handling before supporting nonexclusive or remote journal writers; preserve commit ordering. |
| P20 | Fixed-memory histograms separate admission, dispatch wait, worker execution, result wait/application, idle checks, and observed task lifetime | Legacy scenario histograms use eight buckets per power of two; newer backend telemetry uses coarser logarithmic buckets. Both provide approximate percentile upper bounds without retaining samples. Sequential occupancy includes I/O; concurrent owner occupancy excludes it (P29). Worker utilization includes async/simulated waits. None measures CPU utilization. Task readiness excludes unscheduled demand and admission-call duration. Validate end-to-end demand latency separately. |
| P21 | Explicit storage batches preserve independent per-record CAS with ordered `Applied`, `Conflict`, and `Unknown` outcomes; native SQLite shares one local commit, while the default trait implementation uses single-record calls | Adds no cross-record transaction requirement to future backends. Unknown or conflicting mutations must be recomputed from fresh authoritative reads; successful siblings can remain applied. Requests allow at most 256 distinct entities and 8 MiB of serialized expected-token/replacement values. Validate partial failures, same-entity grouping, and ambiguous commits on each backend. See [the batching contract](batching.md). |
| P22 | Native journal batches append separate existing RVJ1 frames under one lock and one synchronization; no atomic batch envelope, dedup index, or new format | Acknowledgement establishes durability for all returned offsets; uncertainty may leave any complete prefix, so stop and reopen rather than blindly retry. Validate the complete request before effects, cap it at 256 entries/8 MiB of JSON payloads, and allow additional bounded headers. Empty batches perform no sync. File diagnostics count append sync attempts separately from startup/repair synchronization. |
| P23 | `apply_results` accepts at most 256 distinct frozen outputs and returns ordered `Applied { finished }` or `Deferred { reason }` outcomes; P26 adds disjoint concurrent operations | Every target merge precedes input advancement; completion precedes source reconciliation. Successful peers settle while original deferred outputs are recomputed from fresh reads without rerunning workers. Mutations get at most three attempts per call; validate that provisional retry bound under contention. Frozen scope, revision/lifetime checks, and strict coverage remain unchanged. |
| P24 | Legacy singleton scenario result batches default to 16 and opportunistically drain already-ready results without a collection timer; the current multi-input driver uses P31 | Deferred inputs keep their in-flight slots and block redispatch until accepted. The step budget bounds repeated deferrals. `result_batch_apply` records serialized service time, while per-invocation `result_apply` settlement intervals overlap; amortized cost divides batch-call totals by accepted invocations. Validate result-byte expansion, buffer bounds, and fairness under contention before selecting production limits. |
| P25 | Optional backend diagnostics expose known SQLite CAS commits and journal append-sync attempts; benchmark rows label revision, mode, operation capacity and result-batch limit | SQLite logical commits are not filesystem fsync counts. Preserve saved baselines and matched controls; no speedup is assumed. A result-size-one run still includes grouped admission. P26–P29 implement the subsequent concurrency stage. |
| P26 | Concurrent actor reserves task IDs and capacity before owned I/O jobs; one exclusive admission scan snapshots occupied slots while unrelated ingestion/results overlap | Avoids holding a global mutex across backend waits. Competing schedule calls return empty during discovery; validate scan fairness and snapshot-copy cost at high admitted counts and larger metadata. Old execution snapshots never overwrite another job's state. |
| P27 | Bounded CAS/journal writer mailboxes combine only already-ready requests, with per-caller replies and FIFO splits for colliding entity keys | Native batch support shares commits; fallback traits still require only per-record atomic CAS. Validate queue capacities, memory expansion, and grouping under real latency distributions before choosing defaults. No collection timer or cross-caller payload merging. |
| P28 | Accepted operations survive caller cancellation; graceful shutdown closes acceptance and drains; journal uncertainty permanently fences every operation until reopen | Preserves durable ordering under overlap and lost acknowledgements. Already-issued CAS can finish after fencing but cannot authorize fresh transitions. Validate supervision/timeouts for hung backends and remote protocols separately. |
| P29 | Default operation budget 8 and mailbox capacity 64; actor busy time excludes awaited I/O, overlapping operation time is reported separately; sequential runner remains a control | These defaults are provisional. Sweep operation capacity independently of worker capacity. Low owner occupancy is not proof of backend capacity, and preload-and-drain experiments do not qualify sustained arrivals. P32 records the separate sustained experiment. |
| P30 | Durable multi-input `TaskBatch` envelopes with stable per-input identities; old `TaskCreated` replays as singleton tasks | Aligns the task API with the authoritative design. Compatibility includes project incarnation, source, entity type and rule/view contract. Keep per-input lifetime/revision/coverage and partial outcomes. Old binaries cannot read new event variants; validate rollout/migration policy before use outside disposable prototype state. |
| P31 | Four task worker slots; sequential per-entity callbacks, zero simulated processing delay; admission only when a slot is free | User-selected experimental model isolates coordination amortization. Task count/byte caps are independent of worker count; sparse tasks dispatch immediately. Validate deadline fairness and retained-output memory on real fan-out. Defaults 32 inputs/1 MiB are provisional. See [multi-input tasks](multi-input-tasks.md). |
| P32 | Sustained-load profiling uses 1024 product chains, equal mixed-level changes, coherent source-version/coverage mocks, bounded open-loop ingress and publication-debt checks | Keeps four sequential workers and zero simulated processing delay; calibration/qualification distinguish acknowledgements from materialization. Store/journal wrappers measure overlapping caller elapsed time, not fsync-only service or CPU. Validate real payloads, API/destination latency, skew and more machines before treating the 150/s observed point as capacity. Selection fairness remains a measured defect, not an accepted permanent policy. |
| P33 | User-selected configurable admission policies: default round robin and max latency; policy is runtime state separate from persisted domain configuration | Round robin keeps two global cursors and admits one task per ready type before moving projects. Max latency selects maximum outstanding age per project/type, with stable ties. Both select within bounded discovery, preserve batch limits and durability, and share sequential/concurrent behavior. Cursor updates follow durable creation; reopen resets them and may change policy. See [scheduling policies](scheduling.md). Historical first-fit benchmarks do not qualify these policies; P34 records the subsequent comparison, while global fairness and production latency guarantees remain unqualified. |
| P34 | Exact per-change publication-latency measurement in the sustained fixture; one matched five-minute run per policy at 150 changes/s | Each accepted change completes one observation after all affected views publish, including coalesced changes and tail drain. Bootstrap is excluded. Both runs verified 45,000 changes with zero drops; max latency had lower average/p95/max in this workload. See the [policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md). The single runs do not qualify repeatability, multiple projects, overload capacity, or real source/destination latency. Round robin remains the API default. |
| P35 | User-selected ephemeral (default) and checkpointed task execution; retire “restartable” as a mode name | Ephemeral execution performs no task-journal operations and recovers from current durable demand with fresh IDs. Checkpointed execution journals creation, applied-page continuations, completion and settlement. Guarded source CAS follows durable effects in both modes. Constructors, recovery, old-journal compatibility and mode-switching limitations are in [execution modes](task-execution.md). Remote claims and live promotion remain future work. |

No choice here resolves bootstrap coverage, live subscription retirement,
graph/resolver migration, automatic reassignment, snapshot publication/GC, or
destination deletion ordering. Extending across one of those boundaries requires
an explicit design decision and corresponding authoritative documentation and
tests.

## Open measured issues

P36: The user selected a fixed bounded FIFO ready queue for ephemeral execution,
with background refill to a high target after reaching half that target. Prepared
and assigned inputs share live capacity; pulls remain responsive during admission
I/O. P37: Pending-scan snapshots provide provisional policy candidates; only
selected entities are authoritatively refreshed using bounded `multi_get`, with
portable independent-read semantics and native SQLite acquisition amortization.
Exact limits, assignment, error and measurement semantics are in [ready queue](ready-queue.md).

The [sustained mixed-load report](benchmarks/sustained-mixed/README.md) records
first-fit admission starvation under replenished demand, repeated candidate reads,
and SQLite read/write connection contention. P33 replaces first-fit selection
with configurable policies, but guarantees apply only to observed candidates.
Reading only selected candidates and reducing SQLite contention remain follow-ups. The
observed 150 changes/s point is workload-specific and includes long publication
delays; it is not a production latency qualification.

P38: Prepared ephemeral inputs are invalidated on changed ingestion or propagated
source demand. Owner-registered mutation scopes block affected batch assignment;
per-source watches detect changes racing authoritative admission reads. Clean
siblings retain identity/order, assigned work is unchanged, and cancellation
releases only volatile responsibility. No-op merges and pure reconciliation do
not invalidate. Conflicting/unknown demand writes invalidate conservatively, as
do malformed acknowledgements after attempted writes. Source entries retire
with their last watch/scope; claims need no backend read. Details and observed
boundaries are in [source-change invalidation](ready-queue.md#source-change-invalidation).

P39: Adaptive ready-queue sizing is a documented further optimization, not an
implemented controller. The proposed bounded multiplier responds to repeated
worker-consumption refill intervals, with tolerance, cooldown and slower
downscaling. Invalidation, blocked work and demand/resource limits must not be
mistaken for worker consumption. Refill-tail runway, waiting age, publication
latency and existing byte/input limits constrain growth. A future live-resize
operation and per-cycle instrumentation are prerequisites; shrinking preserves
valid work and controller state remains volatile. See [adaptive sizing](ready-queue.md#further-optimization-adaptive-sizing-not-implemented).

P40: Storage supports registered, bounded advisory cache profiles with component
ranking/signals, read-through freshness selection and committed-write observation.
Ready refill can opt into `unassigned-pending-work`: oldest known eligible,
unoccupied demand, with independent finite population passes and population
notifications. An older uncached record that remains matching is surfaced by the
next complete population pass; there is no global oldest-prefix guarantee.
Existing key scans remain, and age-ordered scans require no additional durable
source state. Authoritative selected validation, CAS, ownership and idle checks
remain required. Caching is disabled by default; disabling a configured profile
restores the original storage path. See [storage cache profiles](storage-cache-profiles.md).
