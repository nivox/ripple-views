# Fixed ready task queue

The concurrent owner can prepare a bounded FIFO queue of ephemeral `TaskBatch`
values while workers execute other tasks. Durable entity demand remains pending;
prepared tasks and their ownership index live only in memory. Checkpointed
execution retains direct admission and cannot enable this queue.

## Configuration and worker API

Call `CoordinatorHandle::configure_ready_queue(now, ReadyQueueOptions)` before
admitting any live tasks and while no I/O operations are active. Defaults are eight waiting tasks, 32 inputs/1 MiB per
task, 8 MiB of serialized waiting tasks, and a 10 ms sparse-discovery retry.
The low watermark is `target / 2`. Waiting tasks exclude assigned tasks.
The count target is subject to byte and live-input capacity, so it is not a
promise to find or retain that many tasks. Retry intervals are 1 ms–60 s, targets
1–1024 and waiting-byte budgets at most 64 MiB and at least one task-byte budget.
These are serialized-size budgets, not RSS limits; the execution registry also
holds frozen inputs.

`take_ready()` atomically removes the oldest unblocked prepared task and assigns it to the
caller. It returns `None` immediately when no task is ready; it does not discover
work or await backend I/O. Use `ready_notifications()` to obtain a watch receiver,
mark it observed **before** attempting pulls, then select `changed()` alongside
worker completion. This lets free workers take newly prepared work while other
workers are still running. Direct `schedule` calls are rejected while the queue
is configured. Snapshot `tasks`/`batches` expose assigned work; all live-ID/count
fields also include prepared responsibility. Results for prepared inputs are
rejected until assignment.

A separate bounded control mailbox services pulls, snapshots, queue configuration,
logical time and shutdown even when every I/O operation slot is occupied.
Normal ingestion/results retain the existing bounded operation mailbox. Thus a
refill waiting on storage cannot block a pull from a nonempty queue, including
with `max_operations = 1`. This does not make backend storage or admission free.

If a pull's reply receiver has already gone away, the owner leaves the task ready
or restores its original queue position on failed delivery. Once reply delivery succeeds,
the caller owns the assignment; cancelling that caller later does not unassign
it. Assigned tasks remain visible in snapshots for an in-process supervisor.
There are no remote claims, leases or automatic lost-worker reassignment.

`CoordinatorHandle::worker()` provides a restricted worker connection whose
`take_ready()` returns an [assignment](worker-protocol.md) with frozen inputs and
initial cursors. Workers submit results through bounded receipt APIs and advance
from explicit completion/continuation responses. They do not inspect ready-queue
or live-ID snapshots; snapshots are for supervision and diagnostics.

## Refill and limits

One exclusive background admission job fills toward the target. Above the low
watermark, pulls consume prepared tasks without starting another refill. Reaching
the watermark starts a refill cycle; successful partial discoveries continue the
cycle until the target or a capacity limit is reached. Empty/ineligible windows
wait for the retry interval rather than spinning. Ingestion, result settlement
and explicit `set_ready_time(now)` wake a pending refill promptly. Idle
observations and no-op reconciliation/results do not restart the retry timer;
otherwise an idle-check loop could continuously create fresh admission jobs.
Eligibility uses caller-selected monotonic logical time; the wall-time retry timer does not
advance it. Refill can opt into the bounded
[oldest-known storage cache profile](storage-cache-profiles.md) with
`ReadyQueueOptions.discovery_cache = Some(CacheOptions::default())`. Independent
population passes repair missing observations, and population changes wake
sparse refill. The default `ReadyQueueOptions.discovery_cache = None` retains legacy rotating
key scans. Authoritative idle checks bypass cached discovery.

Prepared, assigned, completed-but-unreconciled, and admission reservations share
the existing 1024 live-input cap. Preparation excludes slots represented by every
other live input. Refill plans use actual packed task bytes against remaining
waiting-byte headroom, rather than reserving each task at its maximum size.
Insufficient headroom pauses preparation; pulls free headroom. A singleton
exceeding the configured task-byte limit fails explicitly. Queue refill errors
are retained in `last_error`, wake waiters, and make pulls return an error; no
failed plan is dispatched. The caller can close and reopen from durable demand.

Shutdown stops new refills, drains accepted operations and closes notifications.
Unassigned prepared tasks are discarded with the owner; their durable demand is
unchanged and is rediscovered on reopen. A completed result is still accepted
only after guarded source reconciliation, as in [execution modes](task-execution.md).

## Selected validation and bulk reads

Discovery builds provisional candidates from pending-scan snapshots, excluding
owned slots. Policy selection and estimated count/byte packing choose which
entities to read authoritatively. `multi_get` revalidates those entities, then
rebuilds their candidates with fresh lifetime, bounds, metadata, resolver revision,
subscription scope and eligibility. Missing/stale candidates are replaced and
policy selection is recomputed. Each entity is revalidated once in a discovery
call, including when several work slots use that entity. Unused discovery
candidates are discarded after the refill. The storage profile retains bounded
entity snapshots, not frozen task candidates; selected authoritative reads feed
those snapshots back into its view.

`CoordinationStore::multi_get` preserves key order, duplicate keys and missing
records, propagates failures, and requires no cross-record snapshot. Requests
are bounded to 256 keys and 8 MiB of encoded key bytes; responses to 8 MiB of
encoded records. The portable implementation calls `get` sequentially. SQLite
uses one blocking operation and connection acquisition with a cached statement.
Admission splits oversized bulk responses into smaller reads; a singleton whose
record itself exceeds the read budget still fails explicitly. Malformed result
counts/identities fail closed. `TimedStore` records calls/items/time in
`store_multi_get`, separately from point reads. `BatchedStore` now combines
already queued point/bulk requests independently of writes, preserving native
bulk reads and caller boundaries; scans use their own unbatched serialized lane.

Policy ordering now uses discovery snapshots plus selected authoritative refreshes;
it is not an atomic ranking of the entire pending backlog. The existing stable
round-robin/max-latency keys and compatibility rules remain.

## Source-change invalidation

Prepared inputs are disposable. When new demand or routing metadata supersedes
a prepared source snapshot, the owner removes that input from the queue and live
registry without clearing entity demand, advancing coverage, or writing a journal
event. Clean siblings retain their input IDs, relative order and batch ID. An
empty batch disappears; a replacement uses fresh input and batch identities and
current authoritative bounds, revision, scope and metadata. Serialized input-size
sidecars adjust exact waiting bytes without serializing metadata under the source
tracker lock.

The mutation registration boundary is when the owner processes an ingestion or
resolver-result command, before spawning its I/O. Enqueueing a request in the
normal mailbox is not registration: an earlier worker assignment can win while
that request is still queued. From registration until the operation settles, a
mutation scope blocks assignment of batches containing its target entities.
Unrelated batches may bypass blocked batches; clean siblings inside a blocked
batch remain waiting until that source operation settles. Multiple concurrent
operations retain independent scopes, so one finishing cannot prematurely unblock
the source. A failed read or true duplicate merge unblocks unchanged preparation
without invalidating it. Accepted operations retain their scope even if the
request caller is cancelled.

Demand writes from both ingestion and propagated resolver targets advance source
epochs. Applied writes and conflicting/unknown acknowledgements invalidate
conservatively; malformed batch acknowledgements can follow committed effects
and invalidate every attempted demand target before the result shape is trusted.
This can discard preparation even when an uncertain write did not commit. Pure
coverage/source-reconciliation writes do not invalidate unrelated queued work.
Invalidation is conservative at entity granularity, so all queued work slots for
an affected entity may be replaced; other entity inputs remain intact.

Selected authoritative admission reads acquire source watches before awaiting
`multi_get`. A changed epoch rejects stale preparation before installation and
requests another scan immediately, rather than losing a concurrent update's wake
behind the sparse retry interval. A mutation still pending when preparation is
installed keeps that batch blocked. Claims check epochs and pending scopes under
the same short tracker lock used by mutation registration/change observation;
they perform no backend reads. Watch and mutation reference counts remove source
entries when no preparation or in-flight operation needs them. Tracking is bounded
by current preparation/discovery and accepted operation payloads, not execution
history.

Once assignment wins, later updates do not cancel or rewrite its frozen inputs.
Existing lifetime/revision/scope checks and strict coverage preserve newer demand
when its outcome settles. Unknown/cancelled input IDs cannot reconstruct work.
Direct out-of-band coordination-store writes bypass these notifications and are
outside the clean-pull freshness guarantee; use owner ingestion/result APIs.
Recovery still needs no cancellation history: pending demand rediscoveries create
fresh inputs after all volatile preparation is lost.

## Driver and measurement scope

Concurrent ephemeral `BatchScenarioRunner` runs enable the queue by default via
`BatchRunOptions.ready_queue`. The run's input/task-byte caps also apply to queue
preparation. Set it to `None` for a direct-admission control. Sequential and
checkpointed runs retain direct scheduling. The four worker limit and sequential
callbacks inside a task remain unchanged.

`BatchRunReport.ready_queue` records background refill spans, prepared/claimed
counts, empty pulls, peak waiting count/bytes and task-size histogram.
`ready_tasks` includes blocked waiting batches; `blocked_tasks` identifies those
temporarily unavailable for assignment. `invalidated_inputs` counts removed
queued inputs, `invalidated_tasks` counts batches emptied by removal, and
`discarded_preparation_inputs` counts stale inputs rejected before queue insertion.
`claimed_inputs` counts inputs actually assigned. Preparation counts/histograms
include inputs later invalidated, so they need not equal executed input counts.
The retained `admitted_inputs`/`admitted_batches` report fields count preparation;
`cancelled_inputs`/`cancelled_batches` expose discarded queued responsibility.
At a successful idle drain, prepared inputs equal completed plus cancelled inputs;
stale inputs rejected before insertion were never prepared and are separate.
`admission_seconds`/`creation_calls` describe background refill operations in this
profile; `dispatch_seconds` describes worker pull calls. The sustained example
uses the queue and labels pull timing `task_acquisition`, with before/arrival-stop/
drain queue snapshots so cumulative counters are not confused with measured
arrival-only work. Saved benchmark artifacts predate this architecture; no speedup
or capacity improvement is claimed without new measurements.

### Optional discovery diagnostics

`observations::enable(stride)` installs process-wide diagnostics for one run per
process; production defaults leave them disabled. It does not alter admission,
wakes, cursor advancement or queue sizing. The sustained harness enables them
with `RIPPLE_LOAD_OBSERVATIONS=1`, default stride 128, and snapshots counters
before arrivals, at arrival stop, after drain and after reopen. Subtract the
appropriate boundary counters/histograms; bootstrap and drain are separate.

Admission scans carry refill IDs, cursor bounds, returned rows and monotonic
spans; idle checks are counted separately. Discovery and validation work-slot
partitions are `slots = ineligible + occupied + candidates`. Validation replaces
provisional candidates; stale/missing counts describe that replacement stage,
not an additional disjoint outcome of the discovery partition. Planned inputs,
installed inputs, cancelled preparation and remaining packing candidates have
separate units. A productive scan/refill installs inputs; a filtered scan/refill
returns rows but installs none. A wrap's empty first scan remains an empty scan
even when its second scan produces inputs. Failed installation/errors must also
be inspected before interpreting productivity.

Wake counters describe calls at their origin, including completion, pull and
invalidation calls. `wake_already_pending` counts calls while the request flag
was already set; those calls still advance the existing generation and are not
evidence of redundant refills. Suppressed calls above the watermark are counted
separately. Sampled refill-start reason sets collect observed causes since the
previous start, including suppressed calls; they are not exclusive causal
classifications. Productive continuation, sparse retry, watermark crossings and
wakes during discovery have separate counters. The existing request flag already
merges multiple calls before the next admission starts.

Entity/work-slot revisits use a deterministic bounded sample and distinguish
the same lifetime/revision/latest-demand signature from new demand. They do not
retain an unbounded history or claim globally oldest eligible-demand visibility.
Log2 duration histograms cover scans, refills, revisits, wraps, writer queueing
and native commits. Sampled entity/input IDs connect discovery, validation,
installation, assignment attempts and publication. Writer batch IDs link logical
ingestion/result operations to native transaction/commit spans and distinguish
queue/backpressure, executor, connection-mutex and operation intervals. Spans
overlap; commit time is contained in operation time, and waits are not CPU time.

Diagnostics retain at most 8192 events and 8 MiB of encoded JSON between exports, plus 512 visit
entries. Event eviction/oversize drops and visit-history evictions are explicit.
The harness exports outside the actor once per second and after drain. All
commits at least 50 ms and publications at least 200 ms retain diagnostic events;
other detailed events are sampled. Missing upstream version/dependency links
still limit tail attribution, even without buffer drops. See the
[experiment report](benchmarks/discovery-productivity/report.md) for overhead,
measurement scope and decisions.

## Further optimization: adaptive sizing (not implemented)

The [oldest-known storage cache profile](storage-cache-profiles.md) implements
bounded entity retention and coordinator-supplied occupied-slot exclusion.
The [refill timing report](benchmarks/discovery-productivity/refill-time.md)
measured 46.14 elapsed seconds in refills that installed nothing, mostly examining
occupied work. This is elapsed time including I/O waits, not avoidable CPU time.
A bounded occupied-slot memo would track existing live ownership; a positive
candidate cache would additionally change policy visibility. The latter must
not let hot projects suppress discovery of uncached projects. Round robin needs
bounded discovery progress across projects/types, and cache misses must not be
treated as proof of no demand. New lifetime/revision/eligibility changes and
assignment settlement require reconsideration and authoritative validation.
The profile uses best-effort synchronization and independent population scans.
Legacy rotating discovery remains available with the cache disabled. No new
fairness guarantee is established.
The [matched cache load comparison](benchmarks/storage-cache/report.md) measured
97.13% less native scan/query elapsed time and 7.51% less arrival CPU, with
11.24% higher publication p95 in one five-minute pair.

The current target is fixed. A future controller could adjust the waiting-task
target to amortize admission across different worker counts and task costs.
It would change queue capacity, not worker concurrency, task compatibility,
eligibility or either execution mode's durability rules.

Configure a base target `B`, minimum and maximum targets `Qmin`/`Qmax`, an
adaptive multiplier `m`, a desired refill interval `T`, a tolerance band, and
consecutive-observation thresholds. For example:

```text
Q = clamp(ceil(B * m), Qmin, Qmax)
L = floor(Q / 2)
```

Here `Q` counts waiting tasks, excluding assigned work; `L` is the refill
watermark. Measure elapsed time with a monotonic wall clock, independently of
caller-selected logical eligibility time. `T` is the desired time from a
successful refill reaching its effective target to the next worker-consumption
crossing of `L`. It is not the existing sparse-discovery `retry_interval`, a
timer that delays ready work, or a requirement to wait for a full batch.

An illustrative policy increases `m` by 25% after three consecutive eligible
intervals below `0.8 * T`, and decreases it by 20% after six intervals above
`1.2 * T`. Observations inside the band clear the streaks. Reset streaks after
a change and allow a cooldown before another adjustment; downscaling is slower
to avoid oscillation. These values are proposed experiment settings, not defaults.
Clamp every adjustment to the configured bounds and ensure rounding changes the
integer target before treating it as a resize.

For workers collectively claiming 40 tasks/s, a target of 8 and watermark of 4
provide about 100 ms between refill completion and the watermark; targets of
16 and 20 provide about 200 and 250 ms respectively. A desired interval of
250 ms would tend toward 20 waiting tasks under this steady, unconstrained
example. Actual task sizes, worker availability and refill latency can change
that result. Using observed aggregate claims lets the controller respond to
worker-count and execution-cost changes without assuming a fixed callback cost.

### Eligible feedback and resource constraints

Use worker claims to distinguish consumption from disappearing preparation.
`claimed_tasks` and `claimed_inputs` measure assignment; `invalidated_inputs`,
`invalidated_tasks` and `discarded_preparation_inputs` measure superseded work.
`ready_tasks` includes blocked tasks, so `blocked_tasks` must also be considered.
A threshold reached mainly by invalidation or blocking must not trigger growth:
larger buffers could otherwise amplify stale preparation and feedback on itself.
Invalidation-heavy periods should hold or cautiously reduce the target.

Exclude startup, unsuccessful/partial refills, demand-limited windows and periods
constrained by waiting bytes or live-input capacity from upward cadence feedback.
A sparse queue failing to reach `Q` does not demonstrate insufficient prefill.
Long idle periods need a periodic evaluation to return toward the minimum,
because there may be no next threshold-crossing event to measure. Queue errors
and storage outages are failure signals, not reasons to grow capacity.

The watermark also needs enough runnable inventory to cover refill latency:

```text
L >= aggregate consumption rate * refill tail-latency budget * safety factor
```

Estimate consumption in tasks/s and latency in seconds, with consistent units.
Blocked tasks do not supply this runway. Cadence tuning must respect this
availability floor when resource limits permit. If admission production remains
below consumption, increasing `Q` only postpones depletion; report admission
saturation rather than repeatedly growing the buffer. High waiting age,
invalidation rate and publication latency should also constrain growth.

The configured serialized waiting-byte budget and shared 1,024 live-input cap
remain hard limits, including preparation reservations and unreconciled outcomes.
Changing `Q` cannot guarantee it is attainable, especially with heterogeneous
inputs per task. Shrinking stops replenishment until occupancy falls naturally;
it does not cancel valid prepared inputs or assigned work merely to meet a target.

### Implementation prerequisites and validation

`configure_ready_queue` currently requires no live tasks or active I/O. Adaptive
sizing therefore needs a new owner-serialized live-resize operation; repeatedly
calling configuration is not an implementation of this proposal. Resize must
preserve FIFO order among unblocked tasks, current byte/input accounting, the
single-refill reservation and wake-generation protection. An in-flight refill
must recheck the new target before installing work, without orphaning inputs.
Controller state can remain volatile and restart conservatively at the minimum;
durable demand, task journals and checkpoint recovery need no controller records.

Current cumulative counters support attribution but do not provide per-cycle
crossing timestamps, refill tail distributions, waiting age or time spent truly
empty. Add these observations before enabling a controller; `empty_pulls` alone
depends on polling frequency and does not measure starvation duration.

Validate deterministic worker-rate changes, bursty completions, tolerance bands,
cooldowns and min/max clamps; then test invalidation-heavy, blocked, sparse and
byte/input-limited workloads. Test shrink during an active refill and restart of
controller state. Compare repeated fixed-target and adaptive runs under both
scheduling policies, retaining output/recovery checks. Measure worker empty time,
refill count/latency, reads per completed input, waiting age, cancellation ratio,
memory budgets and end-to-end publication latency. Accept adaptation only when
it reduces coordination cost without trading away publication latency or safety.
