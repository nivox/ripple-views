# Configurable admission policies

The optional [fixed ready queue](ready-queue.md) amortizes discovery across
background ephemeral preparation. Worker pulls assign prepared batches without
running selection. Selected entities are authoritatively refreshed with bounded
bulk reads; unused discovery rows are not all re-read.
An [adaptive target controller](ready-queue.md#further-optimization-adaptive-sizing-not-implemented)
is documented as a further optimization; runtime queue sizing remains fixed.

Both policies support [ephemeral and checkpointed execution](task-execution.md).
Policy state advances with admitted memory transitions in ephemeral mode and
acknowledged creation chunks in checkpointed mode. Existing `open` APIs now
default to ephemeral; explicit `open_checkpointed_with_policy` replays history.

Admission ordering is a runtime choice, independent of domain configuration and
execution durability. The prototype supports `SchedulingPolicy::RoundRobin`
(the default) and `SchedulingPolicy::MaxLatency`. Other policies can be added at
the selection boundary without changing eligibility, compatibility, batching,
worker execution, or journal protocols.

## Implementation boundary

`Scheduler` in `src/scheduling.rs` owns pending discovery, the optional discovery
cache registration, eligibility, selected authoritative validation, compatibility
grouping and bounded packing. Policy is internal to this component:
`AdmissionPolicy` in `src/scheduling/policy.rs` exposes candidate selection and
tentative cursor advancement without storage or execution lifecycle access.
`SchedulingPolicy` remains the public runtime configuration enum.

`Scheduler::plan` receives an `AdmissionContext` containing immutable
configuration, coordination-store access, occupied input snapshots, source
tracking and the shared failure fence. `AdmissionBudget` supplies task/input and
byte limits, with checkpoint-envelope overhead already deducted by the owner.
The result is a sequence of `PlannedBatch` values carrying frozen inputs and
tentative policy state. Planning does not install tasks, append journal records,
or reconcile demand. It may advance the advisory discovery cursor and acquire
source watches even when a plan is discarded.

`TaskController` orchestrates admission installation and execution lifecycle;
`TaskStore` owns checkpoint writes and live state, while the concurrent owner
supplies admission reservations. The controller commits each plan's policy state
with the corresponding installation, after creation durability in checkpointed
mode. The concurrent owner transfers
scheduler state back only from its exclusive admission job; ingestion and result
jobs cannot overwrite policy or discovery cursors. Source watches still cross
planning and ready-queue installation so updates during authoritative reads
cannot install stale preparation.

The scheduler unit regression checks that discarding a plan leaves demand and
the admitted policy cursor unchanged. This extraction keeps the public admission
APIs, policy semantics, and persistence formats unchanged. The remaining
component boundaries are documented in [the component map](component-map.md).

## Configuration and scope

Existing `Engine::open` and `ConcurrentCoordinator::open` constructors select
round robin. `Engine::open_with_policy(store, journal, configuration, policy)`
and `ConcurrentCoordinator::open_with_policy(store, journal, configuration,
options, policy)` select explicitly. `ScenarioRunner`, `ConcurrentScenarioRunner`
and `BatchScenarioRunner` also expose `open_with_policy` with the policy as their
last argument. For example, substitute `SchedulingPolicy::MaxLatency` to choose
age-based admission in either sequential or concurrent coordination.

Policy is not part of persisted `Configuration`. A reopen may choose another
policy while checkpointed execution retains its frozen responsibilities;
ephemeral execution rediscovers demand with fresh identities. Cursors
are volatile and reset on reopen. No new journal format or database migration is
required. There is no live policy-switch command in this implementation.

Both legacy singleton scheduling and multi-input scheduling use the same policy.
One selection produces one compatible task batch (one input for the singleton
API). Multiple free slots repeat selection; a policy does not change worker count.

## Candidate discovery and shared guarantees

Ready-queue discovery can opt into the [oldest-known storage cache
profile](storage-cache-profiles.md), ranked by eligible unoccupied demand.
Independent finite population passes repair missing observations. Direct
admission and ready queues default to the rotating key scans below;
direct engines can opt in using `Engine::configure_discovery_cache`. Neither
path promises globally oldest discovery.

Selection operates on a bounded candidate window, not a globally indexed ready
queue. Rotating pending-index scans visit up to 256 entity records and collect up
to 1024 eligible input candidates per call. This lookahead is independent of free
active-input capacity; packing subsequently enforces the 1024 live-input limit.
Selected candidate entities are re-read authoritatively, and slots already owned by active inputs
are excluded. Existing resolver eligibility, refresh stability/max-latency
eligibility, record-lifetime/revision checks, and completion ordering still apply.

A project key is `(project_id, incarnation_id)`. Within a project, a work-type
key orders source namespace, entity type, work-kind discriminator (resolve before
refresh), and the serialized full rule or subscription/view contract. The JSON
encoding uses the model's fixed field order and is compared lexicographically.
This matches existing full compatibility equality; per-input resolver revision
and subscription scope do not split a compatible type. Configuration-vector order
and generated task IDs do not determine selection.

Inputs within a selected type are ordered by original `bounds.earliest`, then
entity key fields. Packing stops at the configured input/serialized-byte limits
and the remaining active-input capacity. Sparse tasks dispatch immediately;
there is no batch-fill timer. An input that cannot fit a singleton task fails
explicitly, as before.

Policies see only the eligible candidates collected in this call. Thus neither
policy promises global project ordering, global maximum age, or a bounded
service time across arbitrary backlogs. Achieving that would require broader
discovery or an additional index. Selected validation reduces read amplification;
scan frequency and SQLite read/write coupling remain follow-up work.

Discovery resumes after a key cursor and wraps only when the forward scan is
empty. Continuously arriving greater keys can therefore hide older pending
records behind that cursor, even when the number of pending records is small.
Age prioritization cannot protect work it has not discovered. This is separate
from type ordering and from worker/storage capacity. The
[deterministic sequence experiment](benchmarks/policy-sequence/README.md)
reproduces both this limitation and an oldest record outside the first window.

## Round robin

Exactly two global cursors are retained: `current_project` and `last_work_type`.
There is no cursor map per project.

1. Continue with the first ready work type greater than `last_work_type` in the
   current project.
2. If none exists, move to the first ready project greater than `current_project`,
   wrapping to the first ready project when necessary, and start its types from
   the beginning.
3. Admit one bounded task batch, then update both cursors.

Types do not wrap inside a project visit. Replenishment of an already-served type
waits until the next project cycle. When several slots are free, a complete
project cycle can occur within the same call and a type can receive another
batch on its next visit. With one project/type, both circular traversals return
to that same choice. Missing/ineligible projects and types are skipped; work
arriving behind the type cursor waits for the next visit.

For ready types A/X, A/Y, A/Z and B/X, B/Z, admission order is:

```text
A/X, A/Y, A/Z, B/X, B/Z, A/X, ...
```

If a call has room for only two tasks, its successor resumes at A/Z. Projects
with more ready types receive more tasks per visit; this is not equal task
allocation per project, equal CPU time, or a completion-latency guarantee.

Cursor planning uses a private copy. Ephemeral admission installs memory state;
background preparation advances the cursor even if a later source update discards
its inputs. Checkpointed admission installs changes only for acknowledged durable
creations, one journal chunk at a time. A failed later chunk does not install the
cursor of uncreated tasks. Concurrent admission owns an
exclusive discovery reservation; only that job installs its policy state.
Unrelated ingestion/results cannot overwrite it. Accepted actor operations still
survive caller cancellation, and uncertain journal appends still fence until
reopen.

## Max latency

For each ready input:

```text
latency = now.saturating_sub(bounds.earliest)
work-type latency = maximum latency of its ready inputs
project latency = maximum latency of its ready work types
```

Choose the project with greatest latency, then its greatest-latency type. Equal
ages use the stable project/type ordering above, including future source times
whose ages saturate to zero. Within that type, pack oldest inputs first and
recompute selection for each remaining task slot. No fairness cursors are needed.

This is outstanding age in caller-selected logical timestamp units, not elapsed
wall time, configured `ViewDefinition.max_latency`, or deadline overdue time.
Refresh stability continues to control eligibility; ineligible work cannot win
by age. Resolver demand has no stability delay. The policy is age-prioritized
and provides no round-robin service bound.

It also provides no global deadline guarantee. Preparation/assigned work is not
preempted, and publication can depend on further resolver/refresh work and
storage service. Fast worker callbacks alone do not imply spare pipeline
capacity. With complete visibility and equal unit costs, age prioritization can
reduce sequence-dependent burst waiting even when long-run arrivals are below
service capacity; this does not establish the same bound for the full pipeline.

For A/X age12, A/Y age30 and B/X age20, select A/Y. Once its oldest candidates are
admitted, the remaining candidates determine the next selection.

## Evidence

The [storage cache profile](storage-cache-profiles.md) uses oldest-known
semantics and bounded retention. Occupied-slot knowledge and
positive candidate retention are different optimizations: the latter changes
which projects/types the policy can see. A bounded global candidate cache can
concentrate on hot projects or thrash when project count exceeds cache capacity.
Any experiment must preserve project/type discovery progress independently of
cache hits and test many-project skew, arrivals behind cursors and delayed
eligibility. The recent single-project load measurements cannot qualify these
fairness properties. See the [refill timing report](benchmarks/discovery-productivity/refill-time.md).

`tests/scheduling.rs` checks exact project/type sequences, continuation across
calls, replenishment, singleton/circular behavior, task caps, age aggregation,
future-time ties, and policy changes on reopen. The same behavioral cases cover
sequential and concurrent coordination where applicable. Existing batching and
recovery tests continue to exercise shared durability contracts.

`examples/admission_fairness_probe.rs` now checks both policies against the
historical two-record replenishment case. Product must be served within three
admissions while Price keeps arriving. The saved starvation trace and sustained
benchmark results remain historical evidence of the previous first-fit selector;
they are not measurements of these new policies. A subsequent
[five-minute policy comparison](benchmarks/sustained-mixed/policy-comparison/README.md)
measured both at 150 changes/s with exact per-change publication latency, zero
drops and verified final state. It is one run per policy, not a capacity search
or a global fairness/latency guarantee.
