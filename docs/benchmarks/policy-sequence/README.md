# Sequence, backlog and age-prioritized admission

The hypothesis is partly confirmed: fast workers and spare long-run capacity do
not prevent sequence-dependent waiting after a burst. Round robin allocates
turns to types; max latency prioritizes age among the candidates it discovers.
The latter is not a global or end-to-end latency guarantee in this implementation.

`examples/policy_backlog_probe.rs` runs the real ephemeral Engine on SQLite
memory, with independent refresh types A/Z, no propagation, cap1, no prefilling
and one unit-cost completion per logical service slot. All inputs have identical
cost. Logical source time equals offer slot + 1. No wall-clock timing or sleep
is used. Thus storage speed cannot explain the measured slot differences;
these are protocol/selection observations, not measured capacity or milliseconds.
The offline full-visibility FIFO reference uses exactly the same offer slots and
unit-service availability. It is a diagnostic oracle, not a production policy.

## Controlled results

| Trace | Round-robin maximum wait | Max-latency maximum wait | Full-visibility FIFO | Debt at arrival stop, each policy |
| --- | ---: | ---: | ---: | ---: |
| One alternating A/Z input every four slots | 1 | 1 | 1 | 0 |
| Eight old Z inputs, four-slot pause, then one A every two slots | 20 | 12 | 12 | 0 |
| 32 old Z inputs, same pause and one A every two slots | 66 | 36 | 36 | 2 |
| Eight old Z inputs, pause, then two A per slot | 69 | 69 | 69 | 68 |
| Two old Z inputs, pause, then one new-key A per slot | 58 | 60 | 6 | 2 |

All values are logical slots, including the shared pause and one-slot service.
The eight-item recovery case has 38 offers in 64 slots with 60 service slots;
both policies clear demand before arrivals end. Max latency reduces maximum
waiting despite identical arrivals and service capacity. The 32-item trace has
62 offers and 60 service slots before arrival stop: its residual two inputs are
finite burst debt, not proof of a continuing rate deficit. Under the overload
trace, 128 offers exceed 60 available services: both policies leave 68 inputs.
Policy cannot manufacture capacity. The low-load control shows no policy delay
when work is serviced as it arrives.

The final row is a second effect: engine discovery resumes strictly after its
key cursor and wraps only when that scan returns no records. Continuously
arriving greater keys can keep discovery moving forward while older pending
keys remain behind. Backlog stays at two throughout most of the trace, yet
unseen old demand ages until arrivals stop. Max latency's global wait reaches
60 slots while a full-visibility FIFO reference needs at most six. This is a
**discovery-progress limitation**, not proof of overload or a failure of age
selection among visible candidates. A separate 301-record fixture admits type A
with earliest=101 before globally older Z with earliest=1, because Z lies beyond
the first bounded discovery window. Both cases are deterministic regressions
for the documented limits, not implemented discovery repairs.

The growing-key counterexample does not by itself explain the historical
1024-chain fixed-key workload. Finite keyspaces eventually force cursor wrapping;
visibility, group composition and timing must still be measured there. Likewise,
RR can have a bounded cycle under a fixed finite visible group set and bounded
service costs; its contract does not provide an end-to-end age bound.

## What this changes about the sustained experiments

Separate three questions: can the whole pipeline keep up, how does the policy
allocate available service, and which old work does discovery expose? Fast
callbacks alone do not answer the first question: admission, propagation, storage
commits and reconciliation consume capacity too. Max latency ranks logical
`bounds.earliest`, not original wall-clock offer-to-publication latency. Prepared
or assigned batches are not preempted, and output dependency chains remain.

Before attributing historical multi-second waits to either policy or overload:

1. Replay the same explicit arrival trace under both policies. Treat sequence as
   an experimental factor: interleaved, grouped/bursty, reversed, seeded block
   permutations and skew. Hold offer times, marginal counts, worker costs, task/
   queue limits and storage fixed. Record the trace/hash and seed. Preserve
   per-entity version semantics and verify each trace's final oracle.
2. Include low-load controls, a common pause/burst followed by a demonstrably
   sub-capacity rate, a rate near measured pipeline capacity, and overload.
   Compare equal service budgets and debt recovery, not callback speed alone.
3. Distinguish original offer age, durable-ingestion age, logical demand age,
   discovery visibility, preparation/claim waiting and final publication. Record
   global oldest eligible fixture demand and selected age at each decision;
   count age inversions separately from blocked/ineligible work. Keep per-type/
   project tails and dependency-path completion statistics.
4. Contrast a fully visible fixed working set, the production bounded scanner,
   fixed-key cyclic traffic, and growing-key traffic. Measure wrap/revisit
   intervals and oldest unseen demand. A policy must not be blamed for inputs
   absent from its candidate set, nor credited with global age protection.
5. Repeat paired blocks with balanced order after controlling service variation.
   Require the plan's correctness, uncertainty, latency and debt gates. Existing
   optional timing already indicates storage/commit waiting; do not reclassify
   those waits as scheduling delay merely because callbacks are cheap.

The prior sustained results remain valid measurements, but their causal
interpretation is **unresolved**. This experiment validates a mechanism that
could contribute and supplies a counterexample to the stronger global guarantee;
it does not retrospectively isolate the cause of the historical slow runs.

## Reproduction and artifacts

Historical reproduction commands using removed experiment artifacts were retired.


The 11 trace configurations run under both policies. Independent verification
checks identity uniqueness, latency arithmetic, maximum delay and per-slot backlog
conservation. The fixture checks settled demand, coverage and final idle.
Transient generated results and provenance were removed at user request; the
final findings above and the source-code probe remain; the one-off verifier was removed. Memory storage does not
qualify restart durability. These logical-slot results are deterministic.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
