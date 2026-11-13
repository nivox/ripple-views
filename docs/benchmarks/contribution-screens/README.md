# Phase 2 harness and contribution screens

Executed [screening results and decisions](report.md): all 28 runs
verified, with no production-default or promoted performance change.

This resumes the original roadmap with benchmark-only controls. Production
constructors, admission algorithms and storage defaults are unchanged. The
[sequence probe](../policy-sequence/README.md) explains why candidate visibility,
age prioritization and pipeline capacity must be interpreted separately.

## Controls and predeclared comparisons

| Variant | Execution | Admission | Bulk reads | Matched comparison |
| --- | --- | --- | --- | --- |
| queued-native | Ephemeral | Ready queue8/4 | SQLite native | Control for H1/H2 |
| direct-native | Ephemeral | Direct | SQLite native | Versus queued-native: H1 admission overlap |
| direct-checkpointed | Checkpointed | Direct | SQLite native | Versus direct-native: H3 journal barriers |
| queued-portable | Ephemeral | Ready queue8/4 | Portable bounded fallback | Versus queued-native: H2 executor/read-call amortization |

All variants retain four driver task slots, sequential callbacks, cap32/1MiB,
1024 chains, 16 actor operations, 128 mailbox entries, 64 ingress jobs, 4096
generator entries, zero stability, logical time MAX, WAL/FULL and final-page
work. Checkpointed execution cannot use the ready queue and is rejected before
opening the backend if that incompatible combination is requested.

Before measurement, generate the entire ordered `(source_type, entity_index)`
trace. Interleaved preserves the historical mapping. Grouped stably groups that
same multiset by source type. Permuted uses seeded Fisher-Yates with a specified
SplitMix64 stream (seed17). Every sequence preserves the exact update multiset,
including partial cycles. Every source receives the same version-increment
counts; fixture clocks are assigned during mutation execution. Source payload
semantics remain one version increment per offer.
Publication type labels are taken from the actual offered source, not ordinal
modulo three. Tests cover partial-trace multiset preservation and label correctness.

Grouped source types also change the required propagation work per interval:
Price changes expand into more work than Product changes. Grouped traces test
that interaction and recovery from bursts, not policy ordering in isolation.

The generator retains its historical actual-emission-time publication boundary;
this change does not substitute planned timestamps or repair generator lateness.
The explicit trace records ordinal/type/entity, not actual timestamps, which
remain subject to runtime jitter. Trace hashes must match across all variants
within a sequence. Do not compare these controls to historical measurements as
though instrumentation, environment and source versions were identical.
The existing parallel ingestion jobs may execute out of ordinal order; logical
source clocks are assigned when the fixture mutation runs. The trace fixes the
offered mapping, not backend/ingestion execution order or wall-clock jitter.

Primary screening observations are publication p95/debt and: H1 free driver task
slot waiting, H2 native read calls/items per accepted change, H3 task-journal
calls/entries/syncs per accepted change. Also report cost per completed input,
actual task size, writes/commit, result calls and commit/connection spans.
The added task-slot wait integrates acquisition/passive wait times weighted by
unassigned driver slots. It includes idle/no-demand time and does not distinguish
eligibility, mutation blocking, byte/capacity limits or admission waiting. It is
not eligible-work starvation and cannot close the outstanding H1 observation gate.
Tasks waiting for result application still occupy their assigned driver slots.
Only completed wait spans appear in concurrent samples; the final drained total
includes all spans.

## Execution stages and interpretation gates

First run a two-second smoke matrix at 64 chains across all variants/sequences.
Then screen four variants for 60s at 50/s, interleaved; inspect correctness and
trends before screening 150/s with interleaved, permuted and grouped traces.
Hold max-latency policy fixed to avoid changing policy and architecture together;
this does not assume global age protection. Alternate variant order by sequence
and retain actual starts, but one run per cell is still a time-confounded screen,
not a paired run-level confidence estimate or a capacity qualification.

Promote no broad causal or 15% performance claim until the relevant Phase 0
observations are complete and repeatability/latency/debt gates pass. Large host
or commit-service changes, growing debt, or mixed effects require diagnosis and
repetition rather than selecting favorable runs. Full-window validation,
invalidation-off, paginated progress costs, global eligible-demand visibility
and storage optimizations are still separate harness/instrumentation work.

## Reproduce and retain

Build first, then run with no concurrent builds/tests/profilers:

```sh
nix develop --command cargo build --release --example sustained
nix develop --command bash docs/benchmarks/contribution-screens/run.sh /tmp/ripple-contribution-smoke-new 150 2 'interleaved permuted grouped' max-latency 64
nix develop --command bash docs/benchmarks/contribution-screens/run.sh /tmp/ripple-contribution-low-new 50 60 interleaved
nix develop --command bash docs/benchmarks/contribution-screens/run.sh /tmp/ripple-contribution-main-new 150 60 'interleaved permuted grouped'
nix develop --command bash docs/benchmarks/contribution-screens/postprocess.sh /tmp/ripple-contribution-main-new
```

The Linux runner acquires `/tmp/ripple-experiment.lock` on descriptor9. It is
inherited by the measured process, so a surviving process prevents another run
even after its parent runner exits. A subprocess probe confirmed that inheritance;
legacy runners do not acquire this lock, so host-visible process checks are still
needed before starting a campaign. `util-linux` is pinned in the Nix shell.

Each run independently verifies its source-version oracle, every publication
ordinal and exact statistics, trace multiset, and per-ordinal source labels.
Mode assertions require no ephemeral task-journal calls and no native bulk calls
for the portable fallback. Checkpointed runs must actually append journal batches.
Only after verification are generated databases and duplicate stdout removed;
failures retain their files. Summaries, deterministic gzip raw samples, latencies
and workload trace, trace/source/executable hashes, measured source snapshots,
order, host pressure before/after and whole-process CPU/RSS remain available.
Host pressure snapshots are diagnostics, not proof of a slowdown's cause.
