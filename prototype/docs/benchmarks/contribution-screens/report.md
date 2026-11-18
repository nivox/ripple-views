# Contribution-screen decision

Executed 2026-11-13, resuming Phase 2 after the sequence/discovery probe.
All 16 sixty-second screens passed correctness: 120000 offered changes,
acknowledged without drops, complete unique ordinal observations, verified
per-source final versions/outputs, and idle replay in the selected mode.
Twelve two-second smoke runs at 64 chains verified another 3600 changes.
The source-version oracle and latency/trace verifiers passed in all 28 runs.
These are screens, not promoted five-pair comparisons or capacity qualification.

## Matched controls and publication latency

All measured runs use 1024 chains, four sequential task slots, no callback delay,
cap32/1MiB, actor16/mailbox128/ingress64, zero stability, logical time MAX,
SQLite WAL/FULL, detailed storage timing and fixed MaxLatency policy. The complete
offered update multiset is identical across sequences at a given offered rate;
the explicit trace hash is identical across all four variants within a sequence.
Runtime ingestion/execution order and wall-clock offer jitter are not frozen.

| Load and trace | Queued native p95 ms | Direct native p95 ms | Direct checkpointed p95 ms | Queued portable p95 ms |
| --- | ---: | ---: | ---: | ---: |
| 50/s, interleaved | 37.65 | 32.68 | 180.24 | 38.82 |
| 150/s, interleaved | 182.59 | 157.05 | 1967.13 | 235.27 |
| 150/s, permuted, seed17 | 166.47 | 131.59 | 360.05 | 227.64 |
| 150/s, grouped | 332.65 | 168.11 | 2468.58 | 245.16 |

Queued variants use the default target8/watermark4. Direct variants use one
bounded admission request for each free task slot; all have the same cap32.
All variants are ephemeral except `direct-checkpointed`; the ready queue is not
used as a confound in the checkpointed comparison. Portable reads exercise the
actual bounded trait fallback below the batching adapter and above the natively
instrumented SQLite adapter. Defaults in production are unchanged.

The interleaved/grouped variant order was queued-native, direct-native,
direct-checkpointed, queued-portable. Permuted reverses it. Actual starts were recorded during execution; one run per cell leaves time/order confounding and provides no
run-level confidence interval. No favorable rows were selected or pooled into
an artificially precise per-change uncertainty estimate.

## H1: overlap is visible; an end-to-end queue benefit is not

For 150/s interleaved, recorded unassigned task-slot waiting fell from 62.86 to
7.57 slot-seconds with the ready queue, while p95 worsened from 157.05 to 182.59ms.
For permuted traffic it fell from 66.44 to 13.48 slot-seconds while p95 worsened
from 131.59 to 166.47ms. Grouped traffic had much more idle/no-demand time and
cannot be interpreted as an eligible-starvation comparison.

The measure sums free driver slots times time in acquisition/passive waiting.
Tasks waiting for result application remain assigned; idle/no-demand time is
included, and concurrent snapshots omit unfinished wait spans. It is not a
classification of free physical workers with eligible demand. Therefore this
does not close the Phase 0 starvation gate or prove that starvation decreased.
It does show why cheap queue pulls/less recorded acquisition waiting must not
be equated with less total work or lower publication latency. Queue p95 exceeds
the direct control in all four screens and fails the provisional 10% regression
gate. Do not change production defaults or claim a queue win from these runs.

## H2: native call amortization confirmed in the observed runs; latency is mixed

| 150/s trace | Native queued reads/change: calls / items | Portable queued reads/change: calls / items |
| --- | ---: | ---: |
| Interleaved | 5.319 / 6.491 | 6.432 / 6.432 |
| Permuted | 5.295 / 6.471 | 6.402 / 6.402 |
| Grouped | 5.161 / 6.556 | 6.378 / 6.378 |

Native bulk reduced native read-call counts by about 17–19%; it did not reduce
read items in these screens. Timing/packing/coalescing alter the realized key
requests, so the totals are not an identical-key microbenchmark. Native bulk
had better p95 on interleaved/permuted traffic but worse p95 on grouped traffic
(333ms versus 245ms). At 50/s nearly singleton tasks produced little call
amortization or latency separation. This supports the connection/executor
amortization component of H2, not a universal latency benefit. Full-window
versus selected validation remains unimplemented as a control; do not claim
this isolates selected-validation read amplification.
The table counts point/bulk requests only; pending-index scan calls/rows are
measured separately from point reads.

## H3: journal barriers remain a material diagnostic lead

Checkpointed direct versus ephemeral direct avoids the old queued/direct
confound. The checkpointed runs appended 17595 / 44605 / 43789 / 44528 journal
entries and performed 9385 / 7433 / 6681 / 7341 journal syncs in table order.
Every ephemeral variant had zero execution task-journal calls/entries/syncs;
checkpointed replay is independently checked but not included in these
post-bootstrap execution traffic counters. This is the current checkpointed
final-page protocol, not the retired historical journaled-creation protocol.

Checkpointed direct p95 was higher in all four screens. At 150/s its mean
explicit SQL batch commit-call spans were 5.12–5.28ms versus approximately
3.57–3.61ms in ephemeral variants. The mode includes journal I/O, packing and
service interactions; these spans cannot distinguish filesystem service from
OS descheduling or other causes. Journal/backend spans overlap and must not be
added as CPU/device utilization. The evidence is consistent with H3 but does
not provide a stable, isolated effect magnitude without repeated pairs.

## H5: envelope size did not explain SQL commit counts in this control

At 150/s interleaved, direct/queued native both completed 21000 inputs and
performed 39000 successful record writes for 9000 accepted changes.

| Observation | Direct native | Queued native |
| --- | ---: | ---: |
| Assigned tasks | 5856 | 9450 |
| Inputs/task | 3.586 | 2.222 |
| Result calls/change | 0.651 | 1.050 |
| Owner operations/change | 2.303 | 2.534 |
| All explicit batch commit attempts | 14342 | 14479 |
| SQL commits with applied writes/change | 1.59044 | 1.58989 |
| Applied writes/commit | 2.725 | 2.726 |

The queue made about 61% more result calls and 10% more owner operations, yet
Commits containing applied writes were effectively unchanged; all explicit
commit attempts increased by less than 1%. Existing storage combiners already
separate commit formation from task envelopes. Smaller tasks correlate with
more result/actor work here, but do not explain increased commits. Do not assume
that larger task envelopes or collecting results will automatically reduce
commits; measure writer formation and phase boundaries before that optimization.

## Debt, sequence and decisions

All 50/s screens had observed peak oldest-dirty age below 0.20s. At 150/s,
checkpointed interleaved reached 360 missing versions/2.43s oldest age and had
positive publication-debt endpoint growth (~4.07 versions/s). Checkpointed
permuted peaked at 52 missing versions/0.54s, while grouped peaked at 409/3.17s.
Every run eventually converged. Short final drain is not steady-state proof;
grouped traces deliberately change work density over time, so a negative
endpoint slope cannot qualify them as stationary capacity tests.

Identical update counts do not imply identical latency: sequence affects
candidate visibility, per-interval fan-out, coalescing, packing and dependency
paths. The group-specific summaries and once-per-second observations included early bursts. Sampled peaks are lower
bounds on continuous peaks. The current evidence does not identify which of
those mechanisms caused each difference or retrospectively explain the earlier
policy baseline's slow regime.

Decision: H1 has no screened publication-latency benefit here; H2 confirms call
amortization but has mixed latency; H3 supports journal-cost investigation;
H5's commit-count explanation is not supported in this matched control.
Retain current defaults. No storage/actor algorithm was changed and no new
capacity or 15% improvement claim is promoted. Next complete prepared-age,
discovery/revisit/oldest-visible-demand and mutation-phase/writer-formation
observations, then repeat matched pairs before Phase 3 implementation changes.
Full-window validation, invalidation-off, skew/pagination, worker-cost variation,
capacity qualification and adaptive sizing remain later work.

## Verification and retention

All 28 runs passed independent latency, ordinal, trace and final-output checks
before cleanup. This final report retains the findings; transient raw observations,
logs, source snapshots and generated summaries were removed at user request.
Reusable harnesses and verifiers remain available. Historical timings describe
the measured implementation and are not automatically reproducible on the
consolidated storage design.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
