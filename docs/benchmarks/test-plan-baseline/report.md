# Repeated baseline decision: correctness passed, performance repeatability failed

Executed 2026-11-13 at 150 changes/s for 300 seconds per run, 1024 chains,
four sequential task workers, task cap32/1MiB, queue8/4, SQLite WAL/FULL.
Detailed SQLite timing was disabled in primary runs. Runs were independently
verified before cleanup. Transient samples, logs and provenance snapshots were
removed at user request; this final report retains the findings. No builds, tests
or profilers ran concurrently, except the excluded overlap described below.

## Selected uncontaminated pairs

| Pair | Round robin average / p95 ms | Max latency average / p95 ms |
| --- | ---: | ---: |
| Original 0 | 108.57 / 203.73 | 102.54 / 189.98 |
| Original 1 | 109.13 / 204.76 | 97.78 / 187.05 |
| Original 2 | 108.64 / 205.33 | 96.53 / 184.69 |
| Original 3 | 2000.71 / 6103.56 | 97.83 / 186.71 |
| Final 0 | 142.25 / 217.81 | 97.84 / 188.28 |

All ten runs independently verified all 45000 offers, with no drops,
duplicate/missing ordinals or final output debt, and reopened idle. These
450000 observations are not independent experimental repetitions; the unit of
comparison is the paired run. The final selected order is RR-first, ML-first,
RR-first, ML-first, RR-first, with a recorded restart/recovery gap before the
last block. The slow and excluded runs are included in the tables below.

Median average/p95: round robin 109.13/205.33ms; max latency 97.83/187.05ms.
P95 ranges: 203.73–6103.56ms and 184.69–189.98ms, respectively. Median paired
p95 effect: -10.05%; mean: -27.19%, with an exploratory Student t interval
[-75.70%, +21.32%]. It assumes independent blocks and approximately normal
percentage effects; the time variation and extreme effect make those assumptions
questionable. The interval crosses zero and does not establish the 15% gate.
A favorable median or pooled per-change interval would conceal the uncertainty.

## Arrival-time service and interpretation

The first seven original runs had low publication latency. Original pair 3's
round-robin run then accumulated hundreds of missing versions, with endpoint
publication-debt growth of 3.92 versions/s, a 6.10s p95 and 13.58s maximum.
It eventually converged with a 0.61s drain. A quick drain and low acknowledgement
backlog do not establish stable publication service. The final round-robin run
also had a 4.81s maximum despite a 218ms p95. The measured per-source tails and time traces were checked before cleanup; the single-project fixture cannot establish global fairness.

Later recovery attempts fluctuated between low delay and many seconds of debt.
A sample in the first replacement round-robin run reached 3630 missing versions
and 33.6s oldest debt. Negative endpoint slopes later in a run reflect recovery
from earlier peaks, not steady-state qualification. Both policies encountered
slow service. These results do not qualify 150/s as repeatable stable service,
establish capacity, identify the cause of changing service, or justify a policy
or production-default change. Storage/host effects remain hypotheses.

## Server recovery and excluded observations

A server restart interrupted the agent and runner while the original final
max-latency process was still running. The first recovery check could only see
the sandbox's process namespace and incorrectly inferred that the benchmark had
terminated at its last 223.008s sample. A replacement pair was started.

Later verification discovered that the original process had survived and
completed successfully. Its whole-process start was 08:47:30 UTC; summary
completion was 08:52:47 UTC. Replacement round robin started 08:51:39 UTC,
creating approximately 68 seconds of process overlap. The initial interruption
interpretation was wrong; there is a completed oracle and raw latency record.
No incomplete run is counted as a success.

Original pair 4 and replacement pair 0 are excluded from primary pairing because
of that overlap. Their independently verified statistics were:

| Excluded pair | Round robin average / p95 ms | Max latency average / p95 ms |
| --- | ---: | ---: |
| Original 4 | 3316.83 / 5773.41 | 6167.18 / 17777.19 |
| Replacement 0 | 6946.37 / 19153.41 | 4262.28 / 11264.04 |

Exclusion is based on documented overlap, not favorable latency selection.
The original pair-4 round-robin run completed before the overlap and remains a
valid extra unpaired observation. The original final max-latency process exited
successfully; the runner did not finish its verification/cleanup. Those steps
were completed independently after recovery. Transient backend files and provenance are not part of this report.

A host-visible process-name check confirmed no benchmark/build processes before
starting the final fresh serial pair after the recovery attempts. Its exact source and
executable hashes match the earlier runs. No overlapping benchmark was started
alongside that pair. The selected pair order is recorded above.

## Reproduction and decision

New policy comparisons can be generated with the runner described in [the harness](report.md).
The current storage implementation differs from this historical baseline.

Correctness passed in all fourteen completed 300-second runs. All six completed
60-second screens also passed. Independent re-verification checked all
20 completed runs (684000 observations); smoke tests are excluded.
Performance repeatability failed. Keep current defaults and diagnose service
variation with the missing phase/discovery/starvation observations in the
[audit](report.md#historical-instrumentation-audit), then repeat controlled comparisons.
H1–H8 remain causally unclear; optional timing gives a diagnostic lead for H4.
The plan's review gate does not justify proceeding to causal variants, capacity
qualification or adaptive sizing. Phases 2–5 have not been executed.
## Follow-up detailed timing

Two 60-second diagnostic runs at the same 150/s accepted and independently
verified all 9000 changes each. Round robin average/p95 was 10.30/22.45s; max
latency was 3.61/8.23s. Publication-debt endpoint growth was positive in both.
This is a diagnostic pair with one run per policy, not a second stable baseline.

| Diagnostic policy | Executor wait s | Mutex wait s | Connection operation s | Explicit batch commit s / attempts |
| --- | ---: | ---: | ---: | ---: |
| Round robin | 2.15 | 390.43 | 59.70 | 55.51 / 5021 |
| Max latency | 2.71 | 330.63 | 59.12 | 53.76 / 6302 |

These post-bootstrap cumulative differences include drain and reopen. Mutex
wait spans overlap concurrent operations; commit spans are contained in
connection-operation spans. Compare with the earlier timed round-robin screen:
51.38s/14316 commit attempts (~3.59ms each), versus ~11.06ms in the later
round-robin diagnostic. Connection operation time remained near one minute,
with fewer operations/commits serviced. This supports investigating commit-call
service variation and contention (H4), without identifying filesystem effects,
OS descheduling or other causes. A reader pool alone would not establish a
faster writer service rate. Larger batches/coalescing in slower runs also mean
cost per completed input differs from cost per accepted change; retain both
normalizations. No causal implementation decision follows from these screens.

## Subsequent sequence validation

The [controlled sequence/backlog probe](../policy-sequence/README.md) confirms
that update sequence can create policy-dependent waiting under spare long-run
capacity. It also exposes discovery limits that invalidate a global age
protection assumption for max latency. The historical run metrics above remain
unchanged; their causal interpretation remains unresolved. Future comparisons
must separate capacity, candidate visibility and ordering, rather than inferring
worker sufficiency from cheap callbacks or treating all age growth as overload.

## Instrumentation screen decision

Four 60-second screens at 150 changes/s, 1024 chains, four sequential task
workers, cap32/1MiB, queue8/4, ephemeral execution, SQLite WAL/FULL. Order was
minimal round robin, minimal max latency, timed round robin, timed max latency.
Each run independently verified 9000 ordinal observations, acknowledged all
9000 offers without drops, checked final outputs and reopened idle.

| Policy | Detailed timing | Average / p95 publication ms | User / system CPU s | Peak RSS KiB |
| --- | --- | ---: | ---: | ---: |
| Round robin | Off | 108.82 / 202.05 | 21.45 / 7.20 | 20116 |
| Round robin | On | 109.56 / 206.82 | 21.66 / 7.27 | 19812 |
| Max latency | Off | 98.55 / 187.45 | 21.25 / 7.29 | 19344 |
| Max latency | On | 96.63 / 183.70 | 21.06 / 7.25 | 19392 |

Detailed timing changed p95 by +2.36% / -2.00%, respectively. One run per
setting, fixed order and no replication cannot resolve small overhead or
attribute these differences to instrumentation. No large regression appeared;
retain detailed timing for diagnosis and use the minimal setting for the
primary five-pair baseline. Whole-process CPU includes bootstrap and reopen.

The timed round-robin run's post-bootstrap counter differences were 68291
connection operations, 3.47s aggregate blocking-executor wait, 196.84s aggregate
connection-lock wait, 57.88s connection-operation time, and 51.38s explicit batch
commit-call time. Commit-call count (14316) includes transactions with no applied
writes, unlike the applied-write commit counter. There were 39000 successful
record writes and 14098 commits containing applied writes (4.33 writes and 1.57
such commits per accepted change). The fixture completed 21000 inputs; tasks
averaged 2.26 inputs. This reproduces cheap worker execution alongside substantial
storage waiting; it supports investigating H4 but does not isolate causality or
prove a reader pool would improve latency. Commit time is contained in operation
time, and aggregate lock waiting spans concurrent calls. Do not sum these spans
or label them CPU/device utilization.

Decision: instrumentation screening is adequate to proceed with the descriptive
baseline; H4 remains a diagnostic lead. Causal H1–H8 experiments remain gated by
the missing observations in the [audit](report.md#historical-instrumentation-audit). Raw observations and process costs were verified before transient artifact cleanup. These screens are not capacity qualification.

## Historical instrumentation audit

This audit records the baseline revision's observations and gaps. Later discovery
instrumentation and the worker-protocol correction supersede its implementation
status; see the experiment index and current worker documentation.


Reviewed 2026-11-13 against `test-plan.md`. The default correctness suite and
sustained-example accounting tests are the gate for the baseline. The subprocess
matrix covers the three ephemeral boundaries and the checkpointed nonfinal page.
The following is a coverage audit, not a declaration that Phase 0 is complete.

| Boundary | Available | Still needed before the corresponding causal claim |
| --- | --- | --- |
| Worker availability | Empty pulls, task acquisition calls/spans, four-worker peak; subsequent aggregate unassigned driver-slot waiting | Free-worker duration split by eligibility, mutation blocking, admission and limits; aggregate waiting includes idle/no-demand time |
| Ready queue | Count/bytes at boundaries, peaks, batch input histogram, refill time/count, claims, invalidated/discarded inputs, blocked gauge | Time-weighted depth, preparation age, cycle traces and threshold crossings |
| Discovery | Native pending-scan calls/rows, selected bulk keys, refill inputs | Scan cause, occupied/ineligible skips, stale/missing replacements, empty/productive refill split |
| Mutations | Native/logical CAS calls/items, applied writes, commits, result spans | Phase read attribution, CAS outcome/retry/deferred counters and writer queue residence |
| SQLite | Optional executor dispatch wait, mutex wait, operation span while holding mutex, explicit batch commit call span | SQL-only attribution, serialization split, single-write implicit commit, batch formation |
| Actor/process | Owner busy/wait/operation totals, snapshot caller span; GNU time CPU/RSS per process | Per-command transitions, clone work, separate allocation diagnostics |
| Publication | Exact original-offer latency per ordinal and source type, pending/debt/age samples, final source-version oracle | Multiple project distributions and sampled phase correlation |

New SQLite timing is disabled by default. Executor and mutex waits are separate;
the connection operation includes SQL, JSON work and commit calls, so commit time
must not be added to it. These are elapsed spans, not CPU/device utilization.
Bootstrap is excluded by subtracting `write_metrics_before.sqlite_timings` from
`write_metrics_after.sqlite_timings`. `batch_commit` covers explicit native CAS
batch commit attempts, including failed attempts; scalar autocommit is included
only in the connection operation. Configuration/schema setup is not a CAS batch.
Errors retain their original outcomes. No profiling is enabled for primary runs.

The first experiment is the descriptive Phase 1 policy baseline with minimal
instrumentation, preceded by an optional-timing on/off screening pair to catch
large instrumentation effects. This does not isolate H1–H8. No causal experiment
or storage optimization is justified until its missing observations are added.
The baseline's repeated final-page, one-project fixture cannot qualify paginated
work, skew, global fairness, power loss, or a capacity boundary.

Follow-up [contribution screens](../contribution-screens/report.md) added
benchmark-only admission/execution/read controls, exact offered-multiset traces,
aggregate free-driver-slot waiting and an inherited process lock. Those screens
validate the controls and provide diagnostic cost/latency contrasts; they do not
close the remaining visibility/starvation/phase/writer observations or promote a
broad causal improvement claim. Prepared-age and discovery visibility are the
next observation priorities. Smaller prepared tasks increased actor/result work
without a comparable commit increase in the matched interleaved control.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
