# Phase 0 instrumentation audit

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
