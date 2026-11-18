# Five-minute load comparison

On 2026-11-13, ran the current separated connections/read batching configuration
against a fresh shared connection/direct-read control. Each ran for 300 seconds
at 150 offered changes/s: 45000 changes per run, all acknowledged and independently
verified, zero drops and no final output debt. The final output and replay
oracles passed. Raw observations reproduce each summary's latency statistics.

Both runs used the same trace hash, 1024 chains, four sequential workers,
max-latency policy, ephemeral execution, ready queue8/4, task cap32/1MiB, native
bulk support, interleaved sequence/seed17, actor limit16, mailbox128, ingress64,
WAL/FULL and storage timing. Only connection mode and point-read batching changed.
The current configuration ran first at 14:51:46 UTC, then the control at 14:56:49.
This is one serial pair, not a repeated estimate of variability or capacity.

## Results

| Measurement | Shared/off control | Separated/on current |
| --- | ---: | ---: |
| Average publication latency | 94.66 ms | 28.29 ms |
| p95 publication latency | 180.71 ms | 48.24 ms |
| Maximum publication latency | 290.19 ms | 1236.35 ms |
| Drain after arrivals | 81.51 ms | 22.91 ms |
| Process CPU, user + system | 127.33 s | 177.39 s |
| Peak resident memory | 22068 KiB | 23880 KiB |
| Commits containing applied writes | 71509 | 78102 |
| Successful record writes | 195000 | 195000 |
| Native point/bulk read calls | 239327 | 259331 |
| Native requested read items | 292153 | 292852 |
| Pending-index scan calls | 31797 | 325357 |
| Pending-index rows returned | 207532 | 842632 |
| Discovery refills | 21364 | 173032 |
| Admitted tasks | 47162 | 91999 |
| Completed inputs | 105000 | 105000 |

Typical latency improved substantially: average fell 70.1% and p95 fell 73.3%.
The maximum regressed to 1.24 seconds. A current-run explicit commit took about
551 ms, versus about 30 ms for the largest control commit. This is consistent
with a storage stall contributing to a tail event, but the aggregate timings do
not establish which changes that commit delayed. Once-per-second samples also
showed larger transient debt in the current run: peak backlog 82 versus 5,
missing versions 122 versus 25, oldest dirty age 731 versus 235 ms. These sampled
peaks are not continuous maxima. Final convergence does not erase transient debt.

The latency improvement has a measurable cost: process CPU increased 39.3%,
peak RSS 8.2% and applied-write commits 9.2%. The same successful writes and inputs
were processed, but tasks were almost twice as numerous. Faster independent
reads permit smaller opportunistic task/write groups, consistent with the
earlier screen and commit explanation; exact batch-formation causality still
requires writer arrival/fill observations. Read calls rose 8.4% against shared/off;
this comparison combines separation and read batching and does not isolate the
batcher's contribution.

Discovery scans increased 10.23 times, rows 4.06 times and refills 8.10 times.
Separating scans removes their contention with point reads and writes, allowing
much more discovery activity. This makes discovery amplification a priority for
H6 in the testing plan. Count productive/empty scans, wake causes and revisits
before testing wake coalescing: these totals alone do not prove which scans can
be removed or attribute a specific fraction of CPU to them.

CPU/RSS cover the whole process, including bootstrap, drain and reopen. Native
call counters stop before unwrapped reopen; timing deltas can include it.
Per-lane mutex waits sum concurrent callers and are not CPU time. Point-read
combiner residence is outside those spans, so reduced mutex waiting does not
mean all waiting disappeared. SQLite commits are not filesystem fsync counts.

## Comparison with previous runs

The earlier four-way screen used one 60s run per cell at the same fixed 150/s.
All four screens and four 2s smoke runs verified 37200 changes in total.

| Connections / read batching | Average / p95 ms | Native read calls | Applied-write commits |
| --- | ---: | ---: | ---: |
| Shared / off | 94.09 / 178.93 | 47996 | 14304 |
| Separated / off | 26.26 / 48.71 | 56088 | 15654 |
| Separated / on | 26.18 / 49.26 | 51791 | 15660 |
| Shared / on | 122.75 / 236.27 | 21783 | 14489 |

Each screen applied 39000 record writes. Fixed order was shared/off, separated/off,
separated/on, shared/on. These screens support call amortization from read
batching on separated connections, without demonstrating an additional latency
benefit. Combining reads on a shared connection worsened latency despite fewer
native calls. Order effects remain unresolved.

| Run | Shared/off average / p95 | Separated/on average / p95 |
| --- | ---: | ---: |
| Previous 60s screen | 94.09 / 178.93 ms | 26.18 / 49.26 ms |
| This 300s pair | 94.66 / 180.71 ms | 28.29 / 48.24 ms |

The longer pair reproduces the typical-latency difference seen in the
four-way screen, including the increased
commit count. That screen isolated read batching on separated connections:
7.7% fewer native read calls, without a demonstrated additional latency win.
This two-cell pair cannot independently repeat that attribution.

The earlier [repeated policy baseline](../test-plan-baseline/report.md)
had a max-latency median p95 of 187.05 ms across five selected valid runs
(range 184.69–189.98 ms), broadly consistent with this fresh control. Historical
source/instrumentation differed; retain that as context and do not pool these
measurements. Round-robin outliers are not the matched control for this change.

Decision: the five-minute pair supports the typical-latency improvement at 150/s,
with higher CPU/discovery/commit costs and a worse maximum. It does not establish
an improved sustainable rate, a tail-latency guarantee or a repeated confidence
estimate. Continue the initial plan with discovery productivity and tail-event
attribution before promoting an efficiency claim or changing discovery behavior.

## Reproduction and evidence

Historical reproduction commands using removed experiment artifacts were retired.


This command measures the consolidated separated/on design. The experimental
shared/off switches were removed after the comparison, so this command does not
reproduce the historical control.

All runs were independently verified before cleanup. At user request, only this
final storage comparison report is retained: transient raw observations, logs,
generated summaries and source/provenance snapshots were removed. Reusable
harnesses remain. The original statistics can no longer be recalculated from
repository artifacts.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
