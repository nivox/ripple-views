# Time spent in refills that installed nothing

Executed 2026-11-13 with the corrected worker assignment/receipt protocol and
unchanged scheduling/storage. Added exact cumulative elapsed nanoseconds by
productive/filtered/empty refill outcome, plus task-body and contained scan spans.
These counters do not measure CPU time. Arrival boundaries exclude bootstrap
and drain; completed refills spanning a boundary are attributed at completion.

Strict all-target Clippy and the observation accounting fixture passed. A matched
60s off/on screen at 150 changes/s verified 9000 changes per process: CPU was
37.80/39.14s (+3.54%), p95 46.219/46.746ms (+1.14%). This short screen does not
statistically establish negligible overhead; no 5% investigation trigger occurred.

The subsequent 300s run used the same fixed conditions as the
[worker-protocol rerun](worker-protocol-rerun.md): 150 changes/s, 1024 chains,
max-latency, ephemeral, four workers, cap32/1MiB, ready8/4, sparse retry10ms,
actor16/mailbox128/ingress64, separated WAL/FULL SQLite lanes and native reads.
All 45000 changes and 105000 inputs verified, zero drops, correct final outputs
and idle reopen. P95/max publication latency was 46.449/115.932ms. All stages
ran serially with fresh backends and source/executable provenance checks.

| Refill outcome | Completed refills | End-to-end elapsed s | Task-body elapsed s | Contained scan elapsed s |
| --- | ---: | ---: | ---: | ---: |
| Installed inputs | 61275 | 47.340291 | 41.794575 | 21.870238 |
| Returned rows, installed nothing | 116204 | 46.139934 | 41.112937 | 35.464459 |
| Returned no rows | 4 | 0.001559 | 0.001441 | 0.001344 |
| Total | 177483 | 93.481783 | 82.908954 | 57.336041 |

No-installation refills consumed **46.141492 elapsed seconds**, about **49.36%**
of refill elapsed time and a duration equivalent to **15.38% of the 300s run**.
Their task bodies occupied 41.114378 elapsed seconds, including 35.465803 seconds
in scan calls. Nonempty no-installation refills averaged about 397 microseconds
end-to-end; productive ones averaged about 773 microseconds. Productive refills
cost more per call, so their smaller count still accounts for half the time.

End-to-end spans run from owner dispatch to owner completion handling. Task-body
spans include asynchronous backend waits, candidate processing and admission;
scan spans are contained within those bodies. Do not add columns or interpret
their differences as pure owner CPU time. The timing totals partition exactly
by outcome. Refill intervals are serialized but overlap other pipeline work;
46 seconds here is not 46 seconds of worker starvation or 46 CPU seconds.

**Work was usually present but occupied.** Of 938217 examined work slots,
833082 (88.79%) were occupied. Only four completed refills saw no rows at all.
Empty individual scans also occur when the rotating cursor wraps, even when a
refill's next scan returns records. Thus “looking for work that wasn't there”
mostly means searching durable pending records that could not yield an
additional assignment yet, not repeatedly querying an empty database.

This is a concrete efficiency lead, not a measured optimization opportunity of
46 CPU seconds. Some cursor progress and follow-up after in-flight wakes remain
necessary. Next isolate repeat occupied-only scans from scans needed for new
eligibility/cursor progress, and profile CPU separately before changing wakes or
retaining candidates. No coalescing change or capacity gain is established.

Reusable counters are in the coordinator completion path, with suffixes
`refill_elapsed_ns`, `refill_work_ns` and `refill_scan_ns` prefixed by outcome.
Raw results, events and provenance were generated under fresh
`/tmp/ripple-refill-time-screen-20261113` and
`/tmp/ripple-refill-time-observe-20261113`, independently verified before cleanup.

Artifact retention: this final report preserves the measured results and scope.
Raw traces, intermediate summaries, generated plots, provenance files and
one-off experiment scripts were removed during the final-report cleanup.
Remaining reproduction descriptions are historical; current engine APIs and
worker behavior are defined by the authoritative implementation guides.
