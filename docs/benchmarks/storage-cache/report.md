# Oldest-known storage cache load comparison

The cache reduced database pending-scan plus upper-bound-query elapsed time
**97.13%**, from **54.796 s to 1.571 s**, in a matched five-minute pair. Arrival
CPU fell **7.51%**, while publication p95 increased **11.24%**, from **46.611 ms
to 51.850 ms**. This is a scan-cost improvement with a measured latency tradeoff,
not a latency-preserving or capacity qualification.

Executed 2026-11-14 from revision
`cadc084e2ecdf3d7505a3712b0a9e0c9a92ead11` plus the retained cache changes.
The [implementation](../../storage-cache-profiles.md) is
retained as an opt-in feature through
`ReadyQueueOptions.discovery_cache = Some(CacheOptions::default())`; the default
is disabled. After measurement, the optionality review changed the default to
disabled and made disabling restore the original store. Those configuration
changes were checked with regression tests, not a new load measurement.
No durable admission markers,
new schema, or durable age index were added.

## Conditions and verification

One fresh original-system baseline preceded implementation. After correctness
checks and a ten-second smoke, one matched pair ran serially: cache off, then
cache on, using the same release executable and fresh file backends. No build,
test or other load process overlapped measured trials. Both matched trials used:

- 150 offered changes/s for 300 s, 1024 product chains, equal mixed source types,
  interleaved sequence/seed17, trace CRC32 `7ab53949`.
- Max-latency admission, ephemeral execution, four sequential workers, no injected
  callback delay, zero stability and logical time MAX.
- Task cap32/1MiB, ready target8/watermark4, sparse retry10ms,
  actor16/mailbox128/ingress64 and generator4096.
- Separated WAL/FULL SQLite lanes, native reads and independent read/write
  combiners. Observations stride128 and detailed SQLite timings were enabled.
- Cache on: 1024 retained records/8MiB, independent population with 100ms between
  complete passes, and the coordinator's eligible unoccupied-work ranking.

Each long trial verified all 45000 offers, 105000 completed inputs, zero drops,
final output/source-version and coverage convergence, and idle reopen. The smoke
verified 1500 changes/3500 inputs. All four processes passed independent raw
checks for exact ordinal coverage, original offer timestamps, source labels and
nearest-rank publication statistics. No observation events were dropped and no
visit history was evicted. Source and executable hash checks passed after each
matched trial. The full all-target suite passed **199 tests**, with three existing
ignored tests; strict all-target Clippy and formatting checks also passed.

Matched executable SHA256:
`7916841cdc8fed90f4e7fba5b25445d510db130c89788819b94fada5515d0f5d`.
Original executable SHA256:
`3d32653dbee921e36657cacca75cc51235775bdae7c1231ae4e686a93c20cc36`.

## Matched results

Arrival metrics subtract post-bootstrap snapshots. Publication latency includes
all original offers through drain. CPU comes from process user/system counters at
100 ticks/s; whole-process RSS comes from GNU time. Elapsed operation times
include asynchronous waits and overlap pipeline work: they are not CPU time and
must not be added to one another as independent costs.

| Measurement | Cache off | Cache on | Change |
| --- | ---: | ---: | ---: |
| Native pending scans | 333511 | 2967 | -99.11% |
| Native upper-bound queries | 0 | 2952 | Additional population work |
| Native scans plus upper-bound calls | 333511 | 5919 | -98.23% |
| Native pending-scan elapsed s | 54.796356 | 0.892883 | |
| Native upper-bound-query elapsed s | 0 | 0.677631 | |
| Native combined scan elapsed s | 54.796356 | 1.570514 | **-97.13%** |
| Admission scan elapsed s | 57.247994 | 1.496515 | **-97.39%** |
| Refill elapsed s | 92.952843 | 54.912234 | -40.92% |
| Arrival CPU s | 195.19 | 180.54 | **-7.51%** |
| Native point/bulk read calls | 260291 | 247985 | |
| Native point/bulk read items | 292579 | 294049 | |
| Applied record writes through drain | 195000 | 195000 | No additional record writes |
| Publication mean ms | 25.254820 | 27.887705 | +10.43% |
| Publication p95 ms | 46.610873 | 51.850006 | **+11.24%** |
| Publication maximum ms | 96.072269 | 114.365322 | +19.04% |
| Whole-process maximum RSS KiB | 34908 | 37000 | +5.99% |

Background population completed 2952 arrival-interval passes, observed 16823 rows
and consumed 1.928059 elapsed seconds including cache maintenance and I/O. There
were no arrival-interval population errors or cache evictions. This population
elapsed time includes native scan/query time already reported above; do not add
them. Bootstrap did exercise bounded eviction while discovering the initial
backlog, and its cost is excluded from arrival metrics.

Admission scan spans primarily measure in-memory access with caching enabled;
background population is outside those spans. The native combined scan row is
therefore the appropriate database-I/O comparison. It includes population,
fallback and authoritative idle pending scans plus population upper-bound queries.
Native counters and owner-attributed completed refill counters can differ by
in-flight operations at sequential snapshot boundaries.

## Interpretation

This primarily replaces repeated backend scans with cached discovery; it does
not eliminate refill attempts. Completed refills changed from 177380 to 177364.
Their productive/filtered/empty split changed from 61255/116108/17 to
47739/34/129591. Examined work slots fell from 940106 to 105389 and occupied-slot
examinations from 834957 to 62. A record with both occupied and unoccupied slots
can still expose the occupied slots during candidate construction.

The fresh original baseline had 55.308557 native scan seconds, 197.12 arrival CPU
seconds and 46.301171ms publication p95. Its proximity to the matched cache-off
trial is useful context, not a second matched cache comparison. The short smoke
had a higher 70.063ms p95; the long trial, rather than that short screen, supplies
the main comparison.

The cache changes discovery visibility and refill timing as well as storage
access. This pair does not isolate which change caused the latency increase.
It also does not establish repeatability, a global fairness bound, behavior under
many-project skew, or overload capacity. The measured scan savings do not imply
that all saved elapsed scan time becomes CPU savings or worker throughput.

## Reproduction settings and artifact retention

The sustained example retains the cache switch. From the repository root, build
before measurement, then run each mode serially with a fresh output directory:

```sh
nix develop --command cargo build --release --example sustained
nix develop --command env RIPPLE_LOAD_CACHE=1 RIPPLE_LOAD_DIR=/tmp/ripple-cache-on RIPPLE_LOAD_RATE=150 RIPPLE_LOAD_SECONDS=300 RIPPLE_LOAD_PRODUCTS=1024 RIPPLE_LOAD_POLICY=max-latency RIPPLE_LOAD_SEED=17 RIPPLE_LOAD_OBSERVATIONS=1 RIPPLE_LOAD_OBSERVATION_STRIDE=128 RIPPLE_LOAD_STORAGE_TIMINGS=1 target/release/examples/sustained
```

Use `RIPPLE_LOAD_CACHE=0` and another fresh directory for the control. Other
settings are listed above; the fixture verifies final outputs and idle reopen.

Raw backend files, offers, publications, sampled observations, summaries, binaries,
hash manifests and process measurements under
`/tmp/ripple-cache-impact-20261114/` were removed after verification. One-off run,
verification and extraction scripts and normalized result files were also
removed. Only this final benchmark report is retained. Implementation and
correctness tests remain in the source tree. No load trial failed or was excluded.
