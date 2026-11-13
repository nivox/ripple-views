# Test-plan execution: paired current baseline

Executed results: [final baseline report and instrumentation screens](report.md). Correctness passed; performance
repeatability failed. The surviving original process, overlapping recovery attempt and final serial
pair are explicitly distinguished in the result report.

The [Phase 0 audit](instrumentation-audit.md) lists available observations and
remaining gates. SQLite detailed timing is optional and off by default.
GNU time is provided by `flake.nix`; it records whole-process user/system CPU
and peak RSS, including bootstrap/drain/reopen. Those process costs must not be
attributed solely to the arrival interval or compared with SQL service time.

Build and run from the repository root:

```sh
nix develop --command cargo build --release --example sustained
nix develop --command bash docs/benchmarks/test-plan-baseline/run.sh /tmp/ripple-baseline-new 150 300 5 0
```

Arguments: fresh output directory, rate, arrival seconds, paired blocks, detailed
SQLite timing (0 or 1). Defaults reproduce the roadmap's 150/s, 300s, five blocks,
minimal instrumentation. Every block contains both policies; odd blocks reverse
the order. The generator is deterministic and needs no random seed. Each process
has a fresh file backend and completes bootstrap before measurement. Primary
runs must have no concurrent builds, tests or profilers.

Every completed run retains its summary, independent raw-latency verification,
process CPU/RSS, deterministic gzip samples and latencies, and stderr diagnostics.
Only after correctness/ordinal/statistic verification are the generated backend
and duplicate stdout removed. Failed runs retain all diagnostics and backend.
The campaign records exact order/start time, options, revision/dirty status,
working diff, source/executable hashes and environment. Source hashes must still
match at the end. `analysis.json` reports each run, medians/ranges and paired
percentage effects; a five-block Student t interval uses explicit distributional
assumptions and is exploratory. Changes within a run are not independent trials.
