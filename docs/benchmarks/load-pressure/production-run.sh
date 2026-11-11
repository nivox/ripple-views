#!/usr/bin/env bash
set -euo pipefail
out=docs/benchmarks/load-pressure/production.jsonl
[[ ! -e "$out" ]]
export RIPPLE_BENCH_ENTITIES=128 RIPPLE_BENCH_REPETITIONS=2 RIPPLE_BENCH_BACKENDS=file RIPPLE_BENCH_WORKER_MS=10 RIPPLE_BENCH_RESULT_BATCH=16 RIPPLE_BENCH_COORDINATION_PARALLELISM=32 RIPPLE_BENCH_REVISION=production-backlog-pressure
for workers in 16 32 64 128 256; do
 for mode in sequential concurrent; do
  export RIPPLE_BENCH_PARALLELISM=$workers RIPPLE_BENCH_COORDINATOR=$mode
  export RIPPLE_BENCH_OUTPUT="docs/benchmarks/load-pressure/production-$workers-$mode.jsonl"
  cargo bench --bench backends >/dev/null
  cat "$RIPPLE_BENCH_OUTPUT" >> "$out"
 done
done
# Refine the worker-capacity crossover to five samples.
export RIPPLE_BENCH_REPETITIONS=3
for workers in 64 128; do
 for mode in sequential concurrent; do
  export RIPPLE_BENCH_PARALLELISM=$workers RIPPLE_BENCH_COORDINATOR=$mode
  export RIPPLE_BENCH_OUTPUT="docs/benchmarks/load-pressure/extra-$workers-$mode.jsonl"
  cargo bench --bench backends >/dev/null
  jq -c '.repetition += 2' "$RIPPLE_BENCH_OUTPUT" >> "$out"
 done
done
