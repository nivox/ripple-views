#!/usr/bin/env bash
set -euo pipefail
artifact_dir="${RIPPLE_TASK_SWEEP_OUTPUT:-docs/benchmarks/multi-input-four-workers}"
mkdir -p "$artifact_dir"
[[ ! -e "$artifact_dir/preloaded.jsonl" ]]
export RIPPLE_TASK_BENCH_BACKENDS=file RIPPLE_TASK_BENCH_REPETITIONS=3
export RIPPLE_TASK_BENCH_BACKLOGS=64,256 RIPPLE_TASK_BENCH_INPUTS=1,8,32,128 RIPPLE_TASK_BENCH_MODES=sequential,concurrent:4 RIPPLE_TASK_BENCH_ARRIVALS=preload
RIPPLE_TASK_BENCH_OUTPUT="$artifact_dir/preloaded.jsonl" cargo bench --bench task_batches > /dev/null
export RIPPLE_TASK_BENCH_INPUTS=32 RIPPLE_TASK_BENCH_MODES=concurrent:1,concurrent:16
RIPPLE_TASK_BENCH_OUTPUT="$artifact_dir/operation-controls.jsonl" cargo bench --bench task_batches > /dev/null
export RIPPLE_TASK_BENCH_BACKENDS=memory RIPPLE_TASK_BENCH_MODES=sequential,concurrent:4
RIPPLE_TASK_BENCH_OUTPUT="$artifact_dir/memory.jsonl" cargo bench --bench task_batches > /dev/null
export RIPPLE_TASK_BENCH_BACKENDS=file RIPPLE_TASK_BENCH_BACKLOGS=64 RIPPLE_TASK_BENCH_REPETITIONS=2 RIPPLE_TASK_BENCH_ARRIVALS=5,200,0
RIPPLE_TASK_BENCH_OUTPUT="$artifact_dir/arrivals.jsonl" cargo bench --bench task_batches > /dev/null
