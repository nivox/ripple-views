#!/usr/bin/env bash
# Run from the repository root inside: nix develop --command bash <this file>
# All accepted timings are serial. Build beforehand so compilation never overlaps.
set -euo pipefail
artifact_dir="${RIPPLE_SWEEP_OUTPUT:-docs/benchmarks/coordinator-doubling}"
mkdir -p "$artifact_dir"
if [[ -e "$artifact_dir/results.jsonl" ]]; then
    echo "Refusing to overwrite existing results.jsonl; choose a fresh artifact directory." >&2
    exit 1
fi
export RIPPLE_BENCH_ENTITIES=64
export RIPPLE_BENCH_PARALLELISM=16
export RIPPLE_BENCH_REPETITIONS=1
export RIPPLE_BENCH_WORKER_MS=10
export RIPPLE_BENCH_RESULT_BATCH=16
export RIPPLE_BENCH_BACKENDS=memory,file
export RIPPLE_BENCH_REVISION=coordinator-doubling
for trial in 0 1 2 3 4; do
    # Recheck the sequential architecture each round to expose time drift.
    for setting in sequential 1 2 4 8 16 32; do
        if [[ "$setting" == sequential ]]; then
            export RIPPLE_BENCH_COORDINATOR=sequential
            export RIPPLE_BENCH_COORDINATION_PARALLELISM=1
        else
            export RIPPLE_BENCH_COORDINATOR=concurrent
            export RIPPLE_BENCH_COORDINATION_PARALLELISM="$setting"
        fi
        export RIPPLE_BENCH_OUTPUT="$artifact_dir/trial-$trial-$setting.jsonl"
        cargo bench --bench backends > /dev/null
        jq -c --argjson trial "$trial" '.repetition=$trial' "$RIPPLE_BENCH_OUTPUT" >> "$artifact_dir/results.jsonl"
        echo "Completed trial=$trial coordinator=$setting" >&2
    done
done
