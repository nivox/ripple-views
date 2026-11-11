#!/usr/bin/env bash
set -euo pipefail
out=docs/benchmarks/load-pressure/results.jsonl
[[ ! -e "$out" ]]
for repeat in 0 1; do
 for workers in 16 128; do
  for rate in 25 100 0; do
   for setting in sequential concurrent-8 concurrent-32; do
    mode=${setting%-*}; operations=${setting##*-}
    if [[ $setting == sequential ]]; then mode=sequential; operations=1; fi
    target/release/examples/load_pressure "$mode" 128 "$workers" "$rate" "$operations" | jq -c --argjson repeat "$repeat" '.+{repetition:$repeat}' >> "$out"
    echo "completed repeat=$repeat workers=$workers rate=$rate setting=$setting" >&2
   done
  done
 done
done
# Refine the arrival crossover; burst already has repetitions 0 and 1 above.
for repeat in 0 1 2 3 4; do
 for rate in 200 400 800 0; do
  if [[ "$rate" == 0 && "$repeat" -lt 2 ]]; then continue; fi
  for mode in sequential concurrent; do
   target/release/examples/load_pressure "$mode" 128 128 "$rate" 32 | jq -c --argjson repeat "$repeat" '.+{repetition:$repeat}' >> "$out"
  done
 done
done
