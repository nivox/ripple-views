#!/usr/bin/env bash
# Derive costs/observed peaks without changing raw measurements.
set -euo pipefail
root=${1:?existing artifact root required}
jq -s -f docs/benchmarks/contribution-screens/analyze.jq "$root"/*/*/summary.json > "$root/analysis.json"
cp docs/benchmarks/contribution-screens/analyze.jq "$root/analysis-source.jq"
cp docs/benchmarks/contribution-screens/postprocess.sh "$root/postprocess-source.sh"
sha256sum "$root/analysis-source.jq" "$root/postprocess-source.sh" > "$root/analysis-source.sha256"
for summary in "$root"/*/*/summary.json; do
  run=${summary%/summary.json}
  gzip -dc "$run/samples.jsonl.gz" | jq -s '
    map(.sample) | {samples:length,
      observed_peak_backlog:(map(.backlog)|max),
      observed_peak_missing_versions:(map(.debt.missing_versions)|max),
      observed_peak_oldest_dirty_seconds:(map(.debt.oldest_dirty_seconds)|max),
      observed_peak_stale_outputs:(map(.debt.stale_outputs)|max),
      note:"Once-per-second observations, not continuous peaks. Grouped traces are nonstationary."}' > "$run/stability.json"
done
