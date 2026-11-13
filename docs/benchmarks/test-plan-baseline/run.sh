#!/usr/bin/env bash
# Run through nix develop, after building; no builds/profilers during measurement.
set -euo pipefail
root=${1:?fresh artifact directory required}
rate=${2:-150}
seconds=${3:-300}
blocks=${4:-5}
timings=${5:-0}
[[ ! -e "$root" ]] || { echo 'Artifact directory already exists' >&2; exit 1; }
[[ $blocks =~ ^[1-9][0-9]*$ ]] || exit 1
mkdir -p "$root"
sha256sum Cargo.toml Cargo.lock flake.nix flake.lock src/*.rs src/scenario/*.rs examples/sustained.rs \
  docs/benchmarks/test-plan-baseline/*.sh docs/benchmarks/test-plan-baseline/*.jq \
  docs/benchmarks/sustained-mixed/policy-comparison/verify.jq > "$root/sources.sha256"
sha256sum target/release/examples/sustained > "$root/executable.sha256"
{
  date -u
  git rev-parse HEAD
  git status --short
  uname -a
  rg -m 1 'model name' /proc/cpuinfo
  df -T . "$root"
  nix --version
} > "$root/environment.txt"
git diff --binary > "$root/working-tree.patch"
jq -n --argjson rate "$rate" --argjson seconds "$seconds" --argjson blocks "$blocks" --argjson timings "$timings" \
  '{rate:$rate,seconds:$seconds,blocks:$blocks,storage_timings:$timings,workload:"deterministic ordinal sequence; no randomness",order:"alternate policy-first by block"}' > "$root/options.json"
for ((block=0; block<blocks; block++)); do
  policies=(round-robin max-latency)
  if ((block % 2)); then policies=(max-latency round-robin); fi
  for policy in "${policies[@]}"; do
    run="$root/block-$block/$policy"
    mkdir -p "$run"
    jq -nc --argjson block "$block" --arg policy "$policy" --arg time "$(date -u +%FT%TZ)" \
      '{block:$block,policy:$policy,started:$time}' >> "$root/order.jsonl"
    echo "Starting block $block $policy ($seconds seconds at $rate/s)"
    env RIPPLE_LOAD_RATE="$rate" RIPPLE_LOAD_SECONDS="$seconds" RIPPLE_LOAD_PRODUCTS=1024 \
      RIPPLE_LOAD_OPERATIONS=16 RIPPLE_LOAD_INGRESS=64 \
      RIPPLE_LOAD_POLICY="$policy" RIPPLE_LOAD_STORAGE_TIMINGS="$timings" RIPPLE_LOAD_DIR="$run" \
      time -v -o "$run/process-time.txt" target/release/examples/sustained > "$run/stdout.json" 2> "$run/stderr.txt"
    jq -e '.oracle_verified and .after_drain.dropped == 0 and .after_drain.offered == .after_drain.acked' "$run/summary.json" > /dev/null
    jq -s --slurpfile summary "$run/summary.json" -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq \
      "$run/publication-latencies.jsonl" > "$run/verification.json"
    gzip -n "$run/samples.jsonl" "$run/publication-latencies.jsonl"
    # Only discard generated backend/scratch files after independent verification.
    rm -rf -- "$run/backend"
    rm -- "$run/stdout.json"
    jq -c '{policy,latency:.publication_latency.all,drain_seconds,trend}' "$run/summary.json"
  done
done
sha256sum --check "$root/sources.sha256" > "$root/source-verification.txt"
jq -s -f docs/benchmarks/test-plan-baseline/analyze.jq "$root"/block-*/*/summary.json > "$root/analysis.json"
echo "Verified campaign complete: $root"
