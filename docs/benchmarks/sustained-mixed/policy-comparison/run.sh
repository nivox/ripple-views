#!/usr/bin/env bash
# Run from the repository root inside the Nix shell after building the release example.
set -euo pipefail
artifact_root=${1:?fresh artifact root required}
rate=${2:-150}
seconds=${3:-300}
if [[ -e "$artifact_root" ]]; then
  echo "A fresh artifact root is required: $artifact_root" >&2
  exit 1
fi
mkdir -p "$artifact_root"
sha256sum Cargo.toml Cargo.lock flake.nix flake.lock src/*.rs src/scenario/*.rs \
  examples/sustained.rs docs/benchmarks/sustained-mixed/run-stage.sh \
  docs/benchmarks/sustained-mixed/policy-comparison/run.sh > "$artifact_root/sources.sha256"
sha256sum target/release/examples/sustained > "$artifact_root/executable.sha256"
{
  date -u
  uname -a
  rg -m 1 'model name' /proc/cpuinfo
  df -T .
} > "$artifact_root/environment.txt"
for policy in round-robin max-latency; do
  bash docs/benchmarks/sustained-mixed/run-stage.sh "$rate" "$seconds" \
    "$artifact_root/$policy" "$policy" > "$artifact_root/$policy.stdout.json"
  jq '{policy, oracle_verified, latency: .publication_latency.all,
    offered: .after_drain.offered, acknowledged: .after_drain.acked,
    dropped: .after_drain.dropped, drain_seconds}' "$artifact_root/$policy/summary.json"
done
