#!/usr/bin/env bash
set -euo pipefail
root=${1:?fresh artifact root required}
[[ ! -e "$root" ]] || { echo 'Fresh artifact root required' >&2; exit 1; }
mkdir -p "$root"
sha256sum Cargo.toml Cargo.lock flake.nix flake.lock src/*.rs src/scenario/*.rs \
  examples/policy_backlog_probe.rs docs/benchmarks/policy-sequence/{run.sh,verify.jq} > "$root/sources.sha256"
sha256sum target/release/examples/policy_backlog_probe > "$root/executable.sha256"
{ date -u; git rev-parse HEAD; git status --short; uname -a; } > "$root/environment.txt"
target/release/examples/policy_backlog_probe "$root/data" > "$root/stdout.json"
jq -s -f docs/benchmarks/policy-sequence/verify.jq "$root"/data/case-*.json > "$root/verification.json"
jq -e --slurpfile verified "$root/verification.json" '
  all(.cases[]; . as $c |
    [$verified[0][] | select(.case==$c.case and .burst==$c.burst and .interval==$c.interval and
      .per_arrival==$c.per_arrival and .fifo_reference_max_latency_slots==$c.globally_visible_fifo_max_latency_slots)] |
    length==2)' "$root/data/summary.json" > /dev/null
sha256sum --check "$root/sources.sha256" > "$root/source-verification.txt"
rm "$root/stdout.json"
jq '{cases,discovery_limit}' "$root/data/summary.json"
