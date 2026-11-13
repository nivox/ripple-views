#!/usr/bin/env bash
set -euo pipefail
root=${1:?fresh artifact root required}
seconds=${2:-60}
[[ $# -le 2 ]] || {
  echo 'Usage: run.sh FRESH_ROOT [SECONDS]; historical comparison switches have been removed.' >&2
  exit 1
}
[[ ! -e "$root" ]] || { echo 'Fresh artifact root required' >&2; exit 1; }
exec 9>/tmp/ripple-experiment.lock
flock -n 9 || { echo 'Another experiment holds the inherited lock' >&2; exit 1; }
mkdir -p "$root"
mapfile -t rust_sources < <(rg --files src | sort)
sha256sum Cargo.toml Cargo.lock flake.nix flake.lock "${rust_sources[@]}" examples/sustained.rs \
  examples/sustained/*.rs docs/benchmarks/read-lanes/run.sh \
  docs/benchmarks/contribution-screens/verify-trace.jq \
  docs/benchmarks/sustained-mixed/policy-comparison/verify.jq > "$root/sources.sha256"
sha256sum target/release/examples/sustained > "$root/executable.sha256"
while read -r checksum file; do
  mkdir -p "$root/source/$(dirname "$file")"
  cp "$file" "$root/source/$file"
done < "$root/sources.sha256"
git diff --binary > "$root/working-tree.patch"
{ date -u; git rev-parse HEAD; git status --short; uname -a; rg -m1 'model name' /proc/cpuinfo; df -T . "$root"; } > "$root/environment.txt"
jq -n --argjson seconds "$seconds" \
  '{rate:150,seconds:$seconds,products:1024,policy:"max-latency",sequence:"interleaved",seed:17,
    sqlite_connection_mode:"separated",point_read_batching:true,
    design:"standard separated connections with point-read batching; one run"}' > "$root/options.json"
run="$root/separated-on"
mkdir -p "$run"
date -u +%FT%TZ >> "$root/order.txt"
echo "separated-on" >> "$root/order.txt"
echo "Starting separated-on (150 changes/s, $seconds seconds)"
env RIPPLE_LOAD_RATE=150 RIPPLE_LOAD_SECONDS="$seconds" RIPPLE_LOAD_PRODUCTS=1024 \
  RIPPLE_LOAD_POLICY=max-latency RIPPLE_LOAD_ADMISSION=ready RIPPLE_LOAD_EXECUTION=ephemeral \
  RIPPLE_LOAD_READS=native RIPPLE_LOAD_SEQUENCE=interleaved RIPPLE_LOAD_SEED=17 \
  RIPPLE_LOAD_OPERATIONS=16 RIPPLE_LOAD_INGRESS=64 RIPPLE_LOAD_STORAGE_TIMINGS=1 RIPPLE_LOAD_DIR="$run" \
  time -v -o "$run/process-time.txt" target/release/examples/sustained > "$run/stdout.json" 2> "$run/stderr.txt"
jq -e '
  .oracle_verified and .after_drain.dropped==0 and .after_drain.offered==.after_drain.acked and
  .sqlite_connection_mode=="separated" and .point_read_batching==true' "$run/summary.json" > /dev/null
jq -s --slurpfile summary "$run/summary.json" -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq \
  "$run/publication-latencies.jsonl" > "$run/verification.json"
jq -s --slurpfile summary "$run/summary.json" --slurpfile trace "$run/workload-trace.jsonl" \
  -f docs/benchmarks/contribution-screens/verify-trace.jq "$run/publication-latencies.jsonl" > "$run/trace-verification.json"
sha256sum "$run/workload-trace.jsonl" > "$run/trace.sha256"
gzip -n "$run/samples.jsonl" "$run/publication-latencies.jsonl" "$run/workload-trace.jsonl"
rm -rf "$run/backend"
rm "$run/stdout.json"
sha256sum --check "$root/sources.sha256" > "$root/source-verification.txt"
jq -c '{sqlite_connection_mode,point_read_batching,publication_latency:.publication_latency.all,trend}' "$run/summary.json"
