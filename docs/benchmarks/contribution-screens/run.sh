#!/usr/bin/env bash
# Build first through nix develop; this runner holds a lock inherited by workers.
set -euo pipefail
root=${1:?fresh artifact directory required}
rate=${2:-150}
seconds=${3:-60}
sequences=${4:-interleaved}
policy=${5:-max-latency}
products=${6:-1024}
[[ ! -e "$root" ]] || { echo 'Fresh artifact directory required' >&2; exit 1; }
exec 9>/tmp/ripple-experiment.lock
flock -n 9 || { echo 'Another experiment still holds the process lock' >&2; exit 1; }
mkdir -p "$root"
sha256sum Cargo.toml Cargo.lock flake.nix flake.lock src/*.rs src/scenario/*.rs \
  examples/sustained.rs examples/sustained/*.rs \
  docs/benchmarks/contribution-screens/{run.sh,verify-trace.jq} \
  docs/benchmarks/sustained-mixed/policy-comparison/verify.jq > "$root/sources.sha256"
sha256sum target/release/examples/sustained > "$root/executable.sha256"
while read -r checksum file; do
  mkdir -p "$root/source/$(dirname "$file")"
  cp "$file" "$root/source/$file"
done < "$root/sources.sha256"
{ date -u; git rev-parse HEAD; git status --short; uname -a; rg -m1 'model name' /proc/cpuinfo; df -T . "$root"; } > "$root/environment.txt"
git diff --binary > "$root/working-tree.patch"
jq -n --argjson rate "$rate" --argjson seconds "$seconds" --argjson products "$products" \
  --arg policy "$policy" --arg sequences "$sequences" \
  '{rate:$rate,seconds:$seconds,products:$products,policy:$policy,sequences:$sequences,seed:17,storage_timings:true,
    design:"one run per cell; screening only; same explicit trace across variants"}' > "$root/options.json"
index=0
for sequence in $sequences; do
  case "$sequence" in interleaved|grouped|permuted) ;; *) exit 1;; esac
  variants=(queued-native direct-native direct-checkpointed queued-portable)
  if ((index%2)); then variants=(queued-portable direct-checkpointed direct-native queued-native); fi
  first_hash=''
  for variant in "${variants[@]}"; do
    admission=ready; execution=ephemeral; reads=native
    case "$variant" in
      direct-native) admission=direct;;
      direct-checkpointed) admission=direct; execution=checkpointed;;
      queued-portable) reads=portable;;
    esac
    run="$root/$sequence/$variant"
    mkdir -p "$run"
    { date -u; cat /proc/loadavg /proc/pressure/{cpu,io,memory}; } > "$run/host-before.txt"
    jq -nc --arg variant "$variant" --arg sequence "$sequence" --arg started "$(date -u +%FT%TZ)" \
      '{variant:$variant,sequence:$sequence,started:$started}' >> "$root/order.jsonl"
    echo "Starting $sequence $variant ($rate/s for $seconds seconds)"
    env RIPPLE_LOAD_RATE="$rate" RIPPLE_LOAD_SECONDS="$seconds" RIPPLE_LOAD_PRODUCTS="$products" \
      RIPPLE_LOAD_POLICY="$policy" RIPPLE_LOAD_OPERATIONS=16 RIPPLE_LOAD_INGRESS=64 RIPPLE_LOAD_DIR="$run" \
      RIPPLE_LOAD_STORAGE_TIMINGS=1 RIPPLE_LOAD_ADMISSION="$admission" RIPPLE_LOAD_EXECUTION="$execution" \
      RIPPLE_LOAD_READS="$reads" RIPPLE_LOAD_SEQUENCE="$sequence" RIPPLE_LOAD_SEED=17 \
      time -v -o "$run/process-time.txt" target/release/examples/sustained > "$run/stdout.json" 2> "$run/stderr.txt"
    { date -u; cat /proc/loadavg /proc/pressure/{cpu,io,memory}; } > "$run/host-after.txt"
    jq -e --arg admission "$admission" --arg execution "$execution" --arg reads "$reads" '
      .oracle_verified and .after_drain.offered==.after_drain.acked and .after_drain.dropped==0 and
      .execution_mode==$execution and .experiment_controls.ready_queue==($admission=="ready") and
      .experiment_controls.portable_reads==($reads=="portable") and
      (if $execution=="ephemeral" then
        ([.native_including_drain|.journal_append.calls,.journal_append_batch.calls,.journal_read.calls,.journal_len.calls]|add)==0
       else .native_including_drain.journal_append_batch.calls>0 end) and
      (if $reads=="portable" then .native_including_drain.store_multi_get.calls==0 else true end)
    ' "$run/summary.json" > /dev/null
    jq -s --slurpfile summary "$run/summary.json" -f docs/benchmarks/sustained-mixed/policy-comparison/verify.jq \
      "$run/publication-latencies.jsonl" > "$run/verification.json"
    jq -s --slurpfile trace "$run/workload-trace.jsonl" --slurpfile summary "$run/summary.json" \
      -f docs/benchmarks/contribution-screens/verify-trace.jq "$run/publication-latencies.jsonl" > "$run/trace-verification.json"
    sha256sum "$run/workload-trace.jsonl" > "$run/trace.sha256"
    trace_hash=$(cut -d' ' -f1 "$run/trace.sha256")
    if [[ -z "$first_hash" ]]; then first_hash=$trace_hash; else [[ "$trace_hash" == "$first_hash" ]]; fi
    gzip -n "$run/samples.jsonl" "$run/publication-latencies.jsonl" "$run/workload-trace.jsonl"
    rm -rf -- "$run/backend"
    rm "$run/stdout.json"
    sha256sum --check "$root/sources.sha256" > "$root/source-verification.txt"
    jq -c '{policy,experiment_controls,latency:.publication_latency.all,drain_seconds,trend}' "$run/summary.json"
  done
  index=$((index+1))
done
echo "Screening matrix verified: $root"
