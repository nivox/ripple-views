#!/usr/bin/env bash
# Run from repository root inside the Nix shell; use a fresh directory.
set -euo pipefail
rate=${1:?offered changes per second required}
seconds=${2:?duration in seconds required}
artifact_dir=${3:?fresh artifact directory required}
policy=${4:-round-robin}
RIPPLE_LOAD_POLICY="$policy" RIPPLE_LOAD_RATE="$rate" RIPPLE_LOAD_SECONDS="$seconds" RIPPLE_LOAD_PRODUCTS=1024 RIPPLE_LOAD_DIR="$artifact_dir" target/release/examples/sustained
