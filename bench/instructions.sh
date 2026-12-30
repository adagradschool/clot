#!/bin/bash
# How many instructions the engine needs for a workflow with 10 compiled steps. Unlike the time, that's nearly the same on every run and every
# computer, so it shows when something made all steps slower.
#
#     bench/instructions.sh ./clot-bench [MOST]
#
# With MOST, it fails if there are more. It needs valgrind.
set -euo pipefail
program=$(realpath "$1") most=${2:-0}
dir=$(mktemp -d)
trap 'rm -r -- "$dir"' EXIT

count() {
    valgrind --tool=callgrind --callgrind-out-file="$dir/out.$1" "$program" cores "$dir/log.$1" 1 "$1" 500 steps > "$dir/said" 2>&1 || { cat "$dir/said"; exit 1; }
    sed -n 's/.*Collected : \([0-9]*\).*/\1/p' "$dir/said"
}

# The difference, so that starting doesn't count.
few=$(count 500)
many=$(count 1500)
each=$(((many - few) / 1000))
echo "$each instructions for each workflow"
if [ "$most" -gt 0 ] && [ "$each" -gt "$most" ]; then echo "that's more than $most"; exit 1; fi
