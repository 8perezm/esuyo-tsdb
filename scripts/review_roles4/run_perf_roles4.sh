#!/bin/bash
set -u
cd "$HOME/bench" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
for tag in oldE newE; do
  if [[ $tag == old* ]]; then BIN="$HOME/bench/review-int14/esuyo-server"; else BIN="$HOME/bench/wt-review-roles4-new-server"; fi
  echo "=== $tag start $(date +%H:%M:%S) ==="
  python3 perf_roles4.py "$BIN" 19946 "$tag" 5000000 100000 > "$HOME/bench/wt-review-roles4-perf/$tag.out" 2>&1
  echo "$tag rc=$? done $(date +%H:%M:%S)"
done
