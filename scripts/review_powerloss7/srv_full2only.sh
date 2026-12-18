#!/bin/bash
# Round-6 full suite #2 only (first was killed by tool timeout after finishing).
set -u
B="$HOME/bench/wt-review-powerloss6-srv"
cd "$B/src" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$B/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
T="$B/target"
find "$T/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "=== FULL2 WAIT $(date -u) load=$(cut -d' ' -f1 /proc/loadavg) ==="
slot=""
for n in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$n.lock"
  if flock -w 5400 9; then slot=$n; break; fi
done
[ -z "$slot" ] && { echo NO_SLOT; exit 2; }
echo "=== FULL2 START $(date -u) slot=$slot load=$(cut -d' ' -f1 /proc/loadavg) ==="
timeout 3600 cargo test --all-features --no-fail-fast > "$B/full-2.log" 2>&1
rc=$?
echo "FULL_2_RC=$rc slot=$slot lines=$(grep -c '^test result:' "$B/full-2.log")"
grep '^test result:' "$B/full-2.log" | awk -F'[ ;]' '{p+=$4; f+=$6; i+=$8} END{print "AGGREGATE passed="p" failed="f" ignored="i}'
exec 9>&-
find "$T/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo "=== FULL2 DONE $(date -u) ==="
