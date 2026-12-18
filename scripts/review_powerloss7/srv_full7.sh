#!/bin/bash
# Round-6 full suites x2 with suite slots (server). Waits for a free slot
# with blocking flock, then runs, deletes test executables, releases slot.
set -u
B="$HOME/bench/wt-review-powerloss6-srv"
cd "$B/src" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$B/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
T="$B/target"
clean() { find "$T/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true; }

for i in 1 2; do
  clean
  echo "=== FULL $i WAIT $(date -u) ==="
  slot=""
  for n in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$n.lock"
    if flock -w 5400 9; then slot=$n; break; fi
  done
  if [ -z "$slot" ]; then echo "NO_SLOT_FULL_$i"; continue; fi
  echo "=== FULL $i START $(date -u) slot=$slot load=$(cut -d' ' -f1 /proc/loadavg) ==="
  flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast \
    > "$B/full-$i.log" 2>&1
  echo "FULL_${i}_RC=$? slot=$slot result_lines=$(grep -c '^test result:' "$B/full-$i.log")"
  grep '^test result:' "$B/full-$i.log" | awk -F'[ ;]' '{p+=$4; f+=$6; i+=$8} END{print "AGGREGATE passed="p" failed="f" ignored="i}'
  exec 9>&-    # release slot
  clean
  echo "=== FULL $i DONE $(date -u) ==="
done
echo "ALL_FULL_DONE $(date -u)"
