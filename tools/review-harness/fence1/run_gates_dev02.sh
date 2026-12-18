#!/bin/bash
# fence1 gates on dev-02: fmt, clippy, targeted x3, full suite x2 (slot).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
W=~/bench/wt-fix-fence1-srv
cd "$W/src" || exit 99
echo "START $(date -u) load: $(uptime)"
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt --check > "$W/fmt.log" 2>&1
echo "FMT_RC=$?"
flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo clippy --all-features --all-targets -- -D warnings > "$W/clippy.log" 2>&1
echo "CLIPPY_RC=$? $(date -u)"
tail -5 "$W/clippy.log"
for i in 1 2 3; do
  flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo test --all-features --test raft_fence --test raft_cluster --test raft_membership --test raft_restart --test snapshot_two_phase --lib > "$W/targeted-$i.log" 2>&1
  echo "TARGETED_${i}_RC=$?"
  grep -E "^test result" "$W/targeted-$i.log" | tail -8
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
done
# full suites in a slot (max 3 across workers)
exec 9>~/bench/suite-slot-3.lock
if ! flock -n 9; then
  echo "waiting for suite slot..."
  flock -w 5400 9 || { echo "NO_SLOT"; exit 3; }
fi
echo "SLOT_ACQUIRED $(date -u)"
for i in 1 2; do
  timeout 5400 cargo test --all-features --no-fail-fast > "$W/full-$i.log" 2>&1
  echo "FULL_${i}_RC=$?"
  grep -c "^test result" "$W/full-$i.log"
  grep -E "^test result" "$W/full-$i.log" | awk '{p+=$4; f+=$6; ig+=$8} END {print "passed="p" failed="f" ignored="ig}'
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
done
exec 9>&-
echo "DONE_GATES $(date -u)"
