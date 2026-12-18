#!/bin/bash
# Round-6 gates on the server. fmt/clippy are run separately; here targeted
# suites x3 then two full suites (with suite slots). Test executables are
# deleted after EVERY run.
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

for i in 1 2 3; do
  clean
  echo "=== TARGETED $i START $(date -u) ==="
  flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo test --all-features --no-fail-fast \
    --test raft_cluster --test repl_apply --test repl_wal --test snapshot_two_phase \
    --test delete_crash --test transactions_repl --test backup_online \
    > "$B/gates-targeted-$i.log" 2>&1
  echo "TARGETED_${i}_RC=$? $(grep -c '^test result:' "$B/gates-targeted-$i.log") binaries"
  grep '^test result:' "$B/gates-targeted-$i.log" | tail -8
  clean
done

for i in 1 2; do
  clean
  echo "=== FULL $i START $(date -u) ==="
  # take one of the two full-suite slots
  slot=""
  for n in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$n.lock"
    if flock -n 9; then slot=$n; break; fi
  done
  if [ -z "$slot" ]; then
    echo "NO_SUITE_SLOT for full $i (run on laptop instead)"; continue
  fi
  flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast \
    > "$B/full-$i.log" 2>&1
  echo "FULL_${i}_RC=$? slot=$slot $(grep -c '^test result:' "$B/full-$i.log") binaries"
  grep '^test result:' "$B/full-$i.log" | tail -3
  exec 9>&-    # release slot
  clean
done
echo "ALL_GATES_DONE $(date -u)"
