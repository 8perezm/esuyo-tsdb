#!/bin/bash
# Independent gates for review-perf8, run on the shared server.
set -u
D="$HOME/bench/wt-review-perf8-srv"
SRC="$D/src"
TGT="$D/target"
LOG="$D/logs"
mkdir -p "$LOG"
cd "$SRC" || exit 99
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6

stamp() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }
clean() {
  find "$TGT/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
}
gate() {
  name="$1"; shift
  echo "[$(stamp)] START $name"
  "$@" >"$LOG/$name.log" 2>&1
  rc=$?
  echo "[$(stamp)] END $name rc=$rc"
  echo "$name rc=$rc" >>"$LOG/RESULTS.txt"
  return 0
}

echo "[$(stamp)] GATES BEGIN" | tee "$LOG/RESULTS.txt"

gate fmt flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo fmt --check
gate clippy flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo clippy --all-features --all-targets -- -D warnings
clean

for n in 1 2 3; do
  gate raft$n flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo test --all-features --no-fail-fast --test raft_cluster --test replica_consistency --test transactions_repl -- --test-threads=6
  clean
done

# Full suite once, holding a suite slot.
GOT=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then echo "[$(stamp)] suite slot $N acquired"; GOT=1; break; fi
  exec 9>&-
done
if [ "$GOT" = 1 ]; then
  gate fullsuite flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --no-fail-fast -- --test-threads=6
  clean
else
  echo "[$(stamp)] no suite slot available; full suite skipped" | tee -a "$LOG/RESULTS.txt"
fi
exec 9>&- 2>/dev/null || true

echo "[$(stamp)] GATES DONE" | tee -a "$LOG/RESULTS.txt"
cat "$LOG/RESULTS.txt"
