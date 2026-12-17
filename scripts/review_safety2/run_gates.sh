#!/bin/bash
# Review-safety2 gates on the shared server. Writes ~/bench/wt-review-safety2-srv/gates.done
set -u
ROOT="$HOME/bench/wt-review-safety2-srv"
SRC="$ROOT/src"
LOG="$ROOT/gates.log"
DONE="$ROOT/gates.done"
rm -f "$DONE"
exec >"$LOG" 2>&1
echo "GATES START $(date -u)"
cd "$SRC" || exit 90
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6

cleanup() {
  find "$SRC/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
}
slot() {
  for N in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then echo "slot $N acquired"; return 0; fi
  done
  echo "no suite slot available, waiting on slot 1"
  flock -w 5400 9 || return 1
  return 0
}

echo "=== fmt ==="
flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo fmt --check
echo "FMT_RC=$?"

echo "=== clippy ==="
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo clippy --all-features --all-targets -- -D warnings
echo "CLIPPY_RC=$?"

for R in 1 2; do
  echo "=== full test run $R ==="
  if slot; then
    flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast
    echo "TEST${R}_RC=$?"
    cleanup
    exec 9>&-
  else
    echo "TEST${R}_RC=90 (no slot)"
  fi
done

echo "GATES END $(date -u)"
echo 1 > "$DONE"
