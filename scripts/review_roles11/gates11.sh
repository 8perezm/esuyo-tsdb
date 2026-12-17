#!/bin/bash
# R11 gates on the server. fmt, clippy -D warnings, targeted x3, full suite x2.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-roles10-srv/target"
ROOT="$HOME/bench/wt-review-roles10-srv"
LOG="$ROOT/gates"
mkdir -p "$LOG"
cd "$ROOT/src" || exit 9
cleanup() {
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
}
lock() { flock -s -w 3600 "$HOME/bench/bench.lock" timeout "$1" "${@:2}"; }

echo "START $(date -u)" > "$LOG/status.txt"
lock 900 cargo fmt --all -- --check > "$LOG/fmt.log" 2>&1
echo "fmt rc=$?" >> "$LOG/status.txt"

lock 1800 cargo clippy --all-features --all-targets -- -D warnings > "$LOG/clippy.log" 2>&1
echo "clippy rc=$?" >> "$LOG/status.txt"
cleanup

T="--test roles --test auth_hardening --test pg_protocol --test memlimit --test set_validation --test transactions_pg"
for i in 1 2 3; do
  lock 1800 cargo test --all-features --no-fail-fast $T > "$LOG/targeted_$i.log" 2>&1
  echo "targeted$i rc=$?" >> "$LOG/status.txt"
  cleanup
done

for n in 1 2; do
  got=0
  for k in 1 2; do
    exec 9>>"$HOME/bench/suite-slot-$k.lock"
    if flock -n 9; then got=$k; break; fi
    exec 9>&-
  done
  if [ "$got" = 0 ]; then echo "full$n NO_SLOT" >> "$LOG/status.txt"; continue; fi
  lock 3600 cargo test --all-features --no-fail-fast > "$LOG/full_$n.log" 2>&1
  echo "full$n rc=$? slot=$got" >> "$LOG/status.txt"
  exec 9>&-
  cleanup
done
echo "DONE $(date -u)" >> "$LOG/status.txt"
