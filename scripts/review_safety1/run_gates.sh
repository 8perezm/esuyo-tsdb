#!/bin/bash
# Review-owned gates runner for the shared server.
set -u
SRC="$HOME/bench/wt-review-safety1-srv/src"
TGT="$HOME/bench/wt-review-safety1-srv/target"
LOG="$HOME/bench/wt-review-safety1-srv/gates.log"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6 CARGO_TARGET_DIR="$TGT"
cd "$SRC" || exit 1
: > "$LOG"
clean() { find "$TGT/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null; true; }
echo "uptime: $(uptime)  disk: $(df -h ~/bench | tail -1)" >> "$LOG"
echo "=== fmt $(date -u)" >> "$LOG"
flock -s -w 3600 ~/bench/bench.lock timeout 300 cargo fmt --check >> "$LOG" 2>&1
echo "FMT_RC=$?" >> "$LOG"
echo "=== clippy $(date -u)" >> "$LOG"
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo clippy --all-features --all-targets -- -D warnings >> "$LOG" 2>&1
echo "CLIPPY_RC=$?" >> "$LOG"
clean
echo "=== full suite $(date -u)" >> "$LOG"
SLOT=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; echo "SUITE_SLOT=$N" >> "$LOG"; break; fi
done
if [ "$SLOT" = 0 ]; then echo "NO_SUITE_SLOT - suite skipped" >> "$LOG"; fi
if [ "$SLOT" != 0 ]; then
  flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast >> "$LOG" 2>&1
  echo "SUITE_RC=$?" >> "$LOG"
fi
exec 9>&-
clean
echo "GATES_DONE $(date -u)" >> "$LOG"
