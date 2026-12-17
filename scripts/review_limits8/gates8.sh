#!/bin/bash
# fmt + clippy + touched targets x3 on the SERVER, round-2 tree.
set -u
B=$HOME/bench
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$B/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$B/wt-review-limits-batch2/target"
cd "$B/wt-review-limits-batch2/src"
cleanup() {
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 \
    -type f -executable -delete 2>/dev/null || true
}

echo "=== FMT ==="
timeout 120 cargo fmt --check > "$B/lb8-fmt.log" 2>&1
echo "FMT_RC=$?"
head -30 "$B/lb8-fmt.log"

echo "=== CLIPPY ==="
flock -s -w 3600 "$B/bench.lock" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings \
  > "$B/lb8-clippy.log" 2>&1
echo "CLIPPY_RC=$?"
tail -12 "$B/lb8-clippy.log"
cleanup

T="memlimit set_validation auth_hardening depth_safety pg_protocol"
ARGS=""; for t in $T; do ARGS="$ARGS --test $t"; done
for round in 1 2 3; do
  echo "=== TOUCHED TARGETS round $round ==="
  flock -s -w 3600 "$B/bench.lock" timeout 1200 cargo test --all-features --no-fail-fast $ARGS \
    > "$B/lb8-touched-$round.log" 2>&1
  echo "TOUCHED_RC_$round=$?"
  grep '^test result:' "$B/lb8-touched-$round.log" | tail -8
  cleanup
done
echo "DISK:"; df -h "$B" | tail -1
echo GATES8_DONE
