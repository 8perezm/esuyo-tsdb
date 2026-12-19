#!/bin/bash
# Round-10 gates on the SERVER. fmt, clippy, targeted x3.
ROOT="$HOME/bench/wt-review-roles9-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$ROOT/target"
cd "$ROOT/src" || exit 99
LOCK="$HOME/bench/bench.lock"

flock -s -w 3600 "$LOCK" timeout 600 cargo fmt --all -- --check > "$ROOT/fmt10.log" 2>&1
echo "FMT_RC=$?" > "$ROOT/gates10.res"

flock -s -w 3600 "$LOCK" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$ROOT/clippy10.log" 2>&1
echo "CLIPPY_RC=$?" >> "$ROOT/gates10.res"

for i in 1 2 3; do
  flock -s -w 3600 "$LOCK" timeout 1500 cargo test --all-features \
    --test roles --test auth_hardening --test pg_protocol --test memlimit \
    --test set_validation --test transactions_pg > "$ROOT/targeted10_$i.log" 2>&1
  echo "TARGETED_${i}_RC=$?" >> "$ROOT/gates10.res"
  find "$ROOT/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
done
echo "GATES_DONE $(date -u)" >> "$ROOT/gates10.res"
