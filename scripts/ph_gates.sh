#!/bin/bash
# Detached final gates on the bench laptop.
BASE="$HOME/bench/wt-perf-hunt"
cd "$BASE/src" || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR="$BASE/target"
export CARGO_BUILD_JOBS=4
export CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
{
  echo "=== fmt ==="; date -Is
  timeout 300 cargo fmt --check 2>&1 | tail -20
  echo "FMT_EXIT=${PIPESTATUS[0]}"
  echo "=== clippy ==="; date -Is
  flock -s -w 1800 "$HOME/bench/bench.lock" timeout 1500 \
    cargo clippy --all-features --all-targets -- -D warnings 2>&1 | tail -40
  echo "CLIPPY_EXIT=${PIPESTATUS[0]}"
  echo "=== full test ==="; date -Is
  flock -s -w 1800 "$HOME/bench/bench.lock" timeout 1800 \
    cargo test --all-features --no-fail-fast 2>&1 | tail -60
  echo "TEST_EXIT=${PIPESTATUS[0]}"
  echo "=== gates done ==="; date -Is
} > "$BASE/gates.log" 2>&1
