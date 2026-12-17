#!/bin/bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-compress1-srv/target" CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-fix-compress1-srv/src" || exit 1
case "$1" in
  fmt) exec timeout 600 cargo fmt --check ;;
  fmtfix) cd "$HOME/bench/wt-fix-compress1-srv/src" && exec timeout 600 cargo fmt ;;
  build) exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo build --release --bin esuyo-server ;;
  clippy) exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo clippy --all-features --all-targets -- -D warnings ;;
  testbin) exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --no-run ;;
  test1) exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --lib compress_after_explicit_tx_new_symbols_applies_on_replica -- --nocapture ;;
  testtarget) exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 cargo test --all-features --test "$2" ;;
esac
