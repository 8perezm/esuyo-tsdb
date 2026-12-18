#!/bin/bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-compress1-srv/target-negco" CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$HOME/bench/wt-fix-compress1-srv/negco-src" || exit 1
exec flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --lib compress_after_explicit_tx_new_symbols_applies_on_replica -- --nocapture
