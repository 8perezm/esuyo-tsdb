#!/usr/bin/env bash
set -u
export ESUYO_CARGO_SLOT=1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$HOME/bench/wt-review-tz5-srv/target"
cd "$HOME/bench/wt-review-tz5-srv/src" || exit 1
echo "=== FMT ==="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo fmt --check 2>&1
echo "FMT_EXIT=$?"
echo "=== CLIPPY ==="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo clippy --all-features --all-targets -- -D warnings > "$HOME/bench/wt-review-tz5-srv/clippy.log" 2>&1
echo "CLIPPY_EXIT=$?"
grep -E '^error|^warning: ' "$HOME/bench/wt-review-tz5-srv/clippy.log" | head -40
echo "=== TEST ==="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast > "$HOME/bench/wt-review-tz5-srv/test.log" 2>&1
echo "TEST_EXIT=$?"
grep -E '^test result:|FAILED|error\[' "$HOME/bench/wt-review-tz5-srv/test.log" | tail -40
