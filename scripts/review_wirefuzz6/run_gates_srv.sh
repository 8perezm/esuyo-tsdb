#!/bin/bash
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-wirefuzz6-srv/target"
cd "$HOME/bench/wt-review-wirefuzz6-srv" || exit 1
cargo fmt --all -- --check > "$HOME/bench/wf6-fmt.log" 2>&1
echo "FMT_RC=$?" >> "$HOME/bench/wf6-fmt.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo clippy --all-features --all-targets -- -D warnings > "$HOME/bench/wf6-clippy.log" 2>&1
echo "CLIPPY_RC=$?" >> "$HOME/bench/wf6-clippy.log"
find target/debug/build/esuyo-tsdb -path "*/out/*" -maxdepth 4 -type f -executable -delete 2>/dev/null
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test --all-features --lib auth_throttle > "$HOME/bench/wf6-libtest.log" 2>&1
echo "LIBTEST_RC=$?" >> "$HOME/bench/wf6-libtest.log"
find target/debug/build/esuyo-tsdb -path "*/out/*" -maxdepth 4 -type f -executable -delete 2>/dev/null
echo GATES1_DONE > "$HOME/bench/wf6-gates1.done"
