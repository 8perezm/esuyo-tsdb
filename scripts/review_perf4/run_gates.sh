#!/bin/bash
# Gates: fmt, clippy, full cargo test x2. Logs to /dev/shm/perf4-work/gates.log
cd ~/bench/wt-review-perf4/src || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR=/dev/shm/wt-review-perf4-target CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUST_TEST_THREADS=4
{
echo "=== fmt ==="; date
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt --check; echo "FMT_RC=$?"
echo "=== clippy ==="; date
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo clippy --all-features --all-targets -- -D warnings; echo "CLIPPY_RC=$?"
echo "=== test run 1 ==="; date
flock -s -w 3600 ~/bench/bench.lock timeout 5400 cargo test --all-features --no-fail-fast; echo "TEST1_RC=$?"
echo "=== test run 2 ==="; date
flock -s -w 3600 ~/bench/bench.lock timeout 5400 cargo test --all-features --no-fail-fast; echo "TEST2_RC=$?"
echo "=== GATES DONE ==="; date
} >> /dev/shm/perf4-work/gates.log 2>&1
