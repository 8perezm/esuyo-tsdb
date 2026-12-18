#!/bin/bash
# fmt + clippy + targeted x3 on dev-02, final tree.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd ~/bench/wt-review-tz9-srv || exit 9
L=~/bench/wt-review-tz9-srv/log
mkdir -p "$L"
echo "=== fmt $(date -u) ==="
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt --all -- --check 2>&1 | tail -30
echo "FMT_RC=${PIPESTATUS[0]}"
echo "=== clippy $(date -u) ==="
flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo clippy --all-features --all-targets -- -D warnings 2>&1 | tail -60
echo "CLIPPY_RC=${PIPESTATUS[0]}"
echo "=== targeted x3 $(date -u) ==="
TARGETS="sql_timezones tz6_fixes pg_protocol constraints transactions_pg roles keyed_replication"
for i in 1 2 3; do
  for t in $TARGETS; do
    flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo test --all-features --test "$t" 2>&1 | grep -E "^test result|^error|panicked" | tail -8
    echo "T${i}_${t}_RC=${PIPESTATUS[0]}"
  done
done
echo "=== STAGE1 DONE $(date -u) ==="
