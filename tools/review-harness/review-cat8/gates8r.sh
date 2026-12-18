#!/bin/bash
# dev-02 gates: fmt, clippy -D warnings, targeted suites x3
set -u
SRC="$HOME/bench/wt-cat8rev-srv"
LOG="$HOME/bench/wt-cat8rev-srv/gates"
mkdir -p "$LOG"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$SRC" || exit 99
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --check --all > "$LOG/fmt.log" 2>&1
echo "FMT_RC=$? $(grep -c 'Diff in' "$LOG/fmt.log") diff-lines"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo clippy --all-features --all-targets -- -D warnings > "$LOG/clippy.log" 2>&1
echo "CLIPPY_RC=$? $(tail -1 "$LOG/clippy.log")"
for rnd in 1 2 3; do
  for t in review_catalog2 review_catalog4 pg_protocol roles constraints transactions_pg pg_psql16_meta pg_catalog_coverage; do
    flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test --all-features --test "$t" > "$LOG/t-$t-r$rnd.log" 2>&1
    rc=$?
    res=$(grep 'test result' "$LOG/t-$t-r$rnd.log" | tail -1)
    echo "TARGET $t r$rnd rc=$rc :: $res"
  done
done
echo "GATES8R_DONE $(date -u)"
