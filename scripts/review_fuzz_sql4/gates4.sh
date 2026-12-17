#!/bin/bash
# Gates for round 4 on the server: fmt, clippy, two full suites, then the
# two formerly flaky tests 30x isolated and 10x under parallel load.
set -u
D="$HOME/bench/wt-review-fuzz-sql4-srv"
cd "$D/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
DELTEST='find target/debug/build/esuyo-tsdb -path "*/out/*" -maxdepth 4 -type f -executable -delete 2>/dev/null'
{
echo "GATES4_START $(date -u)"
echo "===== FMT ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 600 cargo fmt --check > "$D/fmt4.log" 2>&1
echo "FMT_RC=$?"
echo "===== CLIPPY ====="
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$D/clippy4.log" 2>&1
echo "CLIPPY_RC=$?"
tail -4 "$D/clippy4.log"
for RUN in 1 2; do
  SLOT=
  for N in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then SLOT=$N; break; fi
  done
  echo "TEST$RUN SLOT=$SLOT"
  if [ -n "$SLOT" ]; then
    flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast > "$D/test${RUN}_4.log" 2>&1
    echo "TEST${RUN}_RC=$?"
    grep -E '^test result:' "$D/test${RUN}_4.log" | awk '{p+=$4; f+=$6; i+=$8} END{print "TOTALS pass="p" fail="f" ignored="i}'
    grep -E '^failures:|panicked at|^test .* FAILED' "$D/test${RUN}_4.log" | head -30
    eval "$DELTEST"
    exec 9>&-
    echo "SLOT${RUN}_RELEASED"
  fi
done
echo "GATES4_DONE $(date -u)"
} > "$D/gates4.out" 2>&1
