#!/bin/bash
# Two full test suites on the server, holding one suite slot for both.
set -u
D="$HOME/bench/wt-review-fuzz-sql4-srv"
cd "$D/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
{
echo "FULLSUITE4_START $(date -u)"
exec 9>"$HOME/bench/suite-slot-2.lock"
if ! flock -w 3600 9; then echo "NO_SLOT"; exit 1; fi
echo "SLOT2_ACQUIRED $(date -u)"
for RUN in 1 2; do
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 \
    cargo test --all-features --no-fail-fast > "$D/full${RUN}_4.log" 2>&1
  RC=$?
  echo "FULL${RUN}_RC=$RC"
  grep -E '^test result:' "$D/full${RUN}_4.log" | awk '{p+=$4; f+=$6; i+=$8} END{print "TOTALS pass="p" fail="f" ignored="i}'
  grep -E '^failures:|panicked at|^test .* FAILED' "$D/full${RUN}_4.log" | head -30
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
  echo "FULL${RUN}_CLEANED $(date -u)"
done
exec 9>&-
echo "FULLSUITE4_DONE $(date -u)"
} > "$D/fullsuite4.out" 2>&1
