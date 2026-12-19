#!/bin/bash
# Full-suite gate runner for job 9. Usage: bash gates.sh <1|2>
set -u
RUN=${1:-1}
ROOT=$HOME/bench/wt-job9-srv
LOG=$ROOT/full${RUN}.log
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=$ROOT/target CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$ROOT/src" || exit 9
got=0
for N in 2 1; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then got=$N; echo "GOT_SUITE_SLOT_$N"; break; fi
done
if [ "$got" -eq 0 ]; then
  echo NO_FREE_SLOT_WAITING
  flock -w 5400 9 || exit 8
fi
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo test --all-features --no-fail-fast > "$LOG" 2>&1
rc=$?
echo "FULL${RUN}_RC=$rc" >> "$LOG"
grep -E '^test result:' "$LOG" | sed -E 's/.* ([0-9]+) passed; ([0-9]+) failed; ([0-9]+) ignored.*/\1 \2 \3/' | awk '{p+=$1; f+=$2; i+=$3; n++} END {print "binaries="n, "passed="p, "failed="f, "ignored="i}' >> "$LOG"
grep -E '^test result: FAILED|error: test failed|panicked at' "$LOG" | head -20 >> "$LOG"
find "$ROOT/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "CLEANED$RUN" >> "$LOG"
tail -16 "$LOG"
