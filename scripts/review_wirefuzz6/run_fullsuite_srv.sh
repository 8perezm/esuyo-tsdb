#!/bin/bash
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-wirefuzz6-srv/target"
cd "$HOME/bench/wt-review-wirefuzz6-srv" || exit 1
# take one of two suite slots
SLOT=""
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then SLOT=$N; break; fi
  exec 9>&-
done
if [ -z "$SLOT" ]; then
  exec 9>"$HOME/bench/suite-slot-1.lock"
  flock -w 5400 9
  SLOT=1
fi
echo "SUITE_SLOT=$SLOT" > "$HOME/bench/wf6-fullsuite.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast >> "$HOME/bench/wf6-fullsuite.log" 2>&1
RC=$?
echo "FULLSUITE_RC=$RC" >> "$HOME/bench/wf6-fullsuite.log"
find target/debug/build/esuyo-tsdb -path "*/out/*" -maxdepth 4 -type f -executable -delete 2>/dev/null
# pg_protocol alone x3
for i in 1 2 3; do
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --test pg_protocol > "$HOME/bench/wf6-pgproto-$i.log" 2>&1
  echo "PGPROTO_${i}_RC=$?" >> "$HOME/bench/wf6-pgproto-$i.log"
  find target/debug/build/esuyo-tsdb -path "*/out/*" -maxdepth 4 -type f -executable -delete 2>/dev/null
done
echo FULLSUITE_SCRIPT_DONE > "$HOME/bench/wf6-fullsuite.done"
