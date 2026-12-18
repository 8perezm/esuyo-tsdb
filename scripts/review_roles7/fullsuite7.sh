#!/bin/bash
# Roles7 final gate: full suite on server with suite slot + bench.lock,
# test executables deleted afterwards. Usage: fullsuite7.sh <log>
set -u
LOG=${1:?usage: fullsuite7.sh LOG}
cd ~/bench/wt-fix-roles7-srv/src
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR=$HOME/bench/wt-fix-roles7-srv/target

got=0
for N in 1 2; do
  exec 9>~/bench/suite-slot-$N.lock
  if flock -n 9; then echo "SLOT=$N"; got=1; break; fi
  exec 9>&-
done
if [ "$got" != 1 ]; then echo "NO_SUITE_SLOT"; exit 3; fi

flock -s -w 3600 ~/bench/bench.lock timeout 3300 cargo test --all-features --no-fail-fast > "$LOG" 2>&1
rc=$?
echo "cargo_rc=$rc"
grep -E "^test result" "$LOG" | awk '{p+=$4; f+=$6; i+=$8} END {printf "TOTALS passed=%d failed=%d ignored=%d\n", p, f, i}'
grep -E "^error(\[|:)|FAILED|failures:$" "$LOG" | head -20
find ~/bench/wt-fix-roles7-srv/target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "executables_cleaned"
flock -u 9
exec 9>&-
echo "SLOT_RELEASED"
exit $rc
