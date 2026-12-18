#!/bin/bash
# dev-02 full suite #2 (final tree), in a suite slot.
set -x
export PATH=/home/miguel/.local/bin:/home/miguel/.cargo/bin:$PATH
export CC=/home/miguel/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd /home/miguel/bench/wt-review-snap2-srv
SLOT=0
for N in 1 2 3; do
  exec 9>/home/miguel/bench/suite-slot-$N.lock
  if flock -n 9; then SLOT=$N; echo SUITE_SLOT=$N; break; fi
done
if [ "$SLOT" = 0 ]; then echo NO_SUITE_SLOT; exit 2; fi
flock -s -w 5400 /home/miguel/bench/bench.lock timeout 5400 \
  cargo test --all-features --no-fail-fast > suite2.log 2>&1
echo SUITE2_RC=$?
echo SUITE2_DONE
