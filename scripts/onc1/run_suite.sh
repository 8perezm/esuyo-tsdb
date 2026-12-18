#!/bin/bash
# Take a suite slot (1 then 2), hold it during the full suite, log to $1.
LOG="$1"
cd ~/bench/wt-fix-onc1-srv || exit 9
exec 9>~/bench/suite-slot-1.lock
if ! flock -n 9; then
  exec 9>~/bench/suite-slot-2.lock
  flock -w 5400 9 || { echo "NO SLOT" >> "$LOG"; exit 8; }
fi
echo "SLOT ACQUIRED $(date -u)" >> "$LOG"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
uptime >> "$LOG"
flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast >> "$LOG" 2>&1
echo "SUITE_RC=$?" >> "$LOG"
# delete test executables
find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
echo "DONE $(date -u)" >> "$LOG"
