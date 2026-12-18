#!/bin/bash
# fence1 speed A/B on laptop: build release fixed + pristine, then
# speed_ab.py under ~/bench/run/quiet (7 alternations + control).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
W=~/bench/wt-fix-fence1-lap
mkdir -p "$W/fixed" "$W/main"
tar -xzf ~/bench/fence1-src.tgz -C "$W/fixed"
tar -xzf ~/bench/pristine-main-f534fec.tgz -C "$W/main"
echo "START $(date -u) load: $(uptime)"
( cd "$W/fixed" && CARGO_TARGET_DIR=/dev/shm/fence1-lap-fixed-target flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo build --release --features server --bin esuyo-server > "$W/build-fixed.log" 2>&1 )
echo "BUILD_FIXED_RC=$?"
P=$(find "$W/main" -maxdepth 2 -name Cargo.toml | head -1); PDIr=$(dirname "$P")
( cd "$PDIr" && CARGO_TARGET_DIR=/dev/shm/fence1-lap-main-target flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo build --release --features server --bin esuyo-server > "$W/build-main.log" 2>&1 )
echo "BUILD_MAIN_RC=$?"
FIXED=/dev/shm/fence1-lap-fixed-target/release/esuyo-server
MAIN=/dev/shm/fence1-lap-main-target/release/esuyo-server
ls -l "$FIXED" "$MAIN"
export PYTHONPATH=$HOME/bench/pyclient
~/bench/run/quiet timeout 1500 python3 "$W/fixed/tools/review-harness/fence1/speed_ab.py" "$FIXED" "$MAIN" /dev/shm/fence1-speed-work 20000 > "$W/speed-results.log" 2>&1
echo "SPEED_RC=$?"
grep RESULT "$W/speed-results.log"
echo "DONE_SPEED $(date -u)"
