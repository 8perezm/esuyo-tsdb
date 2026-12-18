#!/bin/bash
# fence1 safety: power-loss torn-WAL matrix (30 cuts, seed 1234) on
# FIXED binary, then on UNSAFE scratch (fenced votes for anyone).
# The unsafe run MUST fail (lost acked rows / divergence) for the
# oracle to count as capable of catching the forbidden behaviour.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
echo "START $(date -u) load: $(uptime)"
cc -O2 -shared -fPIC -o "$W/shim.so" "$W/src/scripts/review_durability/shim.c" -ldl
echo "SHIM_RC=$?"
cd "$W/src/scripts/review_durability" || exit 99
ESUYO_BIN=$FIXED PORT_OFF=1400 timeout 2400 python3 raft_powerloss.py --shim "$W/shim.so" --cuts 30 --seed 1234 --work "$W/pl-fixed" > "$W/matrix-fixed.log" 2>&1
echo "MATRIX_FIXED_RC=$?"
tail -6 "$W/matrix-fixed.log"
grep -E "oracle total|FAILURES" "$W/matrix-fixed.log" | tail -3

# unsafe scratch
rm -rf "$W/unsafe-src"
cp -r "$W/src" "$W/unsafe-src"
python3 "$W/src/tools/review-harness/fence1/make_unsafe.py" "$W/unsafe-src/src/repl/raft.rs"
( cd "$W/unsafe-src" && CARGO_TARGET_DIR=/dev/shm/fence1-rel-unsafe flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo build --release --features server --bin esuyo-server > "$W/build-unsafe.log" 2>&1 )
echo "BUILD_UNSAFE_RC=$?"
UNSAFE=/dev/shm/fence1-rel-unsafe/release/esuyo-server
ESUYO_BIN=$UNSAFE PORT_OFF=1400 timeout 2400 python3 raft_powerloss.py --shim "$W/shim.so" --cuts 30 --seed 1234 --work "$W/pl-unsafe" > "$W/matrix-unsafe.log" 2>&1
echo "MATRIX_UNSAFE_RC=$?"
tail -8 "$W/matrix-unsafe.log"
grep -E "oracle total|FAILURES" "$W/matrix-unsafe.log" | tail -3
echo "DONE_MATRIX $(date -u)"
