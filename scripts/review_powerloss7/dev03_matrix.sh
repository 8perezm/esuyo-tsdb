#!/bin/bash
# Round-6 matrix legs on QUIET dev-03 (agent@192.168.5.92, 6 cores, load<1).
# Runs the legs the round-3 author could not get green, sequentially, with
# the same harness/oracle as the author. Prints N (aged acks) per leg.
set -u
BASE="$HOME/bench/wt-review-powerloss6"
D="$BASE/src/scripts/review_durability"
SUM="$BASE/runs/dev03_summary.txt"
mkdir -p "$BASE/runs"
cd "$D" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN=/dev/shm/pl6-rel-target/release/esuyo-server
export PORT_OFF=600   # ports 22800-22849 (base 22200 + 600)
cc -O2 -shared -fPIC -o shim.so shim.c -ldl || exit 3

run_leg() {
  local name="$1"; shift
  local work="$BASE/runs/$name"
  echo "=== $name START $(date -u) load=$(cut -d' ' -f1 /proc/loadavg) args: $* ===" | tee -a "$SUM"
  timeout 1500 python3 raft_powerloss.py --shim ./shim.so --work "$work" "$@" \
      > "$BASE/runs/$name.log" 2>&1
  local rc=$?
  echo "=== $name RC=$rc END $(date -u) ===" | tee -a "$SUM"
  grep -E "oracle total|oracle_checked|FAILURES:|VACUOUS|workload done|no leader elected" \
      "$BASE/runs/$name.log" | tail -10 | tee -a "$SUM"
  # keep only the log; delete the data dir to stay under /dev/shm budget
  rm -rf "$work"
}

# The five legs the author left RED on the loaded server:
run_leg seed3 --seed 3 --cuts 30
run_leg seed4 --seed 4 --cuts 30
run_leg double --seed 1234 --cuts 10 --double-cut
run_leg cutnode1 --seed 1234 --cuts 30 --cut-nodes 1
run_leg cutnode2 --seed 1234 --cuts 30 --cut-nodes 2
run_leg nonmono --seed 1234 --cuts 30 --nonmonotonic
run_leg twonode --seed 1234 --cuts 30 --cut-nodes 1,2
run_leg snapinst --seed 1234 --cuts 8 --snapshot-mode
echo "ALL_DEV03_MATRIX_DONE $(date -u)" | tee -a "$SUM"
