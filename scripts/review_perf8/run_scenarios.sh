#!/bin/bash
# Author scenarios a-h replayed against the perf8 debug binary.
set -u
D="$HOME/bench/wt-review-perf8"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$D/esuyo-server-dbg"
mkdir -p /dev/shm/perf8-runs "$D/runs"
PROBE="$D/src/scripts/review_perf7/raft_race_probe.py"

stamp() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }
run() {
  sc="$1"; base="$2"; shift 2
  echo "[$(stamp)] START $sc $@"
  env SCENARIO="$sc" PORT_BASE="$base" "$@" python3 -u "$PROBE" "/dev/shm/perf8-runs/$sc" > "$D/runs/$sc.out" 2>&1
  rc=$?
  echo "[$(stamp)] END $sc rc=$rc"
  grep -E 'SUMMARY|FAILURE' "$D/runs/$sc.out" | head -20
  echo "sc=$sc rc=$rc" >> "$D/runs/RESULTS.txt"
  rm -rf "/dev/shm/perf8-runs/$sc"
}

echo "[$(stamp)] SCENARIOS BEGIN" > "$D/runs/RESULTS.txt"
run a 20060 ROUNDS=30 N=2000 TX_INSERT_DELAY_MS=16
run f 20260 ROUNDS=100 N=500
run b 20070 ROUNDS=30 N=1000
run c 20080 ROUNDS=30 N=1000
run d 20090 ROUNDS=30 N=1000
run e 20100 ROUNDS=30 N=500
run g 20110 ROUNDS=30 N=500
run h 20120 ROUNDS=30 N=1000
echo "[$(stamp)] SCENARIOS DONE" >> "$D/runs/RESULTS.txt"
cat "$D/runs/RESULTS.txt"
