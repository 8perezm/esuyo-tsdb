#!/bin/bash
# Corrected e/g/h + adversarial unique-key races on the perf8 debug binary.
set -u
D="$HOME/bench/wt-review-perf8"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$D/esuyo-server-dbg"
mkdir -p /dev/shm/perf8-runs "$D/runs"
PROBE="$D/src/scripts/review_perf7/raft_race_probe.py"
HARD="$D/scripts/review_perf8/unique_race_hard.py"
stamp() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }

run_sc() {
  sc="$1"; base="$2"; shift 2
  echo "[$(stamp)] START scenario-$sc"
  env SCENARIO="$sc" PORT_BASE="$base" "$@" python3 -u "$PROBE" "/dev/shm/perf8-runs/$sc" > "$D/runs/$sc.out" 2>&1
  echo "[$(stamp)] END scenario-$sc rc=$?"
  grep -E 'SUMMARY|FAILURE' "$D/runs/$sc.out" | head -12
  rm -rf "/dev/shm/perf8-runs/$sc"
}

run_sc e 20260 ROUNDS=30 N=500
run_sc g 20270 ROUNDS=30 N=500
run_sc h 20280 ROUNDS=30 N=1000

echo "[$(stamp)] START hard-nokill"
env ROUNDS=20 CLIENTS=200 KEYS=200 KILL_LEADER=0 PORT_BASE=20260 \
  python3 -u "$HARD" /dev/shm/perf8-runs/hard1 > "$D/runs/hard1.out" 2>&1
echo "[$(stamp)] END hard-nokill rc=$?"
grep -E 'SUMMARY|FAILURE|anomalies=' "$D/runs/hard1.out" | tail -12
rm -rf /dev/shm/perf8-runs/hard1

echo "[$(stamp)] START hard-kill-leader"
env ROUNDS=20 CLIENTS=200 KEYS=200 KILL_LEADER=1 PORT_BASE=20270 \
  python3 -u "$HARD" /dev/shm/perf8-runs/hard2 > "$D/runs/hard2.out" 2>&1
echo "[$(stamp)] END hard-kill-leader rc=$?"
grep -E 'SUMMARY|FAILURE|anomalies=' "$D/runs/hard2.out" | tail -12
rm -rf /dev/shm/perf8-runs/hard2
echo "[$(stamp)] HARD DONE"
