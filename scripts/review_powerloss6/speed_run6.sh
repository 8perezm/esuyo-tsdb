#!/bin/bash
# Round-3 speed A/B driver (laptop): 7 alternations for statement
# workloads, 3 for startup2000 (seed build dominates wall time;
# reviewer parity). Each measurement under ~/bench/run/quiet, load<2
# checked before every run. Workdirs on /dev/shm.
set -u
export PYTHONPATH="$HOME/bench/pyclient"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
FIXED=/dev/shm/pl3-rel-fixed/release/esuyo-server
MAIN=/dev/shm/pl3-rel-main/release/esuyo-server
SB="$HOME/bench/wt-fix-powerloss3-lap/speed_bench6.py"
WORK=/dev/shm/pl3-speed
OUT="$HOME/bench/wt-fix-powerloss3-lap/timing6.jsonl"
mkdir -p "$WORK"
wait_load() {
  for _ in $(seq 1 30); do
    L=$(awk '{print $1}' /proc/loadavg)
    OK=$(awk -v l="$L" 'BEGIN{print (l < 2.0) ? 1 : 0}')
    [ "$OK" = "1" ] && return 0
    sleep 20
  done
  echo "LOAD_STILL_HIGH $(cat /proc/loadavg)" >> "$OUT"
}
run_one() { # case tag bin
  wait_load
  echo "=== $1 $2 $(date -u) load=$(awk '{print $1}' /proc/loadavg) ===" >> "$OUT"
  ~/bench/run/quiet timeout 540 python3 "$SB" "$3" "$1" "$2" "$WORK" >> "$OUT" 2>&1
  echo "rc=$? case=$1 tag=$2" >> "$OUT"
}
for spec in "raft_insert 7" "sa_insert 7" "sa_copy 7" "startup2000 3"; do
  set -- $spec; case=$1; rounds=$2
  for r in $(seq 1 $rounds); do
    if [ $((r % 2)) -eq 1 ]; then
      run_one "$case" main "$MAIN"
      run_one "$case" fixed "$FIXED"
    else
      run_one "$case" fixed "$FIXED"
      run_one "$case" main "$MAIN"
    fi
  done
done
echo "SPEED6_DONE $(date -u)" >> "$OUT"
