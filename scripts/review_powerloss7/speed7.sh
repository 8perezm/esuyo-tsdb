#!/bin/bash
# Round-6 speed A/B: byte-exact pristine main vs branch, 7 alternations
# (3 for startup2000), each under ~/bench/run/quiet, load<2 at every start.
set -u
export PYTHONPATH="$HOME/bench/pyclient"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
B="$HOME/bench/wt-review-powerloss6"
MAIN=/dev/shm/pl6-main-rel-target/release/esuyo-server
FIXED=/dev/shm/pl6-rel-target/release/esuyo-server
SB="$B/scripts7/speed_bench7.py"
WORK=/dev/shm/pl6-speed7
OUT="$B/runs7/timing7.jsonl"
mkdir -p "$WORK"
wait_load() {
  for _ in $(seq 1 60); do
    L=$(awk '{print $1}' /proc/loadavg)
    [ "$(awk -v l="$L" 'BEGIN{print (l<2.0)?1:0}')" = 1 ] && return 0
    sleep 10
  done
  echo "LOAD_STILL_HIGH $(cat /proc/loadavg)" >> "$OUT"
}
run_one() {
  wait_load
  echo "=== $1 $2 $(date -u) load=$(awk '{print $1}' /proc/loadavg) ===" >> "$OUT"
  ~/bench/run/quiet timeout 540 python3 "$SB" "$3" "$1" "$2" "$WORK" >> "$OUT" 2>&1
  echo "rc=$? case=$1 tag=$2" >> "$OUT"
}
for spec in "raft_insert 7" "sa_insert 7" "sa_copy 7" "startup2000 3"; do
  set -- $spec; case=$1; rounds=$2
  for r in $(seq 1 $rounds); do
    if [ $((r % 2)) -eq 1 ]; then
      run_one "$case" main "$MAIN"; run_one "$case" fixed "$FIXED"
    else
      run_one "$case" fixed "$FIXED"; run_one "$case" main "$MAIN"
    fi
  done
done
echo "SPEED7_DONE $(date -u)" >> "$OUT"
