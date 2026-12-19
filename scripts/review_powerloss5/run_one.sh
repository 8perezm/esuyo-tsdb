#!/bin/bash
# Run one raft_powerloss harness configuration, log N and rc, keep failing data.
set -u
name=$1; shift
BASE=/dev/shm/wt4-runs
mkdir -p "$BASE"
cd ~/bench/wt-review-powerloss4/src/scripts/review_durability || exit 2
export PYTHONPATH="$HOME/bench/pyclient"
export PORT_OFF=250            # ports 22450-22499 per task brief
export ESUYO_BIN=/dev/shm/wt-review-powerloss4-target/debug/esuyo-server
work="$BASE/$name"
echo "=== $name START $(date -u) args: $* ===" | tee -a "$BASE/summary.txt"
timeout 3000 python3 raft_powerloss.py --shim ./shim.so --work "$work" "$@" > "$BASE/$name.log" 2>&1
rc=$?
echo "=== $name RC=$rc END $(date -u) ===" | tee -a "$BASE/summary.txt"
grep -E "ack span|oracle total|recon logs mentioning|FAILURES:|VACUOUS|workload done" "$BASE/$name.log" | tail -8 | tee -a "$BASE/summary.txt"
if [ "$rc" -ne 0 ]; then
  cp -a "$work" "$BASE/KEEP-$name" 2>/dev/null || true
  echo "KEPT evidence $BASE/KEEP-$name" | tee -a "$BASE/summary.txt"
fi
rm -rf "$work"
exit "$rc"
