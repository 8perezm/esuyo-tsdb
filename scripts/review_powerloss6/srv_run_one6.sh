#!/bin/bash
# One raft_powerloss harness configuration on the SERVER (round 3).
set -u
name=$1; shift
BASE="$HOME/bench/wt-fix-powerloss3-srv/runs"
mkdir -p "$BASE"
cd "$HOME/bench/wt-fix-powerloss3-srv/src/scripts/review_durability" || exit 2
export PYTHONPATH="$HOME/bench/pyclient"
export PORT_OFF=350   # ports 22550-22599 (round-3 brief)
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export ESUYO_BIN="$HOME/bench/wt-fix-powerloss3-srv/target/debug/esuyo-server"
work="$BASE/$name"
echo "=== $name START $(date -u) args: $* ===" | tee -a "$BASE/summary.txt"
timeout 3000 python3 raft_powerloss.py --shim ./shim.so --work "$work" "$@" > "$BASE/$name.log" 2>&1
rc=$?
echo "=== $name RC=$rc END $(date -u) ===" | tee -a "$BASE/summary.txt"
grep -E "ack span|oracle total|recon logs mentioning|FAILURES:|VACUOUS|workload done" "$BASE/$name.log" | tail -8 | tee -a "$BASE/summary.txt"
if [ "$rc" -ne 0 ]; then
  cp -a "$work" "$BASE/KEEP-$name" 2>/dev/null || true
  echo "KEPT $BASE/KEEP-$name" | tee -a "$BASE/summary.txt"
fi
rm -rf "$work"
exit "$rc"
