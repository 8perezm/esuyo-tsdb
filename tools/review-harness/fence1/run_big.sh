#!/bin/bash
# fence1 step 4b: original big reproducer jointbig (1.5GiB COPY +
# DELETE, wipe follower, leader restart) with the FIXED binary on
# dev-03, only when load1 < 2 (brief condition; waits up to 10 min
# for the load to drop, else skips and records PARTIAL).
set -u
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
echo "START $(date -u) load: $(uptime)"
timeout 3600 bash -c "until grep -q ^DONE_CHAOS $W/run_chaos.log; do sleep 20; done"
echo "chaos done $(date -u) load: $(uptime)"
L=$(awk '{print $1}' /proc/loadavg)
waited=0
while awk -v l="$L" 'BEGIN{exit (l<2)}' && [ $waited -lt 600 ]; do sleep 30; waited=$((waited+30)); L=$(awk '{print $1}' /proc/loadavg); echo "load1=$L waited=${waited}s"; done
L=$(awk '{print $1}' /proc/loadavg)
echo "load1=$L after wait"
if awk -v l="$L" 'BEGIN{exit (l<2)}'; then
  echo "LOAD_GE_2_SKIP uptime: $(uptime)"
  echo "DONE_BIG_SKIPPED $(date -u)"
  exit 0
fi
timeout 2400 python3 "$W/src/tools/review-harness/fence1/arm1_stall_repro.py" "$FIXED" "$W/jointbig" 6000 600 jointbig > "$W/big-jointbig.log" 2>&1
echo "BIG_RC=$?"
grep -E "ARM1_RESULT|ARM1 initial|ARM1 load|poll" "$W/big-jointbig.log" | tail -15
echo "DONE_BIG $(date -u)"
