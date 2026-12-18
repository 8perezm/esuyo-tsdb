#!/bin/bash
# fence1 step 4b (phase 2): original arm1_phase2_wipe.py on the
# jointbig dataset generated above (COPY 7.5M wide + DELETE ->
# 6,750,000 rows; the generation script died on a 4 s write
# timeout during w inserts, same harness brittleness snap2 hit,
# data intact). Wipes follower data dir, leader restart, wiped
# follower restart, poll wide==6750000.
set -u
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
echo "START $(date -u) load: $(uptime)"
timeout 1800 python3 "$W/src/tools/review-harness/fence1/arm1_phase2_wipe.py" "$FIXED" "$W/jointbig" 6750000 900 > "$W/big-phase2.log" 2>&1
echo "PHASE2_RC=$?"
grep -E "PHASE2 poll|PHASE2_RESULT|DIAG strace_lines" "$W/big-phase2.log" | tail -20
echo "DONE_PHASE2 $(date -u)"
