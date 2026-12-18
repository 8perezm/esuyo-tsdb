#!/bin/bash
# fence1 step 4b retry: faithful jointbig generation + built-in
# wipe phase via arm1_stall_repro.py jointbig mode (w-insert retry
# hardened), FIXED binary, dev-03. Previous attempt's generation
# died mid-insert (snap2-documented harness brittleness), leaving
# a resumed-leader dataset shape that stalls in snapshot transfer
# rather than at the vote; this run regenerates cleanly (script
# term_own stops both nodes itself, as in snap2's original run).
set -u
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
echo "START $(date -u) load: $(uptime)"
timeout 2400 python3 "$W/src/tools/review-harness/fence1/arm1_stall_repro.py" "$FIXED" "$W/jointbig2" 6000 600 jointbig > "$W/big2-jointbig.log" 2>&1
echo "BIG2_RC=$?"
grep -E "ARM1_RESULT|ARM1 initial|ARM1 load|ARM1 big|ARM1 joint" "$W/big2-jointbig.log" | tail -12
echo "DONE_BIG2 $(date -u)"
