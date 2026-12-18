#!/bin/bash
# fence1 binary repros round 2 (secret fixed): skip builds (cached),
# run small_repro matrix on already-built release binaries.
set -u
export PYTHONPATH=$HOME/bench/pyclient
export FENCE_PORT_BASE=23600
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
PRISTINE=/dev/shm/fence1-rel-pristine/release/esuyo-server
R="$W/src/tools/review-harness/fence1/small_repro.py"
echo "START $(date -u) load: $(uptime)"
run() { # $1=label $2=bin $3=rows $4=observe $5=nodes $6=dir
  echo "=== RUN $1 $(date -u)"
  timeout 600 python3 "$R" "$2" "$6" "$3" "$4" "$5" > "$W/repro/$1.log" 2>&1
  echo "RUN_$1_RC=$?"
  grep -E "RESULT|wiped|pre-kill|post n" "$W/repro/$1.log" | tail -8
}
run pristine-2node "$PRISTINE" 300 90 2 "$W/repro/pristine-2node"
run pristine-3node "$PRISTINE" 300 90 3 "$W/repro/pristine-3node"
run fixed-3node "$FIXED" 300 90 3 "$W/repro/fixed-3node"
for i in 1 2 3 4 5 6 7 8 9 10; do
  run "fixed-2node-x$i" "$FIXED" 300 60 2 "$W/repro/fixed-2node-x$i"
done
echo "DONE_REPRO2 $(date -u)"
