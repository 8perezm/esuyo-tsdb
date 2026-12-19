#!/bin/bash
# fence1 safety negative control, targeted stale-candidate scenario.
set -u
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
PRISTINE=/dev/shm/fence1-rel-pristine/release/esuyo-server
UNSAFE=/dev/shm/fence1-rel-unsafe/release/esuyo-server
R="$W/src/tools/review-harness/fence1/stale_candidate_repro.py"
echo "START $(date -u)"
for spec in "fixed $FIXED" "pristine $PRISTINE" "unsafe $UNSAFE"; do
  set -- $spec
  echo "=== STALE $1 $(date -u)"
  timeout 600 python3 "$R" "$2" "$W/stale-$1" 60 > "$W/stale-$1.log" 2>&1
  echo "STALE_$1_RC=$?"
  grep -E "RESULT|UNSAFE|SAFE|early|acked 300|restored" "$W/stale-$1.log" | tail -10
done
echo "DONE_STALE $(date -u)"
