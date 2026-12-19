#!/bin/bash
# 7 alternations: control (pre-fix-equivalent) vs fixed release, laptop quiet.
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient"
FIXED="$HOME/bench/wt-review-powerloss4/fixed-rel-bin"
CTRL="$HOME/bench/wt-review-powerloss4/control-rel-bin"
B="$HOME/bench/wt-review-powerloss4/src/scripts/review_powerloss5"
LOG="$HOME/bench/wt-review-powerloss4/timing.jsonl"
mkdir -p /dev/shm/wt4-speed
: > "$LOG"
one() {  # tag bin case
  tag="$1"; bin="$2"; case="$3"
  load=$(uptime | sed 's/.*load average: //' | cut -d, -f1)
  echo "START $(date -u +%H:%M:%S) $tag $case load=$load" >> "$LOG"
  ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" python3 -u "$B/speed_bench.py" \
      "$bin" "$case" "$tag" /dev/shm/wt4-speed >> "$LOG" 2>&1
  echo "RC=$? $(date -u +%H:%M:%S) $tag $case" >> "$LOG"
}
for i in 1 2 3 4 5 6 7; do
  for case in raft_insert sa_insert sa_copy sa_update; do
    if [ $((i % 2)) -eq 1 ]; then
      one "ctl$i" "$CTRL" "$case"
      one "fix$i" "$FIXED" "$case"
    else
      one "fix$i" "$FIXED" "$case"
      one "ctl$i" "$CTRL" "$case"
    fi
  done
done
for i in 1 2 3; do
  one "ctlS$i" "$CTRL" startup2000
  one "fixS$i" "$FIXED" startup2000
done
echo "SPEED_AB_DONE $(date -u)" >> "$LOG"
