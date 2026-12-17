#!/bin/bash
# Re-run round-6 reviewer harness modes against the round-7 build.
# Run on the laptop against the already-built release binaries.
cd /home/agent/bench/wt-review-wirefuzz7/src || exit 9
export PATH="$HOME/.cargo/bin:$PATH"
export PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts
export WF6_RUN=/home/agent/bench/wf7probe6
mkdir -p "$WF6_RUN"
P=scripts/review_wirefuzz6/wf6.py
B=/home/agent/bench/wf7-esuyo-server
G=/home/agent/bench/wf7-esuyo-gateway
LOG=/home/agent/bench/wf7-reverify.log
echo "=== REVERIFY start $(date -u) ===" > "$LOG"
for MODE in correct conn pawn bypass resource env time cap; do
  echo "=== MODE $MODE ===" >> "$LOG"
  timeout 420 python3 "$P" "$B" "$G" "$MODE" >> "$LOG" 2>&1
  echo "MODE_${MODE}_RC=$?" >> "$LOG"
done
echo "REVERIFY_DONE $(date -u)" >> "$LOG"
