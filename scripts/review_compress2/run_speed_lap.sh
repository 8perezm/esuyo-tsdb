#!/bin/bash
mkdir -p "$HOME/bench/wt-review-compress1/scripts" "$HOME/bench/wt-review-compress1/speed"
cd "$HOME/bench/wt-review-compress1" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
uptime
"$HOME/bench/run/quiet" timeout 590 python3 "$HOME/bench/wt-review-compress1/scripts/speed2.py" > "$HOME/bench/wt-review-compress1/speed/speed2.log" 2>&1
echo "SPEED_RC=$?"
tail -15 "$HOME/bench/wt-review-compress1/speed/speed2.log"
