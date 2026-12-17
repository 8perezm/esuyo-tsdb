#!/bin/bash
LOG="$HOME/bench/wt-review-fuzz-sql2-srv/$1"
timeout 540 bash -c "until grep -q 'SUMMARY' \"$LOG\" 2>/dev/null; do sleep 15; done"
echo "=== FINAL LOG ==="
tail -25 "$LOG"
