#!/bin/bash
F="$HOME/bench/wt-review-fuzz-sql2/$1"
M="$2"
timeout 540 bash -c "until grep -q '$M' \"$F\" 2>/dev/null; do sleep 15; done"
cat "$F"
