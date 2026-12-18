#!/bin/bash
# Rerun of the round-3 matrix legs that failed under the 21:00-21:24
# co-tenant load spike (no leader elected / write timeout at start,
# nonmono converge timeouts). Appends to runs/summary.txt with an
# `r` suffix so both attempts stay on record.
set -u
RUN="$HOME/bench/wt-fix-powerloss3-srv/src/scripts/review_powerloss6/srv_run_one6.sh"
"$RUN" seed3r --seed 3 --cuts 30
"$RUN" seed4r --seed 4 --cuts 30
"$RUN" double_r --seed 1234 --cuts 10 --double-cut
"$RUN" nonmonor --seed 1234 --cuts 30 --nonmonotonic
"$RUN" cutnode1r --seed 1234 --cuts 30 --cut-nodes 1
"$RUN" cutnode3r --seed 1234 --cuts 30 --cut-nodes 3
"$RUN" snapinstr --seed 1234 --cuts 8 --snapshot-mode
echo "RERUN6_DONE $(date -u)" >> "$HOME/bench/wt-fix-powerloss3-srv/runs/summary.txt"
