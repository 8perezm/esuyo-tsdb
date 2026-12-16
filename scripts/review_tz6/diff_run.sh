#!/bin/bash
# Run the large differential. usage: diff_run.sh [n]
set -u
N=${1:-50000}
W=$HOME/bench/wt-review-tz6
export PYTHONPATH=$HOME/bench/pyclient
export ES_BASE=$W
export ESUYO_BIN=$W/target/debug/esuyo-server
export PG_DSN="host=127.0.0.1 port=19350 dbname=postgres user=agent"
cd $W
timeout 1500 python3 diff_large.py 19352 "$N" 2>&1 | tee $W/diff_large_run.log
echo DIFF_RC=${PIPESTATUS[0]}
