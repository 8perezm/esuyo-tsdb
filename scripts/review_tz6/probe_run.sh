#!/bin/bash
# Re-run the review-tz5 differential probe against this branch + PG18.7.
set -u
W=$HOME/bench/wt-review-tz6
export PYTHONPATH=$HOME/bench/pyclient
export ES_BASE=$W
export ESUYO_BIN=$W/target/debug/esuyo-server
export PG_DSN="host=127.0.0.1 port=19350 dbname=postgres user=agent"
cd $W/src/scripts/review_tz5
timeout 900 python3 probe.py 19351 2>&1 | tee $W/probe_run.log
echo PROBE_RC=${PIPESTATUS[0]}
