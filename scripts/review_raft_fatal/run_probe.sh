#!/bin/bash
# One mixed-load probe. Args: BASEDIR LABEL BIN PORT_BASE SECONDS
# BASEDIR e.g. $HOME/bench/wt-review-raft-fatal-srv (server) or
# $HOME/bench/wt-review-raft-fatal-lap (laptop).
set -u
BASEDIR="$1"; LABEL="$2"; BIN="$3"; BASE="$4"; SECS="${5:-600}"
W="$BASEDIR/runs/$LABEL"
mkdir -p "$W" "$BASEDIR/logs"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$BIN" PORT_BASE="$BASE" SECONDS="$SECS" NCOPY=100 NCONFLICT=450 REPORT_EVERY=1
cd "$BASEDIR/src" || exit 2
timeout "$((SECS+180))" python3 scripts/review_raft_fatal/timeout_probe.py "$W" > "$BASEDIR/logs/probe-$LABEL.out" 2>&1
echo "PROBE_RC=$? label=$LABEL"
grep -E "SUMMARY |PROBE_ERROR" "$BASEDIR/logs/probe-$LABEL.out" | tail -3
echo "--- fatal lines in node logs:"
grep -h "failed-stop\|apply failed\|log append failed\|snapshot build failed\|transient NotFound" "$W"/logs/node*.log 2>/dev/null | head -12
