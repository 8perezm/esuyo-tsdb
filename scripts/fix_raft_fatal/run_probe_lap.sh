#!/bin/bash
# Run one timeout probe on the laptop. Args: LABEL BIN PORT_BASE SECONDS
# Data dirs under /dev/shm; node logs copied to ~/bench/.../logs after.
set -u
LABEL="$1"; BIN="$2"; BASE="$3"; SECS="${4:-600}"
W="/dev/shm/fix-raft-fatal-runs/$LABEL"
mkdir -p "$W" "$HOME/bench/wt-fix-raft-fatal-lap/logs"
export PATH="$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$BIN" PORT_BASE="$BASE" SECONDS="$SECS" NCOPY=100 NCONFLICT=450 REPORT_EVERY=1
cd "$HOME/bench/wt-fix-raft-fatal-lap" || exit 2
timeout 900 python3 timeout_probe.py "$W" > "$HOME/bench/wt-fix-raft-fatal-lap/logs/probe-$LABEL.out" 2>&1
echo "PROBE_RC=$? label=$LABEL"
grep -E "SUMMARY |PROBE_ERROR" "$HOME/bench/wt-fix-raft-fatal-lap/logs/probe-$LABEL.out" | tail -3
cp "$W"/logs/node*.log "$HOME/bench/wt-fix-raft-fatal-lap/logs/" 2>/dev/null
for i in 0 1 2; do mv "$HOME/bench/wt-fix-raft-fatal-lap/logs/node$i.log" "$HOME/bench/wt-fix-raft-fatal-lap/logs/$LABEL-node$i.log" 2>/dev/null; done
grep -h "failed-stop\|apply failed\|log append failed\|snapshot build failed\|panicked" "$HOME/bench/wt-fix-raft-fatal-lap/logs/$LABEL"-node*.log 2>/dev/null | head -10
df -h /dev/shm | tail -1
