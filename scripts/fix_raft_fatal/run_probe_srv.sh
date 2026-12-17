#!/bin/bash
# Run one timeout probe on the server. Args: LABEL BIN PORT_BASE SECONDS
set -u
LABEL="$1"; BIN="$2"; BASE="$3"; SECS="${4:-600}"
W="$HOME/bench/wt-fix-raft-fatal-srv/runs/$LABEL"
mkdir -p "$W" "$HOME/bench/wt-fix-raft-fatal-srv/logs"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN="$BIN" PORT_BASE="$BASE" SECONDS="$SECS" NCOPY=100 NCONFLICT=450 REPORT_EVERY=1
cd "$HOME/bench/wt-fix-raft-fatal-srv" || exit 2
timeout 900 python3 timeout_probe.py "$W" > "$HOME/bench/wt-fix-raft-fatal-srv/logs/probe-$LABEL.out" 2>&1
echo "PROBE_RC=$? label=$LABEL"
grep -E "SUMMARY |PROBE_ERROR" "$HOME/bench/wt-fix-raft-fatal-srv/logs/probe-$LABEL.out" | tail -3
for i in 0 1 2; do echo "--- node$i log tail:"; tail -5 "$W/logs/node$i.log" 2>/dev/null; done
df -h / | tail -1
