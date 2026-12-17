#!/bin/bash
# 600 s timeout-rate A/B on the shared server (idle, cheap SSD), 2x branch / 2x main.
set -u
D="$HOME/bench/wt-review-perf8-srv"
export PYTHONPATH="$HOME/bench/pyclient"
P="$D/scripts/review_perf8/timeout_rate_probe.py"
mkdir -p "$D/logs" "$D/timeout"
log() { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] $*" >> "$D/logs/timeout-ab-driver.log"; }

one() {
  label="$1"; bin="$2"; base="$3"
  work="$D/timeout/$label"
  mkdir -p "$work"
  log "START $label base=$base bin=$(basename "$bin")"
  env ESUYO_BIN="$bin" SECONDS=600 NCOPY=100 NCONFLICT=450 \
      REPORT_EVERY=60 PORT_BASE="$base" \
      python3 -u "$P" "$work" > "$D/logs/timeout-$label.out" 2>&1
  rc=$?
  log "END $label rc=$rc"
  grep -E 'SUMMARY |PROBE_ERROR|raft fatal|channel closed|failed-stop' "$D/logs/timeout-$label.out" | tail -6 >> "$D/logs/timeout-ab-driver.log"
  rm -rf "$work"
}

one branch1 "$D/perf8-branch-rel" 20070
one main1   "$D/perf8-main-rel"   20080
one branch2 "$D/perf8-branch-rel" 20090
one main2   "$D/perf8-main-rel"   20250
log TIMEOUT_AB_DONE
