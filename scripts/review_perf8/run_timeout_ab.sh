#!/bin/bash
# 600 s timeout-rate probe: 2 runs branch, 2 runs main, on the (otherwise idle)
# laptop. Data dirs live on the RAM disk and are deleted after each run.
set -u
D="$HOME/bench/wt-review-perf8"
export PYTHONPATH="$HOME/bench/pyclient"
P="$D/scripts/review_perf8/timeout_rate_probe.py"
mkdir -p "$D/logs"
log() { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] $*" >> "$D/logs/timeout-ab-driver.log"; }

one() {
  label="$1"; bin="$2"; base="$3"
  work="/dev/shm/perf8-timeout/$label"
  mkdir -p "$work"
  log "START $label base=$base bin=$(basename "$bin")"
  env ESUYO_BIN="$bin" SECONDS=600 NCOPY=100 NCONFLICT=450 \
      REPORT_EVERY=30 PORT_BASE="$base" \
      python3 -u "$P" "$work" > "$D/logs/timeout-$label.out" 2>&1
  rc=$?
  log "END $label rc=$rc"
  grep -E 'SUMMARY |PROBE_ERROR|raft fatal|channel closed|25006' "$D/logs/timeout-$label.out" | tail -8 >> "$D/logs/timeout-ab-driver.log"
  rm -rf "$work"
}

one branch1 "$D/esuyo-server-branch-rel" 20260
one main1   "$D/esuyo-server-main-rel"   20270
one branch2 "$D/esuyo-server-branch-rel" 20280
one main2   "$D/esuyo-server-main-rel"   20290
log TIMEOUT_AB_DONE
