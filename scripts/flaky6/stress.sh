#!/usr/bin/env bash
# Bug batch E stress runner.
# usage: stress.sh <test-binary> <exact-filter> <runs> <burners> <logfile> [timeout_secs]
# Runs the exact test <runs> times sequentially. If <burners> > 0, spawns
# that many `yes` CPU burners (only our own pids, killed on exit) to apply
# load. Records failure count in <logfile> and the first failure output in
# <logfile>.first (rc=124 means the per-run timeout fired: a hang).
set -u
BIN="${1:?binary}"; FILTER="${2:?filter}"; RUNS="${3:-100}"; BURN="${4:-0}"
LOG="${5:?logfile}"; TMO="${6:-120}"
mkdir -p "$(dirname "$LOG")"
BPIDS=()
cleanup() { for p in "${BPIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done; }
trap cleanup EXIT
for _ in $(seq 1 "$BURN"); do yes >/dev/null & BPIDS+=($!); done
LAST=$(mktemp)
fail=0
: > "$LOG"
echo "stress bin=$BIN filter=$FILTER runs=$RUNS burners=$BURN timeout=$TMO start=$(date -u +%FT%TZ)" >> "$LOG"
for i in $(seq 1 "$RUNS"); do
  t0=$SECONDS
  if [ "${EXACT:-1}" = "1" ]; then
    timeout "$TMO" "$BIN" --exact "$FILTER" --nocapture >"$LAST" 2>&1
  else
    # Substring mode: run every test whose name contains FILTER, in ONE
    # process at default parallelism (needed to reproduce collisions
    # between sibling tests sharing process-global hooks). FILTER may
    # contain several space-separated words (libtest ORs them).
    timeout "$TMO" "$BIN" $FILTER --nocapture >"$LAST" 2>&1
  fi
  rc=$?
  dur=$((SECONDS-t0))
  if [ "$rc" -ne 0 ]; then
    fail=$((fail+1))
    echo "run $i rc=$rc dur=${dur}s FAIL" >> "$LOG"
    if [ ! -f "$LOG.first" ]; then cp "$LAST" "$LOG.first"; echo "first failure run $i rc=$rc" >> "$LOG.first"; fi
  else
    echo "run $i ok dur=${dur}s" >> "$LOG"
  fi
done
echo "SUMMARY filter=$FILTER runs=$RUNS failures=$fail burners=$BURN end=$(date -u +%FT%TZ)" | tee -a "$LOG"
rm -f "$LAST"
