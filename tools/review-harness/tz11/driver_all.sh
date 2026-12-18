#!/bin/bash
# tz11 laptop speed driver: repro (reviewer bins) then final (post vs
# f534) series, sequential, each invocation under run/quiet.
# Prereqs in $LAP/bin: esuyo-server-branch (=branch-post), esuyo-server-main
# (=main-f534). Reviewer bins read from wt-review-tz10-lap/bin.
set -u
LAP=$HOME/bench/wt-tz11-lap
mkdir -p "$LAP/log"
LOG=$LAP/log/driver_all.log
echo "DRIVER_START $(date -u)" >> "$LOG"

series() { # phase workload n branch main
  local phase=$1 w=$2 n=$3 b=$4 m=$5
  echo "SERIES_START $phase $w N=$n $(date -u)" >> "$LOG"
  SPEED_OUT=$LAP/speed_$phase.jsonl "$LAP/speed_run.sh" "$w" "$n" "$b" "$m" \
      >> "$LAP/log/driver_${phase}_${w}.log" 2>&1
  echo "SERIES_DONE $phase $w rc=$? $(date -u)" >> "$LOG"
  SPEED_OUT=$LAP/speed_$phase.jsonl python3 "$LAP/speed_analyze.py" \
      >> "$LAP/log/analyze_$phase.log" 2>&1 || true
}

RB=$HOME/bench/wt-review-tz10-lap/bin/esuyo-server-branch
RM=$HOME/bench/wt-review-tz10-lap/bin/esuyo-server-main
FB=$LAP/bin/esuyo-server-branch
FM=$LAP/bin/esuyo-server-main

# Phase 1: reproduce review-tz10 F2-F5 with the reviewer's own binaries.
for w in ins_select alter_fill copy ins_tstz_multi; do
  series repro "$w" 7 "$RB" "$RM"
done

# Phase 2: final tree vs pristine f534fec (reviewer baseline).
for w in ins_select alter_fill copy ins_tstz_multi alter_fill1m copybin \
         single_tstz single_plain execmany upd_const upd_nontemporal \
         upd_varying alter_using point sample; do
  series final "$w" 7 "$FB" "$FM"
done

# Upsert DO UPDATE with the longer cap (brief DO.3).
echo "SERIES_START final upsert LONG $(date -u)" >> "$LOG"
SPEED_OUT=$LAP/speed_final.jsonl "$LAP/speed_run_long.sh" upsert 7 2400 \
    >> "$LAP/log/driver_final_upsert.log" 2>&1
echo "SERIES_DONE final upsert rc=$? $(date -u)" >> "$LOG"
SPEED_OUT=$LAP/speed_final.jsonl python3 "$LAP/speed_analyze.py" \
    >> "$LAP/log/analyze_final.log" 2>&1 || true

echo "DRIVER_DONE $(date -u)" >> "$LOG"
