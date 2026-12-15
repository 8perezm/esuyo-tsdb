#!/usr/bin/env bash
set -u
L="$HOME/bench/wt-review-tz4/logs"
echo "############ VERIFY FAILS ############"
grep -E '^FAIL|FAIL .*::' "$L/probe_verify.log" | head -40
echo "############ NEW2 FAILS ############"
grep -E '^FAIL|FAIL .*::' "$L/probe_new2.log" | head -40
echo "############ FOLLOW (full tail) ############"
tail -80 "$L/probe_follow.log"
echo "############ CONTROLS ############"
cat "$L/probe_controls.log"
echo "############ TZ2025B ############"
cat "$L/probe_tz2025b.log"
