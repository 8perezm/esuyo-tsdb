#!/bin/bash
# usage: run_speed11.sh txdelete:main txdelete:ctl ...
# Each measurement runs under ~/bench/run/quiet; load guard is in timing11.py.
cd "$HOME/bench/wt-review-roles10" || exit 9
export PYTHONPATH="$HOME/bench/pyclient"
: >> run11_summary.txt
for spec in "$@"; do
  wl="${spec%%:*}"; mode="${spec##*:}"
  if [ "$mode" = "ctl" ]; then extra="--control"; else extra=""; fi
  timeout 590 "$HOME/bench/run/quiet" python3 timing11.py "$wl" $extra > "run11_${wl}_${mode}.log" 2>&1
  rc=$?
  printf '%-12s %-5s rc=%d %s\n' "$wl" "$mode" "$rc" "$(grep RESULT "run11_${wl}_${mode}.log" | tail -1)" >> run11_summary.txt
  cat run11_summary.txt | tail -1
done
