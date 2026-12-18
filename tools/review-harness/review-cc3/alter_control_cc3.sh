#!/bin/bash
# Control: ALTER kill-9 divergence on fixed vs pristine main (review-cc3).
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PYTHONPATH="$HOME/bench/pyclient:$ROOT/harness/onc1"
H="$ROOT/harness"
cd "$ROOT"
echo "ALTERCTL_START $(date -u +%FT%TZ)" > "$ROOT/alterctl-cc3.log"
run() {
  local tag="$1" bin="$2" i="$3"
  local out="$ROOT/altctl-$tag-$i" log="$ROOT/altctl-$tag-$i.log"
  # Ensure ports are free before each run.
  for z in 1 2 3 4 5; do
    n=$(ss -ltn 2>/dev/null | grep -cE ":2380[1-4]|:2381[0-3]")
    [ "$n" -eq 0 ] && break
    sleep 2
  done
  python3 "$H/alter_probe_kill.py" --binary "$bin" --cycles 10 --seed-rows 3000 \
    --kill --out "$out" > "$log" 2>&1
  echo "$tag run=$i rc=$? $(grep '^SUMMARY' "$log" | tail -1)" >> "$ROOT/alterctl-cc3.log"
}
for i in 1 2 3; do run fix "$ROOT/esuyo-debug" "$i"; done
for i in 1 2 3; do run main "$ROOT/esuyo-main3" "$i"; done
echo "ALTERCTL_DONE $(date -u +%FT%TZ)" >> "$ROOT/alterctl-cc3.log"
touch "$ROOT/alterctl-cc3.done"
