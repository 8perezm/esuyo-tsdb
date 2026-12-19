#!/bin/bash
# 3 alternations old vs new speed A/B, every measurement under ~/bench/run/quiet.
set -u
D="$HOME/bench/wt-review-perf8"
B="$D/scripts/review_perf8"
OLD="$HOME/bench/review-int14/esuyo-server"
NEW="$D/esuyo-server-branch-rel"
export PYTHONPATH="$HOME/bench/pyclient"
mkdir -p /dev/shm/perf8-speed "$D/logs"
log() { echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] $*" >> "$D/logs/speed-ab-driver.log"; }

one() {
  label="$1"; bin="$2"
  log "START $label $(basename "$bin")"
  ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" python3 -u "$B/unique_write_bench.py" \
      --bin "$bin" --work /dev/shm/perf8-speed --label "$label" \
      --rows 5000000 --inserts 100000 --port 28731 > "$D/logs/speed-$label-uq.out" 2>&1
  echo "uq rc=$?" >> "$D/logs/speed-ab-driver.log"
  for case in copy1m copyuq; do
    ~/bench/run/quiet env PYTHONPATH="$PYTHONPATH" python3 -u "$B/raft_copy_bench.py" \
        "$bin" "$case" "$label" > "$D/logs/speed-$label-$case.out" 2>&1
    echo "$case rc=$?" >> "$D/logs/speed-ab-driver.log"
  done
  log "END $label"
}

for i in 1 2 3; do
  one "old$i" "$OLD"
  one "new$i" "$NEW"
done
log SPEED_AB_DONE
