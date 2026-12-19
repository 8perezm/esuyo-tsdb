#!/bin/bash
# Final sequential laptop batch: clean re-runs, regression harnesses, speed.
set -u
B=$HOME/bench/wt-review-safety2; S=$B/src
export ESUYO_BIN=/dev/shm/review-safety2-target/release/esuyo-server
export PYTHONPATH="$HOME/bench/pyclient:$S/scripts/review_durability:$S/scripts/review_safety2:$HOME/bench/run/hr"
export PORT_OFF=0
LOG=$B/final_batch.log; SUM=$B/final_batch.summary
rm -f "$SUM" "$LOG" "$B/final_batch.done"
exec >"$LOG" 2>&1
echo "FINAL BATCH START $(date -u) bin=$ESUYO_BIN"
D=$S/scripts/review_durability; R=$S/scripts/review_safety2
SHIM=$HOME/bench/run/hr/shim.so
step() {
  name=$1; shift
  echo "=== $name $(date -u) ==="
  timeout 1800 "$@" 2>&1 | tail -80
  rc=${PIPESTATUS[0]}
  echo "$name rc=$rc $(date -u)" >> "$SUM"
  echo "=== done $name rc=$rc ==="
}
# 1. clean power-cut re-runs (no port competition)
for seed in 808 909; do
  step "power-$seed-monotonic" python3 "$R/powerloss_keep.py" --shim "$SHIM" \
     --work "$B/fp-$seed-monotonic" --cuts 180 --seed "$seed" --monotonic --prune-ok
  step "power-$seed-independent" python3 "$R/powerloss_keep.py" --shim "$SHIM" \
     --work "$B/fp-$seed-independent" --cuts 180 --seed "$seed" --prune-ok
done
# 2. fixed DROP power audit
step "drop-power-6262" python3 "$R/drop_audit.py" --mode power --work "$B/fd-6262" \
   --cuts 50 --seed 6262 --monotonic
step "drop-power-7373" python3 "$R/drop_audit.py" --mode power --work "$B/fd-7373" \
   --cuts 50 --seed 7373
# 3. old failing recon dirs
step "old-recon" python3 "$R/check_old_failures.py"
# 4. chunked UPDATE + replica
step "chunk-update" python3 "$R/chunk_audit.py" --work "$B/cu" --kind update \
   --nrows 1000000 --delays 0.005,0.02,0.05,0.1,0.25,0.5,1.0,2.0
step "chunk-replica" python3 "$R/chunk_audit.py" --work "$B/cr" --kind replica \
   --nrows 1000000 --delays 0.01,0.05,0.1,0.25,0.5,1.0
# 5. regression harnesses
step "kill9" python3 "$D/kill9.py" --work "$B/kill9" --kills-per-phase 12 --seed 4321 \
   --phases insert,copy,update,delete,alter,seal,vacuum,truncate,dropcreate
step "eio-leader-fsync" python3 "$D/eio.py" --shim "$SHIM" --work "$B/eio-f"
step "eio-leader-write" python3 "$D/eio.py" --shim "$SHIM" --work "$B/eio-w"
step "eio-replica" python3 "$D/eio.py" --shim "$SHIM" --work "$B/eio-r" --replica
step "bitrot" python3 "$D/bitrot.py" --work "$B/bitrot"
step "verify-smoke" python3 "$R/verify_smoke.py"
step "raft30" python3 "$D/raft_powerloss.py" --shim "$SHIM" --work "$B/raft30" --cuts 30 --seed 1234
# 6. speed (quiet, 3 alternations)
OLD=$HOME/bench/review-int14/esuyo-server
Q=$HOME/bench/run/quiet
for shape in execmany insert1 copy5m dropcycle; do
  for round in 1 2 3; do
    if [ $((round % 2)) -eq 1 ]; then order="old new"; else order="new old"; fi
    for side in $order; do
      if [ "$side" = old ]; then BINX=$OLD; else BINX=$ESUYO_BIN; fi
      tag="s2-$shape-r$round-$side"
      echo "SPEED $shape r$round $side $(date -u)" >> "$SUM"
      ESUYO_BIN=$BINX PYTHONPATH="$HOME/bench/pyclient" timeout 580 "$Q" \
         python3 "$R/speed_bench.py" "$shape" "$tag" 2>&1 | tail -3 >> "$SUM"
      echo "SPEED_RC=$? $(date -u)" >> "$SUM"
    done
  done
done
echo "FINAL BATCH END $(date -u)"
echo 1 > "$B/final_batch.done"
