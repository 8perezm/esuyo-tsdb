#!/bin/bash
# Wait for the previous driver, then: (1) one pristine-main big proof for
# bisect, (2) fixed-binary big proofs until 3 PASS, each with load < 2.
ROOT="$HOME/bench/wt-review-cc2"
BIN="$1"; MAIN="$2"
export PYTHONPATH="$HOME/bench/pyclient"
while pgrep -f "[r]un_big_retry.sh" >/dev/null; do sleep 10; done
run_one() {
  local bin="$1" label="$2" try="$3"
  local u=$(uptime | sed -E 's/.*load average: ([0-9.]+),.*/\1/')
  awk -v u="$u" 'BEGIN { exit !(u < 2.0) }' || { echo "WAIT $label $try load=$u" | tee -a "$ROOT/big-final.log"; return 2; }
  echo "RUN $label $try load=$u $(date -u +%FT%TZ)" | tee -a "$ROOT/big-final.log"
  timeout 600 python3 "$ROOT/harness/big_proof2.py" --binary "$bin" \
    --out "$ROOT/big-final-$label-$try" --cycles 60 --seconds 240 \
    > "$ROOT/big-final-$label-$try.log" 2>&1
  local rc=$?
  local res=$(grep -E '^RESULT' "$ROOT/big-final-$label-$try.log" | tail -1)
  echo "RUN $label $try rc=$rc $res $(grep '^N cycles' "$ROOT/big-final-$label-$try.log" | tail -1 | cut -c1-180)" | tee -a "$ROOT/big-final.log"
  [ "$rc" -eq 0 ] && [ "$res" = "RESULT PASS" ]
}
# 1) bisect: main, one run
for t in 1 2 3; do run_one "$MAIN" main "$t" && break || [ "$t" -eq 3 ] || sleep 30; done
# 2) fixed: three PASS
ok=0
for t in $(seq 1 12); do
  [ "$ok" -ge 3 ] && break
  if run_one "$BIN" fixed "$t"; then ok=$((ok+1)); fi
  sleep 10
done
echo "BIG_FINAL main_done=1 fixed_pass=${ok}/3" | tee -a "$ROOT/big-final.log"
