#!/bin/bash
# Run up to N successful 60-cycle big proofs; wait for load < 2 before each,
# retry aborted runs.  Also usable with the pristine-main binary for bisect.
ROOT="$HOME/bench/wt-review-cc2"
BIN="$1"; LABEL="$2"; WANT="${3:-3}"
export PYTHONPATH="$HOME/bench/pyclient"
ok=0; try=0
while [ "$ok" -lt "$WANT" ] && [ "$try" -lt 8 ]; do
  try=$((try+1))
  u=$(uptime | sed -E 's/.*load average: ([0-9.]+),.*/\1/')
  if ! awk -v u="$u" 'BEGIN { exit !(u < 2.0) }'; then
    echo "WAIT try=$try load=$u" | tee -a "$ROOT/big-$LABEL-driver.log"; sleep 60; continue
  fi
  echo "RUN $LABEL try=$try load=$u $(date -u +%FT%TZ)" | tee -a "$ROOT/big-$LABEL-driver.log"
  timeout 600 python3 "$ROOT/harness/big_proof2.py" --binary "$BIN" \
    --out "$ROOT/big-$LABEL-$try" --cycles 60 --seconds 240 \
    > "$ROOT/big-$LABEL-$try.log" 2>&1
  rc=$?
  res=$(grep -E '^RESULT' "$ROOT/big-$LABEL-$try.log" | tail -1)
  echo "RUN $LABEL try=$try rc=$rc $res" | tee -a "$ROOT/big-$LABEL-driver.log"
  if [ "$rc" -eq 0 ] && [ "$res" = "RESULT PASS" ]; then ok=$((ok+1)); fi
  sleep 5
done
echo "BIG_${LABEL}_SUCCESS=${ok}/${WANT} tries=${try}" | tee -a "$ROOT/big-$LABEL-driver.log"
