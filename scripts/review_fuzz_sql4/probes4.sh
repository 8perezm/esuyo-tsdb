#!/bin/bash
# F-1 matrix + NaN comparison probes against a shared esuyo server on 20213.
D="$HOME/bench/wt-review-fuzz-sql4-srv"
S="$D/src/scripts/review_fuzz_sql4"
BIN="$D/src/target/release/esuyo-server"
export PYTHONPATH="$HOME/bench/pyclient:$D/src/scripts"
nohup timeout 2400 "$BIN" --data-dir :memory: --listen 127.0.0.1:20213 \
  --auth trust --user esuyo > "$D/es-probes.log" 2>&1 &
EPID=$!
echo "$EPID" > "$D/es-probes.pid"
for i in $(seq 1 100); do
  if "$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin/pg_isready" -h 127.0.0.1 -p 20213 >/dev/null 2>&1; then break; fi
  # esuyo does not answer pg_isready reliably; just sleep a little
  sleep 0.2
done
sleep 2
echo "MATRIX_START $(date -u)"
timeout 1800 python3 "$S/matrix4.py" --n 4200 --seed 20261216 --out "$D/matrix4.json" > "$D/matrix4.log" 2>&1
echo "MATRIX_RC=$? $(date -u)"
tail -8 "$D/matrix4.log"
echo "NAN_START $(date -u)"
timeout 600 python3 "$S/nan4.py" --out "$D/nan4.json" > "$D/nan4.log" 2>&1
echo "NAN_RC=$? $(date -u)"
cat "$D/nan4.log"
kill "$EPID" 2>/dev/null
wait "$EPID" 2>/dev/null
echo "PROBES4_DONE $(date -u)"
