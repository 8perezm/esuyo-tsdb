#!/bin/bash
# dev-03 replication/ops checks for review-cc3, ports 23801-23849 only.
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PYTHONPATH="$HOME/bench/pyclient:$ROOT/harness/onc1"
BIN="$ROOT/esuyo-debug"
H="$ROOT/harness"
cd "$ROOT"
echo "OPS_START $(date -u +%FT%TZ)" > "$ROOT/ops-cc3.log"

for base in 23801 23811 23821; do
  python3 "$H/onc1/rollback_dict.py" --binary "$BIN" --base-port "$base" \
    --out "$ROOT/ops-rb-$base" > "$ROOT/ops-rb-$base.log" 2>&1
  echo "ROLLBACK_DICT base=$base rc=$? $(grep -E '^RB_DICT' "$ROOT/ops-rb-$base.log" | tail -1)" >> "$ROOT/ops-cc3.log"
done

for base in 23801 23811 23821; do
  python3 "$H/onc1/repl.py" --binary "$BIN" --base-port "$base" --cycles 12 \
    --out "$ROOT/ops-repl-$base" > "$ROOT/ops-repl-$base.log" 2>&1
  echo "REPL base=$base rc=$? $(grep -E '^RESULT|EXAMINED' "$ROOT/ops-repl-$base.log" | tail -1)" >> "$ROOT/ops-cc3.log"
done

python3 "$H/alter_probe_kill.py" --binary "$BIN" --cycles 10 --seed-rows 3000 --kill \
  --out "$ROOT/ops-alter" > "$ROOT/ops-alter.log" 2>&1
echo "ALTER_KILL rc=$? $(grep -E 'SUMMARY|RESULT' "$ROOT/ops-alter.log" | tail -1)" >> "$ROOT/ops-cc3.log"
echo "OPS_DONE $(date -u +%FT%TZ)" >> "$ROOT/ops-cc3.log"
touch "$ROOT/ops-cc3.done"
