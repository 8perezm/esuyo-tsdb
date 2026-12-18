#!/bin/bash
# dev-03 correctness probes for review-cc3.
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PYTHONPATH="$HOME/bench/pyclient"
BIN="$ROOT/esuyo-debug"
cd "$ROOT"
echo "PROBES_START $(date -u +%FT%TZ)" > "$ROOT/probes-cc3.log"
python3 diff_cc3.py --binary "$BIN" --out "$ROOT/ev-diff" --iters 40 --seed 20261218 \
  > "$ROOT/ev-diff.log" 2>&1
echo "DIFF rc=$? $(grep '^RESULT' "$ROOT/ev-diff.log" | tail -1)" >> "$ROOT/probes-cc3.log"
python3 diff_cc3.py --binary "$BIN" --out "$ROOT/ev-diff-negco" --iters 10 --seed 991 \
  --negco > "$ROOT/ev-diff-negco.log" 2>&1
echo "DIFF_NEGCO rc=$? $(grep '^RESULT' "$ROOT/ev-diff-negco.log" | tail -1)" >> "$ROOT/probes-cc3.log"
python3 twin_probe.py --binary "$BIN" --out "$ROOT/ev-twin" --iters 12 --seed 777 \
  > "$ROOT/ev-twin.log" 2>&1
echo "TWIN rc=$? $(grep '^RESULT' "$ROOT/ev-twin.log" | tail -1)" >> "$ROOT/probes-cc3.log"
echo "PROBES_DONE $(date -u +%FT%TZ)" >> "$ROOT/probes-cc3.log"
touch "$ROOT/probes-cc3.done"
