#!/bin/bash
# Produce a REAL healed data dir (kept recon), then tamper + verify-data.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient:$HOME/bench/wt-review-powerloss4-srv/src/scripts/review_durability"
export PORT_OFF=250
export ESUYO_BIN="$HOME/bench/wt-review-powerloss4-srv/target/debug/esuyo-server"
D="$HOME/bench/wt-review-powerloss4-srv/src/scripts/review_powerloss5"
RUNS="$HOME/bench/wt-review-powerloss4-srv/runs"
mkdir -p "$RUNS"
cd "$D" || exit 2
python3 make_keep_harness.py
WORK="$RUNS/healkeep"
rm -rf "$WORK"
echo "=== heal keep harness $(date -u) ==="
timeout 900 python3 raft_powerloss_keep.py --shim "$D/../review_durability/shim.so" --work "$WORK" --seed 1234 --cuts 30 > "$RUNS/healkeep.log" 2>&1
echo "KEEP_HARNESS_RC=$?"
echo "--- heal lines ---"
grep -E "startup heal:|heal_truncated=True|oracle total|FAILURES:" "$RUNS/healkeep.log" | head -25
PICK=""
for d in "$WORK"/KEEP-recon*; do
  [ -d "$d" ] || continue
  for n in n1 n2 n3; do
    if [ -f "$d/$n/wal/.healproof" ]; then PICK="$d/$n"; break 2; fi
  done
done
echo "PICK=$PICK"
if [ -z "$PICK" ]; then echo "NO_HEALED_DIR_FOUND"; exit 3; fi
cd "$D" || exit 2
python3 heal_tamper.py "$PICK" "$RUNS/healkeep.log"
echo "HEAL_TAMPER_RC=$?"
