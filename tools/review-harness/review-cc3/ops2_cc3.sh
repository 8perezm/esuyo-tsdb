#!/bin/bash
# dev-03 remaining ops checks for review-cc3, ports 23800-23849 only.
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PYTHONPATH="$HOME/bench/pyclient:$ROOT/harness/onc1:$ROOT/harness/cc2"
BIN="$ROOT/esuyo-debug"
H="$ROOT/harness"
cd "$ROOT"
echo "OPS2_START $(date -u +%FT%TZ)" > "$ROOT/ops2-cc3.log"

# Copy the review-cc2 extras + snapshot probes as run copies (no product edits).
mkdir -p "$H/cc2" "$H/snap2"
cp "$ROOT/src/tools/review-harness/review-cc2/extras_probe.py" "$H/cc2/extras_probe.py"
cp "$ROOT/src/tools/review-harness/review-cc2/f3_probe.py" "$H/cc2/f3_probe.py"
cp "$ROOT/src/scripts/review_compress2/snapshot_probe.py" "$H/snap2/snapshot_probe.py"
cp "$ROOT/src/scripts/review_compress2/chaos_util.py" "$H/snap2/chaos_util.py"
sed -i 's/f.PB, f.RB = 23836, 23839/f.PB, f.RB = 23801, 23810/' "$H/cc2/extras_probe.py"
sed -i 's/22890 + n/23831 + n/; s/22893 + n/23836 + n/' "$H/snap2/snapshot_probe.py"
python3 -m py_compile "$H/cc2/extras_probe.py" "$H/snap2/snapshot_probe.py" || echo "PYCOMPILE_FAIL"

python3 "$H/cc2/extras_probe.py" --binary "$BIN" --out "$ROOT/ops2-extras" \
  > "$ROOT/ops2-extras.log" 2>&1
echo "EXTRAS rc=$? $(grep '^RESULT' "$ROOT/ops2-extras.log" | tail -1)" >> "$ROOT/ops2-cc3.log"

python3 "$H/snap2/snapshot_probe.py" --binary "$BIN" --out "$ROOT/ops2-snapshot" \
  > "$ROOT/ops2-snapshot.log" 2>&1
echo "SNAPSHOT rc=$? $(grep -E 'RESULT|conver|PASS|FAIL|identical' "$ROOT/ops2-snapshot.log" | tail -2)" >> "$ROOT/ops2-cc3.log"

echo "OPS2_DONE $(date -u +%FT%TZ)" >> "$ROOT/ops2-cc3.log"
touch "$ROOT/ops2-cc3.done"
