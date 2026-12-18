#!/bin/bash
# review_ss1 negative control for change B: scratch tree where
# live_row_count() uses MAX instead of MIN, then run checker_b.py against it.
# A working checker MUST report findings (partial/gap/corrupt).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
B=~/bench
SRC=$B/wt-review-ss1-d3
BROKEN=$B/review-ss1-broken-b
TGT=$B/review-ss1-broken-b-target
LOG=$SRC/negctl_b.log
: > "$LOG"
say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
say "create max() scratch tree"
rm -rf "$BROKEN"; mkdir -p "$BROKEN"
(cd "$SRC" && tar -cf - --exclude=target --exclude='*.log' .) | (cd "$BROKEN" && tar -xf -)
python3 - <<'PY' >> "$LOG" 2>&1
import pathlib
p = pathlib.Path.home()/'bench/review-ss1-broken-b/src/partition.rs'
s = p.read_text()
old = 'min_rows = Some(min_rows.map_or(count, |m: usize| m.min(count)));'
new = 'min_rows = Some(min_rows.map_or(count, |m: usize| m.max(count)));'
# only replace inside live_row_count (first occurrence after its definition)
idx = s.index('pub(crate) fn live_row_count')
pos = s.index(old, idx)
s = s[:pos] + s[pos:].replace(old, new, 1)
p.write_text(s)
print('BROKEN_PATCHED max() at live_row_count')
PY
say "build broken release binary"
export CARGO_TARGET_DIR=$TGT
(cd "$BROKEN" && flock -s -w 3600 "$B/bench.lock" timeout 1800 \
  cargo build --release --locked --bin esuyo-server) >> "$LOG" 2>&1
echo "BROKEN_BUILD_RC=$?" | tee -a "$LOG"
BIN=$TGT/release/esuyo-server
if [ ! -x "$BIN" ]; then say "NO BROKEN BIN"; exit 2; fi
say "run checker against broken binary (expect findings)"
(cd "$SRC" && PYTHONPATH=$HOME/bench/pyclient timeout 300 python3 checker_b.py "$BIN" 23553 120 2) \
  >> "$LOG" 2>&1
echo "CHECKER_RC=$?" | tee -a "$LOG"
say "DONE negctl_b"
