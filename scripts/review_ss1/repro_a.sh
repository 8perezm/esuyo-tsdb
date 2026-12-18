#!/bin/bash
# review_ss1: reproduce slowcpu1 bug on pristine main, prove fix cures it,
# and negative-control by removing the flush in a scratch copy.
# Run on dev-03. All cargo wrapped in flock; env set by caller.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
B=~/bench
SRC=$B/wt-review-ss1-d3
PRIS=$B/review-ss1-pristine
NOF=$B/review-ss1-noflush
TGT=$HOME/bench/wt-review-ss1-d3/target
TPRIS=$HOME/bench/review-ss1-pristine-target
TNOF=$HOME/bench/review-ss1-noflush-target
LOG=$B/wt-review-ss1-d3/repro_a.log
cd "$SRC" || exit 1
: > "$LOG"

say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
cargo_cmd(){ flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo "$@"; }

# 1. Pristine main tree + the NEW regression test copied in (test-only change).
say "prepare pristine tree with new regression test"
mkdir -p "$PRIS"
cd "$PRIS"
tar -xzf "$B/pristine-main-7491fff.tgz" || exit 1
# The tarball may contain a top-level dir; find Cargo.toml.
if [ ! -f Cargo.toml ]; then
  D=$(find . -maxdepth 2 -name Cargo.toml -printf '%h\n' | head -1)
  [ -n "$D" ] && cd "$D" && PRIS=$(pwd)
fi
cp "$SRC/tests/transactions_repl.rs" tests/transactions_repl.rs
cp "$SRC/tests/update_replication.rs" tests/update_replication.rs
cp "$SRC/tests/transactions_repl.rs" /tmp/keep_txs.rs 2>/dev/null
say "build pristine tests in $PRIS"
export CARGO_TARGET_DIR=$TPRIS
cargo_cmd test --all-features --no-run -p esuyo-tsdb --test transactions_repl >> "$LOG" 2>&1
echo "PRIS_BUILD_RC=$?" | tee -a "$LOG"

# 2. Negative control: scratch copy of FIXED tree with the flush removed.
say "prepare noflush scratch copy (remove the F7 flush)"
rm -rf "$NOF"; mkdir -p "$NOF"
cd "$SRC" && tar -cf - --exclude=target . | (cd "$NOF" && tar -xf -)
python3 - <<'PY' >> "$LOG" 2>&1
import pathlib
p = pathlib.Path.home()/ 'bench/review-ss1-noflush/src/repl/apply.rs'
s = p.read_text()
block = '''            if !plan.updates.is_empty() {
                self.flush_replayed_symbols()?;
            }
'''
assert block in s, 'flush block not found'
p.write_text(s.replace(block, '', 1))
print('NOFLUSH_PATCHED')
PY
export CARGO_TARGET_DIR=$TNOF
cargo_cmd test --all-features --no-run -p esuyo-tsdb --test transactions_repl >> "$LOG" 2>&1
echo "NOF_BUILD_RC=$?" | tee -a "$LOG"

# 3. Run the oracle: 10 cycles each. The test asserts the follower `sym`
#    FILE contains ZZNEW before patch publish. Pristine / noflush MUST fail.
run_test(){ # label targetdir
  local label=$1 tgt=$2 wd=$3
  say "run $label x10"
  local pass=0 fail=0
  for i in $(seq 1 10); do
    export CARGO_TARGET_DIR=$tgt
    (cd "$wd" && flock -s -w 3600 ~/bench/bench.lock timeout 180 \
       cargo test --all-features -p esuyo-tsdb --test transactions_repl \
       tx_dml_update_new_symbol_flushed_before_patch_publish -- --exact --nocapture) \
       >> "$LOG" 2>&1
    if [ $? -eq 0 ]; then pass=$((pass+1)); else fail=$((fail+1)); fi
  done
  say "RESULT $label pass=$pass fail=$fail N=10"
}
run_test fixed    $TGT   "$SRC"
run_test pristine $TPRIS "$PRIS"
run_test noflush  $TNOF  "$NOF"
say "DONE repro_a"
