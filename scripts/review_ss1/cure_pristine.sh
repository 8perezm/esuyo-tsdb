#!/bin/bash
# review_ss1: apply ONLY change A to the pristine 7491fff tree and show the
# reproduced test is cured. Scratch tree on dev-03 (test-only helper files
# already present in the pristine tree from repro_a.sh).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
B=~/bench
SRC=$B/wt-review-ss1-d3
P=$B/review-ss1-pristine
FIX=$B/review-ss1-pristine-fixed
T=$B/review-ss1-pristine-fixed-target
LOG=$SRC/cure_pristine.log
: > "$LOG"
say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
say "copy pristine -> fixed scratch"
rm -rf "$FIX"; mkdir -p "$FIX"
(cd "$P" && tar -cf - --exclude=target .) | (cd "$FIX" && tar -xf -)
python3 - <<'PY' >> "$LOG" 2>&1
import pathlib
p=pathlib.Path.home()/'bench/review-ss1-pristine-fixed/src/repl/apply.rs'
s=p.read_text()
anchor='            let mut updated_targets: Vec<(Date, Arc<UpdatedState>)> = Vec::new();'
assert s.count(anchor)==1, s.count(anchor)
block=('            // F7 ordering (slowcpu1): flush symbols before update patches\n'
       '            if !plan.updates.is_empty() {\n'
       '                self.flush_replayed_symbols()?;\n'
       '            }\n')
p.write_text(s.replace(anchor, block+anchor, 1))
print('PRISTINE_FIX_PATCHED')
PY
export CARGO_TARGET_DIR=$T
(cd "$FIX" && flock -s -w 3600 "$B/bench.lock" timeout 1200 \
  cargo test --all-features --no-run -p esuyo-tsdb --test transactions_repl) >> "$LOG" 2>&1
echo "FIX_BUILD_RC=$?" | tee -a "$LOG"
pass=0; fail=0
for i in $(seq 1 10); do
  (cd "$FIX" && flock -s -w 3600 "$B/bench.lock" timeout 180 \
    cargo test --all-features -p esuyo-tsdb --test transactions_repl \
    tx_dml_update_new_symbol_flushed_before_patch_publish -- --exact --nocapture) >> "$LOG" 2>&1
  if [ $? -eq 0 ]; then pass=$((pass+1)); else fail=$((fail+1)); fi
done
say "RESULT pristine+flush pass=$pass fail=$fail N=10"
say "DONE cure_pristine"
