#!/bin/bash
# Step 6: follow tools/restructure/README.md end-to-end on a fresh pristine tree,
# then test "file changed since map was written".
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
EV=~/bench/review-b0-evidence
R=~/bench/wt-review-b0-ready
if [ ! -d "$R" ]; then cp -a ~/bench/wt-review-b0-pristine2 "$R"; fi
cd "$R" || exit 9
T=tools/restructure/split_rs.py
M=tools/restructure/maps/exec.toml
echo "=== README step 2: inventory ==="
python3 $T inventory --source src/sql/exec.rs --module-path crate::sql::exec > $EV/ready-inventory.json 2> $EV/ready-inventory-count.txt
cat $EV/ready-inventory-count.txt
echo "=== README step 3/4: split (timed) ==="
/usr/bin/time -f 'split_wall=%e' python3 $T split --source src/sql/exec.rs --map $M --module-path crate::sql::exec 2>&1 | tee $EV/ready-split.log
echo "=== README step 5: negative control ==="
python3 $T negative-control --before $EV/exec-pristine.rs --manifest src/sql/exec/.split-manifest.json --after-dir src/sql/exec 2>&1 | tail -4
echo "=== README step 6: cargo check + test-list (timed) ==="
/usr/bin/time -f 'check_wall=%e' bash -c 'flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo check --all-features --all-targets' > $EV/ready-check.log 2>&1
echo "check_rc=$? $(tail -1 $EV/ready-check.log | cut -c1-120)"
/usr/bin/time -f 'list_wall=%e' bash -c 'flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo test --all-features -- --list' > $EV/ready-list.log 2>&1
echo "list_rc=$? tests=$(grep -c ': test' $EV/ready-list.log)"
echo "=== changed-file test (fresh second tree) ==="
C=~/bench/wt-review-b0-change
if [ ! -d "$C" ]; then cp -a ~/bench/wt-review-b0-pristine2 "$C"; fi
cd "$C" || exit 9
python3 - <<'PY'
from pathlib import Path
p=Path('src/sql/exec.rs'); t=p.read_text()
t += '\npub fn b0_review_new_item() -> u32 { 42 }\n'
t = t.replace('pub fn finalize_agg(', 'pub fn finalize_agg_renamed(', 1)
p.write_text(t)
print('changed: added b0_review_new_item, renamed finalize_agg -> finalize_agg_renamed')
PY
python3 $T inventory --source src/sql/exec.rs --module-path crate::sql::exec > $EV/change-inventory.json 2> $EV/change-inventory-count.txt
cat $EV/change-inventory-count.txt
echo "-- new/old names in inventory --"
grep -c '"b0_review_new_item"' $EV/change-inventory.json; grep -c '"finalize_agg_renamed"' $EV/change-inventory.json; grep -c '"finalize_agg"' $EV/change-inventory.json
python3 $T split --source src/sql/exec.rs --map $M --module-path crate::sql::exec > $EV/change-split.log 2>&1
echo "change split rc=$? $(grep LINE-MULTISET $EV/change-split.log)"
echo "-- unmapped list contains new names --"
grep -o 'fn:b0_review_new_item[^"]*' $EV/change-split.log | head -3
grep -o 'fn:finalize_agg_renamed[^"]*' $EV/change-split.log | head -3
echo "-- names present in output --"
grep -rl 'b0_review_new_item' src/sql/exec --include='*.rs' | head -3
grep -rl 'finalize_agg_renamed' src/sql/exec --include='*.rs' | head -3
echo READINESS_DONE
