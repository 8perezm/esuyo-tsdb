#!/bin/bash
# Leader README step 4 on a pristine scratch tree (dev-02)
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd ~/bench/wt-review-b0-srv || exit 9
mkdir -p ~/bench/review-b0-evidence
cp src/sql/exec.rs ~/bench/review-b0-evidence/exec-pristine.rs
echo "=== inventory ==="
python3 tools/restructure/split_rs.py inventory --source src/sql/exec.rs --module-path crate::sql::exec > ~/bench/review-b0-evidence/exec-inventory.json 2> ~/bench/review-b0-evidence/exec-inventory-count.txt
cat ~/bench/review-b0-evidence/exec-inventory-count.txt
echo "=== split ==="
/usr/bin/time -f 'split_wall=%e' python3 tools/restructure/split_rs.py split --source src/sql/exec.rs --map tools/restructure/maps/exec.toml --module-path crate::sql::exec 2>&1 | tee ~/bench/review-b0-evidence/exec-split.log
echo "split_rc=${PIPESTATUS[0]}"
echo "=== negative-control ==="
python3 tools/restructure/split_rs.py negative-control --before ~/bench/review-b0-evidence/exec-pristine.rs --manifest src/sql/exec/.split-manifest.json --after-dir src/sql/exec 2>&1 | tee ~/bench/review-b0-evidence/exec-negative-control.log
echo "negctl_rc=${PIPESTATUS[0]}"
echo "=== files ==="
find src/sql/exec -name '*.rs' | wc -l
