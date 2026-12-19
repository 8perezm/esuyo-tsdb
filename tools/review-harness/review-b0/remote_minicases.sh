#!/bin/bash
# Build the minicase trees and run cargo proofs on each.
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6

EV=~/bench/review-b0-evidence
BASE=$EV/minicase3
WORK=$EV/cases3
mkdir -p "$WORK"
cp -a ~/bench/wt-review-b0-srv/tools/review-harness/review-b0/minicase "$BASE"
cp -a ~/bench/wt-review-b0-srv/tools/restructure/split_rs.py "$EV/split_rs.py"
cp -a ~/bench/wt-review-b0-srv/tools/review-harness/review-b0/make_cases.py "$EV/make_cases.py"
python3 "$EV/make_cases.py" "$BASE" "$WORK" "$EV/split_rs.py" > "$EV/make-cases.log" 2>&1
echo "make_cases_rc=$?  $(tail -1 "$EV/make-cases.log" | cut -c1-120)"
for c in case_pristine case_M0_baseline case_M1_cfg_move case_M2_macro_swap case_M3_method_swap case_M4_peek_swap_untested; do
  cd "$WORK/$c" || continue
  export CARGO_TARGET_DIR="$WORK/$c/target"
  echo "-- $c at $(pwd) --"
  echo "=== $c ==="
  flock -s -w 3600 ~/bench/bench.lock timeout 300 cargo check --all-features > "$EV/mini-$c-allfeat.log" 2>&1
  echo "  allfeat_rc=$? $(grep -c '^error' "$EV/mini-$c-allfeat.log") errors"
  flock -s -w 3600 ~/bench/bench.lock timeout 300 cargo check > "$EV/mini-$c-default.log" 2>&1
  echo "  default_rc=$? $(grep -c '^error' "$EV/mini-$c-default.log") errors"
  flock -s -w 3600 ~/bench/bench.lock timeout 300 cargo test --all-features -- --list > "$EV/mini-$c-list.log" 2>&1
  echo "  list_rc=$? tests=$(grep -c ': test$' "$EV/mini-$c-list.log")"
  flock -s -w 3600 ~/bench/bench.lock timeout 300 cargo test --all-features > "$EV/mini-$c-test.log" 2>&1
  echo "  test_rc=$? result=$(grep 'test result' "$EV/mini-$c-test.log" | tail -1)"
done
echo MINICASES_DONE
