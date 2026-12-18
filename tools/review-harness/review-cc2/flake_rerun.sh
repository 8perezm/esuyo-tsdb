#!/bin/bash
# rerun a load-sensitive test 10x alone on a given source tree, log real counts
SRC="$1"; TESTNAME="$2"; TESTBIN="$3"; LABEL="$4"; OUT="$5"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=1
cd "$SRC" || exit 2
pass=0; fail=0
for i in $(seq 1 10); do
  line=$(flock -s -w 3600 "$HOME/bench/bench.lock" timeout 200 \
    cargo test --all-features --test "$TESTBIN" "$TESTNAME" 2>&1 \
    | grep '^test result:' | head -1)
  echo "$LABEL run=$i $line" | tee -a "$OUT"
  case "$line" in
    *"0 failed"*) pass=$((pass+1));;
    *) fail=$((fail+1));;
  esac
done
echo "$LABEL TOTAL pass=$pass fail=$fail" | tee -a "$OUT"
