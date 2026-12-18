#!/bin/bash
# review-cc2 gates on dev-02: fmt, clippy -D warnings, targeted x3.
set -u
ROOT="$HOME/bench/wt-review-cc2-srv"
SRC="$ROOT/src"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$SRC" || exit 2
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 300 cargo fmt --check > "$ROOT/fmt.log" 2>&1
echo "FMT_RC=$?" | tee "$ROOT/gates-summary.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo clippy --all-features --all-targets -- -D warnings > "$ROOT/clippy.log" 2>&1
echo "CLIPPY_RC=$? $(tail -1 "$ROOT/clippy.log")" | tee -a "$ROOT/gates-summary.log"
for r in 1 2 3; do
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1200 cargo test --all-features \
    --test constraints --test transactions_repl --test transactions_pg \
    --test compression_sql --test keyed_replication --test raft_cluster --test schema_alter \
    > "$ROOT/targeted-$r.log" 2>&1
  rc=$?
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --lib explicit_tx \
    > "$ROOT/targeted-lib-$r.log" 2>&1
  lrc=$?
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --lib compress \
    > "$ROOT/targeted-compress-lib-$r.log" 2>&1
  crc=$?
  echo "TARGETED round=$r rc=$rc lib_rc=$lib compress_lib_rc=$crc \
int=$(grep -h '^test result: ok' "$ROOT/targeted-$r.log" | awk '{s+=$4} END{print s+0}') \
intfail=$(grep -h '^test result: FAILED' "$ROOT/targeted-$r.log" | awk '{s+=$4} END{print s+0}') \
libok=$(grep '^test result: ok' "$ROOT/targeted-lib-$r.log" | tail -1) \
compressok=$(grep '^test result: ok' "$ROOT/targeted-compress-lib-$r.log" | tail -1)" \
    | tee -a "$ROOT/gates-summary.log"
done
echo "GATES_DONE=1" | tee -a "$ROOT/gates-summary.log"
