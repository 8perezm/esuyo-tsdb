#!/bin/bash
# Round-2 server chain: fmt+clippy gates, fuzz build + 20-min runs per
# target (parallel binaries), then full test suite twice. Sequential
# cargo invocations only (one cargo process at a time). Logs/markers
# under ~/bench/wt-review-wirefuzz2-srv/wf2-gates/.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6 CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
ROOT="$HOME/bench/wt-review-wirefuzz2-srv/src"
OUT="$HOME/bench/wt-review-wirefuzz2-srv/wf2-gates"
mkdir -p "$OUT"
cd "$ROOT" || exit 1
{
  echo "START $(date -Is)"
  cargo fmt --check; echo "FMT_EXIT:$?"
  timeout 2400 cargo clippy --all-features --all-targets -- -D warnings
  echo "CLIPPY_EXIT:$? $(date -Is)"
} > "$OUT/fmt-clippy.log" 2>&1

cd "$ROOT/fuzz" || exit 1
CARGO_TARGET_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target" \
RUSTFLAGS="-Zsanitizer=address" \
timeout 2400 cargo +nightly build -Zbuild-std --release \
  --target x86_64-unknown-linux-gnu > "$OUT/fuzz-build.log" 2>&1
echo "FUZZ_BUILD_EXIT:$? $(date -Is)" >> "$OUT/fuzz-build.log"

BIN_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target/x86_64-unknown-linux-gnu/release"
export ASAN_OPTIONS="detect_leaks=0:abort_on_error=1"
for t in sql_parser pgwire_decoder repl_frame_decoder wal_record_decoder; do
  if [ -x "$BIN_DIR/$t" ]; then
    mkdir -p "$OUT/corpus/$t" "$OUT/crashes/$t"
    printf 'SELECT 1;' > "$OUT/corpus/$t/seed1"
    printf 'CREATE TABLE t (x LONG); INSERT INTO t VALUES (1); SELECT * FROM t;' > "$OUT/corpus/$t/seed2"
    printf 'Q\x00\x00\x00\x0eSELECT 1\x00' > "$OUT/corpus/$t/seed3"
    setsid timeout 1500 "$BIN_DIR/$t" -max_total_time=1200 -timeout=25 \
      -rss_limit_mb=2048 -max_len=65536 -print_final_stats=1 \
      -artifact_prefix="$OUT/crashes/$t/" \
      "$OUT/corpus/$t" > "$OUT/fuzz-$t.log" 2>&1 &
    echo "$t pid=$!"
  else
    echo "MISSING $t" >> "$OUT/fuzz-$t.log"
  fi
done
wait
echo "FUZZ_RUNS_DONE $(date -Is)" > "$OUT/fuzz.done"

cd "$ROOT" || exit 1
timeout 3600 cargo test --all-features --no-fail-fast > "$OUT/test1.log" 2>&1
echo "TEST1_EXIT:$? $(date -Is)" >> "$OUT/test1.log"
find "$HOME/bench/wt-review-wirefuzz2-srv/target/debug/build/esuyo-tsdb" \
  -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
timeout 3600 cargo test --all-features --no-fail-fast > "$OUT/test2.log" 2>&1
echo "TEST2_EXIT:$? $(date -Is)" >> "$OUT/test2.log"
find "$HOME/bench/wt-review-wirefuzz2-srv/target/debug/build/esuyo-tsdb" \
  -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
echo DONE > "$OUT/chain.done"
