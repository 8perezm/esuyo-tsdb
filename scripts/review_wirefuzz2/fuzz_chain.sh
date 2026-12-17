#!/bin/bash
# Fuzz build (retry, corrected) + 20-min runs per target, parallel.
# Fixes vs first attempt: no cargo --target (host triple only; the cc
# wrapper rejects Rust triples) and CC/CXX unset for the libFuzzer
# C++ build. Waits for the main gates chain to finish first so only
# one cargo process of ours runs at a time.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CARGO_BUILD_JOBS=6 CARGO_INCREMENTAL=0
ROOT="$HOME/bench/wt-review-wirefuzz2-srv/src"
OUT="$HOME/bench/wt-review-wirefuzz2-srv/wf2-gates"
mkdir -p "$OUT"
until [ -f "$OUT/chain.done" ]; do sleep 30; done
cd "$ROOT/fuzz" || exit 1
env -u CC -u CXX \
  CARGO_TARGET_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target2" \
  RUSTFLAGS="-Zsanitizer=address" \
  timeout 2400 cargo +nightly build -Zbuild-std --release \
  > "$OUT/fuzz2-build.log" 2>&1
echo "FUZZ2_BUILD_EXIT:$? $(date -Is)" >> "$OUT/fuzz2-build.log"

BIN_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target2/release"
export ASAN_OPTIONS="detect_leaks=0:abort_on_error=1"
for t in sql_parser pgwire_decoder repl_frame_decoder wal_record_decoder; do
  if [ -x "$BIN_DIR/$t" ]; then
    mkdir -p "$OUT/corpus2/$t" "$OUT/crashes2/$t"
    printf 'SELECT 1;' > "$OUT/corpus2/$t/seed1"
    printf 'CREATE TABLE t (x LONG); INSERT INTO t VALUES (1); SELECT * FROM t;' > "$OUT/corpus2/$t/seed2"
    printf 'Q\x00\x00\x00\x0eSELECT 1\x00' > "$OUT/corpus2/$t/seed3"
    printf '\x05\x00\x00\x00\x00hi' > "$OUT/corpus2/$t/seed4"
    setsid timeout 1500 "$BIN_DIR/$t" -max_total_time=1200 -timeout=25 \
      -rss_limit_mb=2048 -max_len=65536 -print_final_stats=1 \
      -artifact_prefix="$OUT/crashes2/$t/" \
      "$OUT/corpus2/$t" > "$OUT/fuzz2-$t.log" 2>&1 &
    echo "$t pid=$!"
  else
    echo "MISSING $t" >> "$OUT/fuzz2-$t.log"
  fi
done
wait
echo "FUZZ2_DONE $(date -Is)" > "$OUT/fuzz2.done"
find "$OUT/crashes2" -type f | head -50 > "$OUT/fuzz2-crashes.txt" 2>/dev/null || true
