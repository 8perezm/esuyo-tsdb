#!/bin/bash
# Fuzz build attempt 3: ASan via RUSTFLAGS + zig-cc translating wrapper
# (ccasan.sh as cc/c++ on PATH and CC/CXX), no cargo --target, then
# 20-min parallel runs per target.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CARGO_BUILD_JOBS=6 CARGO_INCREMENTAL=0
ROOT="$HOME/bench/wt-review-wirefuzz2-srv/src"
OUT="$HOME/bench/wt-review-wirefuzz2-srv/wf2-gates"
WRAP="$HOME/bench/wt-review-wirefuzz2-srv/ccwrapdir"
mkdir -p "$OUT" "$WRAP"
cp "$HOME/bench/wt-review-wirefuzz2-srv/ccasan.sh" "$WRAP/cc"
cp "$HOME/bench/wt-review-wirefuzz2-srv/ccasan.sh" "$WRAP/c++"
chmod +x "$WRAP/cc" "$WRAP/c++"
cd "$ROOT/fuzz" || exit 1
PATH="$WRAP:$PATH" CC="$WRAP/cc" CXX="$WRAP/c++" \
CARGO_TARGET_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target3" \
RUSTFLAGS="-Zsanitizer=address" \
timeout 2400 cargo +nightly build -Zbuild-std --release \
  --target x86_64-unknown-linux-gnu \
> "$OUT/fuzz3-build.log" 2>&1
echo "FUZZ3_BUILD_EXIT:$? $(date -Is)" >> "$OUT/fuzz3-build.log"

BIN_DIR="$HOME/bench/wt-review-wirefuzz2-srv/fuzz-target3/x86_64-unknown-linux-gnu/release"
export ASAN_OPTIONS="detect_leaks=0:abort_on_error=1"
for t in sql_parser pgwire_decoder repl_frame_decoder wal_record_decoder; do
  if [ -x "$BIN_DIR/$t" ]; then
    mkdir -p "$OUT/corpus3/$t" "$OUT/crashes3/$t"
    printf 'SELECT 1;' > "$OUT/corpus3/$t/seed1"
    printf 'CREATE TABLE t (x LONG); INSERT INTO t VALUES (1); SELECT * FROM t;' > "$OUT/corpus3/$t/seed2"
    printf 'Q\x00\x00\x00\x0eSELECT 1\x00' > "$OUT/corpus3/$t/seed3"
    printf '\x05\x00\x00\x00\x00hi' > "$OUT/corpus3/$t/seed4"
    setsid timeout 1500 "$BIN_DIR/$t" -max_total_time=1200 -timeout=25 \
      -rss_limit_mb=2048 -max_len=65536 -print_final_stats=1 \
      -artifact_prefix="$OUT/crashes3/$t/" \
      "$OUT/corpus3/$t" > "$OUT/fuzz3-$t.log" 2>&1 &
    echo "$t pid=$!"
  else
    echo "MISSING $t" >> "$OUT/fuzz3-$t.log"
  fi
done
wait
echo "FUZZ3_DONE $(date -Is)" > "$OUT/fuzz3.done"
find "$OUT/crashes3" -type f > "$OUT/fuzz3-crashes.txt" 2>/dev/null || true
