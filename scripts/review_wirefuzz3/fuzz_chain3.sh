#!/bin/bash
# Round-3 fuzz chain (server, zig-cc/ASan): build 4 targets then run in
# parallel. sql_parser runs 60 min, the others 21 min. All cargo wrapped in
# flock -s bench.lock; target dir on /dev/shm to avoid server SSD.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CARGO_BUILD_JOBS=6 CARGO_INCREMENTAL=0
ROOT="$HOME/bench/wt-review-wirefuzz3/src"
OUT="$HOME/bench/wt-review-wirefuzz3/wf3-fuzz"
WRAP="$HOME/bench/wt-review-wirefuzz3/ccwrapdir"
mkdir -p "$OUT" "$WRAP"
cp "$ROOT/scripts/review_wirefuzz2/ccasan.sh" "$WRAP/cc"
cp "$ROOT/scripts/review_wirefuzz2/ccasan.sh" "$WRAP/c++"
chmod +x "$WRAP/cc" "$WRAP/c++"
cd "$ROOT/fuzz" || exit 1
echo "FUZZ3_BUILD_START $(date -Is)" > "$OUT/status.log"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 env \
  PATH="$WRAP:$PATH" CC="$WRAP/cc" CXX="$WRAP/c++" \
  CARGO_TARGET_DIR=/dev/shm/wf3-fuzz-target \
  RUSTFLAGS="-Zsanitizer=address" \
  cargo +nightly build -Zbuild-std --release --target x86_64-unknown-linux-gnu \
  > "$OUT/build.log" 2>&1
echo "FUZZ3_BUILD_EXIT:$? $(date -Is)" >> "$OUT/status.log"
touch "$OUT/build.done"

BIN_DIR=/dev/shm/wf3-fuzz-target/x86_64-unknown-linux-gnu/release
export ASAN_OPTIONS="detect_leaks=0:abort_on_error=1"
for t in sql_parser pgwire_decoder repl_frame_decoder wal_record_decoder; do
  if [ -x "$BIN_DIR/$t" ]; then
    mkdir -p "$OUT/corpus/$t" "$OUT/crashes/$t"
    printf 'SELECT 1;' > "$OUT/corpus/$t/seed1"
    printf 'CREATE TABLE t (x LONG); INSERT INTO t VALUES (1); SELECT * FROM t;' > "$OUT/corpus/$t/seed2"
    printf 'Q\x00\x00\x00\x0eSELECT 1\x00' > "$OUT/corpus/$t/seed3"
    printf '\x05\x00\x00\x00\x00hi' > "$OUT/corpus/$t/seed4"
    if [ "$t" = sql_parser ]; then secs=3720; else secs=1320; fi
    setsid timeout $((secs+120)) "$BIN_DIR/$t" -max_total_time=$secs -timeout=25 \
      -rss_limit_mb=2048 -max_len=65536 -print_final_stats=1 \
      -artifact_prefix="$OUT/crashes/$t/" \
      "$OUT/corpus/$t" > "$OUT/run-$t.log" 2>&1 &
    echo "$t pid=$!" >> "$OUT/status.log"
  else
    echo "MISSING $t" >> "$OUT/status.log"
  fi
done
wait
echo "FUZZ3_DONE $(date -Is)" >> "$OUT/status.log"
find "$OUT/crashes" -type f > "$OUT/crashes.txt" 2>/dev/null || true
