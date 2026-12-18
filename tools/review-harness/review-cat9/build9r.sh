#!/bin/bash
# reviewer cat9: build both release binaries with identical env.
# usage: build9r.sh <srcdir> <outbin> <log>
set -u
SRC="$1"; OUT="$2"; LOG="$3"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/cat9rev-target
cd "$SRC" || exit 99
find "$SRC/src" "$SRC/tests" -name '*.rs' -exec touch {} + 2>/dev/null
touch "$SRC/Cargo.toml" "$SRC/Cargo.lock" 2>/dev/null
echo "BUILD $SRC -> $OUT $(date -u)"
flock -s -w 7200 ~/bench/bench.lock timeout 5400 cargo build --release --bin esuyo-server > "$LOG" 2>&1
RC=$?
tail -3 "$LOG"
echo "build rc=$RC $(date -u)"
if [ $RC -eq 0 ]; then cp /dev/shm/cat9rev-target/release/esuyo-server "$OUT"; md5sum "$OUT"; ls -l "$OUT"; fi
exit $RC
