#!/usr/bin/env bash
# Reproducible INSERT-under-DELETE p99 measurement (DELETE design §11/§19).
#
# Run on the Linux bench host (never on the laptop). Assumes the worktree
# has been copied to ~/bench/wt-delete-p99/src (tar, excluding .git/target)
# and uses a dedicated target dir. Builds and the batch timing run take
# flock -s; the matrix alternates baseline/during within each pair. An
# exclusive flock -x is reserved for a single short spot-check (see the
# commented example below), not for a whole batch.
#
#   ssh miguel@192.168.5.40
#   bash ~/bench/wt-delete-p99/src/scripts/delete_p99_bench.sh run1
#
# Env knobs (forwarded to the build/run) for A/B of the scan mitigation:
#   ESUYO_DELETE_NICE, ESUYO_DELETE_THREADS, ESUYO_DELETE_YIELD,
#   ESUYO_DELETE_GENTLE_THREADS, ESUYO_DELETE_GENTLE=0 (force fast pool)
set -euo pipefail

LABEL="${1:-run1}"
SRC="$HOME/bench/wt-delete-p99/src"
export CARGO_TARGET_DIR="$HOME/bench/wt-delete-p99/target"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_BUILD_JOBS=4
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
LOCK="$HOME/bench/bench.lock"

cd "$SRC"
echo "=== build ($LABEL) ==="
flock -s -w 1800 "$LOCK" timeout 1700 \
  cargo build --release --example delete_p99_bench

BIN="$CARGO_TARGET_DIR/release/examples/delete_p99_bench"
# Curated matrix: every dimension is covered without a full cross product
# (which would reseed hundreds of millions of rows on a shared host).
ARGS=(--rows 5000000 --inserts 600 --pairs 2 --batch 100
      --modes standalone,manual,raft3
      --cases 1:few:open,1:small:open,1:large:open,1:large:closed,1:large:compressed,100:few:open,100:large:open,100:large:compressed,100:whole:open)

OUT="$HOME/bench/wt-delete-p99/del-p99-${LABEL}.out"
echo "=== timing ($LABEL) -> $OUT ==="
# The matrix is a batch: per the bench rules, flock -x is reserved for a
# single short timing run, not a whole batch. Run the batch under -s with
# baseline/during alternated inside each pair. For a clean exclusive-lock
# spot check of one case, run e.g.:
#   flock -x -w 1800 "$LOCK" timeout 300 "$BIN" --rows 5000000 \
#       --inserts 600 --pairs 1 --modes standalone --cases 1:large:open
flock -s -w 1800 "$LOCK" timeout 1500 "$BIN" "${ARGS[@]}" | tee "$OUT"
echo "=== done ($LABEL): $OUT ==="
