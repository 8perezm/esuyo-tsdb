#!/bin/bash
# fmt + clippy -D warnings + targeted suites x3 (server, one cargo at a time).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$HOME/bench/wt-review-powerloss4-srv/target"
cd "$HOME/bench/wt-review-powerloss4-srv/src" || exit 2
G="$HOME/bench/wt-review-powerloss4-srv"
cleanup() { find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true; }
cargo_cmd() { flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 "$@"; }
{
echo "=== fmt $(date -u) ==="
cargo_cmd cargo fmt --all -- --check; echo "FMT_RC=$?"
echo "=== clippy $(date -u) ==="
cargo_cmd cargo clippy --all-features --all-targets -- -D warnings; echo "CLIPPY_RC=$?"
T="raft_cluster repl_apply repl_wal snapshot_two_phase delete_crash transactions_repl"
for i in 1 2 3; do
  echo "=== targeted $i $(date -u) ==="
  args=(); for t in $T; do args+=(--test "$t"); done
  cargo_cmd timeout 1800 cargo test --all-features "${args[@]}" --no-fail-fast
  echo "TARGETED_${i}_RC=$?"
  cleanup
done
echo "GATES_DONE $(date -u)"
} > "$G/gates.log" 2>&1
grep -E "FMT_RC|CLIPPY_RC|TARGETED_[123]_RC|test result:|GATES_DONE" "$G/gates.log" | tail -40
