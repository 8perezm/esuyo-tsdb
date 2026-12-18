#!/bin/bash
# Gates on server dev-02. Logs to ~/bench/wt-review-constraints4-srv/logs/
set +e
SRC=/home/miguel/bench/wt-review-constraints4-srv/src
TGT=/home/miguel/bench/wt-review-constraints4-srv/target
LOG=/home/miguel/bench/wt-review-constraints4-srv/logs
mkdir -p "$LOG" "$TGT"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$TGT"
cd "$SRC" || exit 9
del_exec() { find "$TGT/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null; }

echo "=== FMT $(date -u +%FT%TZ) ===" | tee "$LOG/fmt.log"
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt --all -- --check >>"$LOG/fmt.log" 2>&1
echo "FMT_RC=$?" | tee -a "$LOG/fmt.log"

echo "=== CLIPPY $(date -u +%FT%TZ) ===" | tee "$LOG/clippy.log"
flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo clippy --all-features --all-targets -- -D warnings >>"$LOG/clippy.log" 2>&1
echo "CLIPPY_RC=$?" | tee -a "$LOG/clippy.log"
del_exec

for i in 1 2 3; do
  echo "=== TARGETED-$i $(date -u +%FT%TZ) ===" | tee "$LOG/targeted-$i.log"
  flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo test --all-features --test constraints --test transactions_pg --test transactions_repl --test roles --test pg_protocol >>"$LOG/targeted-$i.log" 2>&1
  echo "TARGETED_${i}_RC=$?" | tee -a "$LOG/targeted-$i.log"
  del_exec
done
echo "ALL_GATES_DONE $(date -u +%FT%TZ)" > "$LOG/GATES_DONE"
