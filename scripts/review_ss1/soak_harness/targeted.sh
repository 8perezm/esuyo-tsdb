#!/bin/bash
# Three targeted gate runs for job 9 (server, shared bench.lock).
set -u
ROOT=$HOME/bench/wt-job9-srv
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=$ROOT/target CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$ROOT/src" || exit 9
clean() { find "$ROOT/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null; }
run() {
  name=$1; shift
  log=$ROOT/targeted-$name.log
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --no-fail-fast "$@" > "$log" 2>&1
  rc=$?
  echo "=== $name rc=$rc ==="
  grep -E '^test result:|FAILED|panicked at' "$log" | tail -8
  clean
}
run select_stream --test select_stream
run backup_online --test backup_online
run schema_alter --test schema_alter
echo TARGETED_DONE
