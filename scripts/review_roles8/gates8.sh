#!/bin/bash
# Required gates for review-roles7, on the server.
set -u
ROOT="$HOME/bench/wt-review-roles7-srv"
SRC="$ROOT/src"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_TARGET_DIR="$ROOT/target"
cd "$SRC" || exit 99

clean_execs() {
  find "$ROOT/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
}

runstep() {
  local name="$1"; shift
  echo "=== $name ==="
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout "$1" "${@:2}"
  echo "$name RC=$?"
}

runstep fmt 300 cargo fmt --all -- --check
runstep clippy 900 cargo clippy --all-features --all-targets -- -D warnings

# targeted suites x3
for i in 1 2 3; do
  echo "=== targeted pass $i ==="
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo test --all-features --no-fail-fast \
    --test roles --test auth_hardening --test pg_protocol --test memlimit --test set_validation
  echo "targeted$i RC=$?"
  clean_execs
done

# full suite with one of two suite slots
echo "=== full suite ==="
got=0
for N in 1 2; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then got=$N; break; fi
  exec 9>&-
done
if [ "$got" != 0 ]; then
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo test --all-features --no-fail-fast
  echo "full RC=$? slot=$got"
  clean_execs
else
  echo "NO SUITE SLOT AVAILABLE - full suite NOT run"
fi
echo GATES_DONE
