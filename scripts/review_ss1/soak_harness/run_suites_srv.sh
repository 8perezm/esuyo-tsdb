#!/bin/bash
# Server full-suite queue: wait (<=~95 min) for a suite slot, run suite twice,
# deleting test executables after each run. Logs: full1.log / full2.log.
cd "$HOME/bench/wt-fix-soak2-srv/src" || exit 1
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_TARGET_DIR="$HOME/bench/wt-fix-soak2-srv/target"
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0

acquire() {
  for N in 1 2; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -n 9; then
      echo "slot $N acquired $(date -u +%FT%TZ)"
      return 0
    fi
    exec 9>&-
  done
  return 1
}

for run in 1 2; do
  ok=0
  deadline=$(( $(date +%s) + 5400 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if acquire; then ok=1; break; fi
    echo "waiting for suite slot $(date -u +%FT%TZ)"
    sleep 90
  done
  if [ "$ok" != 1 ]; then
    echo "NO SLOT within 90 min for run $run"
    exit 2
  fi
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 5400 \
    cargo test --all-features --no-fail-fast \
    > "$HOME/bench/wt-fix-soak2-srv/full${run}.log" 2>&1
  echo "FULL${run}_RC=$?" >> "$HOME/bench/wt-fix-soak2-srv/full${run}.log"
  find "$CARGO_TARGET_DIR/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 \
    -type f -executable -delete 2>/dev/null
  exec 9>&-
  echo "slot released after run $run $(date -u +%FT%TZ)"
done
echo SUITES_DONE
