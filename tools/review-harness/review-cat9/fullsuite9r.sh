#!/bin/bash
# reviewer cat9 full suites: queue for a dev-02 suite slot, run twice.
set -u
cd "$HOME/bench/wt-review-cat9-srv" || exit 9
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6 ESUYO_CARGO_SLOT=1
mkdir -p gates
for n in 1 2; do
  got=0
  for S in 1 2 3; do
    exec 9>>"$HOME/bench/suite-slot-$S.lock"
    if flock -w 5400 9; then got=1; break; fi
    exec 9>&-
  done
  if [ "$got" -ne 1 ]; then echo "NO_SLITE for suite $n $(date -u)"; exit 8; fi
  echo "SUITE_${n}_START slot=$S $(date -u)" >&2
  uptime > "gates/full${n}-uptime.log"
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 cargo test --all-features --no-fail-fast > "gates/full${n}.log" 2>&1
  echo "SUITE_${n}_RC=$? $(date -u)" >&2
  grep -h "test result" "gates/full${n}.log" | tail -3 >&2
  find target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null
  exec 9>&-
done
echo "FULLSUITE9R_DONE $(date -u)" >&2
