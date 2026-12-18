#!/bin/bash
set -u
SRC="$HOME/bench/wt-cat8rev-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$SRC" || exit 99
got=0
for N in 1 2 3; do
  exec 9>>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then got=$N; break; fi
  exec 9>&-
done
[ "$got" -eq 0 ] && { echo "NO SLOT $(date -u)"; exit 1; }
echo "SUITE2R slot=$got start=$(date -u)" | tee -a "$SRC/fullsuite-console.log"
t0=$(date +%s)
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3000 cargo test --all-features --no-fail-fast > "$SRC/gates/full2-rerun.log" 2>&1
rc=$?
tel=$(( $(date +%s) - t0 ))
tally=$(grep -h 'test result' "$SRC/gates/full2-rerun.log" | awk '{p+=$4; f+=$6; i+=$8; b++} END{printf "binaries=%d passed=%d failed=%d ignored=%d", b, p, f, i}')
echo "SUITE2R rc=$rc elapsed=${tel}s $tally end=$(date -u)" | tee -a "$SRC/fullsuite-console.log"
exec 9>&-
echo "SUITE2R_DONE $(date -u)"
