#!/bin/bash
# Rerun full suite #2 for review-cc3 after the load abort, in a dev-02 suite slot.
set -u
B="$HOME/bench/wt-review-cc3-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
cd "$B/src" || exit 2
S="$B/suite2-summary.log"
: > "$S"
echo "SUITE2_WAIT_START $(date -u +%FT%TZ)" >> "$S"

# Let the flake reruns finish first (avoid lock/load contention).
while [ ! -f "$B/flake-cc3.done" ]; do sleep 15; done

# Wait for quiet load (<40) as the gate requires.
while true; do
  u=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')
  awk -v u="$u" 'BEGIN { exit !(u < 40) }' && break
  sleep 20
done

# Acquire a suite slot.
slot=0
for N in 2 3 1; do
  exec 9>"$HOME/bench/suite-slot-$N.lock"
  if flock -n 9; then slot=$N; break; fi
  exec 9>&-
done
if [ "$slot" -eq 0 ]; then
  for N in 2 3 1; do
    exec 9>"$HOME/bench/suite-slot-$N.lock"
    if flock -w 5400 9; then slot=$N; break; fi
    exec 9>&-
  done
fi

u=$(uptime | sed -E 's/.*average: ([0-9.]+),.*/\1/')
echo "SUITE2 slot=$slot load=$u start=$(date -u +%FT%TZ)" >> "$S"
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 3600 cargo test --all-features --no-fail-fast \
  > "$B/suite-2.log" 2>&1
rc=$?
exec 9>&-
ok=$(grep -h '^test result:' "$B/suite-2.log" | awk '{s+=$4} END{print s+0}')
fail=$(grep -h '^test result: FAILED' "$B/suite-2.log" | awk '{s+=$6} END{print s+0}')
ign=$(grep -h '^test result:' "$B/suite-2.log" | awk '{s+=$8} END{print s+0}')
bins=$(grep -hc '^test result:' "$B/suite-2.log")
flist=$(grep '^    ' "$B/suite-2.log" | grep -E '^    [a-zA-Z0-9_:]+$' | sort -u | tr '\n' ' ')
echo "SUITE2 rc=$rc passed=$ok failed=$fail ignored=$ign binaries=$bins failures=$flist" >> "$S"
echo "SUITE2_DONE $(date -u +%FT%TZ)" >> "$S"
touch "$B/suite2-cc3.done"
