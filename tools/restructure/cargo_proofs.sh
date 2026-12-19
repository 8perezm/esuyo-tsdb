#!/usr/bin/env bash
# cargo_proofs.sh <workdir> <tag> [evidence-dir]
# Runs, on a Linux host (never on Windows): cargo check --all-features
# --all-targets, then cargo test --all-features -- --list, writing
# <evidence>/<tag>-check.log and <tag>-testlist.raw. Prints RC lines.
# Standard environment per worker-rules/MACHINES.md; shared flock lock.
set -u
WORKDIR="${1:?workdir}"
TAG="${2:?tag}"
EV="${3:-$HOME/bench/wt-restr-b0-evidence}"
mkdir -p "$EV"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
# dev-02 values; override on other hosts before calling.
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-6}"
export RUST_TEST_THREADS="${RUST_TEST_THREADS:-6}"
cd "$WORKDIR" || exit 2
uptime >> "$EV/$TAG-host.log"
df -h "$HOME/bench" >> "$EV/$TAG-host.log" 2>&1 || true
/usr/bin/time -f "check_wall=%e" \
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo check --all-features --all-targets \
  > "$EV/$TAG-check.log" 2>&1
echo "CHECK_RC=$?"
/usr/bin/time -f "list_wall=%e" \
  flock -s -w 3600 "$HOME/bench/bench.lock" timeout 2400 \
  cargo test --all-features -- --list \
  > "$EV/$TAG-testlist.raw" 2> "$EV/$TAG-testlist.log"
echo "LIST_RC=$?"
grep -c ': test$' "$EV/$TAG-testlist.raw" || true
