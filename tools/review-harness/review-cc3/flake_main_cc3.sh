#!/bin/bash
# Pristine-main comparison for the suite-1 MITM flake (dev-02), 10 runs.
set -u
B="$HOME/bench/wt-review-cc3-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
PR="$B/pristine-src2"
mkdir -p "$PR"
# Tarball has no leading directory: extract as-is.
tar xzf "$HOME/bench/pristine-main-f534fec.tgz" -C "$PR"
S="$B/flake-main-summary.log"
: > "$S"
echo "FLAKEMAIN_START $(date -u +%FT%TZ)" > "$S"
cd "$PR" || exit 9
for i in $(seq 1 10); do
  CARGO_TARGET_DIR="$B/pristine-target2" flock -s -w 3600 "$HOME/bench/bench.lock" \
    timeout 600 cargo test --all-features --test repl_auth_mitm \
    mitm_reordered_entries_rejected_and_recovers -- --exact \
    > "$B/flakemain-$i.log" 2>&1
  rc=$?
  echo "main run=$i rc=$rc $(grep '^test result:' "$B/flakemain-$i.log" | tail -1)" >> "$S"
done
echo "FLAKEMAIN_DONE $(date -u +%FT%TZ)" >> "$S"
touch "$B/flakemain-cc3.done"
