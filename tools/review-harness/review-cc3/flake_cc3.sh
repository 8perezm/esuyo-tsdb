#!/bin/bash
# Rerun the suite-1 flaky MITM test 10x on fix and 10x on pristine main (dev-02).
set -u
B="$HOME/bench/wt-review-cc3-srv"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" \
  CC="$HOME/bench/run/ccwrap.sh" CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
S=~/bench/wt-review-cc3-srv/flake-summary.log
: > "$S"
echo "FLAKE_START $(date -u +%FT%TZ)" > "$S"

# Pristine source extract (own dir, no product edits to fix tree).
PR="$B/pristine-src"
if [ ! -f "$PR/Cargo.toml" ]; then
  mkdir -p "$PR"; tar xzf "$HOME/bench/pristine-main-f534fec.tgz" -C "$PR" --strip-components=1
fi

one() { # tag srcdir targetdir
  local tag="$1" src="$2" tgt="$3" i rc
  cd "$src" || return 9
  for i in $(seq 1 10); do
    CARGO_TARGET_DIR="$tgt" flock -s -w 3600 "$HOME/bench/bench.lock" \
      timeout 300 cargo test --all-features --test repl_auth_mitm \
      mitm_reordered_entries_rejected_and_recovers -- --exact \
      > "$B/flake-$tag-$i.log" 2>&1
    rc=$?
    echo "$tag run=$i rc=$rc $(grep '^test result:' "$B/flake-$tag-$i.log" | tail -1)" >> "$S"
  done
}

one fix "$B/src" "$B/target"           # reuse fix target (already built)
one main "$PR" "$B/pristine-target"    # separate target for pristine

echo "FLAKE_DONE $(date -u +%FT%TZ)" >> "$S"
touch "$B/flake-cc3.done"
