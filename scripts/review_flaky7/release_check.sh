#!/usr/bin/env bash
# Normal (release, default-features) build comparison: the only src/ change in
# fix/flaky-tests2 is cfg(test|fault-inject)-gated, so a production binary must
# have no trace of it and identical symbol behaviour to main.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
RL="$HOME/bench/revflaky7-rel-target"
B="$HOME/bench/revflaky7-bins"; mkdir -p "$B"
echo "=== RELEASE CHECK START $(date -u +%FT%TZ) ==="
cd "$HOME/bench/wt-review-flaky-tests2-srv/src" || exit 1
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo build --release --bin esuyo-server --target-dir "$RL" > "$HOME/bench/revflaky7-rel-fix-build.log" 2>&1
echo "FIX_BUILD_RC=$?"; tail -2 "$HOME/bench/revflaky7-rel-fix-build.log"
cp "$RL/release/esuyo-server" "$B/esuyo-server-fix"
cd "$HOME/bench/wt-review-flaky-tests2-main/src" || exit 1
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo build --release --bin esuyo-server --target-dir "$RL" > "$HOME/bench/revflaky7-rel-main-build.log" 2>&1
echo "MAIN_BUILD_RC=$?"; tail -2 "$HOME/bench/revflaky7-rel-main-build.log"
cp "$RL/release/esuyo-server" "$B/esuyo-server-main"
echo "=== cfg-gated symbol absence check (expect 0) ==="
for b in fix main; do
  n=$(nm -C "$B/esuyo-server-$b" 2>/dev/null | grep -cE 'set_pause_for_root|pause_applies|PAUSE_ROOT|set_epoch_marker_fault|CHECKPOINT_PAUSE_HOOK')
  echo "esuyo-server-$b fault-inject symbols: $n"
done
echo "=== exported/dynamic symbol set diff (expect empty) ==="
diff <(nm -D --defined-only "$B/esuyo-server-main" 2>/dev/null | awk '{print $3}' | sort) \
     <(nm -D --defined-only "$B/esuyo-server-fix" 2>/dev/null | awk '{print $3}' | sort) | head -20
echo "=== strings diff for fault hooks (expect empty) ==="
diff <(strings "$B/esuyo-server-main" | grep -iE 'set_pause|pause_applies|fault-inject' | sort) \
     <(strings "$B/esuyo-server-fix"  | grep -iE 'set_pause|pause_applies|fault-inject' | sort) | head -20
echo "=== RELEASE CHECK END $(date -u +%FT%TZ) ==="
