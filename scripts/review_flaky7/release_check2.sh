#!/usr/bin/env bash
# Continuation: main tree is now staged on the server. Build normal release
# (default features) and compare against the already-built fix release binary.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
RL="$HOME/bench/revflaky7-rel-target"; B="$HOME/bench/revflaky7-bins"
echo "=== RELEASE CHECK2 START $(date -u +%FT%TZ) ==="
cd "$HOME/bench/wt-review-flaky-tests2-main/src" || exit 1
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 900 cargo build --release --bin esuyo-server --target-dir "$RL" > "$HOME/bench/revflaky7-rel-main-build.log" 2>&1
echo "MAIN_BUILD_RC=$?"; tail -2 "$HOME/bench/revflaky7-rel-main-build.log"
cp "$RL/release/esuyo-server" "$B/esuyo-server-main"
echo "=== cfg-gated symbol absence check (expect 0) ==="
for b in fix main; do
  n=$(nm -C "$B/esuyo-server-$b" 2>/dev/null | grep -cE 'set_pause_for_root|pause_applies|PAUSE_ROOT|set_epoch_marker_fault|CHECKPOINT_PAUSE_HOOK')
  echo "esuyo-server-$b fault-inject symbols: $n"
done
echo "=== exported symbol set diff (expect empty) ==="
diff <(nm -D --defined-only "$B/esuyo-server-main" | awk '{print $3}' | sort) \
     <(nm -D --defined-only "$B/esuyo-server-fix"  | awk '{print $3}' | sort) | head -20
echo "DYN_SYM_DIFF_RC=$?"
echo "=== fault-hook string diff (expect empty) ==="
diff <(strings "$B/esuyo-server-main" | grep -iE 'set_pause|pause_applies|fault-inject' | sort) \
     <(strings "$B/esuyo-server-fix"  | grep -iE 'set_pause|pause_applies|fault-inject' | sort) | head -20
echo "STR_DIFF_RC=$?"
ls -lh "$B"/esuyo-server-*
echo "=== RELEASE CHECK2 END $(date -u +%FT%TZ) ==="
