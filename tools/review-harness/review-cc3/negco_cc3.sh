#!/bin/bash
# Build the negative-control scratch binary and run the differential + twin
# probe against it. Both must FAIL (the probes can detect the restored F4).
set -u
ROOT="$HOME/bench/wt-review-cc3"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 CARGO_TARGET_DIR=/dev/shm/cc3-neg-target
export PYTHONPATH="$HOME/bench/pyclient"
cd "$ROOT" || exit 9
python3 make_negco.py "$ROOT/src" "$ROOT/negco-src" > "$ROOT/negco-patch.log" 2>&1
echo "PATCH_RC=$? $(cat "$ROOT/negco-patch.log")" >> "$ROOT/negco-cc3.log"
cd "$ROOT/negco-src" || exit 9
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --bin esuyo-server \
  > "$ROOT/negco-build.log" 2>&1
echo "NEGBUILD_RC=$? $(tail -1 "$ROOT/negco-build.log")" >> "$ROOT/negco-cc3.log"
if [ -f "$CARGO_TARGET_DIR/debug/esuyo-server" ]; then
  cp "$CARGO_TARGET_DIR/debug/esuyo-server" "$ROOT/esuyo-neg"
fi
cd "$ROOT"
python3 twin_probe.py --binary "$ROOT/esuyo-neg" --out "$ROOT/ev-twin-neg" --iters 6 --seed 555 \
  > "$ROOT/ev-twin-neg.log" 2>&1
echo "TWIN_NEG rc=$? $(grep '^RESULT' "$ROOT/ev-twin-neg.log" | tail -1)" >> "$ROOT/negco-cc3.log"
python3 diff_cc3.py --binary "$ROOT/esuyo-neg" --out "$ROOT/ev-diff-neg" --iters 12 --seed 4242 \
  > "$ROOT/ev-diff-neg.log" 2>&1
echo "DIFF_NEG rc=$? $(grep '^RESULT' "$ROOT/ev-diff-neg.log" | tail -1)" >> "$ROOT/negco-cc3.log"
echo "NEGCO_DONE $(date -u +%FT%TZ)" >> "$ROOT/negco-cc3.log"
touch "$ROOT/negco-cc3.done"
