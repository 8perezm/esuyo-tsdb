#!/bin/bash
# tz11 laptop release builds (detached, sequential, one shared target):
# branch (current tree), pristine f534fec (reviewer baseline), pristine
# 28682f4 (newest published main tarball; brief's 8204e24 was not present
# on any host at start - recheck before final measurements).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/tz11-target
BASE=$HOME/bench/wt-tz11-lap
mkdir -p "$BASE/bin" "$BASE/log" "$BASE/pristine-f534" "$BASE/pristine-28682"
T=/dev/shm/tz11-target
build_one() {
  local name=$1 dir=$2 binout=$3
  echo "=== BUILD $name $(date -u) ==="
  cd "$dir" || exit 9
  flock -s -w 3600 ~/bench/bench.lock timeout 2400 cargo build --release --bin esuyo-server > "$BASE/log/build_$name.log" 2>&1
  echo "${name}_RC=$?"
  cp -f "$T/release/esuyo-server" "$BASE/bin/$binout" || exit 9
  sha256sum "$BASE/bin/$binout"
}
build_one branch-pre "$BASE/src" esuyo-server-branch-pre
tar -xzf ~/bench/pristine-main-f534fec.tgz -C "$BASE/pristine-f534" || exit 9
build_one main-f534 "$BASE/pristine-f534" esuyo-server-main-f534
tar -xzf ~/bench/pristine-main-28682f4.tgz -C "$BASE/pristine-28682" || exit 9
build_one main-28682 "$BASE/pristine-28682" esuyo-server-main-28682
echo "=== ALL BUILDS DONE $(date -u) ==="; ls -l "$BASE/bin"
