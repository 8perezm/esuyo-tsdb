#!/bin/bash
set -eo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS="$1"
export CARGO_TARGET_DIR="$2"
MAIN_SRC="$3"
OUT="$4"
cd "$MAIN_SRC"
find . -type f -exec touch {} +
flock -s -w 3600 "$HOME/bench/bench.lock" timeout 1800 cargo build --release --bin esuyo-server
cp "$CARGO_TARGET_DIR/release/esuyo-server" "$OUT"
sha256sum "$OUT"
echo MAIN_REBUILT
