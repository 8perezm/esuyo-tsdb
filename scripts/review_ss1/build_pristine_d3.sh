#!/bin/bash
# review_ss1: build byte-exact pristine 7491fff release on dev-03 disk
# (laptop /dev/shm was full), then copy the binary to the laptop for speed.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 CARGO_TARGET_DIR=$HOME/bench/review-ss1-pristine-d3-target
P=$HOME/bench/review-ss1-pristine
LOG=$HOME/bench/wt-review-ss1-d3/build-pristine-d3.log
: > "$LOG"
echo "PRISTINE_D3_BUILD start=$(date -u)" | tee -a "$LOG"
(cd "$P" && flock -s -w 3600 ~/bench/bench.lock timeout 1800 \
  cargo build --release --locked --bin esuyo-server) >> "$LOG" 2>&1
echo "BUILD_RC=$?" | tee -a "$LOG"
BIN=$HOME/bench/review-ss1-pristine-d3-target/release/esuyo-server
if [ -x "$BIN" ]; then
  scp "$BIN" agent@192.168.5.56:~/bench/review-ss1-pristine-lap/esuyo-pristine >> "$LOG" 2>&1
  echo "SCP_RC=$?" | tee -a "$LOG"
  ssh agent@192.168.5.56 'chmod +x ~/bench/review-ss1-pristine-lap/esuyo-pristine; md5sum ~/bench/review-ss1-pristine-lap/esuyo-pristine' >> "$LOG" 2>&1
fi
echo "PRISTINE_D3_BUILD end=$(date -u)" | tee -a "$LOG"
