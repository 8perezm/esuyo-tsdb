#!/bin/bash
# review_ss1: after gates, build noflush release, run A apply-rate A/B,
# then run the B negative control (max instead of min).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6
B=~/bench
LOG=$B/wt-review-ss1-d3/post_gates.log
: > "$LOG"
say(){ echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$LOG"; }
say "build noflush release for A apply-rate"
export CARGO_TARGET_DIR=$B/review-ss1-noflush-target
(cd $B/review-ss1-noflush && flock -s -w 3600 $B/bench.lock timeout 1800 \
  cargo build --release --locked --bin esuyo-server) >> "$LOG" 2>&1
echo "NOF_REL_BUILD_RC=$?" | tee -a "$LOG"
say "run A apply-rate 3-node lanes"
unset CARGO_TARGET_DIR
bash $B/wt-review-ss1-d3/apply_rate.sh >> "$LOG" 2>&1
say "run B negative control (max() scratch)"
bash $B/wt-review-ss1-d3/negctl_b.sh >> "$LOG" 2>&1
say "DONE post_gates"
