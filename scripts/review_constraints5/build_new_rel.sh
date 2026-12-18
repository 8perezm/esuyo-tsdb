#!/bin/bash
cd /home/agent/bench/wt-review-constraints4/src || exit 1
export PATH="$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_BUILD_JOBS=4 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/dev/shm/rc4-new-target
/home/agent/bench/run/cargo-slot build --release --all-features --bin esuyo-server > /home/agent/bench/wt-review-constraints4/build-new-rel.log 2>&1
echo "NEW_REL_RC=$?" >> /home/agent/bench/wt-review-constraints4/build-new-rel.log
ls -l /dev/shm/rc4-new-target/release/esuyo-server >> /home/agent/bench/wt-review-constraints4/build-new-rel.log 2>&1
