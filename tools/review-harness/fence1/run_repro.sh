#!/bin/bash
# fence1 binary repros on dev-03: release builds (fixed + pristine),
# then small_repro.py matrix. Ports 23600-23605 (FENCE_PORT_BASE=23600).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
W=~/bench/wt-fix-fence1-d3
echo "START $(date -u) load: $(uptime)"

build_rel() { # $1=srcdir $2=target $3=label
  ( cd "$1" && CARGO_TARGET_DIR="$2" flock -s -w 3600 ~/bench/bench.lock timeout 1500 cargo build --release --features server --bin esuyo-server > "$W/build-$3.log" 2>&1 )
  echo "BUILD_$3_RC=$? $(date -u)"
  tail -3 "$W/build-$3.log"
}

build_rel "$W/src" /dev/shm/fence1-rel-fixed fixed
build_rel "$W/pristine" /dev/shm/fence1-rel-pristine pristine
FIXED=/dev/shm/fence1-rel-fixed/release/esuyo-server
PRISTINE=/dev/shm/fence1-rel-pristine/release/esuyo-server
ls -l "$FIXED" "$PRISTINE"

export PYTHONPATH=$HOME/bench/pyclient
export FENCE_PORT_BASE=23600
R="$W/src/tools/review-harness/fence1/small_repro.py"
mkdir -p "$W/repro"

run() { # $1=label $2=bin $3=rows $4=observe $5=nodes $6=dir
  echo "=== RUN $1 bin=$2 rows=$3 observe=$4 nodes=$5 dir=$6 $(date -u)"
  timeout 600 python3 "$R" "$2" "$6" "$3" "$4" "$5" > "$W/repro/$1.log" 2>&1
  echo "RUN_$1_RC=$?"
  grep -E "RESULT|wiped|pre-kill|post n|recovered" "$W/repro/$1.log" | tail -8
}

run pristine-2node "$PRISTINE" 300 90 2 "$W/repro/pristine-2node"
run pristine-3node "$PRISTINE" 300 90 3 "$W/repro/pristine-3node"
run fixed-3node "$FIXED" 300 90 3 "$W/repro/fixed-3node"
for i in 1 2 3 4 5 6 7 8 9 10; do
  run "fixed-2node-x$i" "$FIXED" 300 60 2 "$W/repro/fixed-2node-x$i"
done
echo "DONE_REPRO $(date -u)"
