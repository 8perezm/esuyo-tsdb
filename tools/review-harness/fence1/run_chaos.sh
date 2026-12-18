#!/bin/bash
# fence1 step 4d: e2e.sh-style raft chaos seeds 61/62 on dev-03
# (chaos_cluster + raft_chaos, kill-9 loops), fixed binary.
# Waits for the power-loss matrix to finish first (same host).
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=6
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
echo "START $(date -u) load: $(uptime)"
timeout 3600 bash -c "until grep -q ^DONE_MATRIX $W/run_matrix.log; do sleep 20; done"
echo "matrix done, load: $(uptime)"
( cd "$W/src" && CARGO_TARGET_DIR=/dev/shm/fence1-rel-fixed flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo build --release --features server --bin esuyo-gateway > "$W/build-gateway.log" 2>&1 )
echo "BUILD_GATEWAY_RC=$?"
export ESUYO_TARGET=/dev/shm/fence1-rel-fixed
cd "$W/src" || exit 99
for seed in 61 62; do
  timeout 900 python3 scripts/chaos_cluster.py --seed $seed > "$W/chaos-cluster-$seed.log" 2>&1
  echo "CHAOS_CLUSTER_$seed RC=$? $(date -u)"
  tail -3 "$W/chaos-cluster-$seed.log"
done
for seed in 61 62; do
  timeout 900 python3 scripts/raft_chaos.py --seed $seed > "$W/chaos-raft-$seed.log" 2>&1
  echo "CHAOS_RAFT_$seed RC=$? $(date -u)"
  tail -3 "$W/chaos-raft-$seed.log"
done
echo "DONE_CHAOS $(date -u)"
