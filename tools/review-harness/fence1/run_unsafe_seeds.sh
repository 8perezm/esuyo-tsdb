#!/bin/bash
# Extra negative-control attempt: unsafe vote-any binary on the
# power-loss matrix, seeds 1..5 x 30 cuts (seed 1234 x30 did NOT
# catch it; fixed binary passes seed 1234). Waits for big run.
set -u
export PYTHONPATH=$HOME/bench/pyclient
W=~/bench/wt-fix-fence1-d3
UNSAFE=/dev/shm/fence1-rel-unsafe/release/esuyo-server
echo "START $(date -u)"
timeout 3600 bash -c "until grep -q ^DONE_BIG $W/run_big.log; do sleep 20; done"
cd "$W/src/scripts/review_durability" || exit 99
for seed in 1 2 3 4 5; do
  ESUYO_BIN=$UNSAFE PORT_OFF=1400 timeout 1200 python3 raft_powerloss.py --shim "$W/shim.so" --cuts 30 --seed $seed --work "$W/pl-unsafe-s$seed" > "$W/matrix-unsafe-s$seed.log" 2>&1
  echo "UNSAFE_SEED_${seed}_RC=$? N=$(grep 'oracle total' $W/matrix-unsafe-s$seed.log | tail -1) FAILURES=$(grep -c '^FAIL:' $W/matrix-unsafe-s$seed.log)"
done
echo "DONE_UNSAFE_SEEDS $(date -u)"
