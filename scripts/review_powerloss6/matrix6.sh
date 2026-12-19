#!/bin/bash
# Round-3 final-binary wide matrix on the SERVER (same shape as the
# round-2 review matrix): seeds 1-5 x30 + 1234 x30 + 1234 x100 +
# double-cut + two-node + nonmonotonic + single-node 1 + single-node 3.
set -u
D="$HOME/bench/wt-fix-powerloss3-srv/src/scripts/review_powerloss6"
SUM="$HOME/bench/wt-fix-powerloss3-srv/runs/summary.txt"
mkdir -p "$(dirname "$SUM")"
for s in 1 2 3 4 5; do
  bash "$D/srv_run_one6.sh" "seed$s" --seed "$s" --cuts 30
done
bash "$D/srv_run_one6.sh" seed1234x30 --seed 1234 --cuts 30
bash "$D/srv_run_one6.sh" seed1234x100 --seed 1234 --cuts 100
bash "$D/srv_run_one6.sh" double --seed 1234 --cuts 10 --double-cut
bash "$D/srv_run_one6.sh" twonode --seed 1234 --cuts 30 --cut-nodes 1,2
bash "$D/srv_run_one6.sh" nonmono --seed 1234 --cuts 30 --nonmonotonic
bash "$D/srv_run_one6.sh" cutnode1 --seed 1234 --cuts 30 --cut-nodes 1
bash "$D/srv_run_one6.sh" cutnode3 --seed 1234 --cuts 30 --cut-nodes 3
bash "$D/srv_run_one6.sh" snapinst --seed 1234 --cuts 8 --snapshot-mode
echo "ALL_MATRIX_DONE $(date -u)" | tee -a "$SUM"
