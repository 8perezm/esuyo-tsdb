#!/bin/bash
# Final-binary wide matrix on the SERVER.
set -u
D="$HOME/bench/wt-review-powerloss4-srv/src/scripts/review_powerloss5"
for s in 1 2 3 4 5; do
  bash "$D/srv_run_one.sh" "seed$s" --seed "$s" --cuts 30
done
bash "$D/srv_run_one.sh" seed1234x30 --seed 1234 --cuts 30
bash "$D/srv_run_one.sh" seed1234x100 --seed 1234 --cuts 100
bash "$D/srv_run_one.sh" double --seed 1234 --cuts 10 --double-cut
bash "$D/srv_run_one.sh" twonode --seed 1234 --cuts 30 --cut-nodes 1,2
bash "$D/srv_run_one.sh" nonmono --seed 1234 --cuts 30 --nonmonotonic
bash "$D/srv_run_one.sh" cutnode1 --seed 1234 --cuts 30 --cut-nodes 1
bash "$D/srv_run_one.sh" cutnode3 --seed 1234 --cuts 30 --cut-nodes 3
echo "ALL_MATRIX_DONE $(date -u)" | tee -a "$HOME/bench/wt-review-powerloss4-srv/runs/summary.txt"
