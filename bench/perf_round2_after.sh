#!/bin/bash
# After read chunks over a pristine dataset copy; same chunking as baseline.
set -u
cd "$HOME/bench/wt-perf-hunt2/src"
BIN="$HOME/bench/wt-perf-hunt2/after-server"
DATA="$HOME/bench/wt-perf-hunt2/data-read-after"
OUT="$HOME/bench/wt-perf-hunt2/results/after.jsonl"
run() {
  local only="$1"
  ~/bench/run/quiet bash bench/perf_round2_run_chunk.sh "$BIN" "$DATA" 28721 after "$only" "$OUT"
}
run "Q01,Q02,Q03,Q04,Q05,Q06,Q07,Q08,Q09,Q10,Q11,Q12,Q13,Q25,Q27,Q31,Q39,Q40"
run "Q14,Q15,Q16,Q21,Q26,Q28,Q29,Q33"
run "Q17,Q20,Q22,Q24,Q32"
run "Q18,Q23"
run "Q19,Q30"
run "Q34,Q35"
echo AFTER_DONE
