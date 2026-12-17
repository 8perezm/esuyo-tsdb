#!/bin/bash
cd "$HOME/bench/wt-review-fuzz-sql3-srv/src/scripts" || exit 1
export PYTHONPATH="$HOME/bench/pyclient:$PWD"
export FUZZSQL_DATADIR="$HOME/bench/wt-review-fuzz-sql3-srv/campdata"
mkdir -p "$FUZZSQL_DATADIR"
BIN="$HOME/bench/wt-review-fuzz-sql3-srv/src/target/release/esuyo-server"
D="$HOME/bench/wt-review-fuzz-sql3-srv"
timeout 3600 python3 -m fuzz_sql.harness \
  --esuyo-bin "$BIN" --pg-port 19810 --esuyo-port 19811 \
  --seeds 450 --start 0 --phases mem,disk \
  --binary-every 7 --raw-every 5 --dml-every 10 \
  --out "$D/report_0_449.json" > "$D/campaign_a.log" 2>&1
echo "A_RC=$?"
timeout 3600 python3 -m fuzz_sql.harness \
  --esuyo-bin "$BIN" --pg-port 19810 --esuyo-port 19811 \
  --seeds 300 --start 450 --phases mem,disk \
  --binary-every 7 --raw-every 5 --dml-every 10 \
  --out "$D/report_450_749.json" > "$D/campaign_b.log" 2>&1
echo "B_RC=$?"
echo CAMPAIGN_ALL_DONE
