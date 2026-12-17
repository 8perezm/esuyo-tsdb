#!/bin/bash
set -o pipefail
cd "$HOME/bench/wt-review-fuzz-sql2-srv/src/scripts" || exit 1
export PYTHONPATH="$HOME/bench/pyclient:$PWD"
export FUZZSQL_DATADIR="$HOME/bench/wt-review-fuzz-sql2-srv"
BIN="$HOME/bench/wt-review-fuzz-sql2-srv/src/target/release/esuyo-server"
timeout 5400 python3 -m fuzz_sql.harness \
  --esuyo-bin "$BIN" --pg-port 19451 --esuyo-port 19452 \
  --seeds "$1" --start "$2" --phases mem,disk \
  --binary-every 7 --raw-every 5 --dml-every 10 \
  --out "$HOME/bench/wt-review-fuzz-sql2-srv/$3" 2>&1
echo "CAMPAIGN_RC=$?"
