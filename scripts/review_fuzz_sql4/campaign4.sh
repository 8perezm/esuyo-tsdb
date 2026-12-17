#!/bin/bash
# Seeded differential campaigns for round 4 (branch and, optionally, main).
# Usage: campaign4.sh <release-binary> <tag> <start> <seeds>
D="$HOME/bench/wt-review-fuzz-sql4-srv"
BIN="${1:?bin}"
TAG="${2:?tag}"
START="${3:-0}"
SEEDS="${4:-450}"
cd "$D/src/scripts" || exit 1
export PYTHONPATH="$HOME/bench/pyclient:$PWD"
export FUZZSQL_DATADIR="$D/campdata-$TAG"
mkdir -p "$FUZZSQL_DATADIR"
PORT="${5:-20211}"
echo "CAMPAIGN4 $TAG bin=$BIN start=$START seeds=$SEEDS port=$PORT $(date -u)"
timeout 1200 python3 -m fuzz_sql.harness \
  --esuyo-bin "$BIN" --pg-port 20210 --esuyo-port "$PORT" \
  --seeds "$SEEDS" --start "$START" --phases mem,disk \
  --binary-every 7 --raw-every 5 --dml-every 10 \
  --out "$D/report_${TAG}.json" > "$D/campaign_${TAG}.log" 2>&1
echo "CAMPAIGN4_RC=$? $(date -u)"
tail -4 "$D/campaign_${TAG}.log"
