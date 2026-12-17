#!/bin/bash
cd "$HOME/bench/wt-review-compress1-srv/src/scripts/review_compress2" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
BIN="$HOME/bench/wt-review-compress1-srv/bin/esuyo-fix"
OUT="$HOME/bench/wt-review-compress1-srv/run/big-proof-fix"
timeout 340 python3 big_proof.py --binary "$BIN" --out "$OUT" --cycles 60 --seconds 240 > "$HOME/bench/wt-review-compress1-srv/run/big-proof-fix.log" 2>&1
echo "BIGPROOF_RC=$?"
tail -8 "$HOME/bench/wt-review-compress1-srv/run/big-proof-fix.log"
