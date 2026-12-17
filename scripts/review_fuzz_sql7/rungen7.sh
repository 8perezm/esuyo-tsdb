#!/bin/bash
# 20k-query differential: seed 777123 and a fresh seed, FINAL binary and PG,
# plus main on seed 777123 for attribution.
set -u
export HOME=/home/miguel
export PYTHONPATH="$HOME/bench/pyclient"
export GMLOGDIR="$HOME/bench/wt-review-fuzz-sql6-srv"
W="$HOME/bench/wt-review-fuzz-sql6-srv"
S="$W/src/scripts/review_fuzz_sql6"
R="$W/results"
mkdir -p "$R"
PGDSN='host=127.0.0.1 port=20949 dbname=postgres user=miguel'

date -u
python3 "$W/gen_mine7.py" esuyo "$W/es-final" 20931 777123 "$R/gm-final-777.txt"
echo RC_FINAL777=$?
python3 "$W/gen_mine7.py" esuyo "$W/es-final" 20932 987654321 "$R/gm-final-fresh.txt"
echo RC_FINALFRESH=$?
python3 "$W/gen_mine7.py" esuyo "$W/es-main"  20933 777123 "$R/gm-main-777.txt"
echo RC_MAIN777=$?
python3 "$W/gen_mine7.py" pg "$PGDSN" 777123 "$R/gm-pg-777.txt"
echo RC_PG777=$?
python3 "$W/gen_mine7.py" pg "$PGDSN" 987654321 "$R/gm-pg-fresh.txt"
echo RC_PGFRESH=$?
date -u
echo DONE_RUNGEN
