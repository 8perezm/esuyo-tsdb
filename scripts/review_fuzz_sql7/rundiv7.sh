#!/bin/bash
# Division-by-zero differential campaign: 392-probe divzero.py + 59-shape
# divzero6.py against PG 18.7 and three esuyo binaries.  All results use the
# same canonical encoder, so files can be diffed byte-for-byte by signature.
set -u
export HOME=/home/miguel
export PYTHONPATH="$HOME/bench/pyclient"
W="$HOME/bench/wt-review-fuzz-sql6-srv"
S="$W/src/scripts"
SR6="$W/src/scripts/review_fuzz_sql6"
R="$W/results"
mkdir -p "$R"
PGDSN='host=127.0.0.1 port=20949 dbname=postgres user=miguel'

run_es () {
  local script="$1" bin="$2" port="$3" out="$4" dir="$5"
  python3 "$dir/$script" esuyo "$W/$bin" "$port" "$R/$out"
  echo "RUN_${script}_${bin}_RC=$?"
}
run_pg () {
  local script="$1" out="$2" dir="$3"
  python3 "$dir/$script" pg "$PGDSN" "$R/$out"
  echo "RUN_${script}_PG_RC=$?"
}

date -u
run_pg divzero.py  pg-dz392.txt  "$SR6"
run_pg divzero6.py pg-dz59.txt   "$S"
run_es divzero.py  es-final 20901 final-dz392.txt "$SR6"
run_es divzero.py  es-main  20902 main-dz392.txt  "$SR6"
run_es divzero.py  es-prev  20903 prev-dz392.txt  "$SR6"
run_es divzero6.py es-final 20911 final-dz59.txt  "$S"
run_es divzero6.py es-main  20912 main-dz59.txt   "$S"
run_es divzero6.py es-prev  20913 prev-dz59.txt   "$S"
date -u
echo DONE_RUNDIV
