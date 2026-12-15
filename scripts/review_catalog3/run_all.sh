#!/usr/bin/env bash
# Runs every real-client script against esuyo (already listening) and the
# PostgreSQL 18 oracle on its own port, saving logs under OUT.
# Usage: run_all.sh ESUYO_PORT PG_PORT OUTDIR
set -u
EP="${1:-19966}"
PP="${2:-19955}"
OUT="${3:-$HOME/bench/wt-review-catalog3-srv/out}"
HERE="$(cd "$(dirname "$0")" && pwd)"
T="$HOME/bench/tools"
mkdir -p "$OUT"
export PATH="$T/jdk21/bin:$PATH"
export LD_LIBRARY_PATH="$T/libpq/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PGPASSWORD=esuyo-test-pw

run_py() {
  local script="$1" pyhop="$2" phase="$3"
  for pair in "esuyo:$EP" "pg:$PP"; do
    local lab="${pair%%:*}" port="${pair##*:}"
    echo "== $script $lab =="
    PYTHONPATH="$pyhop:$HERE" timeout 150 python3 "$HERE/$script" "$port" "$lab" > "$OUT/${phase}_${lab}.log" 2>&1
    echo "exit=$? lines=$(wc -l < "$OUT/${phase}_${lab}.log")"
  done
}

run_py review_psycopg.py "$HOME/bench/pyclient" psycopg
run_py review_asyncpg.py "$T/pylib" asyncpg
run_py review_sqlalchemy.py "$T/pylib:$HOME/bench/pyclient" sqlalchemy
run_py extra_introspection.py "$HOME/bench/pyclient" extra

for pair in "esuyo:$EP" "pg:$PP"; do
  local_lab="${pair%%:*}"; local_port="${pair##*:}"
  echo "== jdbc $local_lab =="
  (cd "$HOME/bench/wt-review-catalog3-srv/jdbc" && timeout 150 java -cp .:postgresql.jar ReviewJdbc "$local_port" "$local_lab") > "$OUT/jdbc_${local_lab}.log" 2>&1
  echo "exit=$? lines=$(wc -l < "$OUT/jdbc_${local_lab}.log")"
done

for pair in "esuyo:$EP:esuyo" "pg:$PP:shared"; do
  lab="${pair%%:*}"; rest="${pair#*:}"; port="${rest%%:*}"; mode="${rest##*:}"
  echo "== psql $lab =="
  timeout 300 bash "$HERE/review_psql.sh" 127.0.0.1 "$port" esuyo esuyo "$lab" "$mode" > "$OUT/psql_${lab}.log" 2>&1
  echo "exit=$? lines=$(wc -l < "$OUT/psql_${lab}.log")"
done
echo "RUN_ALL DONE"
