#!/bin/bash
W=/home/agent/bench/perf_constraints
PSQL=$W/psql.sh
export PORT=19670
BIN=/home/agent/bench/wt-review-constraints/target/release/esuyo-server
D=$W/newrun2
mkdir -p $D
$BIN --data-dir $D/data --listen 127.0.0.1:$PORT --auth trust --user esuyo > $D/server.log 2>&1 &
PID=$!
trap "kill $PID 2>/dev/null" EXIT
for i in $(seq 1 100); do $PSQL -o /dev/null -c "SELECT 1" >/dev/null 2>&1 && break; sleep 0.2; done
$PSQL -o /dev/null -c "CREATE TABLE copy_plain (ts TIMESTAMP, id LONG, v LONG)" || { echo "NEW create1 failed"; exit 1; }
$PSQL -o /dev/null -c "CREATE TABLE ins_plain (ts TIMESTAMP, id LONG, v LONG)" || { echo "NEW create2 failed"; exit 1; }
$PSQL -o /dev/null -c "CREATE TABLE copy_nn (ts TIMESTAMP, id LONG, v LONG NOT NULL)" || { echo "NEW create_nn failed"; exit 1; }
$PSQL -o /dev/null -c "CREATE TABLE copy_chk (ts TIMESTAMP, id LONG, v LONG CHECK (v >= 0))" || { echo "NEW create_chk failed"; exit 1; }
$PSQL -o /dev/null -c "CREATE TABLE copy_def (ts TIMESTAMP, id LONG, d TIMESTAMP DEFAULT now())" || { echo "NEW create_def failed"; exit 1; }
$PSQL -o /dev/null -c "CREATE TABLE copy_gen (ts TIMESTAMP, id LONG, v LONG, g LONG GENERATED ALWAYS AS (id * 2) STORED)" || { echo "NEW create_gen failed"; exit 1; }
time_cmd() { local label="$1"; shift; local t0=$(date +%s%N); "$@"; local rc=$?; local t1=$(date +%s%N); echo "NEW $label ms=$(( (t1-t0)/1000000 )) rc=$rc"; }
time_cmd copy5m $PSQL -o /dev/null -c "COPY copy_plain (ts,id,v) FROM STDIN" < $W/copy5m.tsv
time_cmd agg_count $PSQL -o /dev/null -c "SELECT count(*) FROM copy_plain"
time_cmd agg_sumavg $PSQL -o /dev/null -c "SELECT sum(v), avg(v), min(v), max(v) FROM copy_plain"
time_cmd agg_group $PSQL -o /dev/null -c "SELECT id % 10, count(*), sum(v) FROM copy_plain GROUP BY 1 ORDER BY 1"
time_cmd inserts100k $PSQL -o /dev/null -f $W/inserts100k.sql
time_cmd copy5m_nn $PSQL -o /dev/null -c "COPY copy_nn (ts,id,v) FROM STDIN" < $W/copy5m.tsv
time_cmd copy5m_chk $PSQL -o /dev/null -c "COPY copy_chk (ts,id,v) FROM STDIN" < $W/copy5m.tsv
time_cmd copy5m_def $PSQL -o /dev/null -c "COPY copy_def (ts,id) FROM STDIN" < $W/copy_tsid.tsv
time_cmd copy5m_gen $PSQL -o /dev/null -c "COPY copy_gen (ts,id,v) FROM STDIN" < $W/copy5m.tsv
$PSQL -c "SELECT count(*) AS copy_rows FROM copy_plain" 2>&1 | tr "\n" " "; echo
$PSQL -c "SELECT count(*) AS ins_rows FROM ins_plain" 2>&1 | tr "\n" " "; echo
$PSQL -c "SELECT count(*) AS nn_rows FROM copy_nn" 2>&1 | tr "\n" " "; echo
$PSQL -c "SELECT count(*) AS chk_rows FROM copy_chk" 2>&1 | tr "\n" " "; echo
$PSQL -c "SELECT count(*) AS def_rows FROM copy_def" 2>&1 | tr "\n" " "; echo
$PSQL -c "SELECT count(*) AS gen_rows FROM copy_gen" 2>&1 | tr "\n" " "; echo
kill $PID 2>/dev/null; wait $PID 2>/dev/null
trap - EXIT
