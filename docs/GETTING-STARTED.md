# Getting started with your own data

This is the shortest path from a CSV file on your disk to real queries over
PostgreSQL clients in Python. Every command and query below was run verbatim
against the built server on 2026-12-15; the rough edges found on the way are
listed in [OWN-DATA-ROUGH-EDGES.md](OWN-DATA-ROUGH-EDGES.md).

If you have the Rust toolchain, build with
`cargo build --release --locked --bin esuyo-server` and use
`./target/release/esuyo-server` below. On this shared box we do **not** build;
we copy the already-built binary instead. Install the Python client normally
with `python -m pip install 'psycopg[binary]'`; on this box it is already in
`$HOME/bench/pyclient`, so every Python command sets `PYTHONPATH` to it.

Timestamps are stored as UTC wall-clock values. The loader never invents a
time zone: naive timestamps are written exactly as they appear, and a value
with an explicit `Z` or offset is rejected unless you pass
`--tz convert-utc`. Decimals are stored as unconstrained `NUMERIC`, so digits
are never rounded.

## 1. Put the server and the password in place, then start it

```sh
cd ~/bench/wt-own-data
cp ~/bench/next/target/release/esuyo-server .
printf '%s\n' 'owner-pw' > db.password
nohup ./esuyo-server --data-dir ./db --listen 127.0.0.1:25432 --password-file ./db.password --auth scram > server.log 2>&1 < /dev/null &
echo $! > server.pid
sleep 1
PYTHONPATH=$HOME/bench/pyclient python3 -c 'import psycopg; c = psycopg.connect("host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw", autocommit=True); print(c.execute("select version()").fetchone())'
```

Port `25432` is used because the shared node already has a server on `5432`.
On your own machine use the default `127.0.0.1:5432`. Ctrl-C (or
`kill $(cat server.pid)`) stops the server gracefully.

## 2. Create two small CSVs

The first has the usual column names; the second is the quote side for the
join examples.

```sh
cat > trades.csv <<'CSV'
ts,sym,px,qty
2026-12-11 09:30:00,AAPL,100.0,10
2026-12-11 09:31:00,AAPL,101.0,20
2026-12-11 09:32:00,AAPL,102.0,30
2026-12-11 10:05:00,AAPL,110.0,40
2026-12-11 09:30:00,MSFT,200.0,5
2026-12-11 09:45:00,MSFT,210.0,6
2026-12-11 10:05:00,MSFT,220.0,7
2026-12-12 09:30:00,AAPL,120.0,50
CSV
cat > quotes.csv <<'CSV'
ts,sym,px,qty
2026-12-11 09:29:00,AAPL,99.0,10
2026-12-11 09:31:00,AAPL,101.5,20
2026-12-11 09:31:00,AAPL,101.6,30
2026-12-11 10:00:00,AAPL,109.0,40
2026-12-11 09:30:00,MSFT,199.0,5
2026-12-11 09:50:00,MSFT,215.0,6
CSV
```

## 3. Load them

The loader prints the `CREATE TABLE` it inferred. Pass `--ddl "..."` (or
`--ddl-file f.sql`) to replace it, `--time-column` to choose the designated
time column, and `--tz convert-utc` only when your timestamps carry offsets.
`--replace` drops an existing table of the same name. A bad row aborts the
whole load and is reported with its CSV line number.

```sh
PYTHONPATH=$HOME/bench/pyclient python3 load_csv.py trades.csv --table trades --replace --yes --dsn "host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw"
PYTHONPATH=$HOME/bench/pyclient python3 load_csv.py quotes.csv --table quotes --replace --yes --dsn "host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw"
```

`.gz` files work the same way. Useful checks before committing to a load:
`--dry-run` validates and prints the DDL without connecting;
`--sample-rows 50000` widens the inference sample; `--null NA --null missing`
replaces the default NULL spellings.

## 4. Ten useful queries from Python

These cover the shape you will use most: plain aggregates, VWAP, bars,
filled bars, latest-per-symbol, as-of, window joins and a time range. Run the
whole block at once; each query is printed with its result.

```sh
PYTHONPATH=$HOME/bench/pyclient python3 - <<'PY'
import psycopg

conn = psycopg.connect(
    "host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw",
    autocommit=True,
)
cur = conn.cursor()
queries = [
    ("1  rows and volume per symbol",
     "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"),
    ("2  VWAP per symbol",
     "SELECT sym, vwap(px, qty) AS vwap FROM trades GROUP BY sym ORDER BY sym"),
    ("3  weighted average with wavg (same answer, weight first)",
     "SELECT sym, wavg(qty, px) AS wavg FROM trades GROUP BY sym ORDER BY sym"),
    ("4  30-minute OHLC-style bars (SAMPLE BY)",
     "SELECT ts, sym, avg(px), count(*), sum(qty) FROM trades SAMPLE BY 30m ORDER BY ts, sym"),
    ("5  VWAP inside each bar",
     "SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY 30m ORDER BY ts, sym"),
    ("6  emit empty bars with FILL(NULL)",
     "SELECT ts, sym, avg(px), count(*) FROM trades WHERE ts < '2026-12-12' SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym"),
    ("7  last trade per symbol (LATEST ON)",
     "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"),
    ("8  last quote at or before each trade (ASOF JOIN)",
     "SELECT t.sym, t.ts, t.px, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym"),
    ("9  VWAP of quotes in a window around each trade (WINDOW JOIN)",
     "SELECT t.sym, t.ts, sum(q.px * q.qty) / sum(q.qty) AS wvwap FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING ORDER BY t.ts, t.sym"),
    ("10  recent trades in a time range",
     "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-11 09:30:00' AND ts < '2026-12-12' ORDER BY ts DESC LIMIT 5"),
]
for label, sql in queries:
    cur.execute(sql)
    print(label, "->", cur.fetchall())
PY
```

Notes that save time later: `SAMPLE BY` needs a designated `TIMESTAMP`
column and has no separate `GROUP BY`; `LATEST ON` puts `WHERE` after the
clause; a window join's aggregate arguments may only reference the right-hand
table; and `sum(qty)` comes back as a Python `Decimal` because `bigint` sums
are exact numerics.

## 5. Make a backup (the server must be stopped)

Backup and restore are offline; the data-directory lock refuses to back up a
live directory. Restore needs an empty or missing target directory.

```sh
kill $(cat server.pid)
sleep 1
./esuyo-server admin backup ./db ./backup-2026-12-15
./esuyo-server admin verify ./backup-2026-12-15
./esuyo-server admin restore ./backup-2026-12-15 ./db-restored
```

## 6. Delete everything and start again

To delete the *rows*, start the server again and drop the tables. This leaves
the empty partitions behind in `./db`.

```sh
nohup ./esuyo-server --data-dir ./db --listen 127.0.0.1:25432 --password-file ./db.password --auth scram > server.log 2>&1 < /dev/null &
echo $! > server.pid
sleep 1
PYTHONPATH=$HOME/bench/pyclient python3 - <<'PY'
import psycopg
conn = psycopg.connect(
    "host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw",
    autocommit=True,
)
cur = conn.cursor()
for name in ("trades", "quotes"):
    cur.execute(f"DROP TABLE IF EXISTS {name}")
print("tables dropped:", cur.execute("SELECT 1").fetchone())
PY
```

To start from a completely empty *database*, stop the server and point it at
a new, never-used data directory (the old one is left untouched so you can
archive or delete it yourself). There are no tables at all in the new
directory — the connection check below is expected to succeed with `1`.

```sh
kill $(cat server.pid)
sleep 1
nohup ./esuyo-server --data-dir ./db-fresh --listen 127.0.0.1:25432 --password-file ./db.password --auth scram > server.log 2>&1 < /dev/null &
echo $! > server.pid
sleep 1
PYTHONPATH=$HOME/bench/pyclient python3 -c 'import psycopg; c = psycopg.connect("host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=owner-pw", autocommit=True); print("fresh db connection:", c.execute("SELECT 1").fetchone())'
```

Finally, stop the server so nothing is left running:

```sh
kill $(cat server.pid)
```
