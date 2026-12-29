# Getting started with your own tick data

This is the shortest path from a CSV on your disk to real queries over the
PostgreSQL wire protocol. The commands below were run with psycopg 3.3.10 and
`psql` 16.16. Known traps when loading your own CSV (delimiter defaults,
timestamp precision, type inference) are listed in
[LOADING-CSV.md](LOADING-CSV.md); a runnable 10M-row version
of this guide is in [`examples/`](../examples/).

If you think in q, start with [MIGRATING-FROM-KDB.md](MIGRATING-FROM-KDB.md).

**Platform:** v1 builds and runs on **Linux only**.

## 1. Install and build (Ubuntu 24.04)

Clone this repository first (using whatever URL your source for it gives
you) and run the commands below from the root of that checkout:

```sh
sudo apt-get update
sudo apt-get install -y build-essential curl git ca-certificates
# Rust toolchain (rustup; the version used inside this repo is pinned
# in rust-toolchain.toml and is installed on first `cargo` use there)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
. "$HOME/.cargo/env"

cargo build --release --locked --bin esuyo-server
# optional read/write proxy and ingest_bench example:
cargo build --release --locked --bin esuyo-gateway
```

The two binaries land in `./target/release/`. There is no runtime dependency
beyond libc; TLS uses rustls, so no OpenSSL development package is needed.

Python client (any PostgreSQL client works — see §6):

```sh
python3 -m pip install --user 'psycopg[binary]'
python3 -c 'import psycopg; print(psycopg.__version__)'
```

If psycopg is already installed somewhere else on your machine,
put that location on `PYTHONPATH` (or install it as above) so
`import psycopg` works in the commands below.

## 2. First run: start the server, connect, and understand persistence

SCRAM is the default, so a password is required unless you pass `--auth trust`
(loopback only). Use a password file rather than an environment variable so
the password does not appear in your shell history:

Run this from the repository root (the data directory `./db` is created
in place):

```sh
printf '%s\n' 'change-me' > db.password
nohup ./target/release/esuyo-server --data-dir ./db --listen 127.0.0.1:5432 \
    --password-file ./db.password --auth scram \
    > server.log 2>&1 < /dev/null &
echo $! > server.pid
sleep 1
python3 -c 'import psycopg; c = psycopg.connect("host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me", autocommit=True); print(c.execute("select version()").fetchone())'
```

Verified output:

```text
('PostgreSQL 16.0 on esuyo-tsdb 0.1',)
```

Everything lives under `--data-dir`: tables, per-day partitions, the symbol
dictionary, the WAL in `./db/wal`, and the on-disk format marker in `.schema`.
Stopping and restarting the server with the **same** data dir keeps all rows;
pointing it at a new, never-used directory gives you an empty database. There
is no separate `initdb`. `kill $(cat server.pid)` (or Ctrl-C in the foreground)
stops the server gracefully. Do not copy a running data directory — use the
offline backup command in §7.

Verification detail: on the shared host the same command used `--listen
127.0.0.1:19650`, a password file containing `owner-pw`, and the password
`owner-pw` in the DSN; the connection check returned the same version string.

## 3. Design your tick table

The first `TIMESTAMP` column is the **designated timestamp**: it routes each
row into a `YYYY.MM.DD/<table>/` daily partition. Everything else is a scalar
column. Types that matter for tick data:

| Type | Use | Notes |
|---|---|---|
| `TIMESTAMP` | event time | UTC wall clock; no `TIMESTAMPTZ` type exists. |
| `SYMBOL` | `sym`, venue, side | Dictionary-encoded, fast equality and `CLUSTER BY`. Cannot contain `\n`/`\r`. |
| `DOUBLE` | price, size | Fast vectorised aggregates; float arithmetic (expected rounding). |
| `NUMERIC` | exact decimal price | Unconstrained means no rounding; exact VWAP. |
| `LONG` / `BIGINT` | quantity, sequence | `sum()` returns a Python `Decimal` (exact). |
| `BOOL` | flags | No NULL sentinel. |

Recommended shape for a real feed:

```sql
CREATE TABLE trades (
    ts   TIMESTAMP,
    sym  SYMBOL,
    px   NUMERIC,
    qty  BIGINT
) CLUSTER BY (sym);
```

The loader in §4.2 creates `trades` with exactly this schema (the same
`--ddl` is passed there); keep one schema per table for the whole guide.
`CLUSTER BY (sym)` keeps sealed partitions sorted by symbol with a slice
index, which speeds up per-symbol buckets and `LATEST ON`. For keyed
upserts, declare a primary key:

```sql
CREATE TABLE keyed (ts TIMESTAMP, sym SYMBOL, px DOUBLE,
                    PRIMARY KEY (sym, ts));
INSERT INTO keyed VALUES ('2026-01-05 09:30:00','AAPL',100.0)
  ON CONFLICT (sym, ts) DO UPDATE SET px = excluded.px;
```

The conflict target is mandatory.

## 4. Load your data

### 4.1 A tiny pair of CSVs to try first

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


### 4.2 The built-in CSV loader (small and medium files)

Run this from the repository root, with the two CSVs from §4.1 in the
current directory. The first command passes the §3 schema explicitly
with `--ddl` so `trades` keeps that one schema:

```sh
python3 scripts/load_csv.py trades.csv \
    --table trades --replace --yes \
    --ddl "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px NUMERIC, qty BIGINT) CLUSTER BY (sym)" \
    --dsn "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me"
python3 scripts/load_csv.py quotes.csv \
    --table quotes --replace --yes \
    --dsn "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me"
```

Verified output for an 8-row `trades.csv`:

```text
NOTICE: naive timestamps are stored as written (UTC wall clock); no zone is assumed or converted. Offset policy: reject.
-- Inferred CREATE TABLE (override with --ddl/--ddl-file):
CREATE TABLE "trades" (
  "ts" TIMESTAMP,
  "sym" SYMBOL,
  "px" NUMERIC,
  "qty" BIGINT
);
-- Using your --ddl override instead (trusted as written).
LOADED 8 row(s) into trades (time column: ts, 4 columns).
```

Price typing is a deliberate choice: the schema above keeps `px` as exact
`NUMERIC`, which is what §5's verified output shows. If you instead want
the fast float path, pass a `DOUBLE` version of the `--ddl` above
*instead of* that load (not after it), and expect §5's `Decimal` results
to come back as Python floats.

Useful flags (all verified in `scripts/load_csv.py --help`):

- `--time-column ts` — choose the designated timestamp explicitly.
- `--ddl "..."` / `--ddl-file f.sql` — replace the inferred DDL.
- `--dry-run` — validate and print the DDL without connecting.
- `--null NA --null missing` — add NULL spellings (default: empty field).
- `--delimiter ';' --quote '"'` — non-comma or differently quoted input.
- `--epoch-unit ms` — numeric epoch timestamps (s/ms/us/ns).
- `--tz convert-utc` — accept offset/`Z` values and normalise to UTC (default
  is `reject`: naïve values are stored verbatim, offsets are refused so no
  zone is ever guessed).
- `--sample-rows 50000` — widen the type-inference sample.
- `--max-bad-rows N`, `--chunk-bytes N` — error budget and streaming chunk.
- `--yes` — skip the confirmation prompt (only prompts on a TTY).
- `.gz` files are accepted by the same command.

A bad row aborts the whole load and is reported with its physical CSV line
number; COPY is all-or-nothing.

### 4.3 From pandas (optional)

This optional recipe is for users who already have pandas; it uses the same verified COPY shape as the large-file loader in §5.1:

```python template
import io
import pandas as pd
import psycopg

DSN = "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me"
df = pd.DataFrame(
    [
        ("2026-12-11 09:30:00", "AAPL", 100.0, 10),
        ("2026-12-11 09:31:00", "AAPL", 101.0, 20),
    ],
    columns=["ts", "sym", "px", "qty"],
)

buf = io.StringIO()
df.to_csv(buf, index=False, header=False, sep=",")
buf.seek(0)
with psycopg.connect(DSN, autocommit=True) as conn, conn.cursor() as cur:
    with cur.copy("COPY trades (ts, sym, px, qty) FROM STDIN WITH "
                  "(FORMAT csv, DELIMITER ',', NULL '')") as copy:
        copy.write(buf.getvalue())
```

Naive `datetime64` values are written as `YYYY-MM-DD HH:MM:SS`; use
`--tz convert-utc` semantics yourself in Python if your frames are tz-aware —
the wire format carries no zone.

## 5. Query cookbook

Run all ten against the tiny CSVs above; see
[`examples/own_data_queries.sql`](../examples/own_data_queries.sql) for the
same ten query shapes against the 10M-row dataset.

```sh
python3 - <<'PY'
import psycopg
conn = psycopg.connect(
    "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me",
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

Verified output (8 trades / 6 quotes, prices inferred as NUMERIC):

```text
1  rows and volume per symbol -> [('AAPL', 5, Decimal('150')), ('MSFT', 3, Decimal('18'))]
2  VWAP per symbol -> [('AAPL', Decimal('109.8666666666666667')), ('MSFT', Decimal('211.1111111111111111'))]
3  weighted average with wavg (same answer, weight first) -> [('AAPL', Decimal('109.8666666666666667')), ('MSFT', Decimal('211.1111111111111111'))]
4  30-minute OHLC-style bars (SAMPLE BY) -> 5 rows, e.g. (datetime.datetime(2026, 12, 11, 9, 30), 'AAPL', Decimal('101.0000000000000000'), 3, Decimal('60'))
5  VWAP inside each bar -> 5 rows, e.g. (datetime.datetime(2026, 12, 11, 9, 30), 'AAPL', Decimal('101.3333333333333333'))
6  emit empty bars with FILL(NULL) -> 6 rows, e.g. (datetime.datetime(2026, 12, 11, 9, 45), 'AAPL', None, 0)
7  last trade per symbol -> [('AAPL', datetime.datetime(2026, 12, 12, 9, 30), Decimal('120.0'), 50), ('MSFT', datetime.datetime(2026, 12, 11, 10, 5), Decimal('220.0'), 7)]
8  last quote at or before each trade (ASOF JOIN) -> 8 rows; AAPL 09:30 matched q.px = 99.0
9  VWAP of quotes in a window around each trade (WINDOW JOIN) -> 8 rows; AAPL 09:30 = Decimal('101.1333333333333333')
10  recent trades in a time range -> 5 rows, newest first
```

### 5.1 Large files: streaming COPY, batching, partial loads

Run this only after §5: the loader below recreates `trades` and `quotes`
with a `DOUBLE` price schema on the generated dataset, so §5's ten
queries no longer describe the tiny-CSV results above.

`COPY ... FROM STDIN` streams from the client; server-side file paths are
refused (`42501`) unless the server is started with `--copy-dir` and the
session is a superuser (table privileges alone never suffice). psycopg's
`cur.copy()` is the reliable path. `examples/load_ticks.py` is a complete,
verified loader that recreates the tables and streams in 1 MiB blocks:

```sh
python3 examples/gen_ticks.py --out-dir ./tickdata --trades 1000000 --quotes 200000
python3 examples/load_ticks.py \
    --dsn "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me" \
    --dir ./tickdata
```

Its COPY spells out both options — **always do this**, because setting `NULL`
without `DELIMITER` silently leaves the delimiter as TAB (rough edge #1):

```sql template
COPY trades (ts, sym, px, qty) FROM STDIN WITH
  (FORMAT csv, HEADER true, DELIMITER ',', NULL '');
```

(The block above is the statement the loader issues; it is shown for
reference — stream data with the loader or a client `copy()` call rather
than pasting it on its own.)

`COPY` is atomic: one bad row leaves zero rows. For a partial load, split the
file on row boundaries first (`split -l 1000000`), or filter with a tool such
as `awk`/`csvcut`, and COPY each part into the same table. The engine appends;
it does not replace. If you need to retry a part, delete that day first:

```sql
DELETE FROM trades WHERE ts >= '2026-01-05' AND ts < '2026-01-06';
```

Deletes mask rows in place; space is reclaimed by `VACUUM`, `SEAL`, or
`COMPRESS` (§7). `--copy-chunk-rows 100000` (server default) controls the
invisible chunk size; it does not weaken COPY's all-or-nothing guarantee.

### Rules that save time

- `SAMPLE BY <n><unit>` (`us|ms|s|m|h|d|M|y`, bare units like `h`/`M`
  allowed; `w` is a Monday-aligned calendar week) needs a designated
  `TIMESTAMP` column and has **no separate `GROUP BY`**. Add `FILL(NULL|PREV|LINEAR|<n>)`
  for gaps, `ALIGN TO FIRST OBSERVATION` to anchor buckets to the first
  row instead of the epoch, `ALIGN TO CALENDAR WITH OFFSET 'hh:mm'` to
  shift bucket starts, and `FROM '…' TO '…'` to anchor/fill an explicit
  range. `FILL(NULL)` gives counts `0` and other aggregates
  `NULL` in empty buckets.
- `LATEST ON <ts> PARTITION BY sym` puts `WHERE` **after** the clause.
- `ASOF JOIN` matches the last right row at or before each left row; `LT JOIN`
  is strict `<`; add `TOLERANCE 1m` to reject stale matches.
- `WINDOW JOIN ... RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING` aggregates
  right-hand rows per left row. Aggregate arguments may reference **only the
  right table**; `WJ1` selects prevailing-row semantics.
- Rolling stats: `mavg(px, 20) OVER (PARTITION BY sym ORDER BY ts)`,
  `deltas(px) OVER (...)`, `fills(px) OVER (...)`, `percentile_cont(0.95)
  WITHIN GROUP (ORDER BY px)`. `last(px) OVER (...)` is **not** supported as a
  window aggregate — use `LATEST ON` or a `WINDOW JOIN` with `LAST(q.px)`.
- `sum(qty)` on `LONG` comes back as `Decimal`, not `int`.
- Time zones: timestamps are UTC wall-clock values. An aware literal
  (`'2026-12-11T10:00:00+01:00'`) is silently normalised to `09:00:00` UTC on
  insert (verified); a naïve literal is stored verbatim. There is no
  `TIMESTAMPTZ` type, so choose one convention for your feed.
- `EXPLAIN SELECT sym, count(*) FROM trades GROUP BY sym` returns a simple
  plan (`GroupAggregate (keys: sym)` / `Seq Scan on trades`) — verified.

## 6. Clients

- **psql** — verified with `psql 16.16`:
  `PGPASSWORD=change-me psql -h 127.0.0.1 -p 5432 -U esuyo -d esuyo`.
  Type `\d` for tables, `\copy trades FROM 'trades.csv' WITH (FORMAT csv,
  HEADER true)` for client-side file loads.
- **psycopg 3** — `pip install 'psycopg[binary]'`, then
  `psycopg.connect("host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me", autocommit=True)`.
  Use `autocommit=True`: `ROLLBACK` is advisory and does not undo writes
  (rough edge #9).
- **JDBC** — the standard PostgreSQL driver (org.postgresql:postgresql:42.7.4)
  connects with `jdbc:postgresql://127.0.0.1:5432/esuyo`.
- **Grafana** — use its PostgreSQL data source; `SAMPLE BY` queries return
  ordinary columns.
- **Gateway** — `esuyo-gateway --listen 127.0.0.1:6543 --node <pg@repl> ...`
  is a read/write proxy for replication setups; see [GATEWAY.md](GATEWAY.md).

## 7. Operations

Stop the server before offline operations:

```sh
kill $(cat server.pid); sleep 1
./target/release/esuyo-server admin backup ./db ./backup-2026-12-15
./target/release/esuyo-server admin verify ./backup-2026-12-15
./target/release/esuyo-server admin restore ./backup-2026-12-15 ./db-restored
```

Verified on this tree (after the §5.1 large load): all three printed
matching sizes, `files=243 bytes=167829226` for `BACKUP`, `VERIFY` and
`RESTORE` (your counts will differ with your dataset size).
Destinations must not exist or be empty.

The offline commands above stop the server, so start it again on the same
data directory before the SQL maintenance below:

```sh
nohup ./target/release/esuyo-server --data-dir ./db --listen 127.0.0.1:5432 \
    --password-file ./db.password --auth scram \
    > server.log 2>&1 < /dev/null &
echo $! > server.pid
sleep 1
```

Other maintenance, from SQL (`autocommit=True`):

```sql
VACUUM TABLE trades;                         -- reclaim deleted/updated space
VACUUM TABLE trades FOR DATE '2026-01-05';
SEAL TABLE trades FOR DATE '2026-01-05';      -- close a day (needs CLUSTER BY)
COMPRESS TABLE trades FOR DATE '2026-01-05'; -- requires a closed partition
ALTER TABLE trades SET GROUPED sym;           -- build a symbol index
```

(`ALTER TABLE trades SET SORTED ts` is not run here: it requires the rows
to already be sorted by `ts`, which the generated dataset is not.)
`SEAL`/`COMPRESS` on a plain `CLUSTER BY` table with rows were verified to
succeed and preserve all rows. For full options see [OPERATIONS.md](OPERATIONS.md)
and [CLUSTERING.md](CLUSTERING.md). Optional HTTP health/metrics:
`--metrics-listen 127.0.0.1:9100` exposes `/health`, `/ready`, `/metrics`.

## 8. Honest limits

| Limit | What happens | Workaround |
|---|---|---|
| Linux only | No Windows/macOS v1 build | Use a Linux host or container. |
| No `TIMESTAMPTZ` | Offsets normalised to UTC, naïve stored verbatim | Pick one convention; convert in the client. |
| `FILL(...)` on a filtered query | Emits buckets across a wider range than the filter suggests | Verify row counts; compute gaps in SQL if needed. |
| Server-side `COPY ... FROM '/path'` | Rejected `42501` by default, and for non-superuser sessions even with `--copy-dir` | Stream via `cur.copy()` / `\copy`, or start with `--copy-dir` and connect as superuser. |
| Transactions | `ROLLBACK` is advisory; savepoints are no-ops | Use `autocommit=True` and rely on atomic COPY. |
| `MERGE`, recursive CTEs, unsupported correlated shapes | `0A000` refused | Rewrite as supported joins/CTEs. |
| `last(px) OVER (...)` | Unsupported window aggregate | `LATEST ON` or `WINDOW JOIN ... LAST(q.px)`. |
| Backup is offline | Live data dir is locked | Stop the server first. |
| Minimum BIGINT / TIMESTAMP | Reserved as NULL sentinels | Avoid the exact minimum value. |
| NUL byte in SYMBOL/VARCHAR/TEXT | Rejected `22023` | Strip NUL bytes before load (newlines/CRs are fine). |

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `missing data for column "s"` on a comma CSV | `NULL` was given without `DELIMITER ','` — spell out both. |
| Loader reports one bad row but zero rows loaded | COPY is atomic; fix the reported CSV line and reload. |
| Prices have fewer digits than the source | `NUMERIC(p,s)` rounds; use unconstrained `NUMERIC` or `DOUBLE`. |
| A query with `SAMPLE BY` fails about `GROUP BY` | `SAMPLE BY` replaces `GROUP BY`; remove the clause. |
| `ON CONFLICT DO UPDATE requires a conflict target` | Write `ON CONFLICT (sym, ts) DO UPDATE ...`. |
| `FOR DATE expects a date string literal` | Quote the date: `FOR DATE '2026-01-05'`. |
| Connection refused after starting in background | Bind failed (often port in use); check `server.log`. Redirect all three streams with `nohup ... >log 2>&1 < /dev/null &`. |
| Client killed mid-`SEAL` | Verified (400k-row table, client killed ~0.15 s into `SEAL`): the `SEAL` outcome is unknown to the dead client, but follow-up DDL completed promptly (0.15 s) and the server stayed healthy — no restart needed. If DDL does hang on a much larger seal, restart the server (the lock is process-local). |
| `sum(qty)` is a `Decimal` | Exact numeric sums are intentional; cast to float in Python if needed. |

## 10. Running the ten-query example yourself

The example scripts generate a trades/quotes dataset, load it with
`COPY`, and run the ten queries in §5–§6. The sizes below (1M trades /
200k quotes) keep the run to a couple of minutes; drop the size flags
for the scripts' 10M-trades / 2M-quotes defaults:

```sh
python3 examples/gen_ticks.py --out-dir ./tickdata --trades 1000000 --quotes 200000
python3 examples/load_ticks.py \
  --dsn "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me" \
  --dir ./tickdata
python3 examples/run_queries.py \
  --dsn "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me"
```

Absolute timings depend on the machine, dataset size and whether
other work is competing for CPU, so this guide does not quote
throughput numbers for them; run the scripts on your own hardware
to get figures that apply to your deployment. See
[`examples/README.md`](../examples/README.md) for the shapes and
options.
