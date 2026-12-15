# Runnable "own tick data" example

This directory is the executable companion to
[`docs/GETTING-STARTED.md`](../docs/GETTING-STARTED.md). It generates a
deterministic synthetic trades/quotes dataset, loads it with psycopg COPY, and
runs ten time-series queries with timings. Everything below was run end to end
against the release build of this tree on 2026-12-15.

## Files

| File | Purpose |
|---|---|
| `gen_ticks.py` | Generate CSVs (default 10,000,000 trades + 2,000,000 quotes over 10 UTC days). |
| `load_ticks.py` | Recreate `trades`/`quotes` tables and stream both CSVs with one COPY each. |
| `own_data_queries.sql` | The same ten queries as SQL, with expected shapes. |
| `run_queries.py` | Run those ten queries over psycopg and print row counts and timings. |
| `_lifecycle_probe.py`, `_doc_probe.py`, `_psql_copy_check.sql` | Small helpers used to verify the maintenance, UTC and psql `\copy` steps in `docs/GETTING-STARTED.md`; not needed for the dataset example. |

## Run it

```sh
# 1. Start a server (see docs/GETTING-STARTED.md §2)
# 2. Generate data (small first, then full size)
python3 examples/gen_ticks.py --out-dir ./tickdata --trades 1000000 --quotes 200000
python3 examples/gen_ticks.py --out-dir ./tickdata-10m        # default 10M / 2M

# 3. Load
PYTHONPATH=$HOME/bench/pyclient python3 examples/load_ticks.py \
  --dsn "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo password=owner-pw" \
  --dir ./tickdata-10m

# 4. Query
PYTHONPATH=$HOME/bench/pyclient python3 examples/run_queries.py \
  --dsn "host=127.0.0.1 port=19650 dbname=esuyo user=esuyo password=owner-pw"
```

Use your own port/password; 19650/`owner-pw` are the values used on the
shared verification host. `gen_ticks.py` accepts `--days`, `--start-date`,
`--seed`, `--trades` and `--quotes`; it is deterministic for a given seed.

## Verified timings (10M trades + 2M quotes)

| Step | Result |
|---|---|
| Generate 10M trades + 2M quotes | 111 s; 377.7 MB + 73.6 MB CSV |
| COPY trades | 7.31 s (~1,367k rows/s) |
| COPY quotes | 1.46 s (~1,370k rows/s) |
| Query 1, group by symbol | 0.023 s, 8 rows |
| Query 2, `vwap` by symbol | 0.056 s, 8 rows |
| Query 3, `wavg` by symbol | 0.051 s, 8 rows |
| Query 4, 30-minute bars | 0.058 s, 1,520 rows |
| Query 5, VWAP in each bar | 0.327 s, 1,520 rows |
| Query 6, `FILL(NULL)` 15m bars | 0.172 s, 3,376 rows |
| Query 7, `LATEST ON` | 0.017 s, 8 rows |
| Query 8, `ASOF JOIN` | 15.98 s, 10,000,000 rows |
| Query 9, `WINDOW JOIN` | 17.76 s, 10,000,000 rows |
| Query 10, range + `LIMIT 5` | 0.406 s, 5 rows |

`ASOF`/`WINDOW JOIN` stream one output row per trade, so their ~16–18 s is
mostly Python row conversion of 10M rows, not scanning. Timings were taken
with `~/bench/run/quiet` on `agent@192.168.5.56` so no cargo build or test was
competing; treat them as spot measurements on that host, not guarantees.

## Expected shapes

Queries 1–3 and 7 return one row per symbol (8 symbols). Query 4–6 return
one row per 30m/15m bucket and symbol. Queries 8–9 return one row per trade.
Query 10 returns five rows, newest first. Exact numbers depend on
`--trades`/`--quotes`/`--seed`.

Prices are `DOUBLE` here, so query 7 really returns the last price. With
`NUMERIC` prices (the default inference of `scripts/load_csv.py`), `LATEST ON`
currently returns `NULL` for the price — see
[`docs/OWN-DATA-ROUGH-EDGES.md`](../docs/OWN-DATA-ROUGH-EDGES.md) #14.
