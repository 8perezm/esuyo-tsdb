# Runnable "own tick data" example

This directory is the executable companion to
the [quick start](https://esuyo.com/tsdb/docs/quick-start/). It generates a
deterministic synthetic trades/quotes dataset, loads it with psycopg COPY, and
runs ten time-series queries and prints timings for them.

## Files

| File | Purpose |
|---|---|
| `gen_ticks.py` | Generate CSVs (default 10,000,000 trades + 2,000,000 quotes over 10 UTC days). |
| `load_ticks.py` | Recreate `trades`/`quotes` tables and stream both CSVs with one COPY each. |
| `own_data_queries.sql` | The same ten queries as SQL, with expected shapes. |
| `run_queries.py` | Run those ten queries over psycopg and print row counts and timings. |
| `_lifecycle_probe.py`, `_doc_probe.py`, `_psql_copy_check.sql` | Small helpers used to verify the maintenance, UTC and psql `\copy` steps in the documentation; not needed for the dataset example. |

## Run it

```sh
# 1. Start a server (see https://esuyo.com/tsdb/docs/quick-start/)
# 2. Generate data (small first, then full size)
python3 examples/gen_ticks.py --out-dir ./tickdata --trades 1000000 --quotes 200000
python3 examples/gen_ticks.py --out-dir ./tickdata-10m        # default 10M / 2M

# 3. Load (psycopg must be importable; add it to PYTHONPATH if needed)
python3 examples/load_ticks.py \
  --dsn "host=127.0.0.1 port=<port> dbname=esuyo user=<user>" \
  --dir ./tickdata-10m

# 4. Query
python3 examples/run_queries.py \
  --dsn "host=127.0.0.1 port=<port> dbname=esuyo user=<user>"
```

Use your own port and credentials. `gen_ticks.py` accepts `--days`,
`--start-date`, `--seed`, `--trades` and `--quotes`; it is deterministic
for a given seed.

## Timings

The loader and query runner print their own timings. Absolute
values depend on the machine, dataset size and load, so no
throughput figures are quoted here; run the scripts to measure
your deployment. Note that `ASOF`/`WINDOW JOIN` stream one output
row per trade, so for large datasets much of their elapsed time is
client-side row conversion rather than scanning.

## Expected shapes

Queries 1–3 and 7 return one row per symbol (8 symbols). Query 4–6 return
one row per 30m/15m bucket and symbol. Queries 8–9 return one row per trade.
Query 10 returns five rows, newest first. Exact numbers depend on
`--trades`/`--quotes`/`--seed`.

Prices are `DOUBLE` here, so query 7 returns the last price. See
[COPY and CSV files](https://esuyo.com/tsdb/docs/write/copy/) for CSV loading
traps, including type inference for price columns.
