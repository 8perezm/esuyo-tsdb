<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="services/website/assets/readme-dark.png">
    <img src="services/website/assets/readme-light.png" alt="esuyo tsdb: SQL for things that happen over time. An hour of trades drawn as one minute bars.">
  </picture>
</p>

<p align="center">
  <a href="https://esuyo.com/tsdb/">Website</a> ·
  <a href="https://esuyo.com/tsdb/docs">Documentation</a> ·
  <a href="https://esuyo.com/tsdb/docs/quick-start/">Quick start</a> ·
  <a href="LICENSE">Apache 2.0</a>
</p>

**esuyo tsdb** is an open source time-series database. Store prices, readings or
events as they arrive, and query them in SQL with the PostgreSQL client you
already use.

**Every feature is included and open source: clustering, replication, backups and access control.**

<!-- setup-sql
CREATE TABLE trades (ts TIMESTAMP, symbol SYMBOL, price DOUBLE);
CREATE TABLE quotes (ts TIMESTAMP, symbol SYMBOL, bid DOUBLE, ask DOUBLE);
CREATE TABLE readings (ts TIMESTAMP, device SYMBOL, temperature DOUBLE);
-->
```sql
-- One row per minute from every trade
SELECT ts, first(price) AS open, max(price) AS high,
       min(price) AS low, last(price) AS close
FROM trades SAMPLE BY 1m ORDER BY ts;

-- The newest reading from each device
SELECT device, ts, temperature FROM readings
LATEST ON ts PARTITION BY device;

-- The quote in effect when each trade happened
SELECT t.ts, t.price, q.bid, q.ask
FROM trades t ASOF JOIN quotes q ON (t.symbol = q.symbol);
```

## What you get

- **SQL made for time.** Time buckets, latest values, as-of and window joins, and moving calculations.
- **Clients you know.** It speaks the PostgreSQL protocol.
- **Your data by day.** Each day is stored on its own, and older days can move to cheaper storage.
- **Backups that do not stop work.** Full and incremental backups of a running server, and point-in-time recovery.
- **Clusters.** Replicas, automatic leader election, and a gateway that finds the leader for your clients.
- **Access control.** Users, roles and privileges.

## Try it

You need Linux, [Rust](https://rustup.rs) and a C compiler.

```sh
git clone https://github.com/8perezm/esuyo-tsdb.git
cd esuyo-tsdb
cargo build --release --locked --bin esuyo-server

(umask 077; printf '%s\n' 'Change-this-1!' > db.password)
./target/release/esuyo-server --data-dir ./db --password-file ./db.password
```

Then, in another terminal:

```sh
psql -h 127.0.0.1 -U esuyo -d esuyo
```

<!-- setup-sql
DROP TABLE readings;
-->
```sql
CREATE TABLE readings (ts TIMESTAMP, device SYMBOL, temperature DOUBLE);

INSERT INTO readings VALUES
  ('2026-12-11 10:00:00', 'boiler', 71.5),
  ('2026-12-11 10:20:00', 'boiler', 73.5),
  ('2026-12-11 10:40:00', 'freezer', -18.0);

SELECT ts, device, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, device;
```

The [quick start](https://esuyo.com/tsdb/docs/quick-start/) continues from here.

## Documentation

| | |
|---|---|
| [Connect](https://esuyo.com/tsdb/docs/connect/) | Use it from your application |
| [Model your data](https://esuyo.com/tsdb/docs/model/tables/) | Tables, types, keys and indexes |
| [Load data](https://esuyo.com/tsdb/docs/write/copy/) | Inserts, COPY and CSV files |
| [Query](https://esuyo.com/tsdb/docs/query/bars/) | Time-series SQL, with examples and results |
| [Run it](https://esuyo.com/tsdb/docs/run/configuration/) | Configuration, backups and clusters |
| [Reference](https://esuyo.com/tsdb/docs/reference/sql-statements/) | Every statement, function and flag |

## Contributing

Contributions of every kind are welcome: code, documentation, examples and bug
reports. Found a problem or have an idea? Open an issue.
[CONTRIBUTING.md](CONTRIBUTING.md) shows how to build and test, and
[SECURITY.md](SECURITY.md) how to report a vulnerability privately.

## License

[Apache License 2.0](LICENSE)
