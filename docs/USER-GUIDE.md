# User guide

This guide is for someone who has never seen esuyo-tsdb. It installs the
server from source on Linux, runs it, connects with `psql` and with Python
(psycopg 3), loads data, and works through every query feature — including
the time-series extensions — then covers replication, Raft, the gateway,
backup, and the limits.

[`README.md`](../README.md) is the project overview; the linked documents
in [`docs/`](.) are the detailed references. This guide links to them
instead of repeating them.

> **Good to know up front** (listed in detail in
> [Limits and differences from PostgreSQL](#limits-and-differences-from-postgresql)):
> `UPDATE` ([Updating rows](#updating-rows)) and `VACUUM` (space
> reclamation, see [Deleting rows](#deleting-rows)) are supported.
> `DELETE` is supported with a
> few limits ([Deleting rows](#deleting-rows)); the
> `SMALLINT`/`INTEGER`/`REAL`/`NUMERIC`/`SERIAL` families are real
> column types now ([Integer, numeric and serial types](#integer-numeric-and-serial-types));
> `ALTER TABLE` (including renames and `DROP COLUMN IF EXISTS`) is
> supported ([Altering a table](#altering-a-table)); and `COPY` is
> all-or-nothing ([Loading data with COPY](#loading-data-with-copy)).

## What this is

A Rust time-series database: memory-mapped column files in daily
partitions, an embedded SQL engine, and a server speaking enough of the
PostgreSQL wire protocol (3.0) for `psql`, psycopg 3, JDBC (pgjdbc) and
Grafana's PostgreSQL data source to connect. Optional pieces: manual
leader/replica replication or Raft consensus, a read gateway, and offline
backup/restore.

v1 supports **Linux only**. Windows and macOS are not supported for v1.

Placeholder convention for this guide: `<name>` marks a value you
substitute before running a command. Blocks fitted with the `template`
fence label need a differently-started server behind them (a stopped
server, `--copy-dir`, configured tiers, a running cluster or gateway);
every other command block runs as-is, in order, with the values shown.

## Install on Linux from source

You need a checkout of this repository and a Rust toolchain (the
version used inside this repository is pinned in
`rust-toolchain.toml`), and —
for the `ring` cryptography used by the server — a C compiler and Perl
(the container build in [`packaging/Dockerfile`](../packaging/Dockerfile)
installs `gcc` and `perl` for the same reason). On Debian/Ubuntu:

```sh
sudo apt-get install -y gcc perl
```

If Rust is not installed, the same rustup invocation CI uses
([`azure-pipelines.yml`](../azure-pipelines.yml)) works:

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.100.1
export PATH="$HOME/.cargo/bin:$PATH"
```

Build the server (and optionally the gateway):

```sh
cd <this-repository>
cargo build --release --locked --bin esuyo-server
cargo build --release --locked --bin esuyo-gateway   # optional, see Gateway
./target/release/esuyo-server --help
```

The binaries are in `target/release/`. Copy them somewhere on your
`PATH` (e.g. `/usr/local/bin/`) if you like; container and systemd
packaging examples that are *not* installed by the build live in
[`packaging/`](../packaging/) — start with the header comments there.

For local experiments you can also run the gateway/server from
`target/release/` directly, as every example below does.

## Start the server and connect with psql

The server needs a password by default (SCRAM authentication), from
`--password-file` or the `ESUYO_PASSWORD` environment variable. The data
directory is created if needed. Open two terminals:

```sh
# terminal 1 — the server
export ESUYO_PASSWORD='change-me'
./target/release/esuyo-server --data-dir ./db --listen 127.0.0.1:5432
```

```sh
# terminal 2 — psql (any PostgreSQL client works the same way)
export PGPASSWORD='change-me'
psql -h 127.0.0.1 -p 5432 -U esuyo -d esuyo
```

Defaults worth knowing (full flag list: `esuyo-server --help` and
[`docs/PROTOCOL.md`](PROTOCOL.md)): listen `127.0.0.1:5432`, the single
accepted user name is `esuyo`, auth `scram`, database name `esuyo` in
the examples (the same `-d esuyo` used by `README.md` and the
real-client scripts). There is exactly one PostgreSQL user and no
per-table privileges. Ctrl-C stops the server gracefully. For a
throwaway demo, `--data-dir :memory:` runs an in-memory engine whose
data is lost on exit.

Useful session checks once connected:

```sql
SHOW esuyo_role;        -- text value: standalone, leader or replica
SELECT version();       -- reports a 16.0-compatible server string
\dt                     -- psql meta-commands work (see docs/PROTOCOL.md
\d trades               -- for exactly which ones are verified)
```

Timestamps over the wire are UTC. psql renders a plain `TIMESTAMP`
without fractional padding when the value has none
(`2026-12-11 10:00:00`, no `.000000`), as in the outputs below; values
with a fractional part show it.

## Create a table and insert data

Column types are `BOOLEAN`, `SMALLINT`, `INTEGER`, `BIGINT`/`LONG`,
`REAL`, `DOUBLE`, `NUMERIC(p,s)`, `TIMESTAMP`, `TIMESTAMPTZ`
(alias `TIMESTAMP WITH TIME ZONE`), `DATE`, `TIME`, and
`SYMBOL` (dictionary-encoded), `VARCHAR`/`TEXT` (per-partition offsets + blob; see [TEXT vs SYMBOL](#text-vs-symbol-which-string-type-when));
`SMALLSERIAL`/`SERIAL`/`BIGSERIAL` add a generated sequence. Widths,
aliases, aggregate result types, and the Raft-mode refusal of serial
are in [Integer, numeric and serial types](#integer-numeric-and-serial-types).
`PRIMARY KEY` column/table decorations in `CREATE TABLE` are
supported - see [Keyed tables](#keyed-tables-primary-key-on-conflict-truncate-ctas-update--from-delete--using-views).
`NOT NULL`, `DEFAULT`, `CHECK` and `GENERATED ALWAYS AS (...) STORED`
column/table constraints are supported in `CREATE TABLE` and
`ALTER TABLE` - see
[Constraints and column defaults](#constraints-and-column-defaults).
`FOREIGN KEY` / `REFERENCES` are refused with `0A000`.

The first `TIMESTAMP` column is the table's *designated* time column:
each row is routed to the daily partition named by its UTC date, and
`NULL` there is rejected. A table with no `TIMESTAMP` column uses the
1970-01-01 partition. This example dataset is used throughout the guide:

```sql
CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
INSERT INTO trades VALUES
  ('2026-12-11 09:30:00', 'AAPL', 100.0, 10),
  ('2026-12-11 09:31:00', 'AAPL', 101.0, 20),
  ('2026-12-11 09:32:00', 'AAPL', 102.0, 30),
  ('2026-12-11 10:05:00', 'AAPL', 110.0, 40),
  ('2026-12-11 09:30:00', 'MSFT', 200.0,  5),
  ('2026-12-11 09:45:00', 'MSFT', 210.0,  6),
  ('2026-12-11 10:05:00', 'MSFT', 220.0,  7),
  ('2026-12-12 09:30:00', 'AAPL', 120.0, 50);
CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE);
INSERT INTO quotes VALUES
  ('2026-12-11 09:29:00', 'AAPL',  99.0),
  ('2026-12-11 09:31:00', 'AAPL', 101.5),
  ('2026-12-11 09:31:00', 'AAPL', 101.6),
  ('2026-12-11 10:00:00', 'AAPL', 109.0),
  ('2026-12-11 09:30:00', 'MSFT', 199.0),
  ('2026-12-11 09:50:00', 'MSFT', 215.0);
```

`CREATE TABLE IF NOT EXISTS`, `CREATE OR REPLACE TABLE` and
`DROP TABLE [IF EXISTS]` exist; `INSERT` takes an optional column list
and also exists as `INSERT ... SELECT`. An unquoted `DEFAULT` cell in
`VALUES` (or a whole `INSERT ... DEFAULT VALUES`) uses the column's
default from `ALTER COLUMN ... SET DEFAULT`; a column without a
default becomes NULL (or fails the NOT NULL check on a serial column).
`INSERT ... RETURNING <exprs>` (including `RETURNING *`) reports the
stored rows, so serial ids can be read back in one statement;
`DELETE ... RETURNING <exprs>` (also `RETURNING *`, expressions and
aliases) reports the rows that DELETE removed, with the projected
expressions' result types. The SQL summary (joins,
subqueries, CTEs, set operations, expressions, scalar functions,
aggregates) is in [`README.md`](../README.md#sql).

**Release note (N5, breaking): decimal literals are `numeric`, not
`double precision`.** A literal
with a decimal point or exponent (`1.5`, `2e3`) has PostgreSQL's
`numeric` type (OID 1700), so `SELECT 1.5` is reported as `numeric`
and arithmetic such as `0.1 + 0.2` is exact. Integers that fit in
`bigint` stay `bigint`; larger ones promote to `numeric`. Casts to an
integer round half away from zero (`2.5::bigint` is `3`), as in
PostgreSQL. When a decimal literal is used against a `DOUBLE`/`REAL`
column, it is folded to a float during planning, so float predicates
and arithmetic keep their usual behaviour and performance; untyped
(OID 0) text parameters containing a decimal point follow the same
numeric inference, while explicitly typed float/numeric parameters
are unchanged.

```sql
SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym;
```

```text
 sym  | count | sum
------+-------+-----
 AAPL |     5 | 150
 MSFT |     3 |  18
(2 rows)
```

Outside an explicit block, statements autocommit. Inside
`BEGIN` … `COMMIT`, `INSERT`, `INSERT … SELECT`, `COPY FROM`,
`UPDATE`, `DELETE`, `UPDATE … FROM`, `DELETE … USING` and `TRUNCATE`
are **transactional on both in-memory and disk tables**: changes are
staged per session and other sessions cannot see them until `COMMIT`,
at which point they appear all at once (across day partitions, across
several tables in one block, replicas and Raft). `ROLLBACK`, a dropped
connection, or a crash before `COMMIT` discards them. Your own session
*can* read its staged changes back — selects, aggregates, joins and
write targets see committed plus staged/overlay data — while other
sessions see nothing until `COMMIT`. `COMMIT` of a failed block
discards everything staged and answers with the `ROLLBACK` tag, exactly
like PostgreSQL. `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` undo to the
savepoint correctly (unknown names are error `3B001`), and after an
error the block is in the PostgreSQL failed state — statements are
rejected with `25P02` until `ROLLBACK` or `ROLLBACK TO SAVEPOINT`.
In-memory tables use a private per-session shadow (a concurrent
committed change makes `COMMIT` fail `40001` rather than clobber it);
disk tables use a sparse per-session overlay of tombstones, update
patches and staged inserts, published as one atomic `TxDmlCommit` WAL
record (kind 38) or standalone `.tx/txdml-<txid>` journal. Disk
`UPDATE`/`DELETE` take table-granularity locks held to block end
(a second *writer* waits and rechecks; INSERT-only transactions keep
flowing). These locks do **not** make DDL from another session wait:
`ALTER`/`DROP`/`RENAME`/`TRUNCATE` by another session can succeed at
once while your block is still open (see "DDL and open transactions"
below), and commit-time validation then returns `40001` / `23505` on
conflicts. Three behaviours differ from PostgreSQL and are worth
knowing: (1) **unique/PK enforcement is deferred to `COMMIT`** for
staged inserts — a duplicate-key `INSERT` inside a block succeeds as a
statement and the whole block then fails `COMMIT` with `23505`
(PostgreSQL raises `23505` at the `INSERT` itself and puts the block
in the failed state); (2) a staged `TRUNCATE` does not lock other
readers out — they keep seeing the committed rows until `COMMIT`
(PostgreSQL's `AccessExclusive` lock makes them wait), though the
visibility result is the same; (3) `UPDATE` of a primary-key column
is rejected by the planner. The isolation level actually provided is
**read committed** (that is what `SHOW transaction_isolation`
reports; `SET TRANSACTION ISOLATION LEVEL …` is remembered for
`SHOW` but does not change semantics — in-memory shadow tables are
the one snapshot-isolated exception, see the design note).
**DDL** (`CREATE`/`DROP`/`ALTER`/`RENAME TABLE`, `SEAL`,
`COMPRESS`, `VACUUM`, …) still runs immediately inside a block (after
publishing any staged rows first, preserving statement order) with a
`WARNING` that it is not covered by the transaction; a later `ROLLBACK`
repeats a warning listing exactly what remains applied. Publishing is
permanent: rows (including a staged `TRUNCATE`) published in front of
an in-block DDL statement stay applied — visible to other sessions —
even if you then `ROLLBACK`. For example,
`BEGIN; TRUNCATE t; ALTER TABLE t ADD COLUMN c LONG; ROLLBACK;` leaves
`t` empty: the `ALTER` published the truncate before running. Issue
DDL in a block only when you are sure you want the earlier staged
changes committed at that point. The one refused
shape is `COPY … TO` / `SUBSCRIBE` by the owning session while rows are
staged/shadowed (`0A000`) — commit first. `COPY FROM` into a keyed
table remains refused (`0A000`; use `INSERT … ON CONFLICT`), and
`INSERT … ON CONFLICT` on a keyed disk table inside a block is
refused/publish-first. Staged and shadow data is bounded by the query
memory limit (`53200` when exceeded, nothing staged/statement restored).
Full semantics, including what autocommit-off drivers experience, are in
the transactions section below. See also
[Limits](#limits-and-differences-from-postgresql).

On disk (standalone layout in [`README.md`](../README.md#on-disk-layout)):

```text
db/
  sym                              shared symbol dictionary (length-prefixed entries)
  2026.12.11/trades/.schema        one `name:type` line per column
  2026.12.11/trades/ts             flat fixed-width little-endian columns
  2026.12.11/trades/sym            …
  2026.12.12/trades/…
  wal/                             write-ahead log segments
```

One directory per UTC day per table (plus an empty
`1970.01.01/<table>` schema-only partition created at `CREATE TABLE`);
that split is what makes
date-range scans cheap, and it is also why `SAMPLE BY`, `LATEST ON` and
partition sealing below are organized the way they are.

## Scalar functions: maths, strings and time

In addition to the core functions summarized in
[`README.md`](../README.md#sql), the following scalar functions work in
`SELECT` lists, `WHERE`, `GROUP BY`, `ORDER BY` and grouped expressions.
They are strict (NULL in → NULL out) except `iif`, which follows `CASE`
semantics; they work the same way on in-memory and on-disk partitions,
with sealed data, tombstones and updates.

**Maths.** `log(x)` is base 10 and `log(b, x)` is base `b`; `cbrt`,
`sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2(y, x)`, `pi()` and
`random()` return `double precision`. `signum(x)` is the kdb+ name for
`sign(x)`. `mod(a, b)` and `div(a, b)` keep integer types for integer
inputs and exact `numeric` for numeric inputs; `div` truncates toward
zero (`div(-7, 3) = -2`). `ceiling(x)` is an alias for `ceil(x)`.
`width_bucket(x, low, high, count)` is 1-based, with 0 and `count + 1`
for out-of-range operands. `xbar(width, x)` (also `bar`) rounds a number
down to a multiple of `width`; with a text interval and a timestamp it
rounds the timestamp down to a stride since the epoch.

```sql
SELECT log(100), log(2, 8), cbrt(27), signum(-3),
       mod(7, 3), div(-7, 3), ceiling(1.2::DOUBLE),
       width_bucket(5, 0, 10, 2), xbar(5, 12);
-- 2 | 3 | 3 | -1 | 1 | -2 | 2 | 2 | 10
```

`log(0)`, negative logarithms, `asin`/`acos` outside `[-1, 1]`,
division by zero, non-positive `xbar` widths and invalid
`width_bucket` boundaries are errors, never NaN/NULL answers.

A WHERE clause that guards a division, such as
`WHERE b <> 0 AND a / b > 1`, may still raise division by zero
(`22012`) on rows where `b` is 0, or may return the guarded rows:
which one you get depends on the order the conditions are evaluated
in. PostgreSQL behaves the same way and does not guarantee the order.
To make the guard certain, put it inside the expression:
`a / NULLIF(b, 0) > 1` (division by NULL gives NULL, so the row is
skipped) or `CASE WHEN b <> 0 THEN a / b > 1 ELSE false END`.

**NULL / conditional.** `ifnull(a, b)` is `coalesce(a, b)`;
`iif(cond, a, b)` returns `a` when `cond` is true and `b` otherwise,
including when `cond` is NULL.

**Strings.** `split_part` (1-based field, negative counts from the end),
`lpad`/`rpad` (with optional fill, longest-first character padding),
`reverse`, `repeat`, `starts_with`, `regexp_replace` (flags `g` and `i`,
replacement back-references `\1`..`\9`) and `regexp_match` are
available. Because this engine has no array type, `regexp_match`
returns a PostgreSQL array-literal **text** such as `{"abc","123"}`
(NULL when there is no match); only the parenthesised capture groups
are returned when the pattern has any. Generated regexp/repeat text is
capped at 64 KiB per value and errors above that limit, so a hostile
pattern cannot exceed the query result memory budget on its own.

```sql
SELECT split_part('a,b,c', ',', 2), lpad('hi', 5, 'x'),
       reverse('héllo'), starts_with('abc', 'ab'),
       regexp_replace('a1b2', '[0-9]', 'X', 'g');
-- b | xxxhi | olléh | t | aXbX
```

**Time.** `extract` and `date_part` additionally accept `dow`
(Sunday = 0), `isodow` (Monday = 1), `doy`, `week`, `isoyear`, `quarter`,
`epoch`, `milliseconds` and `microseconds`. As in PostgreSQL,
the last two are the whole seconds field times 1000 or 1 000 000
(30.5 s gives 30500 milliseconds). `milliseconds`/`microseconds`
(and `epoch`) are `double precision` and keep the fractional part; the
other fields are `bigint`. The short forms `year(ts)`, `month(ts)`,
`day(ts)`, `hour(ts)`, `minute(ts)` and `second(ts)` are `bigint`.
`current_date` and `date(ts)` return midnight UTC as a timestamp (there
is no separate SQL `date` column type yet). `make_date(y, m, d)` and
`make_timestamp(y, m, d, h, mi, s)` build a date/timestamp;
`make_timestamptz(y, m, d, h, mi, s[, zone])` builds a `timestamptz`
(6 arguments read the wall time in the session zone, 7 arguments take an
explicit zone resolved with PostgreSQL's fixed-abbreviation-first rule;
either form picks the second/standard occurrence for an ambiguous
fall-back wall time, accepts `24:00:00` and `second = 60` as normalizing
values, returns NULL if any argument is NULL, and reports bad fields or
years outside the engine's range as `22008`). `to_char(ts, fmt)`,
`to_date(text, fmt)`, `to_timestamp(text, fmt)` and
`to_timestamp(epoch_seconds)` understand the common codes `YYYY`,
`IYYY`, `YY`, `MM`, `DD`, `DDD`, `D`, `HH24`, `HH`/`HH12`, `MI`, `SS`,
`MS`, `US`, `AM`/`PM`, `TZ`, `OF`, `TZH`, `TZM`, `Day`, `Dy`, `Month`,
`Mon`, `Q`, `W`, `WW`, `IW`, `RM` and `SSSS`, the `FM`/`FX` prefixes and
the `TH` ordinal suffix, and double-quoted literals. Pattern matching is
case-insensitive, and the output case of textual codes follows the
pattern's case. A `TIMESTAMPTZ` argument is formatted in the session
zone (with its abbreviation/offset for `TZ`/`OF`/`TZH`/`TZM`). Both
`to_timestamp` overloads return `timestamptz` (the 2-argument text form
reads the parsed wall time in the session zone, as in PostgreSQL).
An input that does not match the format, or a format with no date
fields (`YYYY`/`YY`/`MM`/`DD`), is an error — never a default or
epoch date. Over the wire these parse failures report SQLSTATE
`22007` (`invalid_datetime_format`), as in PostgreSQL; well-formed
input whose field values are out of range (month 13, hour 25, ...)
reports `22008` (`datetime_field_overflow`), and a format code this
engine does not support for parsing (for example `MON` or `Q` in
`to_date`/`to_timestamp`; they remain available in `to_char`)
reports `0A000` (`feature_not_supported`).
`MILLISECONDS` is **not** a PostgreSQL `to_char` token (tokenization is
greedy, so `MI` then literal text); a trailing `FM`/`FX` with no token
after it is ignored, so `to_char(ts, 'FX')` is the empty string. Unknown
format words are copied literally, as in PostgreSQL.

Intervals for `time_bucket(interval, ts)`, `date_bin(interval, ts,
origin)` and `xbar(interval, ts)` are text such as `'5 minutes'`,
`'1 hour'` or `'250 milliseconds'`; units are `nanosecond`,
`microsecond`, `millisecond`, `second`, `minute`, `hour`, `day` and
`week` (with plurals). `time_bucket` and `xbar(interval, ts)` anchor on
the epoch; `date_bin` anchors on `origin`. Unknown units and malformed
intervals are refused. `datediff(unit, start, end)` supports `year`,
`month`, `day`, `week`, `hour`, `minute`, `second`, `millisecond` and
`microsecond` (month/year differences count calendar boundaries).

```sql
SELECT extract(dow FROM '2026-12-11'::TIMESTAMP),   -- 5 (Friday)
       extract(isoyear FROM '2026-12-11'::TIMESTAMP), -- 2026
       extract(week FROM '2026-12-11'::TIMESTAMP),  -- 50 (ISO 2026-W50)
       time_bucket('5 minutes', '2026-12-11 10:23:00'::TIMESTAMP),
       to_char('2026-12-11 10:20:30'::TIMESTAMP, 'YYYY-MM-DD HH24:MI');
-- 5 | 2026 | 50 | 2026-12-11 10:20:00.000000 | 2026-12-11 10:20
```

#### Time zones, `TIMESTAMPTZ`, `TIME` and intervals

Plain `TIMESTAMP` values remain UTC wall-clock nanoseconds. On top of
that, the engine understands PostgreSQL time zones and the
`timestamptz`/`time`/`interval` types:

- **Zones are compiled in.** IANA zone data (tzdata **2026f**, embedded
  as a generated table — see `scripts/gen_tzdata.py`, which regenerates
  `src/sql/tzdata.bin` from a host zoneinfo tree when the pin is bumped;
  `chrono-tz` is only a fallback for zones absent from the table) ships
  inside the binary — there is no dependency on
  the host OS tz database, and an unknown zone is refused with
  `time zone "X" not recognized` (SQLSTATE `22023`). Zone names are
  accepted case-insensitively (`america/new_york`), plus `UTC`/`GMT`,
  POSIX names such as `EST5EDT`, `Etc/GMT+5`, `UTC+3`, and bare
  offsets such as `+05:30` or `+05`. POSIX zone strings are signed
  the PostgreSQL way — the written offset is inverted versus UTC
  (`UTC+3` displays as `UTC+3` with abbreviation `UTC` but its
  offset is −03; bare `+05:30` keeps its spelling, has an empty
  abbreviation, and its offset is −05:30), while bare hours (`+05`,
  `3`) display as `<+05>-05` with the offset as written. Four-digit
  `±HHMM` zone names (`-0500`, `+0530`) are refused (`22023`), as
  is `Z` used as a *session* zone name. ISO offsets inside timestamp
  literals (`'2024-01-01 00:00:00+05:30'`) stay east of UTC as
  written, and a spaced `+05:30` literal token is likewise east. Names
  with surrounding whitespace are refused (`22023`), as in
  PostgreSQL. Minutes/seconds in zone offsets must be below 60, and a
  nonzero seconds field is refused (leap seconds), as in PostgreSQL.
  All PostgreSQL tzdata zone names are accepted case-insensitively,
  including the UTC aliases `Zulu`/`Universal` (shown canonically as
  `Zulu`/`Universal`, abbreviation `UTC`). `localtime` is accepted as
  a UTC zone with its lowercase spelling preserved (there is no host
  tzdata dependency), and `posixrules` is accepted with PostgreSQL's
  default `America/New_York` rules and lowercase spelling. `Z` is
  accepted in explicit zone arguments (`AT TIME ZONE 'Z'`) as UTC, as
  in PostgreSQL. `Factory` is a fixed-zero zone whose abbreviation is
  `-00`.
  **Explicit zone arguments vs the session zone:** `AT TIME ZONE`,
  `timezone()`, 3-argument `date_trunc`, 7-argument
  `make_timestamptz`, and named zone tokens in timestamp literals
  resolve PostgreSQL's fixed-offset abbreviation table *first*
  (case-insensitively), then IANA zone names: `'CET'`/`'EET'`/`'WET'`/
  `'MET'` are fixed `+01`/`+02`/`+00`/`+01` even in summer, `'IST'` is
  `+02`, `'EDT'` is `-04`, and so on. `SET TIME ZONE` resolves tzdata
  names *first*, so `SET TIME ZONE 'CET'` is the DST-aware IANA zone
  (`2024-06-15 14:00+02`, abbreviation `CEST`). One documented
  permissiveness: legacy link names PostgreSQL rejects on some builds
  (`EST`, `Europe/Kiev`) remain accepted with their IANA rules.
- **`AT TIME ZONE` / `timezone(zone, ts)` both directions.** A wall
  `TIMESTAMP` yields a `TIMESTAMPTZ` instant; a `TIMESTAMPTZ` yields the
  wall reading in that zone. DST edges follow PostgreSQL: a nonexistent
  wall time (spring-forward gap) is read with the pre-transition offset,
  and an ambiguous wall time (fall-back overlap) resolves to its second
  occurrence (the post-transition/standard-time offset). The same rules
  apply wherever a wall time is read in a zone: `AT TIME ZONE`,
  `timezone(zone, ts)`, zone names in `timestamptz` literals,
  `timestamptz ± interval` day steps, `date_trunc`/`time_bucket`, and
  `generate_series` day steps. Conversions are verified
  against Python `zoneinfo` for every zone and transition through 2100
  (`tests/tz_transitions.txt`, `scripts/gen_tz_vectors.py`). The rules
  also continue past the compiled table's last year (2099): instants
  from 2100 on are mapped onto the latest calendar-identical year
  inside the table, so DST keeps recurring instead of freezing —
  verified monthly for 2100–2200 across 30 zones
  (`tests/tz_2100_offsets.txt`).

```sql
SELECT TIMESTAMP '2024-01-15 12:00:00' AT TIME ZONE 'America/New_York';
-- 2024-01-15 17:00:00.000000+00   (rendered in the UTC session zone)
SELECT TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York';
-- 2024-11-03 06:30:00.000000+00   (ambiguous: EST, second occurrence)
SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00' AT TIME ZONE 'America/New_York';
-- 2024-01-15 12:00:00.000000      (plain wall timestamp)
```

- **`SET TIME ZONE` / `SET timezone = 'zone'`** sets the per-session
  zone (default UTC). `SHOW TIME ZONE` / `SHOW timezone` report it
  (in canonical form, e.g. `Asia/Kolkata`) and `RESET TIME ZONE`
  restores UTC. As in PostgreSQL the setting is transactional:
  `ROLLBACK` (or committing a failed block, or rolling back to a
  savepoint) restores the value from `BEGIN`/the savepoint, while a
  successful `COMMIT` keeps it. The interval form
  `SET TIME ZONE INTERVAL '5 hours'` is also accepted (whole seconds
  only, no months, within ±16 h) and shows as `<+05>-05`, as in
  PostgreSQL. The session zone controls how
  `TIMESTAMPTZ` values render, how offset-less `TIMESTAMPTZ` input is
  read, `extract(...)`/`date_part(...)` on `TIMESTAMPTZ`/`TIME`, and the
  two-argument `date_trunc` on a `TIMESTAMPTZ`. Invalid zones are
  refused at `SET` time with `22023`.
- **`TIMESTAMPTZ` columns** store the UTC instant (8-byte ns, like
  `TIMESTAMP`) but use a distinct schema token (`timestamptz`), so an
  older binary refuses a database containing one rather than silently
  misreading it. Text input may carry an offset (`2024-01-15
  12:00:00+05:30`); offset-less input is read in the session zone. Text
  output renders `YYYY-MM-DD HH:MM:SS.ffffff±HH[:MM]` in the session
  zone. `now()`/`current_timestamp` are unchanged: they still return
  plain `TIMESTAMP` (UTC).
- **`TIME` columns** store nanoseconds since midnight and likewise use
  a distinct schema token (`time`). `TIME '06:30:15'`, `'06:30:15'::time`
  and `ts::time` work; comparisons, `BETWEEN`, `GROUP BY`, `min`/`max`,
  `extract` and `time ± interval` (wrapping modulo 24 h) behave as in
  PostgreSQL, and `time - time` returns an `interval`. `TIMETZ` is
  **refused** (`0A000`, at DDL, literal and cast alike) rather than
  silently storing the time with its UTC offset discarded.
- **`date_trunc(unit, ts, zone)`** (three-argument form) truncates in
  the named zone and returns a `TIMESTAMPTZ`; on a plain `TIMESTAMP`
  the zone is validated (an unknown zone is refused with `22023`, as
  in PostgreSQL) but otherwise has no effect (wall truncation), as an
  allowed extension.
- **Intervals are real calendar values** (months + days + time, like
  PostgreSQL), not a nanosecond count. `interval '1 month'` added to a
  timestamp advances the calendar month with month-end clamping
  (`2024-01-31 + interval '1 month'` → `2024-02-29`), `interval *
  number` and `number * interval` scale all three fields with the
  PostgreSQL fractional spill (a fraction of a month becomes days at
  30 days/month, a fraction of a day becomes time, and the time part
  rounds to the nearest microsecond: `interval '1 day'/3` →
  `08:00:00`, `interval '1 month'*0.5` → `15 days`), and
  `justify_days`/`justify_hours`/`justify_minutes`/`justify_interval`
  normalize signs and over-long fields the PostgreSQL way
  (`justify_interval(interval '1 mon -3 hours')` → `29 days 21:00:00`;
  `justify_interval(interval '3000 hours')` → `4 mons 5 days`;
  `justify_minutes` is the identity because the time field already
  renders as hours). Literal spellings include ISO 8601
  (`P1Y2M3DT4H5M6.789S`, `P1W`), the SQL-standard `Y-M` form
  (`'1-2'` → `1 year 2 mons`), a leading `@`, trailing `ago`, and
  fractional/`decade`/`century`/`millennium` units.
  `extract(field FROM interval)` works, and `TIMESTAMP - TIMESTAMP`
  (like `TIMESTAMPTZ - TIMESTAMPTZ`) returns an `interval` of whole
  days plus a same-sign time remainder. `INTERVAL` columns are **not** supported — `CREATE
  TABLE` refuses them; intervals are expression values only.
- **Round-2 temporal details.** `SET LOCAL TIME ZONE ...` applies only
  inside a transaction block (warning `25001` and no-op in autocommit)
  and reverts at both `COMMIT` and `ROLLBACK`. `date_trunc` on a
  `TIMESTAMPTZ` is occurrence-aware in a fall-back overlap: the second
  `01:30` truncates to the second `01:00` (EST), so `GROUP BY
  date_trunc('hour', ts)` keeps the two repeated hours apart.
  `date_trunc(unit, interval)` truncates the interval itself,
  `make_interval(...)` accepts both named (`years => 1`) and positional
  arguments, and `age(a, b)` computes the symbolic difference, as in
  PostgreSQL. `extract` also accepts `decade`/`century`/`millennium`
  (with PostgreSQL's truncating interval rules) and `julian`
  (PostgreSQL's midnight-based value: `DATE '2024-01-15'` is
  `2460325`, noon that day is `2460325.5`; for `TIMESTAMPTZ` the
  field reads the session-zone wall clock, while `epoch` stays the
  true instant). `extract(julian ...)` returns exact `numeric` with
  PostgreSQL's scale (e.g. midnight
  `2460311.0000000000000000000000000000`); `date_part('julian', ...)`
  remains `double precision`.
  Interval typmods mask fields PostgreSQL-style:
  `INTERVAL '1 day 2:03:04' HOUR TO MINUTE` → `1 day 02:03:00`
  (fields above the leading one are kept; smaller fields are cut).
  `generate_series` has a `timestamptz` overload returning real
  `TIMESTAMPTZ` rows (OID 1184): month/day steps (`interval '1 day'`)
  are wall-clock steps in the session zone, while time steps
  (`interval '24 hours'`, `'1 hour'`) are absolute durations (so an
  hourly series visits both occurrences of a repeated hour, and a
  `'24 hours'` series crosses spring-forward/fall-back by 24 absolute
  hours, shifting wall time). `timestamptz + interval` keeps the same
  distinction. `date_bin` supports fixed-duration strides only: day
  and hour units (`'24 hours'`, `'1 day'`) are treated as absolute
  24-hour units, and strides containing months or years are refused
  with `0A000`, as in PostgreSQL. `DATE = TIMESTAMPTZ`
  compares at session-zone midnight (`(DATE '2024-01-15')::timestamptz`
  is midnight in the session zone), `TIME` casts anchor at
  `2000-01-01` (`TIME '12:30'::timestamp` → `2000-01-01 12:30:00`),
  and window `RANGE ... PRECEDING` frames work over
  `TIMESTAMPTZ`/`DATE` orderings. `to_json`/`to_jsonb` render temporal
  values in PostgreSQL's forms (`2024-01-15T12:00:00-05:00` for
  `timestamptz`, `06:30:15` for `time`). `ARRAY[...]` constructors and
  `::date[]`/`::timestamptz[]`/`::time[]`/`::interval[]`/`::text[]`
  casts are supported, with the PostgreSQL array element OIDs.
  Binary `COPY` uses the PostgreSQL wire widths: `DATE` is a 4-byte
  day count since 2000-01-01 (both directions) and `INTERVAL` COPY TO
  emits the 16-byte (time, days, months) triple.

- **Round-3 temporal details.** A connection's startup timezone is
  honoured: `options=-c timezone=…`, a direct `timezone`/`TimeZone`
  startup parameter and `PGTZ` all seed the session zone. A startup
  packet whose `options` string is malformed (a bare `-c` name, a
  stray token, a quoted or unknown parameter name) is refused at
  connect time with PostgreSQL's SQLSTATEs (`42601`/`42704`, and
  `55P02` for `is_superuser`), on direct connections and through
  the gateway alike; integer-ms timeout values follow PostgreSQL's
  grammar, hex/octal/binary forms included. The zone
  and styles are reported as `ParameterStatus` (`timezone` and
  `TimeZone`, `intervalstyle`, `datestyle`) at connect and on `SET`.
  `SET intervalstyle` accepts `postgres`, `postgres_verbose`,
  `sql_standard` and `iso_8601` and changes interval `::text`
  rendering accordingly; invalid `intervalstyle`/`datestyle` values are
  refused with `22023` (`datestyle` is validated and canonicalised in
  `SHOW`, but date/timestamp rendering stays ISO). `DATE ± interval`
  yields a `timestamp` with the time part kept. `percentile_cont`
  interpolates temporal and interval inputs in their own type (a
  `DATE` input yields `timestamp`). Interval input accepts `HH:MM`
  times (`'12:34'`), compact SQL-standard signs are per-component
  (`'1-2 -3 -04:05:06'`), and `interval / interval` is the PostgreSQL
  `double precision` ratio. A plain `SET` in the same transaction as a
  `SET LOCAL` survives `COMMIT`. `time_bucket`/`xbar` day and week
  buckets on a `TIMESTAMPTZ` anchor to the session zone.
  `ALTER DATABASE`/`ALTER ROLE`/`ALTER USER … SET timezone` and the
  `pg_timezone_names`/`pg_timezone_abbrevs` catalogs are not supported
  (there is no per-database/role settings store); set the zone per
  session or at connect.

- **Round-4 temporal details.** Temporal `to_char` implements the
  full PostgreSQL pattern set for `timestamp`/`timestamptz`/`date`/
  `time`/`interval`: `Y,YYY`, `Y3`–`Y5` (year token plus literal
  digits), `I`/`IY`/`IYYY`/`ID`/`IW`, `J`, sub-second fields
  (`MS`/`US`; `MILLISECONDS` is deliberately not a token, matching
  PostgreSQL), `SSSS`/`SSSSS` (seconds past midnight), `OF`
  (`-04`, `+05:30`), `TZ`/`TZH`/`TZM`, `RM`/`rm` blank-padded roman
  months, `A.M.`/`P.M.`, `S` (always literal, as in PostgreSQL),
  `FX` (a trailing `FM`/`FX` with no token after it contributes
  nothing, so `to_char(ts, 'FX')` is `''`), and `TH`/`th` ordinal
  suffixes. PostgreSQL's token-case
  rules apply: a multi-letter token matches only in all-upper,
  all-lower or Title pattern text, `AM`/`PM`/`RM`/`BC`/`CC` and the
  zone tokens accept only upper/lower, unknown format words are
  copied literally, and an unterminated quote copies the rest of
  the pattern. Plain timestamps render `TZ` empty and `OF` as
  `+00`; `DATE` takes `TZ`/`OF` from the session zone at midnight;
  `interval`/`time` use PostgreSQL's signed fake-date fields and
  refuse `MONTH`/`MON`/`DAY`/`DY`/`D`/`ID`/`TZ`/`OF`/`TZH`/`TZM`/
  `BC` with `22007`. Numeric `to_char(double, pattern)` is separate
  and unchanged. All four `intervalstyle` renderings match
  PostgreSQL, including `sql_standard`'s compact (`-3 4:05:06`,
  same-sign fields, time printed unsigned) versus signed-full
  (`+0-0 +1 -2:00:00`, mixed signs) forms, `iso_8601`'s
  per-field signs (`P-1DT-12H`), `postgres_verbose`'s `ago`
  negation, and `postgres`'s signed-value singulars (`-1 days`).
  `datestyle` remains validated/canonicalised only: date and
  timestamp output always uses ISO form, regardless of the setting
  (a known, documented deviation — there is no single formatting
  funnel to route it through yet).

- **Timestamp range / BC limit.** Timestamps are stored as `i64`
  nanoseconds since the Unix epoch, so the representable range is
  **1677-09-21 through 2262-04-11**. PostgreSQL's wider range (4713 BC
  through AD 294276) is not representable; BC literals, year zero, and
  any `make_timestamp`/`make_timestamptz`/literal year outside the
  range are refused with SQLSTATE `22008` and a clear
  `timestamp out of range ... (supported range is 1677-09-21 to
  2262-04-11)` error (bad calendar/time fields in
  `make_timestamp`/`make_timestamptz` use PostgreSQL's `date field
  value out of range` / `time field value out of range` messages,
  also `22008`). The BC-aware display helpers remain unreachable
  through SQL values because no in-range BC timestamp can be stored.

See [Limits](#limits-and-differences-from-postgresql) for the remaining
small deviations (for example `timezone(zone, time)` returning the
time-of-day unchanged).

`LIKE`/`ILIKE` on a `SYMBOL` column follows PostgreSQL NULL semantics:
`NULL LIKE ...` is NULL, so a NULL symbol matches neither the positive nor
the negated (`NOT LIKE`) form. The pattern is evaluated once per distinct
dictionary entry rather than once per row, so a filter such as
`WHERE sym LIKE 'SYM0%'` costs the same on a 100-symbol, 50M-row table as on
a small one apart from the symbol-id scan itself. `ESCAPE` is not supported;
the usual `%` and `_` wildcards are.

### Timestamp precision and client-introspection helpers

Timestamps are stored as 64-bit nanoseconds in the engine, so all nine
fractional digits survive `INSERT`, typed parameters and `COPY FROM`.
Text output defaults to PostgreSQL's six fractional digits. To see all
nine, enable the per-session setting `esuyo_timestamp_precision`:

```sql
CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL, px DOUBLE);
INSERT INTO ticks VALUES ('2026-12-11 10:00:00.123456789', 'AAPL', 100.0);
SHOW esuyo_timestamp_precision;            -- 6
SET esuyo_timestamp_precision = 9;
SELECT ts FROM ticks;                      -- 2026-12-11 10:00:00.123456789
COPY ticks TO STDOUT WITH (FORMAT csv);    -- 2026-12-11 10:00:00.123456789,...
RESET esuyo_timestamp_precision;           -- back to 6
```

The setting applies to text query results and to text/CSV `COPY TO`.
`SELECT ts::text` uses PostgreSQL's standard six-digit text cast and does
**not** follow the setting. Binary results and binary `COPY` are fixed at
microseconds by the wire protocol, so the extra digits cannot be carried
there (they are truncated, not rounded). Precision typmods such as
`TIMESTAMP(3)` or `TIMESTAMP(9)` are accepted but have no effect:
storage is always nanoseconds and output follows the rules in this
section. Values are never truncated on storage or at ingest — only in
these output paths when the setting is left at its default.

The following PostgreSQL client helpers are available (on disk and
`:memory:`, and over both the simple and extended protocols):

- `chr(n)` (`varchar`), `ascii(text)` (`integer`) and `pg_typeof(x)`
  (`varchar`), which reports the SQL type name of its argument (for
  example `bigint` for an integer literal).
- `pg_is_in_recovery()` (`boolean`) — whether the server started as a
  replica; `false` for standalone/leader.
- `txid_current()` and `pg_current_xact_id()` (`bigint`) — monotonic,
  process-local ids useful only for ordering/inequality, not a durable
  cluster-wide transaction id.
- `pg_postmaster_start_time()` (`timestamp`, UTC) — the server process
  start time.

The `information_schema.table_constraints`, `key_column_usage`,
`constraint_column_usage`, `referential_constraints` and `views`
relations, and `pg_stat_activity`, are queryable with their canonical
columns and types. They are populated from the engine's declared
metadata (constraints, user views, live sessions); a table with no
declared constraints reports no constraint rows, so nothing is
invented. They exist so client tools (SQLAlchemy reflection, JDBC
metadata, `psql` describe) get accurate results instead of
`UndefinedTable`.

## Integer, numeric and serial types

The SQL spelling chooses the physical width; the old `LONG`/`DOUBLE`
spellings stay as aliases for the 8-byte types:

| SQL type | Storage | NULL sentinel |
|---|---|---|
| `BOOLEAN` | 1 B | none (`true`/`false` only) |
| `SMALLINT` (`INT2`) | 2 B signed | least `i16` |
| `INTEGER` (`INT`, `INT4`) | 4 B signed | least `i32` |
| `BIGINT` (`LONG`, `INT8`) | 8 B signed | least `i64` |
| `REAL` (`FLOAT4`) | 4 B IEEE float | NaN |
| `DOUBLE` (`DOUBLE PRECISION`, `FLOAT`, `FLOAT8`) | 8 B IEEE float | NaN |
| `NUMERIC(p,s)` / `DECIMAL(p,s)` | 8 B for `p ≤ 18`, 16 B for `19 ≤ p ≤ 38`, variable-length for `p > 38` or unconstrained | NULL is a zero-length blob |
| `TIMESTAMP` | 8 B ns | least `i64` |
| `TIMESTAMPTZ` (`TIMESTAMP WITH TIME ZONE`) | 8 B ns instant (UTC) | least `i64` |
| `DATE` | 8 B ns (UTC midnight) | least `i64` |
| `TIME` | 8 B ns since midnight | least `i64` |
| `UUID` (`GUID`) | 16 B | all-zero GUID |
| `SYMBOL` | 4 B dictionary index | `u32::MAX` |
| `VARCHAR` / `TEXT` (and `CHAR`/`JSON`/`JSONB`/`NAME`) | variable: 8 B offset per row + the value's bytes in the partition blob | zero-length span |

Writing a type's minimum value into a column is a `22003` overflow
error, never a silent NULL. `NUMERIC` accepts every legal PostgreSQL
typmod: `p` in `1..=1000` and `s` in `-1000..=1000`. Fixed tiers cover
`p ≤ 38`; `p > 38` and unconstrained `NUMERIC` use a variable-length
offset/blob representation, and out-of-range typmods are rejected as
`InvalidColumnType`. Reading them through a client gives an exact
`Decimal` with the declared scale (or all the stored digits when
unconstrained). A bare `CAST(... AS NUMERIC)` in a query is likewise
exact and unconstrained. Assignment rounds half away from zero and
checks the typmod.

The outputs below are the Python values printed by psycopg 3 against a
live server with `autocommit=True`; `NUMERIC` appears as `Decimal`,
`TIMESTAMP` as `datetime`, and `NULL` as `None`.

```sql
CREATE TABLE metrics (ts TIMESTAMP, s SMALLINT, i INTEGER, r REAL, amt NUMERIC(10,2));
INSERT INTO metrics VALUES
  ('2026-12-11 10:00:00', 32760, 2000000000, 1.5, 1.005),
  ('2026-12-11 10:01:00', -100, -7, 2.25, 2.25),
  ('2026-12-11 10:02:00', NULL, NULL, NULL, NULL);
SELECT s, i, r, amt FROM metrics ORDER BY ts;
```

```text
[(32760, 2000000000, 1.5, Decimal('1.01')), (-100, -7, 2.25, Decimal('2.25')), (None, None, None, None)]
```

`1.005` rounds to `1.01` at `(10,2)`. Aggregate results follow
PostgreSQL: `sum` of `smallint`/`integer` is `bigint`, `sum` of `bigint`
is `numeric`, `sum(numeric(p,s))` keeps `(p,s)`, `avg` of any integer
or numeric input is unconstrained `numeric` (exact decimal division),
and `min`/`max` keep the argument type.

```sql
SELECT SUM(s), SUM(i), AVG(i), SUM(amt), AVG(amt), MIN(r), MAX(r) FROM metrics;
```

```text
[(32660, 1999999993, Decimal('999999996.5000000000'), Decimal('3.26'), Decimal('1.6300000000000000'), 1.5, 2.25)]
```

Higher-precision and unconstrained columns keep all their digits:

```sql
CREATE TABLE numbig (ts TIMESTAMP, a NUMERIC, b NUMERIC(50,10));
INSERT INTO numbig VALUES
  ('2026-12-11 10:00:00',
   1.234567890123456789012345678901234567890123456789,
   123456789012345678901234567890.1234567890);
SELECT a, b FROM numbig;
```

```text
[(Decimal('1.234567890123456789012345678901234567890123456789'), Decimal('123456789012345678901234567890.1234567890'))]
```

`SMALLSERIAL`, `SERIAL` and `BIGSERIAL` are pseudo-types expanding to
`SMALLINT`, `INTEGER` and `BIGINT` columns with an owned sequence. An
omitted column takes the next value; an explicit value does not
advance the sequence; an explicit `NULL` is rejected because the
column is implicitly `NOT NULL`. `pg_get_serial_sequence` returns the
derived conventional name.

```sql
CREATE TABLE events (ts TIMESTAMP, id SERIAL, big BIGSERIAL, note SYMBOL);
INSERT INTO events (ts, note) VALUES
  ('2026-12-11 10:00:00', 'a'),
  ('2026-12-11 10:01:00', 'b');
INSERT INTO events (ts, id, big, note) VALUES
  ('2026-12-11 10:02:00', 100, 200, 'c');
INSERT INTO events (ts, note) VALUES
  ('2026-12-11 10:03:00', 'd');
SELECT ts, id, big, note FROM events ORDER BY ts;
SELECT pg_get_serial_sequence('events', 'id');
```

```text
[(datetime.datetime(2026, 12, 11, 10, 0), 1, 1, 'a'), (datetime.datetime(2026, 12, 11, 10, 1), 2, 2, 'b'), (datetime.datetime(2026, 12, 11, 10, 2), 100, 200, 'c'), (datetime.datetime(2026, 12, 11, 10, 3), 3, 3, 'd')]
[('events_id_seq',)]
```

The explicit `100`/`200` row did not advance either sequence: the next
omitted row got `3`/`3`. An explicit NULL fails with `23502`:

```sql
-- expect-error: 23502
INSERT INTO events (ts, id, note) VALUES ('2026-12-11 10:04:00', NULL, 'e');
```

```text
23502: not-null constraint: null value in column "id" violates not-null constraint
```

Serial columns are refused with `0A000` in Raft mode (use standalone
or manual replication), and they cannot be added with `ALTER TABLE`.

### Sequence functions: `nextval`, `currval`, `setval`

The sequence behind a serial column can also be driven explicitly. Pass the
name returned by `pg_get_serial_sequence` (both `<table>_<column>_seq` and
the catalog's internal `sequence_<id>` spelling are accepted):

```sql
SELECT nextval('events_id_seq');        -- 1, then 2, 3, ...
SELECT currval('events_id_seq');        -- last value this session obtained
SELECT setval('events_id_seq', 100);    -- 100; next nextval returns 101
SELECT setval('events_id_seq', 200, false); -- next nextval returns 200 itself
```

`nextval`/`currval`/`setval` work in a scalar `SELECT` list, in
`INSERT ... VALUES` and `INSERT` column lists, and inside expressions such
as `nextval('events_id_seq') + 1`. They are resolved before planning, once
per call site. A statement that reads rows from a `FROM` clause is
**refused**: `SELECT nextval('s') FROM t` and `INSERT ... SELECT ... FROM t`
both fail with `0A000` (`nextval in a query with a FROM clause is not
supported yet`), because a pre-planned literal would hand the same value to
every row. `currval` is the exception — it does not allocate, so it is
allowed in a row-producing query.

PostgreSQL-compatible details and deviations:

- `currval` is **per session**. It returns the last value *this* session
  obtained, whether from an explicit `nextval` or from an omitted serial
  column (the serial default calls the same allocator). Calling it before
  any `nextval` on that sequence errors `55000` ("currval of sequence ...
  is not yet defined in this session"). `setval` deliberately does **not**
  change `currval`, matching PostgreSQL. `lastval()` returns the most
  recent value this session obtained from any sequence and errors
  `55000` when there is none. `DISCARD ALL` and `DISCARD SEQUENCES`
  clear this session state, so `currval('...')` and `lastval()` error
  `55000` afterwards until the next `nextval` (the sequences' values
  themselves continue where they left off).
- `setval` defaults to `is_called = true`; pass `false` to make the value
  itself be handed out next. Values outside the sequence's integer width
  error `22003`.
- An explicit `nextval` advances the sequence even when its result is put
  into a serial column; an ordinary explicit value never does.
- A sequence call is evaluated **once per call site**, like `now()`, not
  once per row; row-producing calls are refused rather than repeated (see
  above). This is a deviation from PostgreSQL's row-by-row evaluation.
- `nextval` and `setval` are writes even inside `SELECT`: a follower refuses
  them with `25006`, and they are refused with `0A000` in Raft mode (as are
  serial columns). They are logged through the leader's write path.
- Values are **never reused after a failure, restart, or promotion**. Each
  block reservation is fsynced to `<data-root>/.seq` before any value is
  handed out, and sequence WAL records apply with absolute high-water
  semantics. A failed statement therefore leaves a gap, not a reusable id.
  `setval` is replayed in log order (an explicit operator action may lower
  the high-water).

## UUID / GUID

`UUID` (also spelled `GUID`) is a fixed 16-byte column, useful for order
and trade IDs. It uses PostgreSQL OID 2950 on the wire, so psycopg and
psql decode it as a native `uuid`. Text values use the canonical
`8-4-4-4-12` lowercase form (other PostgreSQL spellings are accepted on
input); generated values are version-4 UUIDs:

```sql
CREATE TABLE orders (ts TIMESTAMP, id UUID DEFAULT gen_random_uuid(), note SYMBOL);
INSERT INTO orders (ts, note) VALUES
  ('2026-12-11 10:00:00', 'a'),
  ('2026-12-11 10:01:00', NULL);
SELECT id IS NULL AS is_null, note FROM orders ORDER BY ts;
```

In keeping with the project's in-band-sentinel convention (and kdb+),
the **all-zero GUID** is the NULL sentinel: SQL `NULL` is stored as all
zeros and reads back as `NULL`. This is a deliberate deviation from
PostgreSQL, where all zeros is an ordinary valid UUID; a genuine all-zero
value on any write path is rejected with `22003` rather than silently
turned into NULL. See [KDB-PARITY.md](KDB-PARITY.md) for the
full rationale, the replication protocol v5 bump, and the executor notes.

`SYMBOL`/`VARCHAR`/`TEXT` values may contain a newline or carriage
return — including a quoted newline inside a CSV field — and round-trip
byte-identically. Only a NUL byte is refused with `22023` ("invalid
symbol"), as in PostgreSQL.

### TEXT vs SYMBOL: which string type when

The two string families are stored differently (disk format v7), like
kdb+'s `string` versus `symbol`:

- **`SYMBOL`** is an interned enumeration: each distinct value is stored
  once in the shared, append-only dictionary (`<data-dir>/sym`) and rows
  hold a 4-byte index. Use it for low-cardinality tokens — tickers,
  venue codes, status words, country codes — where equality, grouping
  and joins compare small integers and repeated values cost 4 bytes per
  row. The price: every distinct value ever inserted stays in memory for
  the life of the data directory (DELETE/TTL do not reclaim dictionary
  entries), so high-cardinality `SYMBOL` columns grow RAM and open time
  without bound.
- **`TEXT` / `VARCHAR(n)`** (and `CHAR`/`JSON`/`JSONB`/`NAME`) are stored
  per partition as an 8-byte offset per row plus a companion blob file —
  exactly like kdb+ character vectors. Nothing enters the shared
  dictionary, memory stays proportional to the partitions you scan, and
  empty string, `NULL`, multi-line text, multi-byte UTF-8 and very long
  values all round-trip. While a partition holds at most 16,384 distinct
  values, repeated values are stored as short references to their first
  occurrence in the same blob (a per-partition local dictionary), so
  equality and grouping work on those references just like `SYMBOL`
  indexes; past the threshold the partition stores plain literals per
  row. Either way, a `TEXT` column's memory and open time never grow
  with the number of distinct values ever inserted.

Rule of thumb: `SYMBOL` for tokens, `TEXT` for everything else — log
lines, notes, JSON payloads, URLs, free-form text. Declaring a column
`TEXT` never interns its values into the shared dictionary; declaring
it `SYMBOL` always does.
See [UPGRADING.md](UPGRADING.md) for the v7 format note (older data
directories are refused, not converted).

## Altering a table

`ALTER TABLE` supports `ADD COLUMN [IF NOT EXISTS] <name> <type>
[DEFAULT <expr>] [NOT NULL] [CHECK (<expr>)] [GENERATED ALWAYS AS
(<expr>) STORED]`, `DROP COLUMN [IF EXISTS] <name> [CASCADE]`,
`RENAME [COLUMN] <col> TO <col>`, `RENAME TO <new-name>`, `ALTER
COLUMN <col> TYPE <type>`, `ALTER COLUMN <col> SET/DROP DEFAULT`,
`ALTER COLUMN <col> SET/DROP NOT NULL`, and `ADD/DROP CONSTRAINT`;
several comma-separated actions in one statement are applied together,
but `RENAME TO` must stand alone. A `BOOLEAN` column added without a
`DEFAULT` cannot be omitted from later inserts (it has no NULL).
`ALTER TABLE` preserves row order and count, so it carries any
committed DELETE tombstones into the rewritten generation: deleted rows
stay deleted and live rows stay live across an ALTER, on clustered and
unclustered tables alike (see [Deleting rows](#deleting-rows)).

```sql
CREATE TABLE schema_demo (ts TIMESTAMP, sym SYMBOL, px DOUBLE);
ALTER TABLE schema_demo ADD COLUMN qty LONG DEFAULT 0;
ALTER TABLE schema_demo ADD COLUMN IF NOT EXISTS qty LONG;   -- no-op
ALTER TABLE schema_demo DROP COLUMN IF EXISTS missing;       -- no-op
ALTER TABLE schema_demo RENAME COLUMN px TO price;
ALTER TABLE schema_demo ADD COLUMN flag BOOLEAN DEFAULT false, DROP COLUMN qty;
ALTER TABLE schema_demo RENAME TO schema_demo2;
SELECT * FROM schema_demo2 LIMIT 1;
```

```text
'CREATE TABLE'
'ALTER TABLE'
'ALTER TABLE'
'ALTER TABLE'
'ALTER TABLE'
'ALTER TABLE'
'ALTER TABLE'
[]
```

## Keyed tables: PRIMARY KEY, ON CONFLICT, TRUNCATE, CTAS, UPDATE … FROM, DELETE … USING, views

A table may declare a `PRIMARY KEY` (column-level or one
table-level constraint), giving it PostgreSQL uniqueness semantics:

```sql
CREATE TABLE accounts (id LONG PRIMARY KEY, bal NUMERIC(19,2));
CREATE TABLE legs (a LONG, b LONG, amt LONG, PRIMARY KEY (a, b));
```

Key columns may be `BOOLEAN`, `SMALLINT`, `INTEGER`, `BIGINT`/`LONG`,
`SYMBOL`/`VARCHAR`/`TEXT`, `TIMESTAMP`, `NUMERIC` or `UUID`
(`REAL`/`DOUBLE` keys are refused with `0A000`: their on-disk NULL
sentinel is NaN, which cannot take part in a NOT NULL key). The
constraint is named `{table}_pkey` by default, as in PostgreSQL, or
by an explicit `CONSTRAINT <name> PRIMARY KEY (...)` declaration;
the declared name is the one used in error messages and in
`pg_constraint` / `information_schema.table_constraints`.

**Enforcement.** Duplicate keys fail the whole statement with
`23505` (`duplicate key value violates unique constraint
"{table}_pkey"`), including duplicates inside one multi-row
`INSERT`. A `NULL` in any key column fails with `23502`. Keys are
checked across *all* daily partitions. Tables without a key are
unaffected and pay nothing for the check.

Each keyed table maintains an in-memory index of its live keys, so
a keyed `INSERT`/`ON CONFLICT` costs O(batch) — flat no matter how
large the table grows (rebuilding the index from live rows happens
at open, snapshot install, and after row-removing commits;
`UPDATE` never changes keys). The index is memory-bounded (at most
4,000,000 keys and 256 MiB of encoded key bytes per table): an
`INSERT` that would exceed the bound fails cleanly with `53400`
before anything is logged, and a table whose index cannot be rebuilt
within the bound at open falls back to exact scan enforcement
(correct, just slower) rather than failing to open.

```sql
INSERT INTO accounts VALUES (1, 100.00);
-- expect-error: 23505
INSERT INTO accounts VALUES (1, 50.00);
-- ERROR: duplicate key value violates unique constraint "accounts_pkey" (23505)
```

**Upsert.** `INSERT … ON CONFLICT` infers the PRIMARY KEY (a column
list naming exactly the key columns, `ON CONSTRAINT {table}_pkey`,
or no target for `DO NOTHING`). A target that does not match the
key is `42P10`; `DO UPDATE` without a target is refused. The column
list may instead name exactly the columns of any `CREATE UNIQUE
INDEX` — that index becomes the arbiter (`DO UPDATE` then updates
the row matched by the index, the proposed PRIMARY KEY is not
inserted), on keyed and unkeyed tables alike; `ON CONSTRAINT`
accepts the PRIMARY KEY's name (declared or default) and the name
of any UNIQUE constraint, column-level or table-level. With no
target, `DO NOTHING` catches conflicts on the PRIMARY KEY *and* on
every secondary UNIQUE index (rows matching any unique index are
skipped). With a target, an arbiter-index hit decides the row
(skip, or update that row) without consulting the other unique
indexes — matching PostgreSQL precedence — while a row that would
insert but collides with a non-arbiter unique index still fails
with `23505`.

```sql
INSERT INTO accounts VALUES (1, 25.00)
  ON CONFLICT (id) DO UPDATE SET bal = accounts.bal + EXCLUDED.bal
  RETURNING id, bal;
```

Unqualified column references in `DO UPDATE` mean the existing
(target) row, as in PostgreSQL; `EXCLUDED.col` is the proposed row.
`DO UPDATE … WHERE` is evaluated per conflicting row. `RETURNING`
reports inserted and updated rows merged in input order;
`rows_affected` counts inserted + updated rows (a `DO UPDATE`
whose `WHERE` is false counts neither). Within one batch,
`DO NOTHING` keeps the first occurrence and skips later duplicates.
For `DO UPDATE`, a repeated arbiter key follows the `WHERE` that
decides whether the row is updated, as in PostgreSQL: occurrences
whose `WHERE` does not hold leave the row untouched, so a later
occurrence of the same key may still update it; once an occurrence
has updated the row — or the row was inserted by this same
statement — any later occurrence of that key fails the whole
statement with `21000` ("ON CONFLICT DO UPDATE command cannot
affect row a second time"), whatever its own `WHERE` says. An
optional insert alias (`INSERT INTO t AS x …`, or the
bare form `INSERT INTO t x …`) qualifies target references in the
`DO UPDATE` clause, its `WHERE`, and `RETURNING`.

**Key immutability.** `UPDATE` (and `DO UPDATE`) cannot assign a
PRIMARY KEY column — delete and re-insert instead. Assigning the
designated timestamp column is refused as before. `ALTER TABLE`
cannot `DROP`, `RENAME` or retype a key column (`2BP01`);
`ADD COLUMN`, `SET DEFAULT` and `REORDER COLUMNS` are fine.
`COPY` into a keyed table is refused (`0A000`): COPY lands through
a path that bypasses key enforcement, so use
`INSERT … ON CONFLICT` for bulk upserts.

**Persistence and replication.** On disk the key is stored as
stable column ids in `<root>/{table}.primarykey` (next to
`.cluster`), rewritten atomically at CREATE and removed by DROP;
`RENAME TABLE` renames it along. In the WAL, `CreateTable` records
for keyed tables carry the key ids in a trailing block that is
written *only* when a key exists — unkeyed `CREATE` payloads are
byte-identical to older builds. **Older binaries meeting a keyed
`CreateTable` record fail the whole record decode (trailing
bytes) and fence the node with `CorruptLog` — never a silent
ignore.** Upgrade every node before creating keyed tables on a
replicated cluster; a fenced node must be rebuilt/rejoined on the
new binary. The same applies to view records (kinds 27/28 below).

*Atomic upserts:* on replicated nodes (manual WAL and Raft) an
upsert that updates is buffered and flushed as ONE `Batch`
frame/entry — the `UpdateCommit`(s) and `Append`(s) commit or abort
together on the leader, after restart replay, and on every
follower. There is no crash window between the updates and the
inserts. Backups are plain tree copies (`.primarykey` travels
with the tree and lock state is excluded), so a backup-restored
keyed table reopens keyed with its index rebuilt from the
restored live rows.

**TRUNCATE** empties one or more tables
(`TRUNCATE [TABLE] [IF EXISTS] t1[, t2 …] [RESTART IDENTITY]`;
the trailing placement `… [RESTART IDENTITY] [IF EXISTS]` is
also accepted).
On disk the rows are tombstoned (physical space returns at
`VACUUM`), exactly as a whole-table `DELETE`. `RESTART IDENTITY`
resets owned serial sequences to 1; on replicated nodes the reset
is queued as a sequence op and becomes visible to followers with
the leader's next logged write. `CONTINUE IDENTITY`, `CASCADE`
and `RESTRICT` are accepted and ignored (there are no foreign
keys); `TRUNCATE … PARTITION` and `ON CLUSTER` are refused.

**CREATE TABLE AS** derives the schema from the query's output
names/types (`CREATE TABLE t AS SELECT …`, optionally with an
explicit renames list `CREATE TABLE t (a, b) AS SELECT …`;
`IF NOT EXISTS` / `OR REPLACE` work as for `CREATE TABLE`).
Text outputs are stored as dictionary text (`SYMBOL`). Duplicate
or invalid output column names fail schema validation. Rows are
loaded into a staging table (`__ctas_<pid>_<n>`) and published by
renaming it into place — the rename is the commit point, so a
crash before it leaves the final name untouched (an `OR REPLACE`
target keeps its old contents) and the staging orphan is removed
at next open; on replicated nodes the publish (drop of the
replaced name + rename) rides one atomic `Batch` frame/entry.
One residual window: on a *standalone* node with `OR REPLACE`, a
crash exactly between dropping the old table and the rename
loses the old table (the new one never appears) rather than
publishing a partial one. Do not create user tables named with
the reserved `__ctas_` prefix — discovery deletes them as
staging orphans.

**UPDATE … FROM** and **DELETE … USING** take exactly one plain
source table (no joins, subqueries or views as the source);
`SET`/`WHERE` may reference both tables, `RETURNING` sees the
target row only. `UPDATE … FROM` errors when more than one source
row matches a target row (as in PostgreSQL); `DELETE … USING`
deletes on the first match. Target rows are matched back by
PRIMARY KEY equality on keyed tables, or by null-safe full-row
equality on unkeyed tables — so on an unkeyed table whose rows can
be fully identical, one statement may touch every identical twin
(PostgreSQL distinguishes them by `ctid`; this engine cannot).

**Views.** `CREATE [OR REPLACE] VIEW name AS <query>` stores the
defining query (validated at CREATE) and expands it at plan time
wherever the view appears in `FROM`/joins; views over views work
(depth-capped at 16). Definitions persist in
`<root>/.views/{name}.sql`, travel with snapshots, and replicate
as WAL kinds 27/28 — **older binaries refuse them as
`CorruptLog`**, same upgrade rule as keyed tables. Views are
read-only (`INSERT`/`UPDATE`/`DELETE` naming a view fails),
explicit view column lists, materialized views and
`security_invoker`/other view options are refused, and there is no
dependency protection: dropping a table under a view leaves the view
defined but its queries failing until the table exists again. Under
multi-user roles, selecting a view requires `SELECT` on the view and
the defining query is authorised with the view owner's privileges
(see [Users, roles and privileges](#users-roles-and-privileges)).
`DROP VIEW [IF EXISTS] name[, …]` removes definitions.

**User-defined functions.** `CREATE [OR REPLACE] FUNCTION name(args)
RETURNS type LANGUAGE sql [STRICT] AS $$ body $$` defines a
PostgreSQL-style SQL function. Scalar bodies are a single
expression or `SELECT <expr>` (no `FROM`, no subqueries, no DML;
leading `--`/`/* … */` comments are fine), and the PostgreSQL 16
`RETURN <expr>` body form (including `RETURN (SELECT …)`) is
accepted too. Bodies are **inlined at plan time**:
arguments may be named (`f(x := 1)`, `f(x => 1)`), positional
(`$1`), or omitted when a `DEFAULT` exists; calls work in
`WHERE`, `GROUP BY`, `ORDER BY`, aggregate/window arguments,
`INSERT`/`UPDATE`/`DELETE`, and the extended protocol
(`prepare` reports the declared return type). Functions are
**not** `STRICT` by default (PostgreSQL's called-on-null-input
default); `STRICT` (or `RETURNS NULL ON NULL INPUT`) returns
`NULL` without evaluating the body when any argument is `NULL`.
Arguments and results are cast to the declared types.
Overloading follows PostgreSQL resolution: only *implicit* casts
make an overload viable (so `f(42)` does not match a `TEXT`
overload, and numeric literals prefer `DOUBLE`); a call that
matches several overloads equally well (e.g. an untyped `NULL`)
is refused as ambiguous rather than guessed — except that an
exact-arity overload beats one filled from `DEFAULT`s, as in
PostgreSQL. Temporal and JSON parameter types accept the usual
implicit/text-literal arguments (`f('2026-01-02')` for a
`TIMESTAMPTZ` parameter, `f('{"a":1}')` for `JSON`/`JSONB`), and
`TIMESTAMP`/`DATE`↔`TIMESTAMPTZ` casts apply implicitly; return
casts follow the same assignment rules. A numeric typmod is not
part of a function's identity (`NUMERIC(10,2)` and `NUMERIC` are
the same overload, as in PostgreSQL — the typmod still applies
rounding), and at most 100 parameters may be declared. Expansion is
depth-capped (16) and size-capped after substitution, so
recursive or explosively-doubling definitions fail with a clear
error; likewise, over-deep bodies (e.g. several-hundred-term
flat `x + x + …` chains) are refused at CREATE under the same
expression-nesting limits as inline expressions. Defining a function whose name collides with a built-in
aggregate, scalar, or window function is refused — the refusal is
derived from the engine's full builtin registry (every scalar,
window and aggregate/alias name, plus the `*_is_visible` wildcard
family), so e.g. `md5`, `to_hex`, `translate`, `timezone` and
`justify_days` cannot be shadowed either — and
`pg_catalog.…`-qualified calls always resolve to builtins;
there is a single user schema (`public`), so any other schema
qualifier on `CREATE`/`DROP`/call is an error instead of being
silently stripped. Quoted mixed-case names are distinct
identifiers (`"Abs"` does not shadow `abs()`), are rendered
quoted so they round-trip through persistence and replication,
and names longer than 63 bytes are refused (PostgreSQL's
identifier limit).

Because inlining clones each argument at every parameter
reference, a *volatile* argument (`random()`,
`gen_random_uuid()`, …) bound to a parameter the body references
more than once (the `STRICT` guard counts as a reference) is
refused with a clear error instead of being evaluated several
times — bind it to a single-use parameter or materialise it
first; the same check applies to volatile `DEFAULT`s at CREATE.
`CASE` guards short-circuit per PostgreSQL semantics
(`CASE WHEN x <> 0 THEN 100 / x ELSE 0 END` is safe), including
in vectorised scans.

Table functions — `RETURNS TABLE(col type, …)` or `RETURNS SETOF
type` with a `SELECT` body — are called in `FROM`
(`FROM big_deals(25)`) and expanded like views; a scalar function
may also be called in `FROM` (one row, one column named after
the function); when both a scalar and a table overload exist,
`FROM` prefers the table one and falls back to the scalar one
when no table overload matches. Their arguments must be
constants (named notation and defaults work); parameters are
substituted into the body query by name or `$n` — quoted
parameter names match verbatim (including in `LIMIT`/`OFFSET`),
while unquoted names fold to lowercase as usual. `LIMIT NULL`
means no limit and `OFFSET NULL` means zero, in plain queries
and in function bodies too. A
parameter whose name collides with a `RETURNS TABLE` output
column or with a column of a table in the body is refused at
CREATE (rename the parameter or use `$n`). `generate_series`
and `unnest` work inside table-function bodies. Set-returning
functions cannot be called in the select list, table-function
arguments cannot reference columns of sibling FROM items (no
implicit LATERAL), and `nextval(...)` inside a body is refused
(it needs session state the planner does not have; `nextval` as
a call argument works and is evaluated once).

Definitions persist per overload in
`<root>/.functions/` (file names are length-bounded and
injective for arbitrary quoted names), travel with snapshots,
and replicate as WAL kinds 29/30 (manual and Raft) — **older
binaries refuse them as `CorruptLog`**, same upgrade rule as
views. A definition is verified to round-trip (re-parse to an
identical function) before it is persisted or logged, so a
CREATE that cannot be replayed on every node is refused at
CREATE instead of poisoning the log; on apply, an un-replayable
legacy record is skipped with a warning rather than bricking
the node. `DROP FUNCTION [IF EXISTS] name[(types)]` removes one
overload (the bare name works only when the overload is unique).
Dependency protection is signature-aware and AST-based — every
expression position is walked (select list, `WHERE`, `GROUP BY`,
`HAVING`, `ORDER BY`, `JOIN … ON`/`USING`, window
specifications, `CASE`, subqueries, CTEs, `LATERAL`, aggregate
`FILTER`/`ORDER BY`, `DISTINCT ON`, `LIMIT`): dropping a
function that a view — or another function body —
actually calls (with matching argument types) is refused
(`2BP01`), with or without `CASCADE`: drop the dependent first,
or drop mutually-dependent functions together in one statement
(`DROP FUNCTION md_a(BIGINT), md_b(BIGINT)`). `CREATE (OR
REPLACE) FUNCTION` validates the body at CREATE (PostgreSQL
`check_function_bodies` behaviour), including the return-type
cast; `OR REPLACE` cannot change an existing overload's return
type — drop and re-create instead. User functions appear in the
`pg_proc` virtual catalog (`pronargs` counts all parameters,
`pronargtypes` only those without defaults — as in PostgreSQL;
psql `\df` lists them); there are no `information_schema.routines`
rows and no per-function privileges beyond the server's existing
access model yet. Subqueries, aggregates and window functions
inside scalar bodies, and any DML inside any body, are refused.
A `STRICT` function runs at inline speed too: its null guard is
a dedicated CASE-free node that evaluates each argument once
and, when no argument row is NULL, evaluates the body
vectorised exactly as if inlined (the arguments are moved, not
cloned). Only when some argument rows are NULL does it mask the
body vector (falling back to per-row evaluation on the non-NULL
rows if the body itself errors).

## Indexes: CREATE INDEX, UNIQUE, DROP INDEX

`CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (col [, …])`
registers a secondary index; an omitted name gets the PostgreSQL
default (`{table}_{cols}_idx`). `DROP INDEX [IF EXISTS] name`
removes it. Definitions persist in `<root>/.indexes/{name}.sql`,
travel with snapshots, and replicate as WAL kinds 31/32 — **older
binaries refuse them as `CorruptLog`**, same upgrade rule as
keyed tables and views. Dropping a table drops its indexes;
renaming a table retargets them.

Rolling upgrades: upgrade every node before issuing index DDL
through a leader. An old binary that meets a kind-31/32 record
stops with `CorruptLog` (it does not silently skip the DDL);
restart it on the new binary and it catches up normally — by
snapshot (definitions ride the snapshot payload tree) or by WAL
replay. Index DDL issued while a follower is down is not lost:
the follower receives the definition on catch-up and builds its
sidecars in the background before serving index-accelerated /
unique-checked paths for the affected partitions (scans and the
scan-based uniqueness fallback cover the gap).

What an index accelerates (the planner still falls back to a scan
whenever an index does not look selective enough — results are
always identical either way; `EXPLAIN` shows an
`Index Scan using … (ready)` line when a built index bounds the
query, an `Index Name` in `FORMAT JSON` plans, and a
`(index … building)` note while a background build is still
running):

- **SYMBOL columns** reuse the grouped per-partition slices
  (`WHERE sym = 'AAA'`, `sym IN (…)`, per-symbol `GROUP BY` /
  `LATEST ON … PARTITION BY` candidates) — on clustered tables
  these already existed without `CREATE INDEX`.
- **Other single columns** (integer, timestamp, float, boolean,
  UUID, text): equality/`IN` point lookups and range filters
  (`col >= a AND col < b`) on unclustered tables, via sorted
  per-partition entry files (below). A timestamp range combined
  with an indexed equality intersects the index candidates with
  the ts window instead of scanning the window.
- **Composite indexes**: equality/`IN` on a leading prefix of the
  columns, plus a range on the next column after an equality
  prefix.

Entry structures are **persisted sidecar files**
(`<partition-dir>/<index>.sidx`, written atomically with a
generation + row-count + checksum header, like `.gidx`): a stale
or damaged sidecar is detected and rebuilt, never trusted.
Builds run on **background threads** — after `CREATE INDEX`, at
engine open for partitions whose sidecar is missing or stale,
and lazily when a query first meets a new partition. The table
stays readable and writable throughout; until a partition's
index is ready its queries scan (and `EXPLAIN` says so). Appends
to the active partition extend the index through an unsorted
tail segment (writes never rebuild or merge the sorted run), and
caches are fingerprint-validated against partition state
(generation, overlays, row count), rebuilt from live rows
whenever anything is in doubt — including after `UPDATE`/
`DELETE` overlays and `TRUNCATE`.

**`CREATE UNIQUE INDEX`** enforces uniqueness on every write
path — `INSERT` (including multi-row batches, which are atomic:
nothing lands on violation), `COPY`, and `UPDATE` — with
violations reported as SQLSTATE `23505` naming the index.
Checks run against the built index entries (O(log n) per
proposed key; one tail hash-set per statement covers rows
appended since the last merge) under the same table write locks
that serialize the append itself, so the check and the WAL
append are atomic with respect to other writers: two concurrent
sessions inserting the same key produce exactly one winner and
one `23505` (also across explicit transactions, whose check runs
at `COMMIT` under the commit lock, and on a Raft leader, whose
check precedes proposal under the same locks). While an index
is still building, enforcement falls back to a scan of live
keys — correct at any moment, just slower. Semantics are
PostgreSQL's: **NULLS DISTINCT** (a row with any NULL indexed
component is exempt), key swaps within one `UPDATE` statement
are legal, and creating the index over data that already
contains duplicates fails with `23505` without registering
anything. A unique index is *not* a constraint: no
`pg_constraint` row appears, but `ON CONFLICT` may target it as
arbiter (a column list naming exactly its columns), and targetless
`ON CONFLICT DO NOTHING` catches conflicts on it like any other
unique index (see the Upsert paragraph under "Keyed tables").

Two documented divergences from PostgreSQL hide in the NULL
exemption: a `FLOAT`/`DOUBLE` `NaN` is this engine's storage NULL
sentinel, so `NaN` keys are exempt exactly like NULLs — two `NaN`
inserts into a unique float column both succeed (PostgreSQL keeps
`NaN` as a value and raises `23505` on the second). And the
all-zero UUID is rejected at ingest ("uuid all-zero value is
reserved for NULL"), so the nil UUID can never be stored, let
alone deduplicated (PostgreSQL accepts the first nil UUID).

`ALTER TABLE` keeps definitions consistent everywhere (catalog,
persisted files, replication): `DROP COLUMN` drops dependent
indexes, `ALTER COLUMN … TYPE` (retype) drops them, and
`RENAME COLUMN` rewrites the definition to the new name.
`TRUNCATE` empties the table; indexes stay registered and stay
correct (stale entries are fingerprint-invalidated and rebuilt).

Limitations:

- Only plain `btree` indexes on named columns: `USING` other
  methods, expressions, `INCLUDE`, predicates (`WHERE`), index
  parameters, `NULLS NOT DISTINCT`, and `CONCURRENTLY` are
  refused rather than approximated.
- `ORDER BY <indexed column> LIMIT n`, `MIN`/`MAX` over an
  indexed column, and equality joins do not yet seek through
  secondary entry files (except the existing grouped-symbol
  paths); they execute as before.
- Replication fixed point: a follower applies index definitions
  from the WAL before the rows they cover, so enforcement on the
  follower follows the leader's ordering.

Secondary indexes appear in the catalogs like PostgreSQL's:
a `pg_class` row with `relkind = 'i'`, a `pg_index` row
(`indisunique` from the definition; `pg_get_indexdef` resolves),
and rows in `pg_indexes` (which also lists PRIMARY KEY / UNIQUE
constraint backing indexes). psql `\di` and `\d <table>` see
them through those catalogs. `pg_stat_user_indexes` reports
cumulative `idx_scan`/`idx_tup_read` per index (grouped-symbol
`.gidx` seeks are not counted there), and the size functions
measure real bytes: `pg_relation_size('<index>')` (sidecar /
`.gidx` bytes), `pg_indexes_size('<table>')`, `pg_table_size`
and `pg_total_relation_size('<table>')` (partition-directory
bytes, folded at plan time for literal arguments).

Catalog object OIDs (`pg_class.oid`, `pg_index.indexrelid`,
`pg_constraint.oid`) are derived deterministically from the
object's identity (schema, name and columns), so the same schema
reports the same OIDs on every node, after restart and after
backup/restore, and no two objects share an OID. Two consequences
of the identity derivation differ from PostgreSQL: renaming a
table or index changes its OID (PostgreSQL keeps it), and
dropping an index and recreating it with the same definition
restores the same OID (PostgreSQL allocates a new one). Do not
persist catalog OIDs across renames.

## Materialized views: CREATE / REFRESH / DROP

A materialized view stores the *result* of a query in an ordinary
table, so reads are as fast as table scans and the defining query
runs only when you refresh:

```sql
CREATE TABLE mv_ticks (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym);
INSERT INTO mv_ticks VALUES ('2026-12-11 10:15:00', 'AAA', 5);
CREATE MATERIALIZED VIEW hourly AS
  SELECT ts, sym, SUM(qty), COUNT(*) FROM mv_ticks SAMPLE BY 1h;

SELECT * FROM hourly;                 -- reads the stored rows
INSERT INTO mv_ticks VALUES ('2026-12-11 10:45:00', 'AAA', 7);
-- hourly does NOT change yet; REFRESH recomputes + swaps in place:
REFRESH MATERIALIZED VIEW hourly;
```

Supported forms:

- `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> AS <query>
  [WITH [NO] DATA]` — with data by default; `WITH NO DATA`
  creates the view unpopulated (reads then fail with PostgreSQL's
  SQLSTATE `55000`, “has not been populated”, until the first
  `REFRESH`).
- `REFRESH MATERIALIZED VIEW [CONCURRENTLY] <name>
  [WITH [NO] DATA]` — recompute and atomically swap the new
  contents in when replacing. `CONCURRENTLY` is accepted (and
  ignored: the swap is atomic either way, so readers always see
  either the whole old generation or the whole new one, including
  *during* a refresh). `WITH NO DATA` unpopulates the view.
- `DROP MATERIALIZED VIEW [IF EXISTS] <name>[, ...] [CASCADE]`.
- `ALTER MATERIALIZED VIEW <name> RENAME TO <new_name>` (plain
  `ALTER TABLE <name> RENAME TO …` on a materialized view does
  the same thing).

Materialized views are read-only relations: `INSERT`, `UPDATE`,
`DELETE`, `TRUNCATE` and `COPY … FROM` against one are refused
with SQLSTATE `42809` (`wrong_object_type`), and `DROP TABLE`
needs `DROP MATERIALIZED VIEW`. Dropping a *source* table that a
matview depends on is refused with `2BP01` unless you add
`CASCADE` (which drops the dependent views too). `ALTER TABLE`
on the view itself is refused (only the rename above is
supported); altering a *source* table re-validates the defining
query — if it no longer plans, the view is marked
stale/invalid: reads keep serving the last good contents, but
`REFRESH` fails with a “stale/invalid” error naming the problem
until you fix the source schema or drop and recreate the view.

Catalog visibility matches PostgreSQL: rows in `pg_matviews`
(including the `ispopulated` flag and the defining query in
`definition`), `pg_class` rows with `relkind = 'm'`, and psql
`\dm` lists them. One deliberate deviation: esuyo also lists
matviews in `information_schema.tables` with
`table_type = 'MATERIALIZED VIEW'` and `is_insertable_into =
'NO'` (PostgreSQL omits them there).

### Refresh atomicity, replication, backup

A refresh builds the new contents into a staging table and
publishes by swapping the catalog handle under the view's name,
so a crash at any point leaves either the whole old generation
or the whole new one — never a partial view (orphan staging
tables are cleaned up at startup). On replicated nodes the
*leader* computes the refresh; the results replicate as
ordinary staging-table writes plus one publish record, and
replicas never recompute the defining query. Snapshots and
offline backups carry each view's definition (`.matviews/`)
together with its data.

### Incremental refresh for append-only time buckets

When a view is a single-table time-bucket aggregation —
`SAMPLE BY <interval>` (calendar-aligned, no `ALIGN TO FIRST` /
zone) or `GROUP BY date_trunc(<unit>, <ts>)`, optionally with
symbol keys — `REFRESH` is *incremental* as long as the source
has only been appended to since the last refresh: per-partition
row-count/generation watermarks prove append-only-ness, only
the buckets that received new rows are recomputed (any
aggregate, including `avg`, is exact because the bucket is
recomputed from its source rows), and the rest of the stored
result is kept verbatim. Deletes, updates, seals and `ALTER`s
of the source move the generation fingerprint and fall back to
a full refresh — incremental is an optimization, never a
correctness fork. Other query shapes always full-refresh.

`WITH (AUTO_REFRESH = '<interval>')` (e.g. `'1s'`, `'5m'`, `'1h'`
on `CREATE MATERIALIZED VIEW`) requests opportunistic background
refreshing: the check runs at statement entry on that engine —
there is no background thread, so a view auto-refreshes only
when statements are arriving, and checks are skipped inside
explicit transaction blocks. Treat it as “keep it warm while
the system is busy”, not as a scheduler; explicit `REFRESH`
remains the guarantee. For the same reason, do not issue
`CREATE`/`REFRESH MATERIALIZED VIEW` inside an explicit
transaction block: the refresh publishes through the normal
replication/apply path rather than transaction staging.

## Loading data with COPY

Bulk loads use PostgreSQL `COPY` in text, CSV or binary format — over
psql, psycopg, JDBC, or any client that speaks `COPY FROM STDIN` /
`TO STDOUT` (the gateway forwards it too; see
[Gateway](#the-gateway)). Server-side file paths
(`COPY t FROM '/path/file'`) are also supported when the operator opts in
with `--copy-dir`; see [Server-side COPY files](#server-side-copy-files).
`COPY` into a table with a `PRIMARY KEY` is refused (`0A000`) — see
[Keyed tables](#keyed-tables-primary-key-on-conflict-truncate-ctas-update--from-delete--using-views);
use `INSERT … ON CONFLICT` there.

With psql, `\copy` is the client-side form (it streams the file over
`COPY FROM STDIN`):

```sh
cat > trades_2026-12-11.csv <<'EOF'
ts,sym,px,qty
2026-12-11 09:30:00,AAPL,100.0,10
2026-12-11 09:31:00,AAPL,101.0,20
2026-12-11 09:32:00,AAPL,102.0,30
EOF

psql -h 127.0.0.1 -p 5432 -U esuyo -d esuyo \
  -c "CREATE TABLE loaded (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
psql -h 127.0.0.1 -p 5432 -U esuyo -d esuyo \
  -c "\copy loaded FROM 'trades_2026-12-11.csv' WITH (FORMAT csv, HEADER match)"
# COPY 3
```

The same statement works inline in a psql script (`COPY ... FROM STDIN`,
data lines, then `\.`). The COPY options are documented in this guide: they are the
options (`FORMAT`, `DELIMITER`, `NULL`, `QUOTE`, `ESCAPE`, `HEADER`,
`ENCODING` — `UTF8`/`SQLASCII` only — and `HEADER match`, which is for
`COPY FROM` only) and the old-style `WITH CSV HEADER` spelling.

Text-format `COPY` uses PostgreSQL's escaping, so dumps move between
the engines byte-for-byte: values escape backspace, form feed,
newline, carriage return, tab and vertical tab as `\b`, `\f`, `\n`,
`\r`, `\t` and `\v`, a backslash as `\\`, and the delimiter character
as `\` followed by the delimiter. On input the same escapes are
accepted, together with `\xHH` hex and `\NNN` octal escapes; a
backslash before any other character yields that character (so `\|`
under `DELIMITER '|'`, and `\q`, are just `|` and `q`). `\N` is the
default NULL marker and a line containing only `\.` ends the input.
Other control characters are passed through raw, exactly as
PostgreSQL emits them. In CSV format, fields containing the
delimiter, a quote or a newline are quoted, with quotes doubled.

A load is all-or-nothing, as in PostgreSQL: rows stream in chunks of
`--copy-chunk-rows` (default 100000) and stay invisible until the whole
`COPY` commits. If a row fails, nothing from that `COPY` is kept, and
the error is reported at the end of it. For example, against a live
server with psycopg 3 (`autocommit=True`), a bad `DOUBLE` field in the
second row rejects the whole load:

```sql
CREATE TABLE cp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
```

```python
import psycopg

conn = psycopg.connect(
    "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me",
    autocommit=True,
)
cur = conn.cursor()
try:
    with cur.copy("COPY cp FROM STDIN WITH (FORMAT csv)") as copy:
        copy.write("2026-12-11 10:00:00,AAPL,100.0,10\n")
        copy.write("2026-12-11 10:01:00,AAPL,not-a-number,20\n")
except psycopg.Error as e:
    print(e)
print(cur.execute("SELECT COUNT(*) FROM cp").fetchall())
```

```text
line 2: column "px": type error: invalid double literal: "not-a-number"
CONTEXT:  COPY cp, line 2, column px: "2026-12-11 10:01:00,AAPL,not-a-number,20"
[(0,)]
```

A data error names the 1-based input line (or binary row) and, where it
can be determined, the offending column — so a single bad row in a large
file can be found directly. If the `COPY` carries a `HEADER`, that line
is counted too.

Each CSV option is independent: setting one does not reset the others to
their PostgreSQL defaults. For example `WITH (FORMAT csv, NULL 'x')`
still uses the comma delimiter and the double-quote quote character, and
`WITH (FORMAT csv, DELIMITER '|')` still uses the default `NULL` marker.

```sql
SELECT COUNT(*) FROM cp;
```

```text
[(0,)]
```

A zero-row `COPY ... TO STDOUT` still emits the CSV header or binary
signature/trailer framing (as PostgreSQL does) and reports `COPY 0`.

### Server-side COPY files

By default `COPY FROM '<path>'` and `COPY TO '<path>'` are refused with
`42501` and a message explaining how to enable them. An operator can
enable them (Linux only) by starting the server with a dedicated
directory:

```sh template
mkdir -p ./import
./target/release/esuyo-server --data-dir ./db --copy-dir ./import \
  --copy-file-max-bytes 1073741824
```

There is no config file in this version; every server setting is a
command-line flag, so `--copy-dir` follows the same pattern as
`--copy-chunk-rows` / `--data-dir`. The directory must already exist,
must not be the data directory, must not be inside it, and must not
contain it — this is checked at startup. `:memory:` engines have no data
directory to conflict with.

With the flag set (the file `ticks.csv` sits in the copy directory;
this block is a template for that server variant):

```sql template
COPY trades FROM 'ticks.csv'
  WITH (FORMAT csv, HEADER match);          -- COPY 3
COPY trades FROM 'export/ticks.csv' WITH (FORMAT csv);  -- relative to --copy-dir
COPY (SELECT * FROM trades WHERE sym = 'A')
  TO 'out.csv' WITH (FORMAT csv, HEADER);
COPY trades TO 'out.bin' WITH (FORMAT binary);
```

The path may be absolute or relative; either way it must resolve inside
`--copy-dir`. All the `COPY` format options work exactly as for STDIN /
STDOUT (`FORMAT`, `DELIMITER`, `NULL`, `QUOTE`, `ESCAPE`, `HEADER`,
`ENCODING`). `COPY TO` adds one new option, `OVERWRITE`: without it an
existing target is refused (`42501`); with `WITH (OVERWRITE)` the file is
replaced atomically. `SUBSCRIBE` remains STDOUT-only.

A server-side file is not table data: on top of the table privilege,
`COPY FROM '<path>'` and `COPY TO '<path>'` require a **superuser**
session (the session's current role, so a superuser who has run
`SET ROLE analyst` is refused too) and fail with `42501`
(`must be superuser to copy from/to a server file`) for any other
role — including one with `INSERT`/`SELECT` on the table. This
matches PostgreSQL, where server-file COPY needs superuser (or
membership in `pg_read_server_files` / `pg_write_server_files`;
those predefined roles do not exist in this catalog, so here it is
superuser only — creating a role with that name grants nothing).
`COPY FROM STDIN` and `COPY TO STDOUT` are unaffected: they need
only the table privilege, as before.

Security properties (all enforced at open time, not by a separate check):

* paths are resolved one component at a time with `openat(O_NOFOLLOW)`;
  symlinks are never followed (a final-component symlink is refused, and
  `WITH (OVERWRITE)` replaces the link itself rather than its target),
  and `..` that escapes the copy dir is refused;
* only regular files are accepted — FIFOs, device files (`/dev/*`),
  `/proc/*`, directories and sockets are refused;
* `COPY FROM` also refuses a file with more than one hard link: confinement
  is by pathname, so a hardlink in the copy dir could otherwise expose a
  file whose content lives outside it. Keep the copy dir on a filesystem
  the operator controls, and do not share it with untrusted writers;
* NUL bytes, control characters, non-UTF-8 names and paths over 4096
  bytes (or components over 255) are refused;
* a file larger than `--copy-file-max-bytes` (default 1 GiB) is refused
  from `fstat` on the opened descriptor, and growth during the load also
  fails the statement;
* `COPY TO` writes mode-0600 data to a temporary file in the same
  directory named `.esuyo-copy-<pid>-<counter>-<nanos>-<attempt:03x>`
  (decimal numbers, then three lowercase hex digits), fsyncs it, then
  publishes it with an atomic `renameat2(RENAME_NOREPLACE)` (or
  `renameat` with `OVERWRITE`). A process killed mid-copy can leave that
  temp file behind; at startup the server removes only entries matching
  that exact name pattern and only if they are regular files — symlinks
  are never followed and nothing else in the copy dir is touched. Do not
  share one copy dir between two servers;
* the same cancellation and all-or-nothing transaction semantics as
  `COPY FROM STDIN` apply; the table privilege is unchanged, and on
  top of it the session's current role must be a superuser (see
  above; writes are additionally gated by leader/standalone role);
* `COPY FROM` is refused inside an explicit transaction block, and `COPY TO`
  is refused with `0A000` while the session has staged rows (commit first)
  — neither form silently reads or omits uncommitted writes;
* in replicated modes only the leader reads/writes the file — followers
  refuse `COPY TO` with `25006` before touching any file, and apply
  replicated rows without opening local files. The gateway treats these
  statements as ordinary leader-bound writes and passes them through; the
  client sends no CopyData and receives no CopyOutResponse.

Operator note: only superuser sessions can use the copy dir — a role
with table privileges alone cannot read or overwrite server files.
With `--auth trust` (loopback only) any local process can connect
without a password, including as the bootstrap superuser; avoid a
world-writable copy dir, and avoid `--copy-dir /` on `:memory:`
engines, which would expose any regular file the server OS user can
read (bounded by the size limit) to a superuser client.

Files are streamed with large buffered reads/writes, so memory stays
bounded and there are no per-row syscalls. INSERT performance is
unchanged. `\copy` remains the client-side alternative and needs no
server flag.

Python COPY examples are in [Connecting with Python](#connecting-with-python-psycopg-3).

## Deleting rows

`DELETE FROM t [WHERE ...] [RETURNING ...]` deletes the rows that matched
the predicate when the statement began. `RETURNING` reports exactly the
rows the statement deletes — column lists, `*`, expressions and aliases,
with the projected expressions' result types (the same surface and
protocol path as `INSERT ... RETURNING`). On disk it masks them with a
per-partition tombstone bitmap rather than rewriting the files, so the delete is
all-or-nothing and `INSERT`/`COPY`/`SELECT` keep running; a `SEAL` or
`ALTER` that changes the layout while the scan is open aborts the
DELETE, which you then retry. The tag is `DELETE n`, where `n` counts
rows *newly* deleted, so a second run prints `DELETE 0`. Rows appended
after the scan began sit past its snapshot and survive — re-run the
statement to catch them. On disk, deleted rows still occupy space until
the partition is vacuumed: run `VACUUM TABLE t [FOR DATE 'YYYY-MM-DD']`
(bare `VACUUM` = all tables) or wait for a `SEAL`. The threshold
auto-vacuum sweep is **off by default** — it would rewrite partitions
behind your back (at open, after DELETEs, and periodically); opt in by
setting a waste ratio below 1.0 (`ESUYO_VACUUM_MIN_RATIO`, e.g. `0.2`
for waste >20% and >10 MiB, the historical default) via
`EngineOptions::vacuum_min_waste_ratio`. Vacuum rewrites the partition with survivors
only — INSERTs keep flowing during the rewrite — and returns the bare
tag `VACUUM`. It does not reclaim symbol-dictionary entries. On
in-memory tables `VACUUM` is a successful no-op (the rows are already
gone). A `SEAL` or an `ALTER` rewrite also vacuum-filters tombstones.

`RETURNING` keeps the `DELETE n` command tag (e.g. `DELETE 2`) while
returning rows, over both the simple and extended query protocols. Rows
inserted after the statement snapshot are never returned and survive the
DELETE; re-running the statement catches them. Because the deleted rows
are materialised from the snapshot before the commit marker, a result
above 1,000,000 rows is refused with SQLSTATE `53200` ("result would
exceed the per-statement memory limit") and **nothing is deleted** —
narrow the predicate or omit `RETURNING`. Set
`ESUYO_DELETE_RETURNING_MAX_ROWS` to a positive integer to change the
cap for a server process. Plain `DELETE` has no such limit and its
performance is unchanged.

The example uses a disk-backed server and a `CLUSTER BY` table (so the
final `SEAL` is legal). Outputs are psycopg 3 values with
`autocommit=True`.

```sql
CREATE TABLE d (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym);
INSERT INTO d VALUES
  ('2026-12-11 10:00:00', 'AAPL', 100.0),
  ('2026-12-11 10:01:00', 'MSFT', 200.0),
  ('2026-12-11 10:02:00', 'AAPL', 300.0);
SELECT sym, px FROM d ORDER BY ts;
```

```text
'CREATE TABLE'
'INSERT 0 3'
[('AAPL', 100.0), ('MSFT', 200.0), ('AAPL', 300.0)]
```

```sql
DELETE FROM d WHERE sym = 'AAPL'
  RETURNING sym, px, px * 2 AS doubled;
```

```text
DELETE 2
[('AAPL', 100.0, 200.0), ('AAPL', 300.0, 600.0)]
```

```sql
SELECT sym, px FROM d ORDER BY ts;
DELETE FROM d WHERE sym = 'AAPL';
```

```text
[('MSFT', 200.0)]
'DELETE 0'
```

`ALTER TABLE` works directly on a table with live tombstones: it carries
the delete bitmaps into the rewritten generation, so the deleted rows
stay hidden and `SEAL` is not required first. `SEAL TABLE` (when the
table is clustered) vacuums tombstones away as part of sealing and
reports the number of *partitions* sealed, not rows.

```sql
ALTER TABLE d ADD COLUMN qty LONG;
SELECT sym, px, qty FROM d ORDER BY ts;
DELETE FROM d WHERE sym = 'MSFT';
ALTER TABLE d ADD COLUMN qty2 LONG;
SELECT sym, px, qty, qty2 FROM d ORDER BY ts;
```

```text
'ALTER TABLE'
[('MSFT', 200.0, None)]
'DELETE 1'
'ALTER TABLE'
[]
```

The first ALTER carries the `AAPL` tombstones forward; the second
carries the `MSFT` tombstone, leaving the table empty. Neither ALTER
brings a deleted row back. On a table that still has visible rows,
the ALTERed column reads as `None` for those rows.

`DELETE` also works on in-memory tables (`--data-dir :memory:`): the
statement snapshot is a clone of the partition vectors and publish
filters them in place under one write hold, so the same `DELETE n`
tag and "rows appended later survive" rules apply. `CLUSTER BY`
tables work in Raft mode too — layout changes there are only ever made
through logged `SealPartition` records, so every applier sees the same
row positions the leader's bitmap names. A node whose layout still
diverged (for example pre-upgrade data) fences and heals by snapshot
rather than applying bits to the wrong rows.

Remaining limits, verified against live servers:

- Serial DDL is refused in Raft mode (plain tables are fine there):

  ```sql
  CREATE TABLE raft_t (ts TIMESTAMP, id SERIAL, sym SYMBOL, px DOUBLE);
  ```
  ```text
  0A000: unsupported SQL: serial columns are not supported in Raft mode; use standalone or manual replication
  ```

- A `SEAL` or `ALTER` that changes a table's layout while a DELETE scan
  is open aborts the statement with `40001` (retryable); on a follower a
  DELETE record whose layout descriptor does not match the local
  partition fences that node until a leader snapshot heals it.

- **`VACUUM`:** `VACUUM [TABLE] t[, ...] [FOR DATE 'YYYY-MM-DD']`
  (parenthesised `(ANALYZE)`/`(VERBOSE)` options accepted) reclaims
  tombstoned space in every partition kind — open, closed, clustered
  and compressed — without stopping INSERTs. Bare `VACUUM` targets all
  tables; in-memory tables are a no-op. Dictionary entries of
  fully-deleted symbols are not reclaimed.

Deletes replicate through the WAL in manual mode and Raft, on clustered
and unclustered tables alike, and a replica whose partition layout
diverged fences to a snapshot instead of applying row positions from
another node's layout.
ALTER carries tombstones forward on every node identically, including
on followers and across restarts.

## Updating rows

`UPDATE t SET col = expr [, ...] [WHERE ...] [RETURNING ...]` rewrites
the rows that matched when the statement began, on disk and in-memory
tables alike — open, sealed, clustered and compressed partitions
included. Every `SET` (and `WHERE`) expression reads the *old* row
image, so `SET a = b, b = a` swaps the two columns. The statement is
all-or-nothing: a type, overflow or constraint error anywhere aborts
it before anything becomes visible, and a crash either leaves every
row unchanged or (past the single commit marker) the whole update is
rolled forward on recovery. `INSERT`/`COPY`/`SELECT` keep running
during the scan; rows appended after the statement began are outside
its snapshot, survive untouched, and never appear in `RETURNING`.
Concurrent `UPDATE`/`DELETE` statements on one table serialise (no
lost updates); a racing `SEAL`/`ALTER`/`DROP` aborts the statement
with a retryable `40001` instead of applying a prefix.

The tag is `UPDATE n` (always counted, so `UPDATE 0` prints too).
`RETURNING` — column lists, `*`, expressions and aliases, over both
the simple and extended protocols with `$n` parameters — reports the
*post-update* row image; a result above 1,000,000 rows is refused with
SQLSTATE `53200` before anything changes
(`ESUYO_UPDATE_RETURNING_MAX_ROWS` overrides the cap; plain `UPDATE`
is not limited). Assigning the designated timestamp column is rejected
with a clear error — it keys the daily partitions — while every other
column is updatable; `SET col = DEFAULT` resolves the column default
(including serial `nextval`). There is no `FROM`/join/`ORDER BY`/
`LIMIT` in the v1 syntax.

On disk an update commits as a sparse per-partition patch overlay
(positions never move), so `INSERT` never stalls behind an `UPDATE`
scan. A later `SEAL`, `VACUUM` or `COMPRESS TABLE` bakes the patches
into the new generation (close the partition first for `COMPRESS`
— that is the way forward for unclustered tables and the newest
open day, which cannot be sealed); an `ALTER` that drops, retypes,
renames, copies over, copies **from**, or reads a patched column in
a retype `USING` expression refuses until the partition is sealed —
unrelated alters carry the overlay forward.
Updates replicate as one WAL record (kind 22) in manual mode and
Raft; older binaries reject that kind and fence cleanly rather than
diverge. Live subscribers are not sent updated rows as new ticks —
they receive the same `rebase:<table>:<seq>` control event as for
`DELETE` and re-read the affected rows. `SAMPLE BY`, ASOF/WINDOW
joins, `LATEST ON`, grouped/parted indexes and backup/restore all see
the new values. Design and proof obligations:
the updating-rows section of this guide.

## Time-series queries

Outputs below show the result rows psql prints for the dataset
created above (the same rows are pinned by
[`tests/sql/timeseries.test`](../tests/sql/timeseries.test)).

### Interval-literal filter — `ts IN '<date>[;<interval>]'`

The reference-dialect interval filter selects a half-open range
`[start, end)` on a timestamp/timestamptz expression. On any other
type the same spelling is ordinary equality — `sym IN '2026-12-11'`
matches the exact symbol `2026-12-11`, never a range — and a
trailing cast belongs to the operand (`ts IN '2026-12-11'::timestamp`
is equality to midnight):

```sql
SELECT count(*) FROM trades WHERE ts IN '2026-12-11';
SELECT count(*) FROM trades WHERE ts IN '2026-12-11;1d';
SELECT count(*) FROM trades WHERE ts IN '2026-12;1M';
```

Without `;<interval>` the range is one unit of the literal's own
precision: `'2026'` is the whole year, `'2026-12'` the whole month,
`'2026-12-11'` the whole day, `'2026-12-11T09:00'` one minute, and a
full datetime to the second an exact instant. The duration after
`;` is one or more `<n><unit>` groups with unit `s`, `m`, `h`, `d`,
`w`, `M` (calendar month) or `y` (calendar year), compound forms
such as `1h30m` included; a leading `-` negates it (an empty range),
and a trailing bare `;` is a zero-width range. With a *partial*
start (`'2026-12'`, `'2026'`) and a duration, the end widens by
the start's precision unit minus a day — `'2026-12;1M'` ends
2027-01-31, `'2026-12;1d'` ends 2027-01-01 — matching the reference
engine. Datetime starts may use `T` or a space separator and may
carry a numeric offset or trailing `Z`. `NOT IN` selects the
complement. The literal expands to the equivalent
`expr >= '<lo>' AND expr < '<hi>'` comparisons, so it prunes
partitions exactly like a hand-written range and composes with
`SAMPLE BY`/`LATEST ON` as a plain `WHERE`. Invalid dates and
unsupported units (`500ms`, `1min`, `1D`, `;1d;3` repeat counts)
are refused with a parse error naming the problem; a
multi-element list `expr IN ('2026-12-11', ...)` keeps its ordinary
list meaning on any type, while a single string operand — bare or
parenthesised — follows the type rule above.

### SAMPLE BY — bucketed aggregates

`SAMPLE BY <n><unit>` groups rows into time buckets and aggregates each
bucket; plain (non-aggregate) columns in the select list become group
keys, the timestamp column appears bare as the bucket start, and there
is no separate `GROUP BY`. Units: `us`, `ms`, `s`, `m`, `h`, `d`, `w`
(compound intervals such as `1m30s` also parse), plus the calendar
units `M` (months), `y` (years) and `w` (ISO weeks, Monday-aligned)
whose buckets have real calendar widths — February 2024 is a 29-day
bucket, and `2M`/`3y` buckets align to the epoch month/year grid. A
bare one-letter unit (`SAMPLE BY h`, `SAMPLE BY M`, `SAMPLE BY y`) is
the same as with an explicit `1`. `WHERE` goes before the clause, as
usual.

```sql
SELECT ts, sym, AVG(px), COUNT(*), SUM(qty)
FROM trades SAMPLE BY 30m ORDER BY ts, sym;
```

```text
        ts        | sym  | avg  | count | sum
------------------+------+------|-------+-----
 2026-12-11 09:30:00 | AAPL | 101 | 3 | 60
 2026-12-11 09:30:00 | MSFT | 205 | 2 | 11
 2026-12-11 10:00:00 | AAPL | 110 | 1 | 40
 2026-12-11 10:00:00 | MSFT | 220 | 1 |  7
 2026-12-12 09:30:00 | AAPL | 120 | 1 | 50
(5 rows)
```

Output shape: one row per (bucket, key) that contains data — without
`FILL`, empty buckets are omitted. By default buckets align to the
calendar (epoch-aligned boundaries: `30m` buckets start at `:00`/`:30`).
With `ALIGN TO FIRST OBSERVATION` each key's buckets instead start at
that key's first observed timestamp: for `SAMPLE BY 1h ALIGN TO FIRST
OBSERVATION` the AAPL rows land in buckets starting `09:30` (both days),
not `09:00`.

A trailing `TIME ZONE 'zone'` clause aligns buckets to that zone's
local clock instead of UTC — for `SAMPLE BY 1d TIME ZONE
'America/New_York'` the local day of 2024-03-10 is a 23-hour bucket
(05:00Z–04:00Z) and 2024-11-03 is a 25-hour bucket. Bucket labels remain
the bucket-start instant as a plain (UTC) timestamp, exactly as without
the clause. The repeated fall-back hour produces two distinct buckets
labelled by their start instants (the EDT and EST occurrences of
01:00), `FILL` steps over the zone's real boundaries (so the 23-hour
spring day is emitted as a bucket and the repeated hour is
synthesised when empty), and with `ALIGN TO FIRST OBSERVATION` the
buckets are spaced in absolute time from the anchor instant. Zoned
`SAMPLE BY` always uses the generic path, so it is slower than the UTC
fast paths; an unknown zone is refused with `22023`.

**Calendar units, offsets and ranges.** Calendar-month/year/week
buckets (`1M`, `2M`, `1y`, `1w`) follow the local calendar in the
`TIME ZONE` when one is given (a New York month bucket starts at
05:00Z in winter and 04:00Z in summer), and `FILL` steps over the
real calendar boundaries. With `ALIGN TO FIRST OBSERVATION` the
first observed instant anchors the grid: month buckets then start
on the anchor's day-of-month (clamped to shorter months, e.g. a
31st anchor gives Feb 29, then Mar 31 again). `ALIGN TO CALENDAR
WITH OFFSET 'hh:mm'` (after an optional `TIME ZONE '…'`) shifts
every bucket start by that offset — `SAMPLE BY 1d ALIGN TO CALENDAR
WITH OFFSET '02:00'` makes trading days that start at 02:00; the
offset is applied in the zone's wall clock, so offset buckets stay
correct across DST changes. Finally, `FROM '…' TO '…'` directly
after the interval anchors the bucket grid at FROM (FROM itself is
the first bucket label, even mid-bucket) and ends it at the first
label at or after TO (half-open); combined with `FILL`, buckets
before the first and after the last observation are synthesised
too — per key for keyed queries, and for a keyless query with no
matching rows the whole range is emitted empty. `FILL(PREV)` before
the first observed bucket is NULL (there is no previous bucket),
and `FILL(LINEAR)` never synthesises outside the observed span.
`FROM-TO` cannot be combined with `ALIGN TO FIRST OBSERVATION` (it
is itself the anchor) and clause order is fixed: interval,
`FROM … TO …`, `FILL(…)`, then `ALIGN …`/`TIME ZONE …`/`WITH
OFFSET …`.

Rules the planner enforces: the table needs a designated timestamp
column; an explicit `GROUP BY` with `SAMPLE BY` is unsupported; the
timestamp may only appear bare or inside aggregates; the usual
aggregates (`avg`, `count`, `sum`, `min`, `max`, …) go in the select
list.

**`first()`/`last()` order.** When the source has a designated
timestamp column, `first(x)` and `last(x)` in `SAMPLE BY` and
`GROUP BY` return the value of `x` at the bucket's earliest /
latest timestamp — so `first(px)` / `last(px)` are the OHLC open
and close even after out-of-order ingest, and `first(ts)` /
`last(ts)` equal `min(ts)` / `max(ts)`. Ties at equal timestamps
are broken by storage order: `first` takes the earliest-stored
row, `last` the latest-stored (the same `(time, storage order)`
rule `WINDOW JOIN` documents). The extremal row's value is
returned even when it is NULL: `last(px)` is NULL when the latest
row's `px` is NULL, never an earlier non-NULL price. Every
execution kernel answers this way, so adding a
tautological `WHERE` or an extra aggregate cannot change the
result. Over a source with no designated timestamp (a join or a
derived result), `first`/`last` keep storage order.

### FILL — emitting empty buckets

`SAMPLE BY ... FILL(...)` also emits the empty buckets *between* a
key's first and last observed bucket (before the first or after the
last only when `FROM ... TO ...` gives an explicit range, see
above). Modes: `FILL(NONE)` (the default — omit empties),
`FILL(NULL)` (aggregate columns NULL, counts 0), `FILL(PREV)` (carry
the previous bucket's aggregate values, counts included),
`FILL(LINEAR)` (interpolate numeric aggregates between the neighbouring
observed buckets), and `FILL(<constant>)` (use that constant for
non-count aggregates, counts 0). Under `FILL(LINEAR)` an integer
aggregate (`count(*)`, and `sum`/`min`/`max`/`first`/`last` over
integer columns) keeps its integer type in every bucket, observed
and filled, and its interpolated value is truncated toward zero;
float and decimal aggregates interpolate exactly.

```sql
SELECT ts, sym, AVG(px), COUNT(*), SUM(qty)
FROM trades WHERE ts < '2026-12-12 00:00:00'
SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym;
```

```text
        ts        | sym  | avg | count | sum
------------------+------+-----+-------+-----
 2026-12-11 09:30:00 | AAPL | 101  | 3 | 60
 2026-12-11 09:30:00 | MSFT | 200  | 1 |  5
 2026-12-11 09:45:00 | AAPL |      | 0 |
 2026-12-11 09:45:00 | MSFT | 210  | 1 |  6
 2026-12-11 10:00:00 | AAPL | 110  | 1 | 40
 2026-12-11 10:00:00 | MSFT | 220  | 1 |  7
(6 rows)
```

For the filled `09:45` AAPL row, `FILL(PREV)` would repeat
`101 / 3 / 60`, `FILL(LINEAR)` would give `105.5 / 2 / 50`, and
`FILL(0)` would give `0 / 0 / 0`.

### LATEST ON — last row per key

`LATEST ON <ts> PARTITION BY <keys>` returns, per key, the row with the
greatest `<ts>` (ties: the later-stored row wins). `WHERE` goes
*after* the clause. Without `PARTITION BY` it returns the single latest
row overall.

```sql
SELECT sym, ts, px, qty FROM trades
LATEST ON ts PARTITION BY sym ORDER BY sym;
```

```text
 sym  |        ts        | px  | qty
------+------------------+-----+-----
 AAPL | 2026-12-12 09:30:00 | 120 |  50
 MSFT | 2026-12-11 10:05:00 | 220 |   7
(2 rows)
```

```sql
SELECT sym, ts, px, qty FROM trades
LATEST ON ts PARTITION BY sym WHERE qty < 25 ORDER BY sym;
-- AAPL's latest row with qty < 25 is the 09:31 row (px 101, qty 20);
-- MSFT is unchanged.
```

It cannot be combined with `GROUP BY`/`HAVING`/aggregates, `SAMPLE BY`,
or window functions in the same SELECT, and `<ts>` must name a
timestamp column.

### ASOF JOIN and LT JOIN — last quote at or before each trade

`ASOF JOIN` keeps every left row and attaches the right row with the
greatest timestamp `<=` the left row's timestamp among rows matching
the join keys — left-join semantics, with NULLs when nothing matches
yet. The canonical shape keys on equality columns through `ON` (the
time comparison itself is implicit); a time-only form
(`ON (q.ts <= t.ts)`, no key) also works. The bare-column shorthand
`ON (sym)` — also `ON (sym, exch)` or paren-less `ON sym` — means
equality on each same-named left/right column and is identical to
writing the qualified equalities out; each bare name must exist on
both sides. `LT JOIN` is the strict
variant: greatest timestamp `<` the left timestamp. `TOLERANCE <n><unit>`
drops matches older than the tolerance (a match exactly at the
tolerance boundary still counts).

```sql
SELECT t.sym, t.ts, q.px FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym)
ORDER BY t.ts, t.sym;
```

```text
 sym  |        ts        | px
------+------------------+-----
 AAPL | 2026-12-11 09:30:00 |  99
 MSFT | 2026-12-11 09:30:00 | 199
 AAPL | 2026-12-11 09:31:00 | 101.6
 AAPL | 2026-12-11 09:32:00 | 101.6
 MSFT | 2026-12-11 09:45:00 | 199
 AAPL | 2026-12-11 10:05:00 | 109
 MSFT | 2026-12-11 10:05:00 | 215
 AAPL | 2026-12-12 09:30:00 | 109
(8 rows)
```

Note the third row: two AAPL quotes share `09:31:00`, and the
later-stored one (`101.6`) wins the tie. The same query with
`LT JOIN` differs exactly where a quote timestamp equals the trade
timestamp — the AAPL `09:31` trade matches the `09:29` quote (`99`)
instead of `101.6`, and the MSFT `09:30` trade matches nothing (NULL).
With `TOLERANCE 1m` added to the ASOF query, the MSFT `09:45` trade,
both `10:05` trades and the next-day trade match nothing (their latest
quotes are more than a minute old) and their `px` comes back NULL.

### SPLICE JOIN — the full as-of join (both timelines spliced)

`SPLICE JOIN` keeps every row of *both* sides. Each left row is
paired with the latest right row at or before it (exactly as
`ASOF JOIN`), and each right row is paired with the latest left row
at or before it; a pair produced from both directions is emitted
once. Rows before the first counterpart on the other side (or with
a NULL key or timestamp) keep NULLs on the other side, so the
result is the interleaved trade+quote timeline rather than only
the trade-anchored view. Join keys are the `ON` equalities as for
`ASOF JOIN` (a lone bare column existing on both sides, `ON (sym)`,
also works); without `ON` the designated timestamps pair the two
streams. `TOLERANCE` applies to both directions: a counterpart
older than the tolerance pairs as NULL, but the row itself is
still emitted. Timestamp ties follow `ASOF JOIN`: among rows at
the winning timestamp the last-stored row on that side wins, and
rows sharing a timestamp that exists on both sides pair across
the tie. `USING`/`NATURAL`, residual `ON` conditions beyond the
equality keys, and strict/following time comparisons are refused
(use `ASOF JOIN`/`LT JOIN` for those); `WHERE`, projections,
`GROUP BY` and aggregates then operate on the spliced rows as
usual. Without `ORDER BY`, rows come out left-anchored first (in
left input order), then right-anchored rows not already emitted
(in right input order); add `ORDER BY` for a chronological
timeline (for example `ORDER BY coalesce(t.ts, q.ts)`).

```sql
SELECT t.sym, t.ts, t.px AS tpx, q.px AS qpx FROM trades t
SPLICE JOIN quotes q ON (t.sym = q.sym)
ORDER BY coalesce(t.ts, q.ts), t.sym;
```

On the ASOF example data this yields the eight trade rows above
plus the quote rows that are not any trade's latest quote — or
that precede the first trade of their symbol — each carrying the
latest preceding trade (NULL before the first one).

### WINDOW JOIN — aggregates over a time window around each trade

`WINDOW JOIN` (kdb+ `wj`/`wj1`) keeps every left row, like `ASOF JOIN`,
but instead of attaching one right row it aggregates the right rows in a
time window around the left row. For a trade at time `ts` the window is
`[ts + lo, ts + hi]` (both ends inclusive); the contributing set is the
right rows with equal join keys and time inside the window — plus, in
the default `WJ` mode, the single *prevailing* row: the last right row
with the same keys strictly before the window start (a row exactly at
the window start is inside the window, never double-counted). `WJ1`
drops the prevailing row. Bounds are `<interval> PRECEDING`,
`<interval> FOLLOWING`, `CURRENT ROW`, or `UNBOUNDED PRECEDING/FOLLOWING`
with the usual interval units.

```sql
SELECT t.sym, t.ts, COUNT(*) AS n, AVG(q.px) AS avg_px
FROM trades t
WINDOW JOIN quotes q ON (t.sym = q.sym)
  RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING
ORDER BY t.ts, t.sym;
```

```text
 sym  |        ts        | n | avg_px
------+------------------+---+--------
 AAPL | 2026-12-11 09:30:00 | 3 | 100.7
 MSFT | 2026-12-11 09:30:00 | 1 | 199
 AAPL | 2026-12-11 09:31:00 | 3 | 100.7
 AAPL | 2026-12-11 09:32:00 | 3 | 100.7
 MSFT | 2026-12-11 09:45:00 | 1 | 199
 AAPL | 2026-12-11 10:05:00 | 1 | 109
 MSFT | 2026-12-11 10:05:00 | 1 | 215
 AAPL | 2026-12-12 09:30:00 | 1 | 109
(8 rows)
```

The MSFT `09:45` trade has no quote inside its window, so `WJ` reports
just the prevailing `09:30` quote; with `WJ1` instead, that row would be
`n = 0`, `avg_px = NULL` (empty windows keep the left row: counts are 0,
every other aggregate NULL).

Rules worth knowing:

* `ON (...)` holds equality keys only (`t.sym = q.sym AND ...`); omitting
  it (or `ON (TRUE)`) makes one global group. Non-equality conditions
  there are rejected — they cannot be evaluated before a right row
  exists.
* Aggregate arguments may reference **right-side columns only** (plus
  literals), e.g. `SUM(q.px * q.qty) / SUM(q.qty)` for a window VWAP.
  Bare right columns outside an aggregate are an error (there are many
  right rows per left row); left columns may appear anywhere outside
  aggregates. `HAVING` filters per left row over the window aggregates.
* `WHERE` conjuncts are split by side: left-only conjuncts filter trades,
  right-only conjuncts filter quotes *before* grouping — including
  before prevailing-row selection. A conjunct mixing both sides is an
  error; use an aggregate argument such as
  `SUM(CASE WHEN q.qty > 0 THEN q.px END)` instead.
* Times default to each side's designated timestamp column; override
  with `TIME (<left expr>, <right expr>)`, each side referencing only
  its own columns.
* One `WINDOW JOIN` per `SELECT`, as the outermost join; it cannot be
  combined with `GROUP BY`, window functions, `SAMPLE BY`, or
  `LATEST ON` in the same `SELECT` — wrap it in a derived table for
  those. Windows and prevailing rows cross midnight freely (the right
  side is scanned across partitions), NULL keys/times never match, and
  ties inside the window are all included (`first`/`last` order by
  `(time, storage order)`; the prevailing tie goes to the later-stored
  row alone).
* Execution is a per-key sliding window over the sorted right rows, so
  `count`/`sum`/`avg`/`min`/`max`/`first`/`last` cost linear time in the
  input sizes rather than left-rows × window-size. `median`,
  `stddev_*`/`var_*`, `array_agg`, `string_agg`, and `DISTINCT`
  aggregates are evaluated by rescanning each window (correct, but
  proportional to left × window). Integer and decimal sums are exact
  under the sliding add/subtract; float sums can differ from a naive
  re-summing in the last bits.

### Window functions

Standard `OVER (PARTITION BY ... ORDER BY ...)` with `row_number()`,
`rank()`, `dense_rank()`, `percent_rank()`, `cume_dist()`, `ntile(n)`,
`lag(x[, offset[, default]])`, `lead(...)`, `first_value(x)`,
`last_value(x)`, `nth_value(x, n)`, and `sum`/`avg`/`min`/`max`/
`count`/`stddev_samp`/`stddev_pop`/`var_samp`/`var_pop`/`median` over a
frame (`stddev` and `variance` are aliases of the sample forms). The
two-argument aggregates `corr(y, x)`, `covar_pop(y, x)`,
`covar_samp(y, x)` and the `regr_*` family also work as window
functions (first argument Y, second X, as in the scalar forms). The
esuyo-extension aggregates `first(x)` and `last(x)` read the frame's
first/last row exactly like `first_value`/`last_value` (PostgreSQL has
no such functions). A window function inside an aggregate argument,
and nested aggregates, refuse with PostgreSQL's `42803` ("aggregate
function calls cannot contain window function calls" / "aggregate
function calls cannot be nested"); window functions still cannot be
combined with `GROUP BY` in the same SELECT (see below).
`percent_rank` is `(rank-1)/(partition_rows-1)` (0 for a one-row
partition), `cume_dist` is `(rows preceding or peer)/partition_rows`,
`ntile(n)` splits the partition into `n` buckets as equal as possible
(the first buckets get the extra row when the split is uneven), and
`nth_value(x, n)` is the `n`-th row (1-based, NULL out of frame) from
the frame's first row — `FROM LAST` is not supported. `n` in
`ntile`/`nth_value` must be a positive integer constant. Frames are
ignored by the ranking functions and `ntile`, as in PostgreSQL.

Frames: `ROWS BETWEEN ...` with offsets works fully. `RANGE` supports
the `UNBOUNDED`/`CURRENT ROW` bounds and offset bounds
(`RANGE BETWEEN <offset> PRECEDING AND ...`), and `GROUPS` frames
count peer groups instead of rows. `EXCLUDE CURRENT ROW`, `EXCLUDE
GROUP`, `EXCLUDE TIES` and `EXCLUDE NO OTHERS` frames are supported
for the window aggregates listed above, the two-argument aggregates
included. An offset `RANGE` frame requires exactly one `ORDER BY`
expression, and the offset must match its key type: an interval for a
`TIMESTAMP` key (fixed-length units only — week/day/hour/minute/
second/ms/us/ns; calendar units such as month/year are refused
because their length varies by row), an integer constant for an
integer key, or a numeric constant for a `FLOAT`/`REAL` key. Other
key types are refused with a clear error. Rows are peers when their
keys differ by no more than the offset; NULL keys sort to the end
implied by the `ORDER BY` direction and `NULLS FIRST/LAST` and frame
one another as a single peer group. Sample `stddev`/`variance` need
at least two non-NULL frame values and `*_pop` at least one (otherwise
NULL); window `median` skips NULLs and averages the middle two values
on an even count.

A `WINDOW` clause names reusable window specifications, referenced as
`OVER name` or `OVER (name ...)`, and definitions may reference
earlier ones (chains resolve transitively). Following PostgreSQL, a
referencing window may add a `PARTITION BY`, `ORDER BY`, or frame
only when the referenced window does not already specify that clause;
overriding one, unknown names, duplicate definitions, and circular
definitions are errors, never silent replacements:

```sql
SELECT sym, ts, px,
       sum(px) OVER w AS cum_px,
       avg(px) OVER trail AS px_ma2
FROM trades
WINDOW w AS (PARTITION BY sym ORDER BY ts),
       trail AS (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY sym, ts;
```

Window functions cannot be combined with `GROUP BY`/aggregates in the
same SELECT — compute the aggregate first (e.g. in a derived table)
and window over that.

```sql
SELECT sym, ts, px,
       lag(px) OVER (PARTITION BY sym ORDER BY ts) AS prev_px,
       row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn,
       avg(px) OVER (PARTITION BY sym ORDER BY ts
                     ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS px_ma2
FROM trades ORDER BY sym, ts;
```

```text
 sym  |        ts        | px  | prev_px | rn | px_ma2
------+------------------+-----+---------+----+--------
 AAPL | 2026-12-11 09:30:00 | 100 |       |  1 |    100
 AAPL | 2026-12-11 09:31:00 | 101 |   100 |  2 |  100.5
 AAPL | 2026-12-11 09:32:00 | 102 |   101 |  3 |  101.5
 AAPL | 2026-12-11 10:05:00 | 110 |   102 |  4 |    106
 AAPL | 2026-12-12 09:30:00 | 120 |   110 |  5 |    115
 MSFT | 2026-12-11 09:30:00 | 200 |       |  1 |    200
 MSFT | 2026-12-11 09:45:00 | 210 |   200 |  2 |    205
 MSFT | 2026-12-11 10:05:00 | 220 |   210 |  3 |    215
(8 rows)
```

### Financial aggregates: percentiles, VWAP, weighted sums, covariance and correlation

Ordered-set percentiles use PostgreSQL's `WITHIN GROUP (ORDER BY ...)`
syntax; the fraction may be any numeric expression (a literal in nearly
every query), and NULL order values are skipped:

```sql
SELECT percentile_cont(0.3) WITHIN GROUP (ORDER BY px) AS cont,
       percentile_disc(0.3) WITHIN GROUP (ORDER BY px) AS disc
FROM trades;
```

`percentile_cont` interpolates linearly at `p * (N-1)` in the sorted
non-NULL values and returns `double precision` (or `numeric` for a
`NUMERIC` input). `percentile_disc` returns the first sorted value whose
cumulative distribution reaches `p` — an actual input value, with the
input's type. Both return NULL when there are no non-NULL values, and a
fraction outside `[0,1]` is a type error. `WITHIN GROUP (ORDER BY ...
DESC)` and combining an ordered-set aggregate with `OVER` are not
supported.

`wavg(weight, value)` and `weighted_sum(weight, value)` compute
`sum(weight*value)/sum(weight)` and `sum(weight*value)`; `wsum` is an
alias for `weighted_sum`. `vwap(price, size)` follows the finance
convention `sum(price*size)/sum(size)` — its **second** operand is the
weight. Pairs where either operand is NULL are skipped, a zero total
weight gives NULL for the averages, and `NUMERIC` operands use exact
decimal accumulators. They can appear in plain selects, `GROUP BY`,
`WHERE`-filtered queries, `SAMPLE BY` buckets, and `HAVING`, just like
`sum`/`avg`:

```sql
SELECT sym, wavg(qty, px), vwap(px, qty), weighted_sum(qty, px)
FROM trades GROUP BY sym ORDER BY sym;
```

When both operands are plain columns of an eligible type (double,
real, integer family, or fixed-tier `NUMERIC(p,s)`), these aggregates
run typed columnar kernels: float/real/integer pairs accumulate in f64,
NUMERIC pairs in exact `Decimal`. They cover ungrouped, grouped,
filtered, tombstoned and `SAMPLE BY` queries (the parted/streaming
SAMPLE BY routes defer to the typed materialised kernel). Other shapes
fall back to the generic collecting kernel. In both cases partial
states merge in deterministic task order, so results are byte-identical
at any rayon thread count. Ordered-set percentiles likewise use
introselect on large groups instead of a full sort.

**Floating-point sums are compensated and order-independent.** Every float
`sum`/`avg` — plain, `WHERE`-filtered, `GROUP BY`, `HAVING`, `SAMPLE BY`,
the daily-bars/VWAP fast kernels, and `SUM/AVG(x) OVER (...)` window frames
(running, `ROWS`/`RANGE` moving and full frames, with `PARTITION BY` and
NULL skipping) — uses one shared three-tier Neumaier accumulator. Its
result is the correctly-rounded-or-near sum (within one ULP of exact
arithmetic) and is byte-identical across physical row order, partition seal
state, chunk boundaries, rayon thread counts and restarts. Partial states
merge their rounding residuals, including compensated subtraction of the
row leaving a sliding window frame, so a large `+1e300`/`-1e300` pair
cannot discard the small values in the same frame.

**Overflow semantics.** Before an addition would overflow the accumulator,
all tiers are rescaled by a power of two, so a later value of the opposite
sign can bring a finite total back into range. A sum such as
`1e308 + 1e308 - 1e308` therefore returns the exact finite `1e308` on
*every* path, never `NULL` and never `Infinity`. A total that is genuinely
too large to represent (for example `1e308 + 1e308`) returns `Infinity`
(`-Infinity` for the negative case) on every path, consistent with
PostgreSQL's `float8` sum — it is never reported as `NULL`. Only an actual
`Infinity` input propagates a non-finite result; as in PostgreSQL, mixing
`+Infinity` and `-Infinity` yields `NULL`. Use `NUMERIC` when an exact
decimal sum is required.

### Covariance and correlation

`covar_samp(x, y)`, `covar_pop(x, y)` and `corr(x, y)` compute the sample
covariance (denominator `n-1`), population covariance (denominator `n`) and
the Pearson correlation coefficient of two numeric columns. `cov` and
`covariance` are aliases of `covar_samp`; `cor` is an alias of `corr`.
Results are `double precision`; any numeric input type is accepted, with
fixed-tier `NUMERIC` values converted to `double precision` just as for
`stddev`/`variance`.

**NULL / edge handling.** Pairs where either operand is NULL (or
non-finite) are skipped. With no complete pair all three return NULL.
`covar_samp` and `corr` need at least two pairs and return NULL otherwise;
`covar_pop` is `0` for a single pair. `corr` also returns NULL when either
operand is constant (zero variance) and clamps the result to `[-1, 1]`.
Internally the sums are taken relative to the first `(x, y)` sample, so
values clustered around a large offset keep their precision; per-chunk
partials are rebased onto one shift when merged and produce the same
result at any rayon thread count.

```sql
SELECT sym, covar_samp(qty, px), covar_pop(qty, px), corr(qty, px)
FROM trades GROUP BY sym ORDER BY sym;
```

Like `wavg`/`vwap`, these two-operand aggregates work in plain selects,
`GROUP BY`, `WHERE`-filtered queries, `HAVING` and `SAMPLE BY` buckets,
over tombstoned and `UPDATE`d rows, in memory and on disk, including
clustered, sealed and compressed partitions. They use the generic
collecting kernel and are not offered as `OVER (...)` windows (bucket the
rows with `SAMPLE BY`/`GROUP BY` in a derived table if you need a rolling
value).

### Additional aggregates: boolean, keyed, distribution and regression

The following aggregates complement the financial kernels above. They are
implemented in `sql::ext_agg` and use the generic collecting executor: each
works in plain selects, `GROUP BY`, `HAVING`, `SAMPLE BY` (including
`FILL`), with `WHERE` filters, in memory and on disk (all day partitions,
sealed/unsealed, and across DELETE/UPDATE tombstones), and partial states
merge associatively so results are identical whatever the partitioning or
rayon thread count. All skip NULL inputs. None is offered as an
`OVER (...)` window; bucket rows with `SAMPLE BY`/`GROUP BY` first if a
rolling value is needed. `DISTINCT` is refused for all of them.

| Function | Result type | Meaning |
| --- | --- | --- |
| `bool_and(x)`, `every(x)` | `boolean` | TRUE iff every non-NULL `x` is TRUE |
| `bool_or(x)` | `boolean` | TRUE iff at least one non-NULL `x` is TRUE |
| `count_if(cond)` | `bigint` | number of rows where `cond` is TRUE (NULL/ FALSE not counted); 0 on empty input |
| `product(x)`, `prd(x)` | numeric | product of non-NULL values; widens like `sum` (integer → numeric, `NUMERIC(p,s)` keeps its typmod), exact with NUMERIC inputs |
| `bit_and(x)`, `bit_or(x)` | integer | bitwise AND / OR of non-NULL integer values |
| `max_by(v,k)`, `min_by(v,k)` | type of `v` | `v` from the row with the greatest / smallest key `k` |
| `mode(x)` | type of `x` | most frequent non-NULL value |
| `twap(ts, px)` | `double` / `numeric` | time-weighted average price (convention below) |
| `regr_slope(Y,X)`, `regr_intercept(Y,X)` | `double` | regression slope / intercept |
| `regr_count`, `regr_avgx`, `regr_avgy`, `regr_sxx`, `regr_syy`, `regr_sxy`, `regr_r2` | `bigint` / `double` | the other regression statistics from the same `(Y,X)` pairs |
| `skewness(x)`, `kurtosis(x)` | `double` | bias-corrected **sample** skewness and sample excess kurtosis (PostgreSQL/pandas/Excel convention) |

Aliases: `every` = `bool_and`; `prd` = `product`; `arg_max` = `max_by`;
`arg_min` = `min_by`; `weighted_avg(weight, value)` = `wavg(weight, value)`
(**weight first**, identical argument order and NULL handling — the
existing `vwap(price, size)` instead takes the *size* as its second,
weighting operand). On an empty group every aggregate returns NULL except
`count_if` and `regr_count`, which return 0. With no qualifying values the
same holds. NaN/infinite float results are rendered as NULL. Ties in
`mode` are broken by choosing the smallest value (using the engine's
normal ordering), never by arrival order, so parallel execution cannot
change the answer. `max_by`/`min_by` return the value of the
extremal-key row even when that value is NULL; rows with a NULL key
never win, and equal keys keep the value of the row earliest in
(timestamp, storage) order — the same order `first()` uses.

`twap(ts, px)` uses the **piecewise-constant, previous-observation**
convention. After sorting the non-NULL `(ts, px)` pairs by `ts`, each price
`p_i` is held from its timestamp until the next one, so its weight is
`t_i - t_{i-1}` (the first timestamp has weight zero):

```text
twap = Σ (t_i - t_{i-1}) * p_i / Σ (t_i - t_{i-1}),  i = 1 .. n-1
```

Duplicate timestamps therefore carry zero weight; if all timestamps are
equal the value at the greatest timestamp (smallest value on a tie) is
returned. Timestamp deltas are exact integer nanoseconds and NUMERIC prices
are multiplied/divided with the exact `Decimal` accumulator, so no float
rounding enters a NUMERIC twap. For example, prices 100, 200 and 400 at
00:00, 01:00 and 02:00 give `(100*1h + 200*1h)/(2h) = 150` (400 has no
following interval). NULL prices are skipped without forward-filling across
them.

The `regr_*` family follows PostgreSQL's argument order **`regr_*(Y, X)`**:
the first argument is the dependent variable Y and the second the
independent variable X (this is the reverse of the internal storage used by
`covar_*`, so read the signature carefully). `regr_slope = cov(X,Y) /
var_pop(X)`, `regr_intercept = avg(Y) - slope*avg(X)`, and
`regr_avgx`/`regr_avgy` are means of X/Y. `regr_sxx`, `regr_syy` and
`regr_sxy` are centered sums of squares/cross-products; `regr_r2` is the
squared correlation. Two complete `(Y,X)` pairs are needed for slope and
intercept; `regr_r2` returns NULL when X is constant and 1 when only Y is
constant, as in PostgreSQL. Accumulation is relative to the first sample
and rebased on merge, preserving precision for values with a large offset.

`skewness` and `kurtosis` use the bias-corrected **sample** estimators that
PostgreSQL, pandas and Excel use (PostgreSQL has no population variants).
Writing `s` for the sample standard deviation `sqrt(m2 * n / (n - 1))` and
`m2`/`m3`/`m4` for the central moments divided by `n`:

```text
skewness = [n / ((n-1)(n-2))] * Σ ((x-mean)/s)^3     (NULL for n < 3)
kurtosis = [n(n+1) / ((n-1)(n-2)(n-3))] * Σ ((x-mean)/s)^4
           - 3(n-1)^2 / ((n-2)(n-3))                 (NULL for n < 4)
```

Both return NULL when the variance is zero. For example the asymmetric data
`1, 2, 3, 4, 10` gives `skewness = 1.697056274847714` and
`kurtosis = 3.1519999999999992` (the population forms would instead give
`1.1384…` and `-0.212`).

```sql
SELECT sym, bool_and(px > 100), count_if(px > 100), product(qty),
       max_by(px, qty), mode(sym), twap(ts, px),
       regr_slope(px, qty), regr_intercept(px, qty), skewness(px)
FROM trades GROUP BY sym ORDER BY sym;
```

### Moving and row-to-row window functions

In addition to the standard window functions above, kdb-style moving
and tick-cleaning functions are available. Each takes the value column
and, for moving aggregates, a positive row count `n`; the window is the
`n` rows ending at the current row **within the partition**, in `OVER
(ORDER BY ...)` order. NULL values are skipped by moving aggregates
(`mcount` counts non-NULLs, `mdev` uses the sample denominator `n-1` and
needs at least two values), while `deltas`, `ratios` and `fills` look at
the immediately preceding row (NULL in, NULL out; `ratios` also returns
NULL on a zero denominator). `fills` carries the last non-NULL value
forward and leaves leading NULLs as NULL. Without a second argument a
moving aggregate reads the size from `ROWS BETWEEN (n-1) PRECEDING AND
CURRENT ROW`; `mcount(*)` counts all rows in that frame.

| Function | Result |
|---|---|
| `mavg(x, n)` | mean of non-NULL `x` over the trailing `n` rows |
| `msum(x, n)` | sum of non-NULL `x` (`bigint` input → `numeric`) |
| `mmin(x, n)` / `mmax(x, n)` | min / max of non-NULL `x` |
| `mcount(x, n)` | count of non-NULL `x` |
| `mdev(x, n)` | sample standard deviation of non-NULL `x` |
| `mmed(x, n)` | median of non-NULL `x` over the trailing `n` rows |
| `deltas(x)` | `x - lag(x)` within the partition |
| `ratios(x)` | `x / lag(x)` within the partition |
| `fills(x)` | forward-filled `x` within the partition |
| `prds(x)` | running (cumulative) product over the partition prefix |
| `differ(x)` | `true` where `x` differs from the previous row |
| `ema(x, n)` | span-`n` exponential moving average over the prefix |

`ema(x, n)` is recursive over all rows preceding the current row in the
partition: with `alpha = 2/(n+1)`, `e[0] = x[0]` and
`e[i] = alpha*x[i] + (1-alpha)*e[i-1]`. `n` must be a positive integer
literal and an `OVER` frame is rejected — EMA always uses the whole
prefix, not a bounded trailing frame. NULL inputs are skipped (the
previous average is carried forward), so leading NULLs produce NULL and
later NULLs leave the average unchanged. The result is `double precision`.
EMA uses the generic window kernel, so it is available for any numeric
argument shape and gives byte-identical results at any rayon thread count.

`mmed(x, n)` is the trailing-`n` median with the same rule as the
`median` aggregate: NULLs are skipped, an even count averages the
middle two values, and a window with no non-NULL values gives NULL.
Without the second argument it reads the size from an agreeing
`ROWS BETWEEN (n-1) PRECEDING AND CURRENT ROW` frame, like the other
moving aggregates.

`prds(x)` is the running product over the whole partition prefix (an
`OVER` frame is rejected). `NUMERIC` inputs multiply exactly as
unconstrained `numeric`; integer inputs accumulate in `bigint` and
overflow is an error rather than a clamped value; `FLOAT`/`REAL`
inputs give `double precision`. A NULL (or NaN/special) input poisons
the product: that row and every later row in the partition are NULL.

`differ(x)` returns `boolean`: `true` for the first row of the
partition and wherever `x` is distinct from the previous row
(`IS DISTINCT FROM` semantics — NULL versus a value differs, NULL
versus NULL does not). An `OVER` frame is rejected; `differ` always
uses the whole partition prefix.

```sql
SELECT sym, ts, px,
       mavg(px, 2) OVER (PARTITION BY sym ORDER BY ts) AS ma2,
       msum(qty, 2) OVER (PARTITION BY sym ORDER BY ts) AS qty2,
       ema(px, 3)  OVER (PARTITION BY sym ORDER BY ts) AS ema3,
       deltas(px) OVER (PARTITION BY sym ORDER BY ts) AS dpx,
       ratios(px) OVER (PARTITION BY sym ORDER BY ts) AS rpx,
       fills(px) OVER (PARTITION BY sym ORDER BY ts) AS fpx
FROM trades ORDER BY sym, ts;
```

The moving/fill windows use typed slice kernels over the partition
permutation (no per-row `Value` for numeric arguments); EMA and expressions
that are not plain columns use the generic path. Like all window functions,
they cannot be combined with `GROUP BY`/aggregates in the same SELECT
— put the aggregate in a derived table and window over that.

## CLUSTER BY, sealing and closing partitions

By default a partition's rows sit in timestamp order. A table declared
with `CLUSTER BY (<symbol column>)` additionally keeps each *sealed*
partition sorted by `(sym, ts)` with a small per-symbol slice index, so
`sym = ...` queries seek into one slice. Exactly one column may be
clustered and it must be a `SYMBOL` column; the newest (open) partition
always stays append-only in timestamp order.
[`docs/CLUSTERING.md`](CLUSTERING.md) has the full story.

```sql
CREATE TABLE bars (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)
  CLUSTER BY (sym);
INSERT INTO bars VALUES
  ('2026-12-11 10:00:00', 'MSFT', 402.25, 25),
  ('2026-12-11 10:00:00', 'AAPL', 191.50, 100),
  ('2026-12-12 09:30:00', 'AAPL', 193.00,  10);

SEAL TABLE bars FOR DATE '2026-12-11';
-- SEAL TABLE 1
```

- `SEAL TABLE t` seals every partition of a clustered table;
  `SEAL TABLE t FOR DATE 'YYYY-MM-DD'` seals one. Sealing a table
  without `CLUSTER BY` is an error. Sealing also happens automatically:
  the first append to a newer date seals the older unsealed, unclosed
  partitions (best-effort — a seal error never blocks the append). On a
  standalone engine that seal is local; on a replicated leader (manual
  or Raft) the same date roll is logged as `SealPartition` records before
  or after the append batch, so every node applies the layout change at
  the same log position and `DELETE` bitmaps name the same rows on each
  node. Followers never seal locally. An existing data directory can be
  converted offline with the server stopped (`esuyo-server admin cluster
  <data-dir> --table bars [--column <sym-col>]`).
- Sealing is **not** closing. Late rows appended to a sealed partition
  land in a small timestamp-ordered tail segment and merge into the
  body at the next seal; results are never affected, only speed.
- There is **no `CLOSE TABLE` SQL statement**. Closing directly is the
  Rust library API only (`Table::close_partition`): it seals the partition
  first (on clustered tables) and then marks it `.closed`, after which
  appends to that date fail — including after a restart. (`COMPRESS TABLE`,
  below, closes older partitions itself as part of the statement.)

```rust
use esuyo_tsdb::{Database, Date};

let db = Database::open("./db")?;
let bars = db.table("bars")?;
bars.close_partition(Date::new(2026, 12, 11)?)?;
```

#### Compressing partitions (`COMPRESS TABLE`)

`COMPRESS TABLE <t> [FOR DATE 'YYYY-MM-DD']` rewrites a partition's columns
into an immutable compressed generation.
Queries read it transparently and results are byte-identical to the raw
generation, across restarts. The statement returns a `COMPRESS TABLE` tag
whose count is the number of partitions it **newly** compressed (0 when
everything targeted was already compressed or skipped); re-running it is
idempotent.

Compression requires a **closed** partition (`SEAL TABLE` alone does not
close one), and `COMPRESS TABLE` supplies the close itself:

- `... FOR DATE '<older date>'` — a date older than the newest
  date-with-rows is **auto-closed as part of the statement** (sealed
  first on clustered tables, which also vacuum-filters tombstones), then
  compressed. On a replicated leader the close is logged as a
  `ClosePartition` record ahead of the `CompressPartition` record, so
  every node closes and compresses at the same log position.
- `... FOR DATE '<newest date>'` while that day is still open is
  **refused** (`0A000`, “…newest partition … still open…”): the newest
  day may still receive rows and is never auto-closed by this statement.
- Unqualified `COMPRESS TABLE <t>` skips the open newest day and
  compresses every other eligible (older, or already-closed) day.
- A live tombstone refuses unless the impending clustered close will
  seal-vacuum it; an open `COPY` streaming into a candidate partition
  also refuses — finish or abort the `COPY`, then retry. Nothing is
  closed or compressed when the preflight refuses.

**Late rows are refused.** Once a date is closed/compressed it is
immutable: an `INSERT` (or `COPY`) for that date fails with SQLSTATE
`55000` (“partition … is closed: late rows for a closed/compressed date
are refused …”) and there is no reopen. If you need late rows for such a
day afterwards, send them to a newer (open) date or a separate table, or
restore a backup taken before the partition was closed, re-apply the late
rows there, then re-close/re-compress. Do not hand-delete the `.closed`
marker. INSERTs to the still-open newest day keep flowing while older
days are compressed (in replicated modes they queue behind the statement
for its duration, as with `SEAL TABLE`).

On disk, a sealed clustered partition keeps `.schema`/`.attrs`/`.closed`
at the partition root, a `CURRENT` generation pointer, and the column
files plus per-symbol `.parted` indexes inside `gen-NNNNNN/` — see
[`docs/CLUSTERING.md`](CLUSTERING.md#on-disk-layout) if you need to
inspect a data directory by hand.

## Storage tiers: moving old partitions to cheaper storage

A database can spread its daily partitions across several directories
(“tiers”) — typically a fast local SSD volume (the **hot** tier, which
is always the `--data-dir` itself) plus slower or roomier volumes for
older data (**warm**, **cold**, …). The placement unit is one calendar
day: *all* tables’ data for a date lives together in exactly one tier.

Configure tiers at server start (repeatable; names are lowercase
`[a-z0-9_-]`, and `hot` is reserved for `--data-dir`). Tier roots must
be **absolute paths**; relative roots are rejected, and symlinked or
nested roots (including a symlinked ancestor that resolves into the hot
root) are rejected before anything is created:

```sh template
esuyo-server --data-dir /data/esuyo \
             --tier warm=/data/warm-esuyo \
             --tier cold=/data/cold-esuyo \
             --tier-move-rate-bytes-per-sec 16777216   # optional mover cap
```

Tier configuration is persisted (absolute roots) in
`<data-dir>/.tiers`, so a restart does not need the flags again. If a
*recorded* tier root is missing at startup (unmounted volume, wrong
path), the server **refuses to boot** instead of silently hiding every
partition placed there — mount the volume (or fix the path) and
restart. A tier root appears (configured via `--tier`) is created only
at boot and only for an explicitly configured root; a root that
disappears while the server is running is **never** recreated or written
to by MOVE — moves and reads fail closed with a clear `tier root ...
missing or unavailable` error (SQLSTATE `58030`), and statvfs failures
are reported as errors rather than treated as unlimited space. Queries
against a partition whose directory vanished likewise report the
missing directory/tier root instead of claiming column-file corruption.

Move partitions with SQL (against a server started with the `warm`
tier configured above; template):

```sql template
MOVE PARTITION '2026-12-11' TO TIER warm;                    -- one day
MOVE PARTITIONS OLDER THAN INTERVAL '30 days' TO TIER warm;  -- by age
MOVE PARTITIONS OLDER THAN INTERVAL '30 days' TO TIER warm TABLE trades;
SET TIER POLICY warm AFTER '30 days', cold AFTER '365 days'; -- automatic
SHOW TIERS;
SELECT partition, tier, bytes, rows FROM pg_tier_partitions;
```

Dates accept both `YYYY-MM-DD` and `YYYY.MM.DD` spellings. The
`TABLE <name>` form selects dates that actually hold rows for that
table (placement still moves the whole date). The internal schema-stamp
sentinel `1970.01.01` is not a real partition and is excluded from
`SHOW TIERS`/`pg_tier_partitions`, policy sweeps, and explicit MOVE.
`MOVE PARTITIONS` validates its target tier before selecting dates (a
typo is an error even when no date matches). `SET TIER POLICY`
persists an age policy (`<tier> AFTER '<n> days'`, ascending age =
ascending coldness) and starts a background mover thread that sweeps
periodically (default every 30 s, `--tier-policy-scan-secs`); a sweep
moves each partition to the coldest tier whose threshold its age
exceeds (age cutoffs from SQL use the session time zone). The mover’s
copy is rate-limited (`--tier-move-rate-bytes-per_sec`, 0 = unlimited)
and yields to active INSERT streams even when a rate cap is set, so
ingest keeps priority while old data drains away. `SET TIER POLICY`
and `SHOW TIERS` work over pgwire as well as the embedded API.

Moves are crash-safe and online. Each move is serialized per date and
uses a unique journal/staging identity, copies the date tree to a
staging directory in the target tier (file-by-file with fsyncs and
source permission bits preserved — never a cross-device rename), fsyncs
a COMMIT record in its journal, atomically switches the durable
placement record (`<data-dir>/.tier-locations`), and only then deletes
the source copy (after readers pinned to the old location drain). A
crash at any point is settled at the next open: before the COMMIT point
the move rolls back (source untouched); at/after it, the move rolls
forward. A real copy/publish failure before COMMIT synchronously
removes its partial staging, target copy and journal so an immediate
retry starts clean. The partition stays readable throughout — a query
resolves and pins its tier location atomically and finishes against the
copy it pinned. Each append holds a per-date write guard across path
resolution and column writes; a MOVE waits for in-flight appends to
finish, flushes cached writers, copies/switches/deletes, and only then
lets later appends land in the new location — no append can straddle a
move, so every acknowledged row remains queryable. Starting a new move
while a prior committed source copy is still reader-pinned returns a
clear retryable error; pending-source cleanup only deletes a copy
backed by a matching COMMIT journal (an operator-placed copy in another
tier is left alone). Before copying, the mover checks the target
filesystem actually has room for the whole partition (plus a margin)
and refuses loudly — leaving no journal behind — when it does not.

Placement is **node-local**: moves never enter the WAL/Raft log, and
each replica keeps its own tier layout. Replication apply of
DELETE/UPDATE and recovery resolve each partition through the live tier
placement, so tiered partitions replicate correctly. Replication
snapshots fence concurrent tier moves for their whole walk and never
capture `.tier-staging` or other tier state; install and offline backup
restore *collapse* tiers onto the hot layout: a snapshot install or a
restored backup lands every partition in the receiving node’s data
directory, and that node’s own tier configuration/policy still apply (it
may re-tier afterwards). `SHOW TIERS` and `pg_tier_partitions` report
per-partition tier, bytes and rows; `\d`-style catalog output is
unchanged.

Current limitations: cold-tier partitions keep their existing
(zstd) compressed generations — there is no additional cold-tier
recompression pass yet; the offline clustering converter is not
tier-aware (run it on a collapsed/backup tree); a snapshot install
may leave the follower’s previous tier date directories orphaned on
disk (unreferenced, safe to delete once the node is healthy).

## Connecting with Python (psycopg 3)

Verified against a live server by
[`scripts/check_psycopg.py`](../scripts/check_psycopg.py) (it ends with
`ALL PSYCOPG CHECKS PASSED`). Install the client in a virtualenv:

```sh
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install "psycopg[binary]"
```

```python
import psycopg

conn = psycopg.connect(
    "host=127.0.0.1 port=5432 dbname=esuyo user=esuyo password=change-me",
    autocommit=True,
)
cur = conn.cursor()

cur.execute("SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym")
print(cur.fetchall())   # [('AAPL', 5, 150), ('MSFT', 3, 18)]

# Typed parameters (%s) use the extended protocol
cur.execute("SELECT px FROM trades WHERE sym = %s ORDER BY ts LIMIT 1", ("AAPL",))
print(cur.fetchone())   # (100.0,)

# COPY in (text format: tab-separated, newline-terminated; uses the
# `loaded` table from the COPY section above — create it the same way
# if you skipped ahead)
with cur.copy("COPY loaded FROM STDIN") as copy:
    copy.write("2026-12-11 11:00:00\tTSLA\t200.5\t7\n")

# COPY in (CSV with header)
with cur.copy("COPY loaded FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
    copy.write("ts,sym,px,qty\n")
    copy.write("2026-12-11 11:01:00,NVDA,300.5,11\n")

# COPY out
with cur.copy("COPY loaded TO STDOUT") as copy:
    for row in copy.rows():
        print(row)
```

Result types follow the wire type mapping in
[`docs/PROTOCOL.md`](PROTOCOL.md#type-mapping): `LONG` → Python `int`,
`DOUBLE` → `float`, `SYMBOL`/`VARCHAR`/`TEXT` → `str`, `TIMESTAMP` →
`datetime`, `BOOLEAN` → `bool`. `executemany` works (pipelined batches
are coalesced server-side). `DECLARE`/`FETCH`/`CLOSE` work inside a
transaction block, as in PostgreSQL (outside one they fail with
`25P01`); psycopg's named (server-side) cursors therefore work too, as
do unnamed cursor objects.

With the default `autocommit=False`, psycopg drives a real
`BEGIN` … `COMMIT` and the ordinary script just works: create
tables, insert into several of them, select them back (you see your
own staged rows), delete, update, truncate, then `commit()` — both
in-memory table DML and disk-table DML (including UPDATE/DELETE/
TRUNCATE) are transactional and invisible to everyone else until then,
and `rollback()` genuinely discards all shadow/overlay changes and
still-staged rows. Behaviours to know about: DDL inside the block
still runs immediately (not covered by the transaction — a `WARNING`
notice says so, and a later `rollback()` repeats a warning listing
what remains applied; check `conn.pgconn.notices` / your notice
handler). Before that DDL runs, everything staged so far in the block
is published for good — other sessions can see it and a later
`rollback()` cannot undo it (that includes a staged `TRUNCATE`:
`BEGIN; TRUNCATE t; ALTER TABLE t ADD COLUMN c LONG; ROLLBACK;` leaves
`t` empty). And `commit()` of a failed block discards all changes and
reports `ROLLBACK`, as in PostgreSQL. See
the transactions section of this guide.

## LISTEN/NOTIFY and SELECT locking clauses

`LISTEN`, `UNLISTEN`, `NOTIFY` and the functions `pg_notify()`,
`pg_listening_channels()` and `pg_notification_queue_usage()` follow
PostgreSQL semantics over both the simple and extended protocols:

```sql
LISTEN trades;
NOTIFY trades, 'tick-1';                    -- payload optional (empty)
SELECT pg_notify('trades', 'tick-2');       -- function form, same rules
SELECT * FROM pg_listening_channels();      -- channels this session hears
SELECT pg_notification_queue_usage();       -- 0.0..=1.0 queue pressure
UNLISTEN trades;                            -- or UNLISTEN * for all
```

Delivery rules (all as in PostgreSQL):

- A notification is delivered only when the notifying transaction
  **commits** — never before; `ROLLBACK` drops it. In autocommit it
  goes out immediately.
- Within one transaction, duplicate (`channel`, payload) pairs
  collapse into a single delivery.
- Payloads are limited to **8000 bytes**; longer is SQLSTATE `54000`.
  A `NULL` payload is the empty string; a `NULL` or empty channel is
  an error. Channel names from statements fold like identifiers
  (unquoted → lower case, `"Quoted"` keeps its case) and truncate at
  63 bytes.
- Listeners receive notifications while idle, and after each query
  completes — always at a protocol sync point, never in the middle
  of an extended-protocol exchange. Disconnecting drops the
  session's subscriptions (as does `DISCARD ALL`).
- Notifications are **node-local**: they reach sessions connected to
  the same server node only. They are not written to the WAL and are
  not replayed to replicas or followers — in a replicated cluster a
  `NOTIFY` issued on the leader is not delivered to listeners on a
  replica. (The durable live feed is the
  `COPY … WITH (SUBSCRIBE)` mechanism, covered separately.) Through
  the read gateway, `LISTEN` pins the session to the leader backend
  that registered it; the gateway relays backend frames only while
  executing a client batch, so a gateway listener receives its
  notifications at its next sync point rather than as an unsolicited
  idle push. The pin lasts for the session (until `UNLISTEN *` or a
  backend failure) and does not survive a leader failover: if the
  pinned backend dies or stops being a healthy leader (e.g. it is
  demoted to follower), the subscription is **lost** and every
  subsequent statement on that gateway connection fails with SQLSTATE
  `08006` until the client issues `UNLISTEN` (any channel or `*`),
  which acknowledges the loss and lets the session continue; re-issue
  `LISTEN` afterwards to subscribe again.

`SELECT … FOR UPDATE / FOR NO KEY UPDATE / FOR SHARE / FOR KEY SHARE
[OF table] [NOWAIT | SKIP LOCKED]` takes real locks in this engine —
a locking clause is never silently ignored:

- Locks are held until the end of the explicit transaction block
  (or the end of the statement in autocommit, where the clause is
  effectively a plain read). `ROLLBACK`, disconnect and rolling back
  to a savepoint release them (savepoint rollback releases only
  locks taken after the savepoint).
- **Granularity is the table, not the row.** The lock covers every
  table the query reads, so conflicts are broader than PostgreSQL
  row locks: another session's `UPDATE`/`DELETE` waits behind your
  `FOR UPDATE`/`FOR SHARE`, and vice-versa. Plain reads and
  `INSERT`s are never blocked by these locks. Documented conflict
  matrix (tracked per holder): `Update` conflicts with every mode,
  `NoKeyUpdate` with `Share`/`NoKeyUpdate`/`Update`, `Share` only
  with `NoKeyUpdate`/`Update`, `KeyShare` only with `Update`.
- `NOWAIT` fails immediately with SQLSTATE `55P03` when a conflicting
  lock is held. `SKIP LOCKED` skips at table granularity: a locked
  table contributes no rows to the result. Plain waits are bounded
  by the statement timeout/cancellation (SQLSTATE `57014`); a lock
  cycle between sessions fails with `40P01` (deadlock detected).
- Two parser caveats (documented, deliberately conservative):
  `FOR NO KEY UPDATE` is taken as `FOR UPDATE` and `FOR KEY SHARE`
  as `FOR SHARE` (the strengths are collapsed, never weakened), and
  locking clauses on set operations (`UNION`/`INTERSECT`/`EXCEPT`)
  are refused with `0A000`.
- Held locks are visible in `pg_locks` (`locktype = 'tuple'`,
  `mode` one of `UpdateLock`/`NoKeyUpdateLock`/`ShareLock`/
  `KeyShareLock`, `granted = true`; `relation` is the table's oid —
  tuple/page columns are `NULL` because locks are table-granular).

An autocommit `INSERT` additionally takes a `RowExclusiveLock` on
its **target** table for the statement. (Inside an explicit block
the insert takes no target lock: a concurrent ALTER still succeeds
mid-block and the block's `COMMIT` then fails with `40001`,
discarding the staged rows — the block never pins the target.)

**DDL and open transactions.** DDL issued by one session does not
wait for another session's open transaction, even though that
transaction's `UPDATE`/`DELETE` locks block other writers. While
session A holds staged `INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` work,
session B's `ALTER TABLE`/`DROP TABLE`/`RENAME`/`TRUNCATE` on the
same table succeeds immediately (in PostgreSQL it would wait, or
fail with `55P03` under `lock_timeout`). A's block is not silently
merged into the new shape afterwards: when A issues `COMMIT`, the
commit fails with SQLSTATE `40001` (serialization failure) and the
whole transaction is discarded — for a dropped table this `40001`
is reported for the staged-`INSERT` form and for the
staged-`UPDATE` form alike. Nothing from A's block is applied.
Re-stage the work against the current schema and retry; check the
table still exists and has the columns you expect before doing so.
The lock conflicts only with the ACCESS EXCLUSIVE lock that
`DROP TABLE`/`ALTER TABLE`/`RENAME`/`TRUNCATE` take on the same
table, so concurrent inserts and tuple locks are never blocked by
it, while DDL replacing the target waits until the insert
finishes — and an insert that queued behind in-flight DDL fails
with SQLSTATE `40001` rather than writing into a replacement
table. For autocommit `INSERT … SELECT` this is the visible case:
DDL on the **target** is serialized after the insert (rows land
in the pre-DDL table, then the DDL applies, as in PostgreSQL),
and a `40001` failure is never transparently retried against a
replacement table inside the same statement — retry it yourself
only after checking the current schema. DDL on a **source** table
of the `SELECT` is not blocked: the statement reads its pre-DDL
snapshot, which gives the same result as running entirely before
that DDL.

## Catalog and monitoring views for clients

ORMs, Grafana, DBeaver, pgAdmin and pgjdbc discover schema and activity
through a fixed set of `information_schema` and `pg_catalog` queries. These
are served as live virtual tables: they are rebuilt from engine metadata on
every catalog query, in both the embedded engine (`:memory:`) and the
server, and they report PostgreSQL's type OIDs through Describe in the
simple and extended protocols: catalog columns carry a per-column wire OID
override (`oid`=26, `name`=19, `int2vector`=22, `oidvector`=30, `inet`=869,
`int4` ordinal positions, …) from the view definition through the result
set to RowDescription. OIDs with a real binary encoder (`oid`=26, `name`=19,
`int4`=23, `xid`=28, `float4`=700, `"char"`=18, `text`=25) honour the client's
requested format and emit real PostgreSQL binary bytes, so binary-only clients
such as asyncpg — which ignore the RowDescription format code and request
binary for any OID they have a codec for — decode them natively. The remaining
text-carried OIDs (`int2vector`=22, `oidvector`=30, `inet`=869, `int2[]`=1005,
`oid[]`=1028) have no binary encoder here and stay text format; clients that
insist on binary for those read the text representation. `to_regtype()` is
supported for client type introspection, `generate_subscripts()` is accepted
in SELECT-list position (first-subscript stub) for SQLAlchemy key reflection,
and
PRIMARY KEY columns report `attnotnull=true` / `is_nullable='NO'`, view
columns appear in `pg_attribute`/`information_schema.columns`, numeric
precision/scale survives `format_type()`, and `pg_class.relhasindex` is true
for keyed tables. Nothing is guessed: unavailable values are `NULL`, not
a plausible zero. `NOT NULL`, `CHECK`, `DEFAULT` and `GENERATED` are
enforced and reported through the catalog views (see
[Constraints and column defaults](#constraints-and-column-defaults));
`FOREIGN KEY` / `REFERENCES` are refused with `0A000` rather than
accepted silently.

```sql
-- SQLAlchemy inspector / pgjdbc DatabaseMetaData
SELECT * FROM information_schema.tables WHERE table_schema = 'public';
SELECT column_name, ordinal_position, data_type
  FROM information_schema.columns WHERE table_name = 'trades' ORDER BY ordinal_position;
SELECT * FROM information_schema.table_constraints;
SELECT * FROM information_schema.key_column_usage;
SELECT * FROM information_schema.constraint_column_usage;
SELECT * FROM information_schema.referential_constraints;
SELECT * FROM pg_catalog.pg_constraint;   -- same constraints, PG column names
SELECT * FROM pg_catalog.pg_index;         -- PK / UNIQUE backing indexes
SELECT * FROM information_schema.sequences;
SELECT * FROM pg_catalog.pg_class WHERE relkind = 'S';   -- psql \ds
SELECT * FROM information_schema.views;   -- CREATE VIEW definitions (relkind 'v' in pg_class)

-- psql \d / \dt use these (already supported)
SELECT c.oid, n.nspname, c.relname FROM pg_catalog.pg_class c
  LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'public' AND c.relkind = 'r';

-- Monitoring (Grafana / pgAdmin-lite)
SELECT pid, usename, application_name, client_addr, state, query,
       query_start, backend_start FROM pg_stat_activity;
SELECT * FROM pg_stat_database;
SELECT * FROM pg_stat_user_tables;
SELECT * FROM pg_stat_statements;   -- statement *kinds*, never raw SQL text
SELECT * FROM pg_locks;             -- held locking-clause locks (see LISTEN/NOTIFY and locking clauses)
```

`pg_stat_activity` lists the **real** pgwire connections: their pid, the
startup `user` / `application_name`, peer address, `active` / `idle` /
`idle in transaction` / `idle in transaction (aborted)` state, current
statement text and start timestamps. An error inside an explicit block puts
that session into the `(aborted)` state until `COMMIT`/`ROLLBACK`.
`pg_backend_pid()` returns the same synthetic pid the connection registers
here, so `pg_cancel_backend(pg_backend_pid())` signals self: the current
statement is interrupted with SQLSTATE `57014` (`QueryCanceled`): a
self-signal cancels the calling statement immediately rather than
being deferred.
The row is removed when the connection drops. `pg_cancel_backend(pid)` and
`pg_terminate_backend(pid)`
accept a backend of the calling user and return `true` when it was
signalled, `false` for an unknown pid or another user's backend;
termination makes every later statement on that backend fail with SQLSTATE
`57014` until it reconnects. Embedded engines have no connections, so the
view is empty there.

`pg_stat_user_tables` reports `n_live_tup` from the engine's visible row
count and `n_tup_ins` / `n_tup_upd` / `n_tup_del` from per-table counters
maintained on the storage publish paths (relaxed atomics, one add per
batch — INSERT throughput is unchanged). `last_vacuum` and `vacuum_count`
are set by a real VACUUM (including an in-memory one, which is a successful
no-op) and are `NULL` / `0` until one happens. **These per-table counters are
in-memory atomics and reset to zero on a clean restart** (except
`n_live_tup`, which is recomputed from live rows); a monitoring dashboard
that needs history across restarts must persist it externally. On a
replicated leader the apply-side append also counts as an insert on that
node; a replica counts the rows it applies. Statistics the engine does not
collect (`seq_scan`, `n_dead_tup`, column histogram) are `NULL`, never
invented.
`pg_stat_statements` is deliberately keyed by statement *kind* because the
metrics registry retains no SQL text (see `docs/OPERATIONS.md`).

#### Checking with real clients

`scripts/real_clients/` contains user-space checks that run on Linux
against a live server (loopback only, one server, always torn
down): `check_psycopg.py` (psycopg 3 type introspection and Describe OIDs),
`check_sqlalchemy.py` (Inspector plus Core/ORM round trip),
`check_asyncpg.py` (connect/prepare/fetch and type OID dispatch),
`JdbcCheck.java` (pgjdbc `DatabaseMetaData` and a PreparedStatement round
trip), and `run_checks.sh` (psql meta-commands plus all of the above). See
`scripts/real_clients/README.md` for the tool paths and invocation.

### The designated timestamp / partition column

PostgreSQL has no direct equivalent, so the engine exposes it as one extra
virtual relation rather than faking a constraint:

```sql
SELECT table_name, designated_timestamp, cluster_by, row_count,
       partition_count, schema_version FROM esuyo_table_info;
```

`designated_timestamp` is the ordinary `TIMESTAMP` column that keys the
daily partitions (`DATE` columns never do); it is `NULL` for an unpartitioned
table. (`routines`, `parameters` and `statistics` are truthfully
empty: the engine has no user-defined routines and no ANALYZE data;
`pg_locks` lists held locking-clause locks — see
[LISTEN/NOTIFY and SELECT locking clauses](#listennotify-and-select-locking-clauses).)
User views created with `CREATE VIEW` are queryable
and are reported in `information_schema.views`, `information_schema.tables`
(as `VIEW`) and `pg_class` (`relkind = 'v'`).

### PRIMARY KEY / UNIQUE / FOREIGN KEY constraints

Keyed tables are supported: `CREATE TABLE ... (id LONG PRIMARY KEY, ...)`
records real constraints, and `table_constraints`, `key_column_usage`,
`constraint_column_usage`, `referential_constraints`, `pg_constraint` and
`pg_index` report them with no guessing - unkeyed tables have no rows.
Declared `NOT NULL`, `CHECK`, `DEFAULT` and `GENERATED` metadata is
reported through `information_schema.columns`,
`information_schema.table_constraints` / `check_constraints`,
`pg_constraint`, `pg_attrdef` and the generated-column flags in
`pg_attribute` as described below. Each
PRIMARY KEY / UNIQUE constraint has a backing index with a matching row in
`pg_class` (`relkind = 'i'`) and `pg_constraint.conindid`, so the joins used
by `psql \di`, SQLAlchemy `get_indexes` and pgjdbc `getIndexInfo` agree.
`pg_get_indexdef(oid)` and `pg_get_constraintdef(oid)` return the definitions.
No constraint is invented from column types. Every view is generated from
the engine's declared metadata; a caller registers constraints through:

```rust
use esuyo_tsdb::sql::catalog_meta::{ConstraintKind, TableConstraint};

engine.set_table_constraints(
    "trades",
    vec![TableConstraint::new("trades", ConstraintKind::PrimaryKey,
                              vec!["ts".into()])],
)?;
```

`information_schema.table_constraints`, `key_column_usage`,
`constraint_column_usage`, `referential_constraints`, `pg_constraint` and
`pg_index` then report the real PRIMARY KEY / UNIQUE / FOREIGN KEY rows with
no further change to any view. See the module docs in
`src/sql/catalog_meta.rs`. Expectations are checked independently by
`tests/catalog_meta.rs` and the Python model in
`tests/fixtures/catalog_meta_model.py`.

## Users, roles and privileges

The server is multi-user: alongside the single bootstrap identity it
supports PostgreSQL-style roles with passwords, role memberships,
table/column privileges and object ownership. Privileges are enforced
on every statement shape (simple and extended protocol, `COPY`,
`INSERT ... SELECT`, `UPDATE ... FROM`, `DELETE ... USING`, joins,
subqueries, CTEs, views and functions) on the leader **and** on
replicas, and a denied statement fails with SQLSTATE `42501`
(`permission denied for table <name>`). Superusers bypass all checks.
`GRANT`/`REVOKE` take effect on the very next statement of every
session — no reconnect needed (per-session effective-privilege caches
are invalidated by the catalog version).

**Bootstrap superuser.** The configured `--user` (default `esuyo`,
password from `--password-file`/`ESUYO_PASSWORD`) always exists as a
virtual superuser (oid 10), even when no roles have been created; an
explicit `ALTER ROLE` on it materialises a real catalog row. With an
empty role catalog the behaviour is exactly the historical
single-user one, and unregistered embedded `Engine::execute` callers
keep bootstrap-superuser semantics. Embedded multi-user callers use
`Engine::execute_as_user(sql, session_id, user)`, which preserves a
prior `SET ROLE` for that session.

### Roles and passwords

```sql
CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1';
CREATE USER app SUPERUSER PASSWORD 'App!Passw0rd12'; -- USER defaults to LOGIN
CREATE ROLE analyst NOLOGIN;                        -- group role, cannot log in
CREATE ROLE limited LOGIN PASSWORD 'Limited!Pass12' CONNECTION LIMIT 2
  VALID UNTIL '2027-01-01 00:00:00';
ALTER ROLE alice PASSWORD 'Newpass!Passw0rd1';      -- or PASSWORD NULL (clears it)
ALTER ROLE alice NOLOGIN;
GRANT analyst TO alice;                              -- membership (INHERIT is on by default)
REVOKE analyst FROM alice;
ALTER ROLE alice RENAME TO alice2;
DROP ROLE alice2;
```

Options: `LOGIN`/`NOLOGIN`, `SUPERUSER`/`NOSUPERUSER`,
`INHERIT`/`NOINHERIT`, `CREATEROLE`/`NOCREATEROLE`, `CREATEDB`/
`NOCREATEDB` (parsed; only superuser/CREATEROLE actually gate role
administration), `CONNECTION LIMIT <n>` (`-1` = unlimited),
`VALID UNTIL '<timestamp>'`, `PASSWORD '<pw>'` / `PASSWORD NULL`,
`IN ROLE <r>[, ...]`, and a leading `WITH`. `REPLICATION`/`BYPASSRLS`
are accepted and ignored. Role administration requires superuser, or
`CREATEROLE` for non-superuser roles; a role may change its own
password. Duplicate creation fails with `42710`, unknown roles with
`42704`.

Role passwords must satisfy the password policy: at least 12
characters, with at least one letter, one
digit and one symbol — enforced on `CREATE ROLE ... PASSWORD` and
`ALTER ROLE ... PASSWORD` (`22023` stating the rule; `PASSWORD NULL`
is always allowed and means no password login). A pre-supplied
SCRAM verifier string (`PASSWORD 'SCRAM-SHA-256$...'`) is accepted
unchanged instead (MD5 login is then unavailable for that role).
The *configured* server/gateway password is not policy-checked at
startup: a weak one only logs a warning and startup continues.

Only password *verifiers* are stored — a SCRAM-SHA-256 verifier plus
the MD5 inner hash used by MD5 authentication — never plaintext
(`ALTER ROLE ... PASSWORD` replaces them immediately; live sessions
keep working). All three wire modes (`--auth scram|md5|cleartext`)
authenticate catalog roles against their stored verifier, exactly as
`--auth trust` (loopback-only) accepts any existing login role.
Unknown role, `NOLOGIN` role, expired `VALID UNTIL` and wrong
password are indistinguishable (`28P01`, same message; dummy SCRAM
material is used for unknown roles). A role at its `CONNECTION LIMIT`
is refused new logins with `53300`.

`DROP ROLE` is refused with `2BP01` while the role still owns objects
or holds table/column privileges (reassign ownership with
`ALTER TABLE ... OWNER TO` and revoke first), and dropping — or
removing superuser from — the *last* superuser is refused. Dropping a
role terminates its live sessions: their next statement fails rather
than silently continuing under another identity.

### Session identity

```sql
SELECT current_user, session_user, current_role;
SET ROLE analyst;        -- any membership (or superuser); RESET ROLE restores
RESET ROLE;
SET SESSION AUTHORIZATION esuyo;  -- your own login name (the default --user); allowed for any role
SET SESSION AUTHORIZATION DEFAULT;  -- restore the authenticated login user
RESET SESSION AUTHORIZATION;        -- same restore, PostgreSQL spelling
```

`SET ROLE` requires membership in the target role (or superuser);
membership is checked transitively and ignoring `INHERIT` flags —
a `NOINHERIT` role may still `SET ROLE` to any role it is a member
of, directly or through intermediate memberships (matching
PostgreSQL); the flag only suppresses automatic inheritance.
Role attributes (`SUPERUSER`, `CREATEROLE`, `CREATEDB`) belong to
the role itself and are never inherited through `INHERIT`
membership: a member of a superuser role must `SET ROLE` to it
explicitly, and `RESET ROLE` drops the assumed attributes.
`SET SESSION AUTHORIZATION` to *another* role requires superuser,
but setting it to your own name is allowed for any role (again as
in PostgreSQL — a no-op for the identity, but accepted). A
superuser may switch a session to another role, and the session
can switch back afterwards: `SET SESSION AUTHORIZATION DEFAULT`
and `RESET SESSION AUTHORIZATION` restore the authenticated login
user, and naming that login user directly is allowed for the
switched (non-superuser) session too. Switching to any third
role still requires superuser. `SET ROLE` is separate and
unchanged: `RESET ROLE` only drops the assumed role, back to the
current session user. `DISCARD ALL` goes further: alongside the
session parameters, subscriptions, prepared statements (named and
unnamed) and sequence state (`currval`/`lastval` become undefined
again, as after `DISCARD SEQUENCES`) it
clears, it also resets the session identity itself — after
`DISCARD ALL`, both `session_user` and `current_user` are your
authenticated login user again, with that user's privileges (this
is what connection pools rely on when they run `DISCARD ALL` to
reset a reused backend). It also forgets values installed for this
session with `set_config(name, value, false)` (and `RESET ALL` /
`RESET name` forget them the same way), so a pooled connection never
hands the previous client's settings to the next one. A
`set_config(name, value, true)` is transaction-local instead, like
`SET LOCAL`: it applies only until the end of the current
transaction block, rolling back to a savepoint taken before it
undoes it, and outside a transaction block it returns the value
without applying it. `DISCARD ALL` cannot run inside a
transaction block. The
gateway applies your authenticated role on each backend
connection (see [The gateway](#the-gateway)) in a way that makes
your gateway login the session's floor identity: on a gateway
backend connection, identity restores (`SET SESSION
AUTHORIZATION DEFAULT`, `RESET SESSION AUTHORIZATION`) can only
ever restore *your* gateway login, never the gateway's own
backend user — the same applies to `DISCARD ALL`, which resets
the backend session to your gateway login. The gateway refuses to
record/replay client-supplied `SET ROLE` / `SET SESSION
AUTHORIZATION` statements, and refuses a client
`SET SESSION AUTHORIZATION` naming anyone other than the
gateway-authenticated user (including `DEFAULT`/`RESET` forms it
cannot attribute to your login) with
`42501`.

### Privileges and ownership

```sql
CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1';  -- recreated for these examples
CREATE TABLE t (a INTEGER, b INTEGER);
CREATE ROLE bob NOLOGIN;
GRANT SELECT, INSERT ON t TO alice;
GRANT SELECT (a, b), UPDATE (a) ON t TO alice;            -- column-level (per privilege)
GRANT ALL ON ALL TABLES IN SCHEMA public TO analyst;       -- currently-existing tables
GRANT CREATE ON SCHEMA public TO analyst;                  -- let analyst create new objects in public
GRANT SELECT ON t TO PUBLIC;
REVOKE INSERT ON t FROM alice;
REVOKE SELECT (a) ON t FROM alice;
ALTER DEFAULT PRIVILEGES FOR ROLE alice IN SCHEMA public
  GRANT SELECT ON TABLES TO analyst;                       -- tables alice creates later
ALTER TABLE t OWNER TO bob;                                -- owner or superuser
```

Privileges are `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`
(`ALL [PRIVILEGES]` = all five) on tables and views; `WITH GRANT
OPTION` is recorded and honoured (granting otherwise requires
ownership or superuser). `COPY FROM` requires `INSERT`, `COPY TO`
requires `SELECT` (including `COPY (SELECT ...)`); the server-file
forms (`COPY ... FROM/TO '<path>'`) additionally require a superuser
session — see [Server-side COPY files](#server-side-copy-files).
The creator of a
table, view or function owns it and implicitly holds every privilege
on it; DDL on an existing object (`DROP`/`ALTER`/`RENAME TABLE`,
`SEAL`, `VACUUM`, `CREATE INDEX` on it, ...) requires ownership or
superuser. Creating new objects in `public` (the only user schema)
additionally needs the schema `CREATE` privilege, as in PostgreSQL
18: by default only the schema owner (the bootstrap user) and
superusers hold it, while `PUBLIC` receives `USAGE` only. Grant it
with `GRANT CREATE ON SCHEMA public TO <role>` (or `TO PUBLIC`, or
through a role the grantee inherits); `GRANT USAGE ON SCHEMA public`
alone does not allow creation. The check applies to `CREATE TABLE`
(including `AS` and `IF NOT EXISTS`/`OR REPLACE` forms), `CREATE
VIEW`, `CREATE MATERIALIZED VIEW`, `CREATE SEQUENCE`, `CREATE
FUNCTION` and `CREATE INDEX` (which also needs table ownership);
existing objects are not affected — a role that loses the grant
keeps and can still use everything it already owns, it just cannot
create new objects until the grant is restored. `REFRESH
MATERIALIZED VIEW` needs ownership only, not schema `CREATE`.

Accessing an existing object in `public` additionally needs the
schema `USAGE` privilege, exactly as in PostgreSQL: every role
holds it by default (the implicit `GRANT USAGE ON SCHEMA public TO
PUBLIC`), and it is also held by the schema owner and superusers.
If an administrator runs `REVOKE USAGE ON SCHEMA public FROM
PUBLIC`, roles lose access to tables, views, sequences and
functions in `public` — reads, writes, `COPY`, `TRUNCATE`, `LOCK
TABLE`, DDL on existing objects and cursor/prepared execution all
fail with `42501 permission denied for schema public`, even for
the object's owner and even when the table privilege itself is
granted — until `GRANT USAGE ON SCHEMA public TO <role>` (or `TO
PUBLIC`) restores it. Catalogs (`pg_catalog`, `information_schema`)
stay readable regardless. `LOCK TABLE` can only run inside a
transaction block (`25P01` otherwise) and needs the table
privilege for the requested mode: `ACCESS SHARE` accepts any table
privilege, `ROW SHARE`/`ROW EXCLUSIVE` accept a write privilege
(`INSERT`, `UPDATE`, `DELETE` or `TRUNCATE`), and the stronger
modes need `UPDATE`, `DELETE` or `TRUNCATE`.

`REVOKE` follows PostgreSQL's dependency model: the default is
`RESTRICT` (refused with `2BP01` while another role's grant was made
using the revoked privilege), `CASCADE` propagates the loss
transitively, and `REVOKE GRANT OPTION FOR ...` /
`REVOKE ADMIN OPTION FOR ...` remove only the grant/admin option.
A non-owner grantor revoking a grant removes only its own record —
privileges granted by someone else survive; the object owner (or a
superuser) revoking removes every grantor's record. Membership
self-grants and cycles are refused with `0LP01`. The `PUBLIC`
pseudo-role is granted with the bare keyword only; its internal
sentinel name and the legacy `__esuyo_public__` name cannot be
created or targeted as role names (`42601`/`42704`), and older
`.roles` files with `__esuyo_public__` grantee rows are migrated to
`PUBLIC` on load. Role/privilege/ownership/sequence DDL also works
over the extended protocol (prepared statements). `PUBLIC` is granted
with the keyword; the internal sentinel and the legacy
`__esuyo_public__` role name are reserved and rejected (old catalogs
migrate their legacy public-grantee rows on load). Role, privilege,
membership, owner and sequence DDL also works over the extended
protocol (prepared statements), not only simple queries.

Details and limitations to know before you rely on them:

- **Views run with their owner's rights; SQL functions run as the
  caller.** Selecting from a view requires `SELECT` on the view
  itself, and the expanded defining query is checked as the view
  owner (as in PostgreSQL), so the caller does not need privileges
  on the base tables — and revoking `SELECT` on the view blocks the
  caller even if they still hold base-table grants. Keep the view
  owner's own base-table privileges intact. Nested views apply the
  same rule per level. Views are read-only, and there is no
  `security_invoker` option or materialized-view support (both
  refused); SQL UDF bodies are inlined and run with caller identity.
- **Column grants are best-effort.** Enforcement uses the columns
  referenced by the plan; for derived tables/CTEs column attribution
  degrades to the base tables it can resolve. Use table-level grants
  where you need a hard guarantee. `DELETE ... WHERE` and
  `UPDATE ... WHERE`/`SET` require `SELECT` on the columns they read
  (in addition to the write privilege), matching PostgreSQL. Column
  lists in a multi-privilege `GRANT`/`REVOKE` apply only to that
  privilege; mixed forms such as `GRANT SELECT, UPDATE (b)` grant
  table-level `SELECT` and column-level `UPDATE`.
- **`VACUUM` requires table ownership.** `VACUUM t` is limited to the
  table owner (or a superuser), and a bare `VACUUM` (all tables)
  requires superuser. PostgreSQL additionally lets a role with the
  `pg_maintain` predefined role — or any role, for its own tables in
  some configurations — vacuum; esuyo has no maintenance-role
  concept, so ownership is the only non-superuser path. This is the
  conservative choice: vacuum reclaims storage and rewrites
  partitions, so it stays with the owner.
- **`DROP ROLE` terminates live sessions.** Dropping a role kills
  its open connections: their next statement fails instead of
  continuing. PostgreSQL refuses to drop a role with active
  connections only implicitly (via `pg_terminate_backend` being a
  manual step); esuyo terminates them deterministically so a dropped
  identity can never keep acting. Reconnecting requires the role to
  be re-created.
- **Standalone sequences have a narrowed option set.** `CREATE
  SEQUENCE name [START [WITH] n] [INCREMENT [BY] n]` is stored in
  the role catalog (entities named `[AS type]`, bounds, `CACHE`,
  `CYCLE`, `OWNED BY` are accepted and ignored — there is no
  bounds/cycling enforcement), and `nextval`/`currval`/`setval`
  enforce `USAGE`/`SELECT`/`UPDATE` sequence privileges
  PostgreSQL-style. Serial-column sequences are unchanged.

### Catalog views and functions

`pg_roles`, `pg_user` and `pg_auth_members` carry real rows, with
`rolpassword` masked to `NULL` for non-superusers. `pg_authid`
itself is superuser-only (`42501` for any other role, as in
PostgreSQL). Also carrying real rows:
`information_schema.role_table_grants`, `information_schema.table_privileges`,
`information_schema.role_column_grants` and
`information_schema.column_privileges` (owner and `PUBLIC` grants
included). `has_table_privilege(t, 'SELECT')`,
`has_column_privilege(t, 'a', 'SELECT')` and `pg_has_role('analyst')`
answer for the current identity (or another named role in the
three-argument forms). psql `\du` lists roles from `pg_roles`, and
`\dp`/`\z` show table ACLs from `pg_class.relacl` (owner first, then
explicit grants; column grants live in `pg_attribute.attacl`). The
*Column privileges* line of `\dp` may still render blank — that
correlated-subquery shape is a pre-existing engine limitation, the
underlying `attacl` values are populated.

### Persistence, replication and the gateway

The catalog lives in `<data-dir>/.roles` (atomic replace, like
`.views/`/`.functions/`), so restarts, snapshots and backups carry
it; protect that file like the data itself — it holds password
verifiers. In a cluster the catalog replicates as WAL record kind
33 (a whole-catalog snapshot; a new object's owner is piggybacked
atomically onto its `CREATE TABLE`/`VIEW`/`FUNCTION` batch), in
both manual leader/replica streaming and Raft, and replicas enforce
the same grants. Kind 33 records only appear once roles exist
(pre-roles logs are byte-identical), but **an older binary cannot
decode kind 33 and will fail to apply it**: upgrade every node
before creating the first role — there is no rolling upgrade across
this boundary.

Through `esuyo-gateway`, clients may log in as catalog roles, not
just `--user`: the gateway fetches the role's verifier from the
leader over an internal superuser-only channel, terminates
SCRAM/MD5/cleartext authentication itself, then runs
`SET SESSION AUTHORIZATION <role>` on the backend connection, where
the backend re-enforces every grant. A role with no write privilege
anywhere (including via `PUBLIC` or defaults) and no owned objects
is read-only: the gateway refuses its writes itself with `42501`
before routing; roles with some write privilege are checked
per-table by the backend. With `--auth trust` the gateway still
requires the role to exist and be `LOGIN`.

## Replication (manual leader/replica)

For a small cluster you operate yourself: one leader accepts writes,
replicas are read-only (writes fail with SQLSTATE `25006`) and follow
the leader's write-ahead log. Failover is manual. Full details —
WAL/transport formats, snapshots, ack modes — are in
[`docs/REPLICATION.md`](REPLICATION.md).

All nodes share one long random cluster secret (mutual HMAC
authentication, protocol v5; every node, gateway and admin client must
speak protocol v5 — there is no rolling upgrade from v4, v3, v2 or v1).
The two-node start below is a template (two terminals, foreground
processes):

```sh template
printf '%s\n' 'replace-with-a-long-random-secret' > secret.txt

# terminal 1 — leader
ESUYO_PASSWORD='change-me' ./target/release/esuyo-server \
  --data-dir ./db-leader --listen 127.0.0.1:5432 --role leader \
  --repl-listen 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id leader1

# terminal 2 — replica
ESUYO_PASSWORD='change-me' ./target/release/esuyo-server \
  --data-dir ./db-replica --listen 127.0.0.1:5442 --role replica \
  --repl-listen 127.0.0.1:5443 \
  --follow 127.0.0.1:5433 --cluster-secret-file secret.txt --node-id replica1
```

Writes go to the leader's PostgreSQL port; reads work on either node
(replica reads can lag — see the gateway if you need consistency
guarantees). The default `--ack-mode local` acknowledges a write after
the leader's local WAL append; `--ack-mode replicas=1` additionally
waits for a replica's ack (on timeout the statement fails for the
client with `XX000` — `ack-mode replicas=<n> timeout after <ms>ms
waiting for seq <seq>; the record is logged and applied locally but
was not acknowledged by enough replicas` — but the record stays
logged and applied on the leader and normally replicates afterwards,
so the outcome is unknown: do not blindly replay an `INSERT`/`COPY`,
which writes a new record and can duplicate rows. Re-read the effect
(count or key lookup) first, or use a keyed
`INSERT … ON CONFLICT … DO NOTHING`). WAL defaults: `--wal-sync batch`,
`--wal-segment-bytes 67108864` — see
[`docs/REPLICATION.md`](REPLICATION.md#cli-flags).

Check and drive the cluster over the replication listener (template,
against the two-node cluster above):

```sh template
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt status
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt compact
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt promote
./target/release/esuyo-server admin --addr 127.0.0.1:5433 --cluster-secret-file secret.txt demote 127.0.0.1:5433
```

Over SQL, `SHOW esuyo_status` and `SELECT * FROM esuyo_replication`
report role/term/applied seq, and `SELECT esuyo_wait_for_seq(seq,
timeout_ms)` blocks until a replica has applied a given seq.

Manual failover: `promote` the replica, then `demote` the old leader
(pointing it at the new leader). Followers capture their leader's
address at startup, so afterwards **restart each surviving replica**
with `--follow <new-leader-repl>` and re-add the old leader as a
replica with `--role replica --follow <new-leader-repl>`.

## Raft cluster (automatic election)

`--raft-id` replaces manual `--role`/`--follow` with automatic leader
election and quorum-committed writes: a write is acknowledged only
after a majority of nodes have committed and applied it; writes to a
non-leader fail with `25006`, unconfirmable writes with `40001`. The two
modes are never mixable on one data directory, and `--role`, `--follow`,
`--wal-sync none` and a non-`local` `--ack-mode` are refused in Raft
mode. Architecture and failure behaviour:
[`docs/RAFT.md`](RAFT.md).

A 3-node cluster on one host (ports as in `scripts/raft_chaos.py`).
Every node lists **all** peers, including itself;
`--raft-peer <id>=<pg>@<raft>` (the `@pg` part is optional). Omit
`--raft-peer` entirely for a 1-node cluster. Start node 1 first — on a
pristine cluster only the smallest-id node bootstraps it. This start
is a template (three foreground processes):

```sh template
printf '%s\n' 'replace-with-a-long-random-secret' > secret.txt

# node 1
ESUYO_PASSWORD='change-me' ./target/release/esuyo-server \
  --data-dir ./node1 --listen 127.0.0.1:26432 \
  --raft-id 1 --raft-listen 127.0.0.1:26433 \
  --raft-peer 1=127.0.0.1:26432@127.0.0.1:26433 \
  --raft-peer 2=127.0.0.1:26532@127.0.0.1:26533 \
  --raft-peer 3=127.0.0.1:26632@127.0.0.1:26633 \
  --cluster-secret-file secret.txt

# node 2: identical except --data-dir ./node2, --listen 127.0.0.1:26532,
#         --raft-listen 127.0.0.1:26533, --raft-id 2
# node 3: identical except --data-dir ./node3, --listen 127.0.0.1:26632,
#         --raft-listen 127.0.0.1:26633, --raft-id 3
```

Defaults: `--raft-election-timeout-ms 500-1000`,
`--raft-heartbeat-ms 150`, `--raft-read-mode readindex` (leader reads
confirm leadership with a majority before answering; `lease` and `none`
are the alternatives). Within a second or two one node is leader —
find it with `SHOW esuyo_raft_state` on each node's port, or
`admin ... status` against a raft listener. No promote step exists in
this mode.

Membership is managed, not by editing flags (template, against the
3-node cluster above):

```sh template
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt snapshot
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt add-node 4=127.0.0.1:26733
./target/release/esuyo-server admin --addr 127.0.0.1:26433 --cluster-secret-file secret.txt remove-node 4
```

(`compact` maps to `snapshot`; `promote`/`demote` are refused.) One
operational note: Raft metadata lives in a sibling file next to the data
directory (`<parent>/<name>.raft_meta.json`), so the *parent* of
`--data-dir` must be writable — with `--data-dir ./node1` that is the
working directory, and under the example systemd unit you want a nested
data dir such as `/var/lib/esuyo/db`.

## The gateway

`esuyo-gateway` is a message-level PostgreSQL proxy in front of a
cluster. Clients connect to it exactly as to a server; it terminates
client authentication, discovers the current leader by polling node
status (default every 250 ms, so it follows manual promotes and Raft
elections without restarts or client reconnects), routes writes to the
leader and reads to lag-eligible replicas, and preserves prepared
statements, suspended portals and transactions across backends.
`COPY` is leader-bound and passed through. Details and failure
semantics: [`docs/GATEWAY.md`](GATEWAY.md). The start below is a
template (foreground gateway in front of the manual cluster above):

```sh template
ESUYO_PASSWORD='change-me' ESUYO_BACKEND_PASSWORD='change-me' \
./target/release/esuyo-gateway --listen 127.0.0.1:6543 \
  --node 127.0.0.1:5432@127.0.0.1:5433 \
  --node 127.0.0.1:5442@127.0.0.1:5443 \
  --cluster-secret-file secret.txt
psql -h 127.0.0.1 -p 6543 -U esuyo -d esuyo
```

(For a Raft cluster, pass each node's `<pg>@<raft>` addresses instead —
discovery works unchanged.)

Per-session read consistency defaults to `read_your_writes` and is set
with `SET esuyo.consistency = 'eventual' | 'read_your_writes' | 'leader'
| 'seq:<n>'` (or a `/*+ leader */` comment hint per statement, `SHOW`/
`RESET esuyo.consistency`, or a startup-packet option). `eventual` may
read stale replica data; `read_your_writes` waits (bounded by
`--wait-for-seq-timeout-ms`, then falls back to the leader) until the
chosen replica has applied the session's last write.
`SHOW esuyo_gateway` and `SELECT * FROM esuyo_gateway_nodes` summarise
the cluster as the gateway sees it.

## Backup, restore and health checks

There are two backup paths. **Offline** (stop the server first; this is
enforced — the data-directory lock makes offline `backup`/`restore`
refuse a directory a running server holds, and a raw file copy of a
live directory can tear). And **online**: the server keeps running
while a consistent copy is cut at a recorded WAL sequence. The block
below is a template: the offline form needs the server stopped, and
the online form needs it running (destinations are server-side paths
relative to the server's working directory):

```sh template
# Offline (server stopped):
./target/release/esuyo-server admin backup  ./db ./backup-2026-12-13

# Online (server running):
./target/release/esuyo-server admin backup --online ./backup-2026-12-14 \
  --addr 127.0.0.1:5432 --user esuyo        # password via --password-file or $ESUYO_PASSWORD
#   add --incremental-from ./backup-2026-12-13 and/or --rate-limit-mb-s 50

./target/release/esuyo-server admin verify  ./backup-2026-12-13
./target/release/esuyo-server admin verify  --deep ./backup-2026-12-14
./target/release/esuyo-server admin restore ./backup-2026-12-13 ./db-restored
```

The same online backup is available in SQL, restricted to the admin
(superuser) account:

```sql
BACKUP TO 'esuyo-backup-2026-12-14';
BACKUP TO 'esuyo-backup-2026-12-15' INCREMENTAL FROM 'esuyo-backup-2026-12-14' RATE LIMIT 50;
```

It returns one row `(dest, wal_seq, term, files, bytes, source_corrupt, manifest_sha256)`: the backup
is the exact state at that WAL seq, even though writers ran
throughout. `manifest_sha256` is the SHA-256 of the manifest file —
record it outside the backup directory; `admin verify` prints the
recomputed value for comparison, plus `integrity=sha256` (or
`integrity=legacy_crc_only` with a `VERIFY-LEGACY-CRC-ONLY` notice
for pre-SHA-256 backups, which still verify and restore but rest on
CRC32C alone). A destination already in use by another backup —
from this server or from another process — is refused with a clear
"already in use" error and touches nothing (a sibling
`.<dest-name>.backup-lock` file guards it across processes). Incremental backups reference unchanged files in their
parent instead of copying them; verify/restore resolve the chain
and refuse a broken one loudly (keep the chain together). With the
server run under `--archive-wal <dir>`, `admin restore <backup>
<dir> --until <wal_seq> --wal-dir <archive>` additionally replays
archived WAL to a point in time (numeric seq; WAL records carry no
commit timestamps, so no timestamp form). `verify --deep` also
opens a scratch restore and compares per-table row counts and
content CRCs with the manifest.

`backup` copies then verifies its own copy (sizes + CRC32C/SHA-256
manifest); `restore` verifies the whole backup before touching the
target and prints `applied_seq=<wal_seq>` for an online/incremental
backup (the restored tree reports that seq, not 0; offline restores
print `applied_seq=-` and replay their copied WAL/state on open);
destinations/targets must not exist, or must be empty directories.

### Checking a stopped tree with `verify-data`

With the server stopped, `admin verify-data <data-dir>` checks every
partition in a data directory without opening it for writes: column
lengths and checksums, and the metadata files the server relies on
when it opens the tree (including each partition's `.schema` table
header). Exit code 0 means no mismatch was found; 1 means at least
one problem was reported. The offline `backup` pre-check applies the
same rules, so a tree `verify-data` rejects is also refused as a
backup (unless you pass `--allow-corrupt`).

One header deserves a plain explanation. Inside each partition,
`.schema` records a **table identity number** that is chosen when the
table is first created. Renaming a table (`ALTER TABLE t RENAME TO
t2`) deliberately keeps that number: the identity follows the
*table*, not its current name. So after a rename, `verify-data`
accepts a partition whose identity number is either the one derived
from the table's current name or the one recorded for that name in
the `.repl_state` file — a correctly renamed table therefore
verifies clean under its new name.

What this check can and cannot tell apart, honestly:

- **With `.repl_state` present** (the normal case for a tree a
  release server has written to), the recorded identity for each
  name is checked too. A partition whose identity number is neither
  the current name's nor the recorded one is flagged — including
  when that name's recorded line is missing or says "absent" while
  partitions still exist under the name.
- **Without any `.repl_state` identity records at all** — for
  example if you deleted `.repl_state`, copied only the partition
  directories by hand, or are checking a very old tree from before
  those records existed — there is nothing to compare against, so
  the check can only confirm that all partitions of a table agree
  on one identity number. In such a tree, copying, swapping or
  hand-restoring another table's partition directories under a
  different name looks exactly like a completed rename, and is
  **not** flagged; the same goes for rewriting the identity number
  in every partition of a table. Keep `.repl_state` together with
  the data if you want `verify-data` to catch this.
- **Name reuse after a rename cannot be told apart offline.** If
  `t` is renamed to `t2` and a new table is then created as `t`,
  both tables legitimately carry the same original identity number
  (the new `t` derives it from its name; `t2` kept it from before
  the rename). `verify-data` therefore cannot detect a partition
  copied by hand between the two — and likewise cannot tell an old
  pre-rename copy restored by hand over the renamed table from the
  rename itself. (While the server is running, replication
  distinguishes these generations by log position; the offline
  header check cannot.)
- **If the server was killed in the middle of a rename**, start it
  once and let it finish or roll back the rename, stop it cleanly,
  and then run `verify-data`. Checking the half-renamed tree before
  that restart can report the new name's partitions as inconsistent.
- **After upgrading a tree from an older build**, start the server
  once before relying on offline `verify-data` or an offline backup:
  tables created or renamed before the identity records existed get
  their missing records completed on that first start (each node of
  a cluster does this for its own copy). A never-opened older tree
  still verifies by internal consistency alone; it is only once
  some tables have records and others do not that the older renamed
  tables need that first start to complete theirs.

In short: `verify-data` rc=0 means the tree is internally
consistent with the identity records it carries — it is a
consistency check, not proof that nobody copied directories around
in a tree that has no identity records.
`verify` is read-only and safe to run any time. A backup killed
mid-run publishes nothing (it is built in a hidden staging
directory, the manifest written last and fsynced there, and the
finished tree renamed onto the destination): the destination
stays absent/empty, never mistaken for a complete backup, and a
retry to the same destination succeeds without manual cleanup
(the retry sweeps only its own provenanced, dead-pid staging
tree — never a directory identified by shape alone). Any
pre-existing destination tree is refused and left
byte-identical, including one holding a complete backup, a
user directory that merely contains a `data/` subdirectory, or
only a `.lock` file;
the error tells you to remove it yourself. A symlink
destination is refused as a symlink, never replaced. For a whole Raft cluster, back up/restore all nodes
while stopped — restoring one node beside its live original
duplicates identity/state lineage. To rebuild *one* member of a
live cluster from an online backup, restore it into that node's
directory while it is stopped and start it with its normal
replication flags; its persisted applied seq is the backup's
`wal_seq` and normal catch-up takes it from there (runbook in
[`docs/OPERATIONS.md`](OPERATIONS.md) §2). The full runbook
(manifest format, guarantees, metrics endpoint) is in
[`docs/OPERATIONS.md`](OPERATIONS.md).

With `--metrics-listen <addr>` (off by default, loopback only unless
`--metrics-allow-non-loopback` is given — there is no authentication on
it), both binaries serve `GET /health`, `GET /ready` and
`GET /metrics` (Prometheus text). Adding
`--metrics-listen 127.0.0.1:9187` to the server command above
(template, against that server):

```sh template
curl localhost:9187/health   # 200 ok
curl localhost:9187/ready    # 200 ready when accepting queries
```

## More query shapes: FILTER, DISTINCT ON, QUALIFY, set operations, outer joins, ROLLUP/CUBE, EXPLAIN

These PostgreSQL query shapes work on disk and in-memory tables,
across day partitions, and with sealed/unsealed and deleted/updated
rows. The examples use the guide's `trades` and `quotes` tables plus
an `up` boolean on `trades`, a `bid` price on `quotes`, and a small
`levels` table — add them once, as here:

```sql
ALTER TABLE trades ADD COLUMN IF NOT EXISTS up BOOLEAN DEFAULT true;
ALTER TABLE quotes ADD COLUMN IF NOT EXISTS bid DOUBLE DEFAULT 0;
CREATE TABLE IF NOT EXISTS levels (ts TIMESTAMP, sym SYMBOL, lvl DOUBLE);
INSERT INTO levels VALUES
  ('2026-12-11 09:30:00', 'AAPL', 15),
  ('2026-12-11 09:30:00', 'MSFT', 3);
```

- **Aggregate `FILTER (WHERE ...)`** — only rows passing the filter
  (true, three-valued) feed the aggregate, in plain, grouped,
  `SAMPLE BY` and window aggregates:

  ```sql
  SELECT sum(qty) FILTER (WHERE up), count(*) FILTER (WHERE sym = 'AAPL')
  FROM trades;
  SELECT sym, sum(px) FILTER (WHERE NOT up) FROM trades GROUP BY sym;
  ```

  The filter must be boolean and may only appear on aggregates
  (`array_agg ... FILTER` is refused: this engine's `array_agg`
  keeps NULLs, so filtering it would silently add NULL elements).
- **`SELECT DISTINCT ON (keys)`** — first row per key group in
  `ORDER BY` order. The DISTINCT ON expressions must match the
  leftmost `ORDER BY` expressions (a type error otherwise, as in
  PostgreSQL). Combining it with `GROUP BY`/aggregates, `SAMPLE BY`,
  `LATEST ON` or `WINDOW JOIN` is refused — wrap the query in a
  derived table instead.

  ```sql
  SELECT DISTINCT ON (sym) sym, px FROM trades ORDER BY sym, px DESC;
  ```
- **`QUALIFY`** — filter rows after window functions/aggregation,
  before `DISTINCT`/`ORDER BY`/`LIMIT`. Output aliases are visible.

  ```sql
  SELECT sym, px, row_number() OVER (PARTITION BY sym ORDER BY px DESC) AS rn
  FROM trades QUALIFY rn = 1;

  SELECT sym, count(*) AS c FROM trades GROUP BY sym QUALIFY count(*) > 1;
  ```
- **`INTERSECT [ALL]` / `EXCEPT [ALL]`** — set operations with
  PostgreSQL multiset semantics for the `ALL` forms and set
  semantics otherwise. Operand column types are unified like
  `UNION`; a trailing `ORDER BY`/`LIMIT` applies to the whole result.

  ```sql
  SELECT sym FROM trades INTERSECT ALL SELECT sym FROM trades WHERE up;
  SELECT sym FROM trades EXCEPT SELECT sym FROM quotes;
  ```
- **`RIGHT [OUTER] JOIN`, `FULL OUTER JOIN`, `NATURAL ... JOIN`** —
  preserved-side outer joins NULL-extend the other side, with
  PostgreSQL `USING`-column coalescing for the merged join columns.
  `NATURAL` joins on every same-named column pair (incompatible
  types are a type error); with no common columns a natural join is
  a cross join, as in PostgreSQL.

  ```sql
  SELECT sym, bid FROM trades RIGHT JOIN quotes USING (sym);
  SELECT sym, bid FROM trades NATURAL LEFT JOIN quotes;
  ```
- **`GROUP BY ROLLUP (...)`, `CUBE (...)`, `GROUPING SETS (...)`** —
  super-aggregate rows are produced per grouping set (omitted keys
  read back as NULL) and carry the same types as the detail rows.
  `GROUPING(a, b)` / `GROUPING_ID(a, b)` return a bitmask (first
  argument most significant) with a 1 bit per argument aggregated
  away in the current grouping set; in a plain `GROUP BY` all bits
  are 0. Combining these with `SELECT DISTINCT`, `SAMPLE BY` or
  `LATEST ON` is refused, expansions over 64 grouping sets are
  refused, and an empty grouping set requires an aggregate.

  ```sql
  SELECT sym, up, grouping(sym, up) AS g, count(*)
  FROM trades GROUP BY ROLLUP (sym, up);
  ```
- **`EXPLAIN`** — one text column named `QUERY PLAN` describing the
  planned shape (scans, joins, filters, grouping, ordering, limits).
  `FORMAT TEXT` and `FORMAT JSON` are supported; other formats
  (`YAML`, `XML`) are refused rather than approximated. `FORMAT JSON`
  emits a PostgreSQL-shaped JSON array with a `Plan` object, returned
  as `varchar` (OID 1043), not the `json` type (OID 114) — see
  [Report-style SQL](#report-style-sql-pivot-unpivot-explain-json-and-compatibility).
  `EXPLAIN ANALYZE` executes the statement and appends measured rows
  scanned/returned, partitions scanned and execution time lines.

  ```sql
  EXPLAIN SELECT sym, count(*) FROM trades GROUP BY sym;
  EXPLAIN (ANALYZE, FORMAT TEXT) SELECT count(*) FROM trades;
  EXPLAIN (FORMAT JSON) SELECT sym, count(*) FROM trades GROUP BY sym;
  ```
- **Table-valued functions in `FROM`** — `generate_series` and `unnest`
  with constant arguments (literals, or parameters bound through the
  extended protocol, which fold to constants before planning):

  ```sql
  SELECT r FROM generate_series(1, 5) AS s(r);
  SELECT ts FROM generate_series('2026-12-10'::timestamp,
                                 '2026-12-12'::timestamp,
                                 '1 hour'::interval) AS s(ts);
  SELECT u FROM unnest(ARRAY[1, 2, 3]) AS t(u);
  ```

  Integer series follow PostgreSQL direction/step rules (a positive
  step from a larger start yields no rows); `::bigint` arguments pick
  the `bigint` overload and Describe reports `integer`/`bigint`
  accordingly. A double-precision series is supported when at least
  one argument is a float and every argument is numeric
  (`generate_series(1.0, 2.0, 0.5)` → `1.0, 1.5, 2.0`, reported as
  `double precision` by Describe), with the same direction rules.
  Bound parameters fold to constants everywhere a constant is
  required, including inside subqueries and CTEs, as `unnest` ARRAY
  elements, as a whole-array `unnest($1)` parameter (text or binary
  array format), and as a `generate_series` step. Timestamp series require the step argument; date
  bounds cast to `timestamp` as in PostgreSQL, negative steps walk
  backwards, and calendar steps (`1 month`, `1 quarter`, `1 year`)
  add months iteratively with PostgreSQL's day clamping
  (`2024-01-31` + `1 month` = `2024-02-29`, then `2024-03-29`).
  `WITH ORDINALITY` adds the 1-based `bigint` ordinality column.
  `unnest` of several arrays pads shorter ones with `NULL`;
  `unnest(ARRAY[]::integer[])` is a typed zero-row result. A `NULL`
  bound yields zero rows of the correctly typed result. A zero step
  is an error (`step size must not be zero`, SQLSTATE `22023`, as in
  PostgreSQL).
  Expansion is bounded *before* any row is built: a spine whose row
  count exceeds 100,000 rows, or whose estimated size exceeds the
  per-query memory limit, is refused with `53200` (query memory
  exceeded) — the error message names whichever limit bound first
  (the 100,000-row cap, the memory limit, or both) — a billion-point spine is never allocated. A single
  constant SRF may also appear in the SELECT list
  (`SELECT generate_series(1, 3)`); multiple constant SRFs, SRFs
  over many `unnest` columns, and SRFs depending on row columns are
  refused rather than expanded incorrectly. `LATERAL` is accepted
  (and behaves as a cross join) only for constant-argument TVFs;
  row-dependent `LATERAL` TVFs are refused. `LATERAL` *derived
  tables* are supported by decorrelation (below): a comma, `JOIN` or
  `LEFT JOIN ... ON true` lateral is rewritten to a join against a
  derived table carrying the correlation keys, including a per-row
  `ORDER BY ... LIMIT` inside the lateral subquery (via a window
  ranking partitioned by the keys). An ungrouped aggregate projection
  is the exception: an aggregate subquery always produces one row, so
  a comma/CROSS lateral keeps the outer row when the inner group is
  empty (`count` gives `0`, other aggregates `NULL`), just as
  PostgreSQL does; a bare `count(...)` is coalesced to `0` on the
  null-extended row.

  ```sql
  SELECT g, ord FROM generate_series(10, 12)
    WITH ORDINALITY AS t(g, ord) ORDER BY ord;
  SELECT t.sym, s.bid FROM trades t, LATERAL
    (SELECT q.bid FROM quotes q WHERE q.sym = t.sym
     ORDER BY q.ts DESC LIMIT 2) s;
  ```
- **Correlated scalar and `EXISTS` subqueries, `ANY`/`ALL`** — the
  exactly-equivalent decorrelations below run as joins/aggregates,
  so results match PostgreSQL three-valued logic including `NULL`s,
  empty inputs and duplicates, on disk and in memory. The correlated
  conjuncts must be equalities between an inner expression and an
  outer expression (plus inner-only / outer-only conjuncts, and — for
  `EXISTS` and the `LIMIT 1` scalar shapes — at most one mixed
  comparison such as `q.bid > t.px` or the as-of bound `q.ts <= t.ts`):

  ```sql
  SELECT t.sym,
         (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) AS best
  FROM trades t;
  SELECT t.sym FROM trades t
  WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym);
  SELECT t.sym FROM trades t WHERE t.qty > ALL
    (SELECT l.lvl FROM levels l WHERE l.sym = t.sym);
  ```

  Supported: `EXISTS`/`NOT EXISTS` (any position in an ungrouped
  outer select, including a *single* mixed comparison like
  `EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px)`
  or `q.bid <> t.px`, decided by per-key `MIN`/`MAX` summaries.
  Two or more mixed conjuncts are refused with `0A000`: independent
  per-column extrema could be satisfied by different inner rows, so
  combining them would silently return a wrong answer);
  scalar subqueries whose projection is an aggregate
  (`max`, `count`, … — a bare `count(...)` coalesces to `0` on the
  empty set, as in PostgreSQL); non-aggregate scalar subqueries
  with `LIMIT` — `LIMIT 1` (any `OFFSET`) takes the first row in the
  given order (or the as-of row). `LIMIT n > 1` is NOT a first-row
  shortcut: as in PostgreSQL it raises `21000` exactly when more
  than one row would come back (with or without ORDER BY), and
  returns the value when zero or one row qualifies. The latest-row-per-key
  shape is a hash join over a `row_number()` window partitioned by
  the correlation keys, and the as-of shapes

  ```sql
  SELECT t.ts, (SELECT q.bid FROM quotes q
                WHERE q.sym = t.sym AND q.ts <= t.ts
                ORDER BY q.ts DESC LIMIT 1)
  FROM trades t;
  ```

  (preceding as-of, and the reverse/following as-of
  `q.ts >= t.ts ORDER BY q.ts ASC LIMIT 1`) run as genuine ASOF
  joins (sorted per-key lookup, not a nested loop of scans). If two
  inner rows tie on the as-of key but project different values the
  two engines may pick different tied rows: SQL leaves tie order
  unspecified. A second, unique ORDER BY key is refused
  rather than guessed, and ties projecting the same value agree.
  Non-aggregate scalar subqueries *without* `LIMIT` over equality
  correlation keys are also rewritten, with a per-key row-count
  guard that reproduces PostgreSQL exactly: zero rows yield `NULL`,
  one row its value, and more than one row raises the cardinality
  error (`21000`, "more than one row returned by a subquery
  used as an expression"). Correlated `IN`/`NOT IN` and the
  equivalent `= ANY`/`<> ALL` in `WHERE`, the SELECT list and other
  general expression positions (including under `NOT (…)` and inside
  `CASE`) of an ungrouped outer select; correlated subqueries in
  `HAVING`, `ORDER BY` and inner `JOIN ... ON` (the decorrelated
  conjunct moves to `WHERE`, exact for inner joins; in a grouped
  outer `HAVING`/`ORDER BY` the correlation keys must be `GROUP BY`
  expressions, as in PostgreSQL); and the ordering comparisons `>`,
  `>=`, `<`, `<=` with `ANY`/`ALL` anywhere an expression is allowed,
  plus `<> ANY` and `= ALL`, over subquery *and* array right sides
  (`x > ANY(ARRAY[1, 2])`, `x op ANY(array_column)`) for every
  operator. The empty-set identity is applied
  exactly: `NULL IN (empty)` is `FALSE`, `NULL NOT IN (empty)` is
  `TRUE`, likewise for `= ANY`/`<> ALL`, correlated or not.
  Uncorrelated `= ANY (SELECT …)` is `IN`, `<> ALL (SELECT …)` is
  `NOT IN`, and the other operators reduce to the same
  min/max/count summaries. Everything else stays refused with
  `0A000` rather than risking a silently wrong result: correlated
  subqueries with non-equality outer references beyond the shapes
  above, inner
  `GROUP BY`/`HAVING`/`LIMIT` (outside the scalar-aggregate and
  `LIMIT` shapes above, and `LIMIT` inside `LATERAL`),
  non-aggregate scalar subqueries without `LIMIT` over
  non-equality correlation, two or more mixed (non-equality)
  conjuncts in an `EXISTS` subquery, correlated subqueries in
  outer-join `ON`
  conditions, correlated subqueries in `UPDATE`/`DELETE`
  (still refused), row-dependent `LATERAL` table functions such as
  `generate_series(t.lo, t.hi)` (still refused), and
  wildcards in the outer projection. A scalar subquery nested two levels deep may
  correlate directly to the outermost alias when it is an aggregate
  over equality conjuncts that do not reference the middle query
  (the innermost aggregate is decorrelated against the outer query
  and cross-joined into the middle one); other shapes that skip a
  correlation level are refused with a message naming the outer
  alias.
- **`count(DISTINCT (a, b, …))`** — in an ungrouped aggregate select
  this counts distinct tuples with PostgreSQL semantics: duplicates
  collapse with `NULL` components comparing equal, and a tuple whose
  fields are all `NULL` is not counted. `FILTER (WHERE …)` and use
  in `HAVING` work. The grouped form
  (`SELECT a, count(DISTINCT (a, b)) … GROUP BY a`) is refused with
  `0A000` instead of guessing a per-group answer.

## JSON and array aggregates and functions

PostgreSQL-compatible JSON and array aggregates/functions are available
on both in-memory and on-disk tables (including sealed/updated rows).

**JSON aggregates** — `json_agg`, `jsonb_agg`, `json_object_agg(key,
value)`, `jsonb_object_agg(key, value)`. They support `FILTER (WHERE
…)` and `DISTINCT`, plain and grouped/`SAMPLE BY` aggregation:

```sql
SELECT json_agg(px) FROM trades;
SELECT jsonb_agg(DISTINCT sym) FROM trades;
SELECT json_object_agg(sym, qty) FROM trades WHERE qty IS NOT NULL;
SELECT json_agg(px) FILTER (WHERE up) FROM trades;
```

**JSON scalar functions/operators** — `to_json`, `to_jsonb`,
`json_build_object`, `jsonb_build_object`, `json_extract_path`,
`json_extract_path_text`, the `->` (JSON) and `->>` (text) operators,
and `::json` / `::jsonb` casts:

```sql
SELECT to_json('he said "hi"'::text);          -- "he said \"hi\""
SELECT json_build_object('a', 1, 'b', 2);      -- {"a" : 1, "b" : 2}
SELECT '{"a":[10,20]}'::json -> 'a' ->> 1;     -- 20
SELECT '{ "b" : 2, "a" : 1 }'::jsonb;          -- {"a": 1, "b": 2}
```

**Array aggregates/functions** — `array_agg` (keeps NULL elements),
`string_agg(delim)`, `array_to_string`, `string_to_array`,
`cardinality`, `array_length` / `array_upper`, `array_position`,
`array_cat`, `array_append` and `array_prepend`. `array_agg` and
`string_agg` support `DISTINCT`:

```sql
SELECT array_agg(DISTINCT sym) FROM trades;
SELECT array_to_string(array_agg(sym), ', ') FROM trades;
SELECT cardinality('{1,2,3}');                 -- 3
SELECT string_to_array('a,b,,c', ',');         -- {a,b,"",c}
```

**Result types on the wire.** The result text is PostgreSQL's own
text representation, and the declared result type carries the exact
OID so clients that decode by OID (e.g. psycopg) get native JSON
objects and arrays rather than plain strings: `json` = 114, `jsonb`
= 3802, and arrays use the element-type array OID (`_int8` = 1016,
`_int4` = 1007, `_text` = 1009, …). All are variable-width (RowDescription
typlen `-1`). There is no `json`/`jsonb`/array *column* storage type:
these values are carried as text internally and parsed by the client
according to the reported OID. If a client requests **binary** result
format, `jsonb` and array fields are still reported and encoded as
*text* (so the client uses its text loader) — the engine does not
produce their real PostgreSQL binary encodings. `json`'s binary form
is its raw text, so it works in either format.

**Text formatting and NULL semantics.** `json` preserves input/key
order and PostgreSQL's `"key" : value` spacing; `jsonb` canonicalises
(sorts keys by (length, bytes), last duplicate key wins, converts
exponent-form numbers such as `1e2` to plain `100`) and uses
`"key": value`; array elements are comma-separated. A `double
precision` entering JSON follows PostgreSQL's `float8out` rule:
scientific notation with a signed, at-least-two-digit exponent when
the decimal exponent is below −4 or above 15 (`1e16` → `1e+16`,
`1e-5` → `1e-05`), plain decimal otherwise (`1e15` →
`1000000000000000`). `json_agg` / `jsonb_agg` turn SQL NULL inputs
into JSON `null` and return SQL NULL on an empty group; object keys
may not be NULL (the scalar `*_build_object` builders refuse a NULL
key with `42804`, like `json_object_agg`); `array_agg` keeps NULL
elements; `string_agg` skips them. FILTER removes rows entirely
(without inserting a JSON null), and `DISTINCT` keeps one of each
value. A float `NaN` is this engine's NULL sentinel, so `to_json`
renders it as JSON `null`; `NUMERIC` specials are real values and
render as JSON strings such as `"NaN"`.

**Caveats:** an `ORDER BY` *inside* an aggregate call
(`array_agg(x ORDER BY y)`, `json_agg(x ORDER BY y)`) is parsed but
refused (`0A000`) rather than silently ignored — use a subquery with
`ORDER BY` instead. Aggregate element order otherwise follows scan /
task order and can change across a parallel merge, a seal, or between
a leader and its replicas (see [Limits](#limits-and-differences-from-postgresql));
add a deterministic `ORDER BY` on the outer query when order matters.
Malformed JSON/array input is refused (`22P02` / a type error), never
silently returned as NULL. Expected text in the tests is derived from
PostgreSQL's documented output rules and an independent Python model
(`tests/sql/json_model.py`); native psycopg decoding is exercised
in text format by the client checks, and the binary-format fallback for
jsonb/arrays is covered by both a wire-level unit test and those checks.

## Report-style SQL: PIVOT, UNPIVOT, EXPLAIN JSON and compatibility

These report-oriented features work on disk and in-memory tables,
across day partitions, with NULLs and empty input, sealed/unsealed and
deleted/updated rows, and on both the simple and extended (prepared)
protocols. Extended-protocol `Describe` reports the same column names
and wire types the query returns, so a client can bind and display the
result without executing it.

### PIVOT

`PIVOT` turns rows into columns: one output column per value in an
explicit `IN` list, each holding an aggregate. The SQL-standard form
is a table factor in `FROM`:

```sql
SELECT * FROM trades
  PIVOT (sum(qty) FOR sym IN ('AAPL' AS aapl, 'MSFT' AS msft));
```

Non-pivot, non-aggregate columns become the implicit `GROUP BY` keys.
Multiple aggregates are allowed and are named `<value>_<aggregate>`:

```sql
SELECT ts, "AAPL_sum_qty", "AAPL_count_qty"
FROM trades PIVOT (sum(qty), count(qty) FOR sym IN ('AAPL','MSFT'));
```

A statement form is also accepted and rewritten to the
same plan; it requires an explicit `GROUP BY`:

```sql
PIVOT trades ON sym IN ('AAPL','MSFT') USING sum(qty) GROUP BY ts;
```

`PIVOT IN (ANY)` and `IN (SELECT ...)` are refused (`0A000`) — dynamic
column lists are not supported, so list the values explicitly. At most
256 generated columns are allowed. `NULL` aggregate inputs follow
normal aggregate semantics (`sum` ignores NULLs and is NULL when no
row matches; `count` is 0). With no input rows the result is empty but
the schema is still reported. A `NULL` in the `IN` list matches rows
whose pivot column is NULL (`IS NULL`, not `= NULL`, which is never
true), so it produces a populated column rather than a permanently
empty one.

PIVOT works over a base table, a CTE, a subquery or a join. When a
derived table supplies the input, its text-ish keys may arrive as TEXT
rather than SYMBOL; mixed `(TEXT, DOUBLE)` implicit group keys are
supported (the general grouping path uses canonical text keys when a
key has no packed word), so these queries return the same rows as the
equivalent direct pivot. String `GROUP BY` keys are inferred as
`SYMBOL` internally; both `SYMBOL` and `TEXT` are `varchar` (OID 1043)
on the wire, so `Describe` matches PostgreSQL.

### UNPIVOT

`UNPIVOT` is the inverse: it turns columns into rows, one row per
listed column, with a value column and a name column. Against a
wide table shaped like this one:

```sql
CREATE TABLE IF NOT EXISTS wide (ts TIMESTAMP, sym SYMBOL, aapl LONG, msft LONG);
INSERT INTO wide VALUES
  ('2026-12-11 09:30:00', 'IDX', 10, 20),
  ('2026-12-11 09:31:00', 'IDX', 30, NULL);
SELECT * FROM wide UNPIVOT (qty FOR sym IN (aapl, msft));
```

NULLs are excluded by default; `INCLUDE NULLS` keeps them as rows with
a NULL value:

```sql
SELECT * FROM wide UNPIVOT INCLUDE NULLS (qty FOR sym IN (aapl, msft));
```

### `EXPLAIN (FORMAT JSON)`

`FORMAT JSON` emits a PostgreSQL-shaped JSON array with a `Plan`
object (`Node Type`, `Relation Name`, `Plans`, …); `ANALYZE` adds
`Actual Rows`/`Actual Loops` and a top-level `Execution Time`. The
column is `QUERY PLAN` of type `varchar` (OID 1043), not `json` (OID
114), because the engine has no JSON type. `FORMAT YAML`/`XML` are
refused.

```sql
EXPLAIN (FORMAT JSON) SELECT * FROM trades;
EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM trades;
```

### FETCH and other compatibility shapes

- `FETCH FIRST|NEXT n ROWS ONLY` lowers to `LIMIT` (optionally with
  `OFFSET`); `WITH TIES` and `PERCENT` are refused. `LIMIT ALL` also
  works. `VALUES` is usable as a query source.
- `GROUPING()`/`GROUPING_ID()`, `IS DISTINCT FROM`, simple `CASE`,
  `||` with NULL propagation, regex `~`/`~*` and `ILIKE`, `position()`
  work as in PostgreSQL. `BETWEEN SYMMETRIC` is lowered to PostgreSQL's
  `CASE WHEN a <= b THEN x BETWEEN a AND b ELSE x BETWEEN b AND a END`
  and works in a select list, `WHERE`, `ORDER BY` and alongside further
  `AND`/`OR` clauses. With a NULL bound the CASE condition is NULL, so
  the ELSE branch decides: `5 BETWEEN SYMMETRIC NULL AND 10` is `false`.
  A missing bound is a clean error (`0A000`), never a dropped connection.
- Row constructors compare lexicographically with PostgreSQL NULL
  semantics: `ROW(1,2) < (1,3)`, `(1,2) = (1,2)`. For `<=`/`>=` the
  first field is compared *strictly* (`a < c OR (a = c AND b <= d)`),
  so `(1,2) <= (1,1)` is false. Comparing rows of different lengths is
  a type error.
- `ORDER BY expr USING <|>|<=|>=` maps to `ASC`/`DESC` (with `<=` and
  `>=` behaving the same as `<` and `>`); other operators are refused.
- Scalar helpers: `to_hex(n)`, `md5(text)`, `translate(s, from, to)`,
  `overlay(s PLACING r FROM i [FOR n])` (a start below 1 is an error,
  as with `SUBSTRING`; a start past the end appends),
  `format(...)` (`%s`, `%d`, `%f`, `%.Nf`, `%I`, `%L`, `%%`; width and
  position forms are refused; a value that cannot be converted for
  `%d`/`%f` raises a cast-style error instead of emitting an empty
  string), `LIKE ... ESCAPE` and `SIMILAR TO` / `NOT SIMILAR TO`.
  `ESCAPE ''` disables escaping entirely. With any escape character,
  an escaped escape is one literal occurrence (`'!' SIMILAR TO '!!'
  ESCAPE '!'` is true); a non-backslash escape makes `\` an ordinary
  character. An invalid/overlong ESCAPE is an error, not a guess.
- `TABLESAMPLE BERNOULLI(p)` / `SYSTEM(p)` with optional
  `REPEATABLE(seed)` is supported on base tables (and materialized
  views): `p` must be a constant percentage in 0–100 (`2202H`
  outside that range) and the seed a constant number. Sampling runs
  over the materialized rows in storage order — per row for
  BERNOULLI, per 256-row block for SYSTEM — so the sampled *set*
  differs from PostgreSQL's page-based draw even under the same
  seed; `0%` and `100%` are exact and repeated `REPEATABLE` scans
  reproduce the same sample. On CTE and view references it refuses
  with `0A000` ("TABLESAMPLE clause can only be applied to tables
  and materialized views"), and on a derived table it is a syntax
  error, both as in PostgreSQL. `encode()`/`decode()` are refused
  because `BYTEA` is not supported — use `to_hex()`/`md5()` for hex
  output.

```sql
SELECT sym, qty FROM trades ORDER BY qty USING <;
SELECT md5('abc'), to_hex(255), translate('abcde','abc','XY');
SELECT 'a_c%d' LIKE 'a\_c\%d' ESCAPE '\';   -- t
SELECT 5 BETWEEN SYMMETRIC 10 AND 1;       -- t
SELECT sym FROM trades FETCH FIRST 2 ROWS ONLY;
```

See `tests/report_sql.rs` for examples checked against an independent
Python model.

## Constraints and column defaults

Table constraints are enforced with PostgreSQL-compatible SQLSTATEs.
They are declared in `CREATE TABLE` or added with `ALTER TABLE`, are
persisted in a sidecar (`<table>.constraints`) and replicate with the
schema, so they survive restart and apply on every replica.

```sql
CREATE TABLE instruments (
    ts        TIMESTAMP NOT NULL,
    symbol    SYMBOL,
    price     DOUBLE PRECISION CHECK (price > 0),
    quantity  LONG CHECK (quantity > 0),
    doubled   LONG GENERATED ALWAYS AS (quantity * 2) STORED,
    loaded_at TIMESTAMP DEFAULT now(),
    CONSTRAINT positive_pair CHECK (price > 0 AND quantity > 0)
);
```

* **NOT NULL** is enforced on `INSERT`, `INSERT … SELECT`, upserts,
  `COPY` and `UPDATE`. A violation is `23502`. `ALTER COLUMN SET NOT
  NULL` scans existing data first (a NULL fails with `23502`);
  `DROP NOT NULL` is immediate. `ALTER TABLE … ADD COLUMN c T NOT NULL
  DEFAULT x` backfills the default, while `ADD COLUMN … NOT NULL`
  without a default on a non-empty table fails with `23502`.
  **Float NULL sentinel:** `REAL`/`DOUBLE` store NULL as IEEE NaN, so
  storing `NaN` is treated as NULL: a `NOT NULL` float column rejects
  both `NULL` and `CAST('NaN' AS DOUBLE)`/`REAL` with `23502`; a
  nullable float column stores NaN as the NULL sentinel (`IS NULL` is
  true, `to_text` yields NULL), and CHECK constraints see NULL and pass.
* **DEFAULT `<expr>`** accepts constants, simple arithmetic, `now()` /
  `current_timestamp`, `clock_timestamp()`, `random()` and
  `nextval('<seq>')`. The expression must be assignable to the column
  type; an invalid literal (for example `'zz'` for `TIMESTAMP`) fails
  with `22007`, and an incompatible expression type with `42804`.
  Volatile expressions are evaluated **per row** when the column is
  omitted or the `DEFAULT` keyword is used; constant expressions are
  frozen into the schema. `ALTER COLUMN SET/DROP DEFAULT` and `ADD
  COLUMN … DEFAULT` work as in PostgreSQL. Default expressions cannot
  reference other columns. An unresolvable sequence in `nextval()` is an
  error at DDL time.
* **CHECK** constraints (column or table, named or auto-named) reject
  rows whose expression evaluates to FALSE with `23514`; NULL passes
  (PostgreSQL semantics). `ALTER TABLE … ADD CONSTRAINT … CHECK`
  validates existing data first; `DROP CONSTRAINT` removes a named
  CHECK (a missing name is `42704`; `IF EXISTS` is a no-op). CHECK
  expressions must be boolean-typed; volatile functions such as
  `random()` are allowed, while aggregates and window functions are
  refused with `42803`. Unnamed CHECKs use PostgreSQL naming
  (`<table>_<col>_check`, suffixed `_check1`, `_check2`, … or
  `<table>_check` when several columns are referenced); an explicit
  name that collides returns `42710`. Dropping a column used by a
  CHECK is refused with `2BP01` unless `CASCADE` is given.
  `ADD CONSTRAINT … NOT VALID` and `VALIDATE CONSTRAINT` remain
  unsupported (`0A000`); every added CHECK validates immediately.
* **GENERATED ALWAYS AS (…) STORED** computes the column after every
  INSERT/UPDATE from the other columns. Supplying an explicit
  non-`DEFAULT` value is refused with `428C9`; `DEFAULT` recomputes.
  The expression cannot reference itself or another generated column,
  and must be immutable (volatile functions are refused with `42P17`;
  aggregates/windows with `42803`). `ALTER TABLE … ADD COLUMN …
  GENERATED` is supported and computes the value for existing rows.
* **UNIQUE** constraints may be declared at table level
  (`UNIQUE (a, b)`, optionally `CONSTRAINT <name> UNIQUE (...)`) or at
  column level (`c INT UNIQUE`); several may coexist with each other
  and with a PRIMARY KEY. A violation is `23505`, with the constraint
  name in the message (default `<table>_<cols>_key`). Rows with a
  NULL in any constrained column are exempt (NULLs distinct, as in
  PostgreSQL); `UNIQUE NULLS NOT DISTINCT`, `INCLUDE (...)` and
  deferrable UNIQUE constraints are refused with `0A000` at DDL time.
  A UNIQUE constraint is enforced by a same-named backing unique
  index, so it works as an `ON CONFLICT` arbiter (by column list or
  `ON CONSTRAINT <name>`), and `ALTER TABLE ... DROP CONSTRAINT
  <name>` removes it (index included). It appears in
  `information_schema.table_constraints` / `key_column_usage` and in
  `pg_constraint` like a PRIMARY KEY.
* **FOREIGN KEY / REFERENCES are refused with `0A000`** at DDL time —
  they are never silently accepted as no-ops. Deferrable constraints
  and parent-side FK actions are not implemented.
* Reflection: `information_schema.columns` (`is_nullable`,
  `column_default`, `is_generated`, `generation_expression`),
  `information_schema.table_constraints` and `check_constraints`,
  `pg_constraint` (NOT NULL, CHECK rows with definitions, PK/UNIQUE),
  `pg_attrdef` (defaults and generated expressions) and
  `pg_attribute` (`attnotnull`, `atthasdef`, `attgenerated`) expose the
  declared constraints.
* Tables without constraints keep the original fast paths: a one-time
  empty-state check per statement plus a cached boolean guard in the row
  pusher; no expression evaluation or locking. A before/after probe of
  COPY (5M rows) and single-row INSERT on a constraint-free table showed
  no regression (differences were within measurement noise).
* **Explicit transactions check at statement time.** Inside
  `BEGIN … COMMIT`, a duplicate PRIMARY KEY/UNIQUE (`23505`), a NULL
  into a NOT NULL or PRIMARY KEY column (`23502`) and a CHECK
  violation (`23514`) fail at the offending statement — as in
  PostgreSQL — and the transaction block is aborted (`25P02` on
  further statements) until `ROLLBACK`/`COMMIT` discards the staged
  work. `COPY` inside an explicit transaction is all-or-nothing:
  its rows are validated (NOT NULL / CHECK at the COPY statement,
  UNIQUE against committed and staged rows) before anything is
  staged, and a failed statement discards the whole block.
* **Catalogue visibility.** `pg_attribute` lists the six system
  columns (`attnum` −6…−1: `tableoid`, `cmax`, `xmax`, `cmin`,
  `xmin`, `ctid`) before the user columns, as in PostgreSQL.
  Every NOT NULL column — including PRIMARY KEY columns, matching
  PostgreSQL 18 — has a named `pg_constraint` row with
  `contype = 'n'` (e.g. `"trades_id_not_null"`), shown by
  `psql \d+` under *Not-null constraints*.
* **Deviations.** Two deliberate differences from PostgreSQL:
  (1) storing NULL in the designated `TIMESTAMP` partition column
  is rejected with `42804` (the column is the partition key and
  cannot be null in this storage model), even where a plain
  nullable TIMESTAMP column in PostgreSQL would accept it;
  (2) retyping `LONG` to `TEXT` requires an explicit `USING`
  expression (`42804` otherwise). `COPY` into a keyed
  (PRIMARY KEY) table is refused with `0A000` — load such tables
  with `INSERT` instead.

## Limits and differences from PostgreSQL

Differences that will bite if you assume stock PostgreSQL behaviour:

- `UPDATE` and `VACUUM` are supported. `UPDATE` works on disk and
  in-memory tables, on open, sealed, clustered and compressed
  partitions, in standalone, manual replication and Raft modes
  ([Updating rows](#updating-rows)); `VACUUM` reclaims space from
  deleted rows (see [Deleting rows](#deleting-rows)). `DELETE` is
  supported on disk and in-memory tables, on clustered and
  unclustered tables in Raft mode, with the limits described in
  [Deleting rows](#deleting-rows). `ALTER TABLE` carries committed
  tombstones forward, so a DELETE does not block it on any table.
  `SMALLINT`/`INTEGER`/`REAL`/`NUMERIC`/`SERIAL` are real column types
  now — see [Integer, numeric and serial types](#integer-numeric-and-serial-types).
- **`ALTER TABLE` is supported** for `ADD COLUMN [IF NOT EXISTS]
  <name> <type> [DEFAULT <expr>] [NOT NULL] [CHECK (<expr>)]
  [GENERATED ALWAYS AS (<expr>) STORED]`, `DROP COLUMN [IF EXISTS]
  <name> [CASCADE]`, `RENAME TO <new-name>`,
  `RENAME [COLUMN] <col> TO <col>`, `ALTER COLUMN <col> TYPE <type>`,
  `ALTER COLUMN <col> SET/DROP DEFAULT`, `ALTER COLUMN <col>
  SET/DROP NOT NULL`, `ADD CONSTRAINT` and `DROP CONSTRAINT`,
  including multiple comma-separated actions in one statement;
  `RENAME TO` must stand alone. Deleted rows stay deleted across an
  ALTER on clustered and unclustered tables: the tombstone bitmaps are
  carried into the rewritten generation
  ([Deleting rows](#deleting-rows)). `NOT NULL`, `DEFAULT`, `CHECK`,
  `GENERATED` and `SET/DROP NOT NULL` are supported (see [Constraints
  and column defaults](#constraints-and-column-defaults)); `REFERENCES`
  / FK and `NOT VALID` / `VALIDATE CONSTRAINT` are refused with `0A000`.
  Serial pseudo-types cannot be added with ALTER. A `BOOLEAN` column added without a `DEFAULT` cannot be
  omitted from later inserts (it has no NULL — see the types bullet below).
- **Ties have no fixed order.** Where rows tie (for example equal
  timestamps), results that follow storage order, such as `first()`,
  `last()` or `lag()`, can change after a partition is sealed, and can
  differ between a leader and its replicas. Add a tiebreak column to
  `ORDER BY` when it matters.
- **No TLS.** `SSLRequest`/`GSSENCRequest` are refused; the listener is
  plaintext. Terminate TLS in front of it or keep it on a trusted
  network.
- **Roles are opt-in; views run with their owner's rights.** The
  bootstrap `--user` (default `esuyo`) stays a superuser and the
  behaviour with an empty role catalog is unchanged; see
  [Users, roles and privileges](#users-roles-and-privileges). A view
  requires `SELECT` on the view itself and evaluates its defining
  query as the view owner (no `security_invoker` option or
  materialized views); SQL functions run as the caller. Column grants
  are best-effort for complex shapes, and any login role may create
  objects it then owns (no schema `CREATE` privilege). `--auth trust`
  is refused on non-loopback listen addresses.
- **Explicit transactions stage DML on in-memory and disk tables**
  (`INSERT`/`INSERT … SELECT`/`COPY FROM`/`UPDATE`/`DELETE`/`UPDATE …
  FROM`/`DELETE … USING`/`TRUNCATE`; see
  the transactions section of this guide): changes
  are invisible to other sessions until `COMMIT` — atomically, across
  day partitions and across several tables in one block —
  `ROLLBACK`/disconnect/crash discard them, savepoints undo
  correctly, and a failed block rejects statements with `25P02`
  until rollback; `COMMIT` of a failed block discards everything
  (tag `ROLLBACK`). Your own session reads its staged changes back.
  Disk DML commits through the atomic `TxDmlCommit` WAL record
  (kind 38), replicated/Raft-applied and recovered from its standalone
  journal; old binaries refuse kind 38. DDL (`CREATE`/`DROP`/`ALTER`/
  `RENAME TABLE`, `SEAL`, `COMPRESS`, `VACUUM`, …) inside a block
  still runs immediately with a `WARNING` (staged rows publish first
  and stay applied after a later `ROLLBACK`; `ROLLBACK` lists what
  remains applied) — transactional DDL is not yet implemented.
  DDL from another session does not wait for an open block either:
  it applies at once, and the open block's `COMMIT` then fails with
  `40001`, discarding the whole transaction. `COPY TO`/`SUBSCRIBE` by the owning session
  while rows are staged is refused (`0A000`), and `COPY FROM` into
  keyed tables remains unsupported (`0A000`). `BEGIN READ ONLY`
  pinning exists at the gateway, but the engine does not enforce
  read-only.
- **Unsupported SQL:** `MERGE`, correlated
  subqueries beyond the decorrelated shapes listed under "More
  query shapes" above (unsupported shapes fail with `0A000` rather
  than returning wrong rows; narrow catalog-query rewrites for
  psql/JDBC also exist — see [`docs/PROTOCOL.md`](PROTOCOL.md)),
  temporary tables, `FOREIGN KEY` / `REFERENCES`
  constraints, `COPY (SELECT …)`, server-side
  `COPY` files unless enabled with `--copy-dir`, `COPY` into keyed tables.
  `PRIMARY KEY`, `ON CONFLICT`, `TRUNCATE`, `CREATE TABLE AS`,
  `UPDATE … FROM`, `DELETE … USING` and views **are** supported — see
  [Keyed tables](#keyed-tables-primary-key-on-conflict-truncate-ctas-update--from-delete--using-views).
  Unknown features fail with `0A000` and the connection stays usable.
- **Report-style SQL refusals** (`0A000`): `TABLESAMPLE` on CTE/view
  references is refused `0A000` (base-table `BERNOULLI`/`SYSTEM`
  sampling with optional `REPEATABLE` is supported); `encode()`/`decode()` are
  refused (no `BYTEA`). Dynamic `PIVOT` (`IN (ANY)`, `IN (SELECT …)`)
  and the statement form of `PIVOT` without an explicit `IN` list/`GROUP BY` are
  refused; `WITH TIES`/`PERCENT` on `FETCH`, `FORMAT YAML`/`XML` on
  `EXPLAIN`, and non-`< > <= >=` ordering operators in `ORDER BY ...
  USING` are refused. See
  [Report-style SQL](#report-style-sql-pivot-unpivot-explain-json-and-compatibility).
- **Types and values:** storage widths are `bool` 1 B (no NULL),
  `smallint` 2 B, `integer` 4 B, `long`/`timestamp`/`float` 8 B,
  `real` 4 B, `numeric(p,s)` 8 B (`p ≤ 18`) or 16 B (`19 ≤ p ≤ 38`),
  variable-length for `p > 38` or unconstrained, and `symbol` 4 B
  (dictionary index). Serial is refused in Raft mode; sequence
  functions that allocate are too. NULLs are in-band sentinels on disk
  for fixed-width types — the minimum value of a
  type and float NaN read back as NULL; writing the minimum value is a
  `22003` error. `DATE` columns are stored as `TIMESTAMP` (UTC
  midnight). Timestamps are nanoseconds in the engine and keep all nine
  fractional digits; text results and text/CSV `COPY TO` render six by
  default (PostgreSQL-compatible), or nine with
  `SET esuyo_timestamp_precision = 9`. Binary wire/binary `COPY` remain
  microsecond-fixed (nanoseconds truncated, not rounded);
  `TIMESTAMP(3)`/`TIMESTAMP(9)` typmods are accepted but ignored;
  `ts::text` always uses the six-digit cast. See
  [Timestamp precision](#timestamp-precision-and-client-introspection-helpers).
  `TIMESTAMPTZ` and `TIME` are real types now (distinct schema tokens
  `timestamptz`/`time` over the same 8-byte storage, so older binaries
  refuse such tables); casting a wall timestamp to `timestamptz` reads
  it in the session zone, as in PostgreSQL. Timestamp ± interval
  arithmetic **is** supported, including on a column (`SELECT ts +
  interval '1 day' FROM t`, and literal forms such as
  `'2026-12-11 10:00:00'::timestamp + interval '1 day'`), returning a
  `timestamp`, and bare `INTERVAL` expressions are fully supported
  (arithmetic, scaling, `extract`, `justify_*`) — but `INTERVAL`
  **columns** are refused at `CREATE TABLE`. See
  [Time zones, TIMESTAMPTZ, TIME and intervals](#time-zones-timestamptz-time-and-intervals)
  for zone semantics and the accepted deviations:
  `date_trunc(unit, plain_timestamp, zone)` validates the zone but
  otherwise ignores it, `localtime` maps to UTC with its lowercase
  name preserved (no host tzdata by design), `timezone(zone, time)`
  returns the time-of-day unchanged, `TIMETZ`
  is refused outright (see above), and inserting a `TIMESTAMPTZ` value into a
  plain `TIMESTAMP` column stores the instant nanoseconds unchanged on
  some paths instead of converting to the session wall reading.

 - **DATE arithmetic and casts (PostgreSQL semantics):** `DATE` is a distinct
   SQL type whose stored bytes are the same UTC-midnight nanoseconds used by
   a `TIMESTAMP` at midnight — no on-disk value changes meaning. `DATE '…'`
   and `CAST(x AS DATE)` / `x::date` return a `date` (OID 1082, text
   `YYYY-MM-DD`, binary 4-byte days since 2000-01-01); casting a timestamp to
   date drops its time of day, and casting a date to timestamp restores
   midnight. `date + integer`, `integer + date` and `date - integer` add or
   subtract whole calendar days and return `date`; `date - date` returns
   `integer` days (so `DATE '2024-01-10' - DATE '2024-01-01'` is `9`). Dates
   compare, group, order, join and prune day partitions by midnight, and
   work with `BETWEEN`, `IN`, `MIN`/`MAX` and `COUNT`/`GROUP BY` on both
   in-memory and on-disk tables, including NULLs, empty input, sealed data
   and deleted/updated rows. NULL propagation follows PostgreSQL.
   PostgreSQL has no `timestamp + integer` / `timestamp - integer` operator:
   these are now **refused** with SQLSTATE `42883` (`operator does not
   exist`) instead of silently adding integer nanoseconds. Other undefined
   combinations (`date * n`, `date / n`, `date + timestamp`, `date - float`,
   …) are likewise refused with `42883`. `timestamp ± interval` remains
   supported and is unchanged. See `tests/date_arithmetic.rs`.
- **COPY deviations:** `ENCODING` accepts only `UTF8`/`SQLASCII`, `HEADER MATCH` only for `COPY FROM`,
  `FORCE_NULL`/`FORCE_NOT_NULL` and other options unsupported. A zero-row
  `COPY TO` still emits header/binary framing and reports `COPY 0`.
- **Statement timeout / cancel are cooperative** (SQLSTATE `57014`):
  checked at chunk granularity, so a very long uninterruptible segment
  finishes first; a write already past its log/propose point always
  applies in full. Defaults `--max-connections 100` (excess gets
  `53300`), `--max-message-bytes 16777216`.
- **Disk full / quota exceeded** (`ENOSPC`/`EDQUOT` on a write or fsync)
  is reported to the client as SQLSTATE `53100` (`disk_full`), as in
  PostgreSQL; the connection stays usable and the statement fails
  without a partial result.
- **`esuyo_result_memory_limit` / `--result-memory-limit-bytes` rejects,
  does not bound memory.** Default `0` (off). When enabled, a query
  that *must* materialise its result (e.g. `ORDER BY`, `GROUP BY`,
  a derived table) is rejected with SQLSTATE `53200` if the finished
  result exceeds the limit. The check happens **after** the result is
  built, so it saves no memory and only turns some queries that would
  otherwise work into errors; simple single-table `SELECT`s over disk
  tables (and `COPY ... TO STDOUT`) stream in bounded memory regardless.
  Per-session override: `SET esuyo_result_memory_limit = '64mb'`.
- **`esuyo_query_memory_limit` is capped by the operator limit for
  ordinary roles.** The server flag `--query-memory-limit-bytes`
  (default: min(1/8 of physical memory, 4 GiB); `0` = no limit) bounds
  per-statement materialisation while a query is built (SQLSTATE
  `53200`). A superuser session may raise or disable (`0`) that budget
  per session with `SET esuyo_query_memory_limit`. Any other role may
  only set a smaller positive value, or `RESET` /
  `SET ... TO DEFAULT` back to the operator value; a larger value or
  `0` fails with SQLSTATE `42501`
  (`permission denied to set parameter "esuyo_query_memory_limit"`),
  including via `SET LOCAL`, `set_config(...)` and `ALTER ROLE ... SET`.
  `ALTER ROLE ... SET esuyo_query_memory_limit = ...` (likewise
  `esuyo_result_memory_limit` and `esuyo_timestamp_precision`) is stored
  per role and takes effect at the role's next login, like other
  per-role settings; `ALTER ROLE ... RESET <name>` removes it again.
  An invalid value is refused (`22023`) instead of being stored.
  A larger value in the startup-packet `options` is not an error: it is
  dropped and the session runs under the login role's stored value
  when one exists, otherwise under the operator limit — the same
  answer on a direct connection and through the gateway, including
  after a `set_config(...)` raise. The same rule applies to
  `esuyo_result_memory_limit` when the operator sets
  `--result-memory-limit-bytes` to a positive value. When the
  operator limit is `0` (no limit set), any session value is allowed.
- **Sequence calls with a `FROM` clause are refused** (`0A000`): a call
  is resolved once per call site before planning, so `SELECT nextval('s')
  FROM t` and `INSERT ... SELECT ... FROM t` cannot allocate per row;
  `currval` (which does not allocate) is allowed. See
  [Sequence functions](#sequence-functions-nextval-currval-setval).
- **Catalogs are virtual stubs.** `pg_class`, `information_schema`,
  `pg_settings` etc. are generated views over the engine catalog;
  `pg_proc` and some psql describe shapes are best-effort, while
  declared constraints, indexes, defaults and generated columns are
  reported through `pg_constraint`, `pg_index`, `pg_attrdef`,
  `pg_attribute` and `information_schema`. The client-introspection
  views `information_schema.table_constraints`, `key_column_usage`,
  `constraint_column_usage`, `referential_constraints`, `views` and
  `pg_stat_activity` contain real rows for declared metadata, user
  views and live sessions (and no rows where nothing is declared). See
  [`docs/PROTOCOL.md`](PROTOCOL.md#catalog-stubs) before scripting
  against catalog output.
- **Ordering:** without `ORDER BY`, row order is unspecified (storage
  order, clustered order after sealing, …); float aggregate results
  can differ in the last bit between layouts. One writer per data
  directory: `esuyo-server` refuses to start on a locked directory.
- **Replication/Raft specifics:** protocol v5 is a stop-all upgrade
  (no rolling compatibility) — likewise, once the role catalog has
  been used, WAL kind 33 records appear and older binaries fail to
  apply them, so upgrade every node before creating the first role
  (see [Users, roles and privileges](#users-roles-and-privileges));
  without a cluster secret the replication/Raft listener refuses to
  start unless the explicit `--repl-insecure-loopback` flag is passed
  (loopback-only, corruption detection only, mutating admin ops still
  refused). Manual mode
  has no automatic failover. Raft (openraft 0.9.26) has no pre-vote and
  no check-quorum step-down — a partitioned ex-leader stays "leader"
  in its own view but never acks (see
  [`docs/RAFT.md`](RAFT.md#known-gaps)); both are safe, both are worth
  knowing before you page anyone.

### Numeric and serial deviations from PostgreSQL

The integer/numeric families follow PostgreSQL's visible semantics except
for the following deliberate, documented deviations (the consolidated list
are listed in the table below. Most are already described in
[Integer, numeric and serial types](#integer-numeric-and-serial-types) and
[Sequence functions](#sequence-functions-nextval-currval-setval); they are
collected here so an application porting from PostgreSQL can see them in
one place.

| # | Deviation | Consequence |
|---|---|---|
| 1 | A signed integer type's minimum (`-32768`, `-2147483648`, `i64::MIN`) is the on-disk NULL sentinel | Writing it fails with `22003`; reading such a byte pattern yields NULL |
| 2 | Float `NaN` stored to a column becomes the NULL sentinel (and `NOT NULL` rejects it with `23502`) | PG keeps `NaN` as a value with its own ordering; `±Infinity` is preserved here |
| 3 | `NUMERIC(p,s)` with `p > 38` and unconstrained `numeric` columns | **Supported** (variable offset/blob tier); there is no `0A000` rejection |
| 4 | `sum(real)` accumulates in `f64` and rounds at finalize | Last-bit differences from PG's float4 accumulation |
| 5 | `stddev`/`variance` over `numeric` compute in `f64`, return `double precision` | PG returns exact `numeric` |
| 6 | Serial sequences reserve blocks of 1024 and fsync `<data-root>/.seq` per reserve | Larger gaps than PG's default per-session cache on crash/restart; no `CACHE`/`INCREMENT` DDL, no gapless mode; `ADD COLUMN … SERIAL` unsupported |
| 7 | `TINYINT`/`MEDIUMINT`/`HUGEINT` accepted as `bigint`; `UNSIGNED` stripped | Imported DDL keeps working; PG rejects these spellings |
| 8 | `bigint`-vs-`double` comparison follows the engine's exact total order | Can differ from PG's lossy convert-to-float8 above 2^53 |
| 9 | Variable-tier NULL is a zero-length offset span, not a `u64::MAX` / kind-0 sentinel | Unambiguous because no value encodes to zero bytes; torn/corrupt offsets are hard errors |
| 10 | `WITH RECURSIVE` (`UNION`/`UNION ALL` of non-recursive then recursive terms) is supported; `SEARCH`/`CYCLE` clauses are refused with a parse error | Recursion is materialised iteratively — 100,000 iterations and 10,000,000 accumulated rows by default (override with `ESUYO_MAX_RECURSIVE_ITERATIONS`), exceeding either fails with `54001`. In particular an infinite recursion under an outer `LIMIT` errors instead of returning the limited prefix, where PostgreSQL streams lazily |
| 11 | Row order where PostgreSQL leaves it unspecified may differ | `string_agg`/`array_agg` without `ORDER BY`, `GROUP BY` output order, `GROUPING SETS`/`ROLLUP` row order and ties under `ORDER BY` follow storage order here; add an explicit `ORDER BY` for portable output |
| 12 | `stddev`/`variance` families return `double precision` for integer and numeric inputs alike | PG returns exact `numeric` for integer/numeric arguments (see also #5) |
| 13 | Table columns declared `TEXT` report the `varchar` OID (1043) on the wire | `TEXT`/`VARCHAR`/`SYMBOL` share one dictionary-encoded storage type; plain text *expressions* (literals, `lower`, `concat`, `to_char`, …) correctly report `text` (25) |
| 14 | `upper`/`lower` apply Unicode case mapping regardless of database locale | Under a C-locale PostgreSQL, non-ASCII letters stay unchanged (`'café'` → `'CAFé'`); here they fold (`'CAFÉ'`) |
| 15 | `date ± interval` is a `timestamp` bounded by the nanosecond timestamp range (1678–2262) | Intervals pushing a date outside that range error instead of producing a wider-range timestamp |
| 16 | Textual `'NaN'`/`'Infinity'` float input: `Infinity` is preserved, `NaN` becomes NULL on storage | Same kdb+ NULL-sentinel semantics as #2; cast results computed in-flight still render as `NaN` |
| 17 | `NaN` is exempt from UNIQUE enforcement on float columns | `NaN` is the storage NULL sentinel (#2), and NULLs are exempt (NULLS DISTINCT); two `NaN` inserts both succeed where PostgreSQL raises `23505` on the second |
| 18 | The all-zero (nil) UUID is rejected at ingest | "uuid all-zero value is reserved for NULL"; PostgreSQL accepts the first nil UUID and rejects only the duplicate, so that exemption path is unreachable here |

The fixed-tier scan path (§9.3) compares and sums same-scale
`NUMERIC(p,s)` coefficients directly (`examples/n8_bench.rs` measures this
against `bigint`); cross-scale and variable-tier work materialises an exact
`Decimal` and is slower.

## Where to go next

- [`README.md`](../README.md) — overview, SQL inventory, on-disk layout,
  library use.
- [`docs/PROTOCOL.md`](PROTOCOL.md) — wire protocol, flags, type
  mapping, catalog stubs, verified psql meta-command coverage.
- [`docs/CLUSTERING.md`](CLUSTERING.md) — `CLUSTER BY`, sealing,
  parted partitions.
- [`docs/REPLICATION.md`](REPLICATION.md) · [`docs/RAFT.md`](RAFT.md) ·
  [`docs/GATEWAY.md`](GATEWAY.md) — clusters, gateway routing and
  consistency modes.
- [`docs/OPERATIONS.md`](OPERATIONS.md) — health/metrics endpoints and
  the backup runbook.
