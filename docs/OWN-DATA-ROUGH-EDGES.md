# Rough edges found while making "load my own CSV" work

Ordered by how badly a new user would be hurt. All observations are from
real runs of the built `esuyo-server` on 2026-12-15 with psycopg 3.3.10;
no server source code was changed. "Mitigation" is what
`scripts/load_csv.py` does about it. Items #14–#16 were found while verifying
the 10M-row example in `examples/` on the same tree; they are product bugs,
not loader mitigations.

## 1. `COPY ... WITH (FORMAT csv, NULL 'x')` silently changes the delimiter to TAB

The CSV defaults (`delimiter = ','`, `null_str = ''`) are applied only when
*neither* option was given. Setting `NULL` alone leaves the default TAB
delimiter, so every comma-separated row is one field:

```text
null_str = 'NULL'           -> ERROR: missing data for column "s"
delimiter = ',' only        -> null string is still '\N': '' becomes empty string, "NULL" fails numeric parse
delimiter = ',' + NULL 'NULL' -> works
```

The error names an unrelated column and gives no hint that the delimiter is
wrong. The documented-looking `NULL 'NULL'` example therefore fails on a
normal CSV. **Mitigation:** the loader always emits
`WITH (FORMAT csv, DELIMITER ',', NULL '')`, and normalises every NULL
spelling to an unquoted empty field while quoting all real values.

## 2. A bad COPY row has no line number, and one bad row discards the whole load

The server reports `type error: invalid double literal: "not-a-number"` at
CopyDone — no row index, no line number, no column context. COPY is
all-or-nothing, so a single bad row in a million-row file leaves zero rows
and no location to look at. Errors are stashed until CopyDone to keep the
client stream in sync, which is why they are late and context-free.
**Mitigation:** the loader validates the whole file first (streaming, with
physical line numbers from `csv.reader.line_num`), prints every bad row with
`line N: column "x": ...`, and never starts a COPY if any row is bad.

## 3. Timestamps are silently truncated to microseconds over the wire

`2026-12-11 10:00:00.123456789` is accepted and returned by psycopg as
`10:00:00.123456` — 3 digits of precision vanish with no warning. Epoch
nanoseconds are not accepted as timestamp literals at all
(`invalid timestamp literal: "1765442400"`), so a client that converts them
must choose a precision. **Mitigation:** the loader rejects any fractional
second with non-zero digits past the 6th, and rejects epoch-ns values not
divisible by 1000; epoch s/ms/us/ns are converted client-side to a timestamp
literal.

## 4. There is no `TIMESTAMPTZ`, and naive timestamps carry no zone at all

Only `TIMESTAMP` exists. An aware input (`2026-12-11T10:00:00+01:00`) is
silently normalised to `09:00:00` UTC on insert; a naive input is stored
verbatim with no marker of what zone the owner meant. A CSV that mixes the
two therefore has no faithful representation, and nothing warns about it.
**Mitigation:** the loader prints "naive timestamps are stored as written
(UTC wall clock); no zone is assumed or converted", and by default rejects
any value with `Z`/offset; `--tz convert-utc` or `--tz z-utc` is an explicit
opt-in.

## 5. Constrained `NUMERIC(p,s)` rounds silently

`1.005` into `NUMERIC(10,2)` becomes `1.01` (assignment rounds half away
from zero). A DDL override that looks harmless can quietly change every
decimal. Inference from a sample can also pick a too-small scale.
**Mitigation:** the loader infers unconstrained `NUMERIC` and writes the
exact decimal digits (expanding exponent notation with `Decimal.format('f')`).

## 6. SYMBOL / VARCHAR / TEXT reject `\n` and `\r`

A quoted CSV field containing an embedded newline parses correctly, then
fails at insert with `22023 invalid symbol: "line1\nline2"`. There is no
text column in the engine that can hold it — all three spellings are
dictionary-encoded. **Mitigation:** the loader detects newline/CR in a text
field during validation and reports it as a bad row with a line number; it
does not strip or replace the character.

## 7. The minimum BIGINT value is a NULL sentinel and is rejected

`-9223372036854775808` is a valid `i64` but the server uses it as the NULL
sentinel, so COPY fails with `22003 integer overflow: bigint out of range`.
The same applies to the minimum `TIMESTAMP`. The error does not explain that
it is a sentinel collision. **Mitigation:** the loader rejects that exact
value up front with a clear message.

## 8. "Repeated strings" inference can swallow a bad numeric row

A column of 5 numbers plus `not-a-number` is inferred as `SYMBOL`/`TEXT`
instead of `NUMERIC`, so the bad value loads as a legitimate symbol and no
error is raised. A user asking for "infer column types" may not notice the
type changed. **Mitigation:** a strong type wins at 80% of sampled values;
the stragglers become reported bad rows. `--ddl` remains available for a
trusted override.

## 9. Transactions are advisory; only COPY is atomic

`ROLLBACK` does not undo writes (it emits a WARNING), and
`SAVEPOINT`/`RELEASE`/`ROLLBACK TO` are no-ops. A Python client using the
usual `with conn.transaction():` pattern will not get PostgreSQL semantics.
**Mitigation:** the loader relies only on COPY's documented all-or-nothing
behaviour and uses `autocommit=True`; it does not wrap the load in a
transaction.

## 10. Backup is offline and its destinations must not exist

`admin backup` refuses a running data directory (lock), and `backup`/
`restore` require a missing or empty destination/target. There is no online
file-copy backup. This is safe but surprising when you just want a copy
while the server is up. The checksums are good: `BACKUP files=36 bytes=3133`,
`VERIFY files=36 bytes=3133`, `RESTORE files=36 bytes=3133`.

## 11. No server-side COPY file paths

`COPY t FROM '/path/file.csv'` is `0A000`; the file must be streamed from
the client (`\copy` or `cur.copy()`). This is easy to trip over when moving
from a PostgreSQL habit. **Mitigation:** the loader always streams via
`cur.copy()` in bounded chunks.

## 12. Aggregate result types and float drift differ from intuition

`sum(bigint)` comes back as Python `Decimal`, not `int` (exact numeric sum).
A window join over `DOUBLE` quotes printed `109.00000000000003` where the
naive answer is `109` — the sliding-window kernel accumulates in floats.
With `NUMERIC` inputs the same query was exact. Worth knowing before you
compare results to a spreadsheet.

## 13. Small CLI/wire surprises

* `--help` is complete but the CSV default interaction in #1 is not called
  out anywhere in the user guide's COPY examples.
* `HEADER match` works but only with an explicit column list; without one
  the header names are compared positionally and the error is
  `column name mismatch in header line field N`.
* Port `5432` was already occupied on the shared node, and a failed bind is
  reported only in `server.log` (`Address already in use`) while the process
  exits — the client sees "connection refused" with no cause.
* Starting a background server from `ssh host 'cmd &'` keeps the ssh session
  open unless stdin/stdout/stderr are all redirected; use
  `nohup ... > log 2>&1 < /dev/null &`.

## 14. `LATEST ON` returns NULL for projected NUMERIC columns

Minimal repro (verified on 2026-12-15 with `scripts/load_csv.py` output and a
manually created table):

```sql
CREATE TABLE p (ts TIMESTAMP, sym SYMBOL, px NUMERIC, qty BIGINT);
INSERT INTO p VALUES ('2026-12-11 09:30:00','AAPL',100.0,10),
                     ('2026-12-11 10:00:00','AAPL',110.0,20);
SELECT sym, ts, px, qty FROM p LATEST ON ts PARTITION BY sym;
-- -> ('AAPL', 2026-12-11 10:00:00, NULL, 20)   <-- px should be 110
SELECT sym, ts, px, qty FROM p ORDER BY ts DESC LIMIT 1;
-- -> ('AAPL', 2026-12-11 10:00:00, 110, 20)    <-- data is present
```

The same query with `px DOUBLE` returns the correct price. This hits the
default CSV loader directly because it infers decimal prices as unconstrained
`NUMERIC`, so the recommended "last trade by symbol" query silently loses the
price. **Mitigation:** declare tick prices as `DOUBLE` (`--ddl` or
`examples/load_ticks.py`), or re-query the winning `(sym, ts)` rows.

## 15. `PRIMARY KEY` + `CLUSTER BY` on one table hangs on INSERT and wedges the server

Minimal repro (clean data directory, release build):

```sql
CREATE TABLE kc (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG,
                 PRIMARY KEY (sym, ts)) CLUSTER BY (sym);
INSERT INTO kc VALUES ('2026-01-05 09:30:00','AAPL',100.0,10);
-- client hangs; no response after 12 s
```

`CREATE TABLE` succeeds, the first `INSERT` never returns, and subsequent DDL
(including `CREATE TABLE` on unrelated tables) also hangs until the server is
restarted. Killing the client does not release the lock. A keyed table
**without** `CLUSTER BY` accepts `INSERT ... ON CONFLICT (sym, ts) DO UPDATE`
normally; a `CLUSTER BY` table **without** a key accepts `INSERT`, `SEAL` and
`COMPRESS` normally. **Mitigation:** choose one of the two layouts; restart the
server to clear the stuck state.

## 16. `FILL` bucket range interacts oddly with `WHERE`

On the 10-day generated dataset, this query returned 3,376 rows (422 buckets
per symbol) although the `WHERE` selects roughly five days and a 15-minute
bucket grid would suggest far fewer:

```sql
SELECT ts, sym, avg(px), count(*)
FROM trades WHERE ts < '2026-01-10' SAMPLE BY 15m FILL(NULL)
ORDER BY ts, sym;
```

README states FILL generates buckets between a key's first and last observed
bucket; the interaction with a filter is not documented and may use a wider
range than the filtered rows. Treat FILL row counts as data-dependent and
verify them rather than assuming the filter bounds the buckets.

## What worked cleanly

Unsorted timestamps load correctly into daily partitions; BOM (`utf-8-sig`),
CRLF, quoted commas, doubled quotes and `HEADER true` all work; the
explicit-column-list COPY form is reliable; COPY is genuinely atomic (a bad
row left zero rows in `SELECT count(*)`); backup/restore verify sizes and
CRC32C; and the ten query shapes (VWAP, SAMPLE BY including FILL, LATEST ON,
ASOF JOIN, WINDOW JOIN) all ran — with the `LATEST ON` projection caveat in
#14. The 10M-row example also confirmed `SEAL`/`COMPRESS` on a plain
`CLUSTER BY` table and targeted keyed upserts.
