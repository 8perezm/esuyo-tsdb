# Loading your own CSV: traps and limits

This page collects what to watch for when loading your own CSV data with
`COPY` or with `scripts/load_csv.py`. It is the user-facing summary of
behaviour you will otherwise only discover mid-load. For the step-by-step
load path see [GETTING-STARTED.md](GETTING-STARTED.md); for transaction and
backup behaviour see [SAFE-USE.md](SAFE-USE.md) and
[OPERATIONS.md](OPERATIONS.md).

## COPY traps

- **CSV defaults need both options.** The CSV defaults
  (`delimiter = ','`, `null_str = ''`) apply only when *neither* option is
  given. Setting `NULL` alone leaves the default TAB delimiter, so every
  comma-separated row becomes one field and the error names an unrelated
  column. Always spell out
  `COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', NULL '')` (the loader
  does this for you).
- **One bad row discards the whole load, without a line number.** COPY is
  all-or-nothing, and a type error is reported at `CopyDone` with no row
  index or column context. Validate the file first (the loader does, with
  physical line numbers) and never start a COPY if any row is bad.
- **Server-side COPY file paths are off by default.** `COPY t FROM '/path/file.csv'`
  is refused with `42501` unless the server is started with `--copy-dir`
  and the session is a superuser (an `INSERT`/`SELECT` grant alone never
  reaches a server file); stream the file from the client (`\copy` or
  `cur.copy()`), in bounded chunks, or enable the copy dir (see the user
  guide's COPY section).
- **`HEADER match` needs an explicit column list.** Without one, header
  names are compared positionally and the error is
  `column name mismatch in header line field N`.

## Values that do not survive unchanged

- **Timestamps are truncated to microseconds over the wire.**
  `2026-12-11 10:00:00.123456789` comes back as `...00.123456`. Epoch
  nanoseconds are not accepted as timestamp literals; convert client-side
  and choose a precision (the loader rejects fractional digits past the
  6th place rather than losing them silently).
- **Naive timestamps carry no zone.** Only `TIMESTAMP` exists (there is no
  `TIMESTAMPTZ`). An aware input such as `2026-12-11T10:00:00+01:00` is
  normalised to UTC on insert; a naive input is stored verbatim. Decide the
  zone convention for your data explicitly; the loader warns and, by
  default, rejects values with `Z`/offset.
- **Constrained `NUMERIC(p,s)` rounds silently.** `1.005` into
  `NUMERIC(10,2)` becomes `1.01`. Prefer unconstrained `NUMERIC` (the
  loader infers it) when exact digits matter.
- **Text holds `\n` and `\r`.** `SYMBOL`/`VARCHAR`/`TEXT` store embedded
  newlines and carriage returns verbatim (including quoted CSV fields);
  only a NUL byte is rejected (`22023`), as in PostgreSQL. Text-format
  `COPY` escapes tabs, newlines, carriage returns and the other
  PostgreSQL letter escapes (`\b \f \n \r \t \v \\`), plus the delimiter
  itself, so a `COPY TO` dump re-imports byte-identically here and in
  PostgreSQL; on input, `\xHH` and octal escapes are also accepted, and
  a backslash before any other character (including the delimiter)
  yields that character. Note that every
  distinct text value joins the shared dictionary, so a column of unique
  multi-line log entries grows that dictionary by one entry per distinct
  value.
- **The minimum BIGINT/TIMESTAMP value is reserved.** The minimum `i64`
  (and minimum `TIMESTAMP`) value is the NULL sentinel, so that exact value
  fails with `22003 integer overflow: bigint out of range`.

## Inference traps

- **Type inference can change meaning.** A column of mostly numbers plus
  one bad value can be inferred as `SYMBOL`/`TEXT`, so the bad value loads
  as a legitimate symbol with no error. Pin the schema with `--ddl` when
  the types matter; the loader lets a strong type win at 80% of sampled
  values and reports the stragglers as bad rows.

## Query surprises on loaded data

- **`FILL` bucket ranges are not bounded by `WHERE`.** `SAMPLE BY ... FILL`
  can generate buckets between a key's first and last observed bucket even
  when a filter selects fewer rows. Verify FILL row counts rather than
  assuming the filter bounds the buckets.
- **Aggregate result types:** `sum(bigint)` returns an exact `numeric`
  (Python `Decimal`, not `int`); `DOUBLE` aggregates can drift in the last
  bits (e.g. `109.00000000000003`) where `NUMERIC` inputs stay exact.

## What works cleanly

Unsorted timestamps load correctly into daily partitions; BOM
(`utf-8-sig`), CRLF, quoted commas, quotes escaped with `ESCAPE`
(doubled only when `ESCAPE` equals `QUOTE`, the default) and
`HEADER true` all work; the explicit-column-list COPY form is
reliable; and COPY is genuinely atomic — a bad row leaves zero rows loaded.
