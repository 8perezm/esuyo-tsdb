#!/usr/bin/env python3
"""Load a CSV (optionally .gz) into esuyo-tsdb with psycopg 3 only.

Design rules (see <https://esuyo.com/tsdb/docs/quick-start/> and <https://esuyo.com/tsdb/docs/write/copy/>):

* No silent value changes.  Integers are BIGINT, decimals are unconstrained
  NUMERIC (no rounding), and a fractional timestamp with non-zero digits
  past microsecond precision is a hard error -- the PG wire format only
  carries microseconds.  Naive timestamps are stored exactly as written
  (UTC wall clock); an explicit offset/Z is refused unless --tz convert-utc
  is given, so a time zone is never guessed.
* COPY is used once, with an explicit column list and BOTH DELIMITER and
  NULL spelled out.  (The server only applies its CSV defaults when neither
  option is present; setting NULL alone silently leaves TAB as delimiter.)
* The file is read twice, never held in memory: pass 1 validates/canonicalises
  to an unlinked temp spool and reports every bad row with its physical line
  number; pass 2 streams the spool into one atomic COPY.  A bad row means
  nothing is loaded, matching the server's all-or-nothing COPY.

Usage:
    python3 scripts/load_csv.py trades.csv --table trades --yes
    python3 scripts/load_csv.py quotes.csv.gz --ddl "CREATE TABLE ..."
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import os
import re
import sys
import tempfile
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Optional

import psycopg
from psycopg import sql

DEFAULT_NULL_SPELLINGS = ("", "NULL", "null", "Null", "\\N", "NA", "N/A", "NaN", "nan")
INT_RE = re.compile(r"^[+-]?\d+$")
DEC_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
EPOCH_RE = re.compile(r"^[+-]?\d{10,19}$")
TS_RE = re.compile(
    r"^(\d{4})[-/](\d{2})[-/](\d{2})"
    r"(?:[ T](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?"
    r"(Z|[+-]\d{2}:?\d{2})?$"
)
TIME_NAMES = ("ts", "time", "timestamp", "date", "epoch", "datetime", "when", "at")
I64_MIN, I64_MAX = -(2**63), 2**63 - 1


class BadValue(Exception):
    """A cell cannot be represented without changing its meaning."""


# --------------------------------------------------------------------------
# type inference
# --------------------------------------------------------------------------

def is_null(value: str, spellings: tuple[str, ...]) -> bool:
    return value in spellings


def epoch_unit_from_sample(values: list[str]) -> Optional[str]:
    """Return s/ms/us/ns only when every sampled value has one consistent length."""
    if not values or not all(EPOCH_RE.fullmatch(v.lstrip("+-")) for v in values):
        return None
    lengths = {len(v.lstrip("+-")) for v in values}
    if len(lengths) != 1:
        return None
    n = lengths.pop()
    return {10: "s", 13: "ms", 16: "us", 19: "ns"}.get(n)


def looks_like_time_column(name: str) -> bool:
    n = name.strip().strip('"').lower()
    return any(tok in n for tok in TIME_NAMES)


def infer_type(name: str, values: list[str], spellings: tuple[str, ...],
               forced_epoch: Optional[str], forced_time: bool) -> str:
    """Infer one of BOOLEAN/BIGINT/NUMERIC/TIMESTAMP/SYMBOL/TEXT."""
    vals = [v for v in values if not is_null(v, spellings)]
    if not vals:
        return "TIMESTAMP" if forced_time else "TEXT"
    epoch = forced_epoch or (epoch_unit_from_sample(vals) if forced_time else None)
    if epoch:
        return "TIMESTAMP"
    stripped = [v.strip() for v in vals]
    # A strong type wins when >=80% of sampled values fit it; the stragglers
    # become bad rows with line numbers instead of silently widening the type.
    def majority(pred) -> bool:
        return sum(1 for v in stripped if pred(v)) >= 0.8 * len(stripped)

    if majority(lambda v: v.lower() in ("true", "false")):
        return "BOOLEAN"
    if majority(lambda v: bool(INT_RE.fullmatch(v))):
        return "BIGINT"
    if majority(lambda v: bool(DEC_RE.fullmatch(v))):
        return "NUMERIC"
    if majority(lambda v: bool(TS_RE.fullmatch(v))):
        return "TIMESTAMP"
    # Repeated strings get the dictionary-encoded type; everything else TEXT.
    distinct = set(vals)
    if len(distinct) <= max(4, int(0.25 * len(vals))) and len(distinct) <= 5000:
        return "SYMBOL"
    return "TEXT"


# --------------------------------------------------------------------------
# canonicalisation (the value-preserving core)
# --------------------------------------------------------------------------

def canonical_timestamp(value: str, epoch_unit: Optional[str], tz_policy: str) -> str:
    s = value.strip()
    if epoch_unit:
        if not re.fullmatch(r"[+-]?\d+", s):
            raise BadValue(f"not an epoch integer: {value!r}")
        n = int(s)
        if epoch_unit == "s":
            micros = n * 1_000_000
        elif epoch_unit == "ms":
            micros = n * 1000
        elif epoch_unit == "us":
            micros = n
        else:  # ns
            if n % 1000:
                raise BadValue(
                    f"epoch nanoseconds {value!r} have sub-microsecond precision; "
                    "the PostgreSQL wire cannot carry it (refusing to round)"
                )
            micros = n // 1000
        try:
            d = dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=micros)
        except (OverflowError, ValueError) as exc:
            raise BadValue(f"epoch out of range: {value!r} ({exc})") from None
        return _fmt_ts(d)

    m = TS_RE.fullmatch(s)
    if not m:
        raise BadValue(f"not a recognised timestamp: {value!r}")
    y, mo, day, hh, mi, sec, frac, zone = m.groups()
    try:
        d = dt.datetime(int(y), int(mo), int(day), int(hh or 0), int(mi or 0),
                        int(sec or 0))
    except ValueError as exc:
        raise BadValue(f"invalid date/time {value!r}: {exc}") from None
    if frac:
        if len(frac) > 6 and any(c != "0" for c in frac[6:]):
            raise BadValue(
                f"timestamp {value!r} has precision beyond microseconds; "
                "refusing to truncate"
            )
        d = d.replace(microsecond=int((frac + "000000")[:6]))
    if zone:
        if tz_policy == "reject":
            raise BadValue(
                f"timestamp {value!r} carries a time zone; pass --tz convert-utc "
                "to convert to UTC, or --tz z-utc to accept UTC only"
            )
        if zone == "Z":
            offset = 0
        else:
            z = zone.replace(":", "")
            sign = 1 if z[0] == "+" else -1
            offset = sign * (int(z[1:3]) * 60 + int(z[3:5]))
        if tz_policy == "z-utc" and offset != 0:
            raise BadValue(f"timestamp {value!r} is not UTC (--tz z-utc)")
        d = d - dt.timedelta(minutes=offset)
    return _fmt_ts(d)


def _fmt_ts(d: dt.datetime) -> str:
    base = d.strftime("%Y-%m-%d %H:%M:%S")
    return f"{base}.{d.microsecond:06d}" if d.microsecond else base


def canonical_cell(value: str, coltype: str, name: str, spellings: tuple[str, ...],
                   epoch_unit: Optional[str], tz_policy: str) -> Optional[str]:
    if is_null(value, spellings):
        return None
    if coltype == "BOOLEAN":
        v = value.strip().lower()
        if v not in ("true", "false"):
            raise BadValue(f"invalid boolean {value!r}")
        return "true" if v == "true" else "false"
    if coltype == "BIGINT":
        v = value.strip()
        if not INT_RE.fullmatch(v):
            raise BadValue(f"invalid integer {value!r}")
        n = int(v)
        if n == I64_MIN:
            raise BadValue(f"integer {value!r} is the server's BIGINT NULL sentinel")
        if n < I64_MIN or n > I64_MAX:
            raise BadValue(f"integer {value!r} is out of bigint range")
        return str(n)
    if coltype == "NUMERIC":
        v = value.strip()
        if not DEC_RE.fullmatch(v):
            raise BadValue(f"invalid decimal {value!r}")
        try:
            return format(Decimal(v), "f")  # exact, exponent expanded, no rounding
        except InvalidOperation:
            raise BadValue(f"invalid decimal {value!r}") from None
    if coltype == "TIMESTAMP":
        return canonical_timestamp(value, epoch_unit, tz_policy)
    # SYMBOL/VARCHAR/TEXT are dictionary-encoded (disk format v5); the
    # server stores \n and \r verbatim and refuses only NUL, like PostgreSQL.
    if "\x00" in value:
        raise BadValue(
            "text contains a NUL byte; character columns reject it "
            "(no value is rewritten)"
        )
    return value  # SYMBOL / TEXT: byte-for-byte as parsed by the CSV reader


def encode_row(cells: Iterable[Optional[str]]) -> str:
    """Canonical CSV line: NULL = empty unquoted field; every value quoted.

    Quoting every non-NULL field keeps an empty string distinct from NULL and
    makes a literal '\\N' (or any NULL-like text) survive as a real value.
    """
    out = []
    for c in cells:
        out.append("" if c is None else '"' + c.replace('"', '""') + '"')
    return ",".join(out) + "\n"


# --------------------------------------------------------------------------
# file I/O and validation
# --------------------------------------------------------------------------

def open_text(path: str, encoding: str):
    if path.lower().endswith(".gz"):
        return gzip.open(path, "rt", encoding=encoding, newline="")
    return open(path, "rt", encoding=encoding, newline="")


def read_sample(path: str, delimiter: str, quote: str, spellings: tuple[str, ...],
                nrows: int):
    with open_text(path, "utf-8-sig") as fh:
        rdr = csv.reader(fh, delimiter=delimiter, quotechar=quote)
        try:
            header = next(rdr)
        except StopIteration:
            raise SystemExit("ERROR: empty CSV (no header row)") from None
        sample = []
        for _ in range(nrows):
            try:
                sample.append(next(rdr))
            except StopIteration:
                break
    return header, sample


def validate_and_spool(path: str, header: list[str], types: dict[str, str],
                       epoch_units: dict[str, str], spellings: tuple[str, ...],
                       delimiter: str, quote: str, tz_policy: str,
                       max_bad: int, spool):
    bad: list[str] = []
    bad_count = 0
    rows = 0
    with open_text(path, "utf-8-sig") as fh:
        rdr = csv.reader(fh, delimiter=delimiter, quotechar=quote)
        next(rdr, None)  # header
        for row in rdr:
            line = rdr.line_num  # physical line number, including quoted newlines
            if len(row) != len(header):
                bad_count += 1
                if len(bad) < max_bad:
                    bad.append(f"line {line}: expected {len(header)} fields, got {len(row)}")
                continue
            cells: list[Optional[str]] = []
            row_ok = True
            for name, val in zip(header, row):
                typ = types[name]
                try:
                    cells.append(canonical_cell(val, typ, name, spellings,
                                                epoch_units.get(name), tz_policy))
                except BadValue as exc:
                    row_ok = False
                    bad_count += 1
                    if len(bad) < max_bad:
                        bad.append(f'line {line}: column "{name}": {exc}')
            if row_ok:
                spool.write(encode_row(cells))
                rows += 1
    return rows, bad, bad_count


# --------------------------------------------------------------------------
# DDL / CLI
# --------------------------------------------------------------------------

def ident(name: str) -> str:
    """Quote a SQL identifier without needing a connection context."""
    return '"' + name.replace('"', '""') + '"'


def make_ddl(table: str, header: list[str], types: dict[str, str], time_col: str) -> str:
    order = [time_col] + [c for c in header if c != time_col]
    cols = ",\n  ".join(f"{ident(c)} {types[c]}" for c in order)
    return f"CREATE TABLE {ident(table)} (\n  {cols}\n)"


def connect(args) -> psycopg.Connection:
    if args.dsn:
        return psycopg.connect(args.dsn, autocommit=True)
    return psycopg.connect(
        host=args.host, port=args.port, dbname=args.dbname, user=args.user,
        password=os.environ.get("PGPASSWORD", ""), autocommit=True,
    )


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("csv", help="CSV file, optionally .gz")
    p.add_argument("--table", help="target table (default: CSV file stem)")
    p.add_argument("--time-column", help="designated timestamp column (auto-detected if omitted)")
    p.add_argument("--ddl", help="override the inferred CREATE TABLE statement")
    p.add_argument("--ddl-file", help="read the CREATE TABLE override from a file")
    p.add_argument("--yes", action="store_true", help="do not prompt (prompts only on a TTY)")
    p.add_argument("--replace", action="store_true", help="DROP TABLE IF EXISTS first")
    p.add_argument("--dry-run", action="store_true", help="validate and print DDL; do not connect")
    p.add_argument("--null", action="append", dest="nulls", metavar="VALUE",
                   help="NULL spelling (repeatable; replaces the defaults)")
    p.add_argument("--tz", choices=("reject", "z-utc", "convert-utc"), default="reject",
                   help="policy for timestamps carrying an offset/Z (default: reject)")
    p.add_argument("--epoch-unit", choices=("s", "ms", "us", "ns"),
                   help="unit when the time column holds epoch numbers")
    p.add_argument("--delimiter", default=",", help="input delimiter (default: ,)")
    p.add_argument("--quote", default='"', help="input quote char (default: \")")
    p.add_argument("--sample-rows", type=int, default=10000, help="rows used for inference")
    p.add_argument("--max-bad-rows", type=int, default=100, help="bad rows printed")
    p.add_argument("--chunk-bytes", type=int, default=262144, help="COPY write chunk size")
    p.add_argument("--dsn", help="full libpq DSN (overrides --host/--port/...)")
    p.add_argument("--host", default=os.environ.get("PGHOST", "127.0.0.1"))
    p.add_argument("--port", default=os.environ.get("PGPORT", "5432"))
    p.add_argument("--dbname", default=os.environ.get("PGDATABASE", "esuyo"))
    p.add_argument("--user", default=os.environ.get("PGUSER", "esuyo"))
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    stem = os.path.basename(args.csv)
    for suffix in (".gz", ".csv"):
        if stem.lower().endswith(suffix):
            stem = stem[: -len(suffix)]
    table = args.table or stem
    spellings = tuple(args.nulls) if args.nulls else DEFAULT_NULL_SPELLINGS
    if args.ddl and args.ddl_file:
        raise SystemExit("ERROR: use either --ddl or --ddl-file, not both")
    if args.ddl_file:
        with open(args.ddl_file, "r", encoding="utf-8") as fh:
            override = fh.read().strip()
    else:
        override = args.ddl

    header, sample = read_sample(args.csv, args.delimiter, args.quote, spellings,
                                 args.sample_rows)
    if not header or any(not h for h in header) or len(set(header)) != len(header):
        raise SystemExit("ERROR: header must be present, non-empty and have unique names")

    col_sample = {name: [r[i] for r in sample if i < len(r)]
                  for i, name in enumerate(header)}
    time_col = args.time_column
    if time_col and time_col not in header:
        raise SystemExit(f"ERROR: --time-column {time_col!r} not in header {header}")
    if not time_col:
        candidates = [c for c in header if infer_type(
            c, col_sample[c], spellings, None,
            looks_like_time_column(c)) == "TIMESTAMP"]
        if not candidates:
            raise SystemExit(
                "ERROR: no timestamp column detected. Pass --time-column NAME "
                "(and --epoch-unit if it holds epoch numbers)."
            )
        time_col = candidates[0]
        if len(candidates) > 1:
            print(f"NOTICE: several timestamp columns; using {time_col!r} "
                  f"(candidates: {candidates}); override with --time-column",
                  file=sys.stderr)

    types: dict[str, str] = {}
    epoch_units: dict[str, str] = {}
    for name in header:
        forced_epoch = args.epoch_unit if (name == time_col and args.epoch_unit) else None
        forced_time = name == time_col
        typ = infer_type(name, col_sample[name], spellings, forced_epoch, forced_time)
        if name == time_col and typ != "TIMESTAMP":
            raise SystemExit(
                f"ERROR: time column {name!r} inferred as {typ}, not TIMESTAMP; "
                "fix the data or pass --epoch-unit"
            )
        types[name] = typ
        if typ == "TIMESTAMP" and (forced_epoch or epoch_unit_from_sample(
                [v for v in col_sample[name] if not is_null(v, spellings)])):
            epoch_units[name] = forced_epoch or epoch_unit_from_sample(
                [v for v in col_sample[name] if not is_null(v, spellings)])

    ddl = make_ddl(table, header, types, time_col)
    print("-- Inferred CREATE TABLE (override with --ddl/--ddl-file):")
    print(ddl + ";")
    if override:
        print("-- Using your --ddl override instead (trusted as written).")
        ddl = override
    elif sys.stdin.isatty() and not args.yes:
        print("Use this DDL? [Y/n/or paste a replacement CREATE TABLE] ", end="", flush=True)
        answer = sys.stdin.readline().strip()
        if answer.lower() == "n":
            raise SystemExit("aborted by user")
        if answer and answer.lower() not in ("y", "yes"):
            ddl = answer

    # Pass 1: validate everything before touching the database.
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="\n") as spool:
        rows, bad, bad_count = validate_and_spool(
            args.csv, header, types, epoch_units, spellings, args.delimiter,
            args.quote, args.tz, args.max_bad_rows, spool,
        )
        if bad_count:
            print(f"ERROR: {bad_count} bad row(s); nothing was loaded.", file=sys.stderr)
            for line in bad:
                print("  " + line, file=sys.stderr)
            if bad_count > len(bad):
                print(f"  ... and {bad_count - len(bad)} more", file=sys.stderr)
            return 2
        if args.dry_run:
            print(f"DRY RUN: {rows} row(s) valid; no connection made.")
            return 0

        print(f"NOTICE: naive timestamps are stored as written (UTC wall clock); "
              f"no zone is assumed or converted. Offset policy: {args.tz}.",
              file=sys.stderr)
        conn = connect(args)
        try:
            with conn.cursor() as cur:
                if args.replace:
                    cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
                        sql.Identifier(table)))
                cur.execute(ddl if ddl.rstrip().endswith(";") else ddl + ";")
                cols = sql.SQL(", ").join(sql.Identifier(c) for c in header)
                copy_sql = (
                    sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, "
                            "DELIMITER ',', NULL '')").format(
                                sql.Identifier(table), cols)
                )
                with cur.copy(copy_sql) as cp:
                    spool.seek(0)
                    while True:
                        chunk = spool.read(args.chunk_bytes)
                        if not chunk:
                            break
                        cp.write(chunk)
                cur.execute(sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(table)))
                loaded = cur.fetchone()[0]
                print(f"LOADED {loaded} row(s) into {table} "
                      f"(time column: {time_col}, {len(header)} columns).")
        finally:
            conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
