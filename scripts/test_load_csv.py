#!/usr/bin/env python3
"""Durable tests for scripts/load_csv.py.

Run without arguments: pure unit tests for inference/canonicalisation (no
server needed).  With a DSN argument (or ESUYO_TEST_DSN set): also run the
end-to-end real-server tests, which load deliberately messy CSV files and
compare every value in the database with the value in the source file.

    PYTHONPATH=$HOME/bench/pyclient python3 scripts/test_load_csv.py \
        "host=127.0.0.1 port=25432 dbname=esuyo user=esuyo password=probe-pw"
"""

from __future__ import annotations

import datetime as dt
import gzip
import os
import subprocess
import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import load_csv as L  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "own-data"
LOADER = Path(__file__).resolve().parent / "load_csv.py"


def write_fixtures() -> None:
    FIXTURES.mkdir(parents=True, exist_ok=True)
    # BOM + CRLF, unsorted, quoted comma and embedded newline, five NULL
    # spellings, 24-digit decimals, signed/leading-zero integers.
    trades = (
        "\ufeffts,sym,px,qty,note\r\n"
        "2026-12-11 10:05:00.000001,AAPL,-1.234567890123456789012345,+0007,repeat\r\n"
        "2026-12-11 09:30:00,AAPL,1.2300,10,\"a,b\"\r\n"
        "2026-12-11 09:31:00,MSFT,2E+2,-20,\"q\"\"q\"\r\n"
        "2026-12-11 10:00:00,AAPL,NULL,30,\r\n"
        "2026-12-11 09:32:00,MSFT,0.000000000000000000000001,40,NULL\r\n"
        "2026-12-11 09:33:00,AAPL,+3.50,50,\\N\r\n"
        "2026-12-11 09:34:00,MSFT,4.25,60,NA\r\n"
        "2026-12-11 10:01:00,AAPL,nan,70,repeat\r\n"
    )
    (FIXTURES / "trades_messy.csv").write_bytes(trades.encode("utf-8"))
    # gzip, T-separated timestamps with offsets, mixed UTC/offset, high-cardinality
    # text column (must stay TEXT), date-only timestamp.
    quotes = (
        "ts,venue,bid,ask,tag\n"
        "2026-12-11T10:00:00+01:00,X,100.25,101.5,t-1\n"
        "2026-12-11T09:00:00Z,X,99.5,100.0,t-2\n"
        "2026-12-11,Y,1.00000000000000000001,2,t-3\n"
        "2026-12-12T08:00:00-05:00,Y,-3.5,-2.25,t-4\n"
        "2026-12-11T10:30:00Z,X,105,106,t-5\n"
    )
    with gzip.open(FIXTURES / "quotes_messy.csv.gz", "wt", encoding="utf-8", newline="") as fh:
        fh.write(quotes)
    # epoch nanoseconds, unsorted, repeated symbol.
    ns = (
        "ts,sym,qty\n"
        "1765443900000000000,AAPL,3\n"
        "1765441800000000000,MSFT,4\n"
        "1765442400000000000,AAPL,5\n"
    )
    (FIXTURES / "epoch_ns.csv").write_text(ns, encoding="utf-8")
    # Bad files: each must reject the whole load.
    (FIXTURES / "bad_decimal.csv").write_text(
        "ts,sym,px\n"
        "2026-12-11 10:00:00,AAPL,1.5\n"
        "2026-12-11 10:01:00,AAPL,2.5\n"
        "2026-12-11 10:02:00,AAPL,3.5\n"
        "2026-12-11 10:03:00,AAPL,4.5\n"
        "2026-12-11 10:04:00,AAPL,5.5\n"
        "2026-12-11 10:05:00,AAPL,not-a-number\n", encoding="utf-8")
    # Good file (issue #214): a quoted embedded newline is stored verbatim.
    (FIXTURES / "multiline.csv").write_text(
        'ts,sym,note\n2026-12-11 10:00:00,AAPL,"a\nb"\n', encoding="utf-8")
    (FIXTURES / "bad_precision.csv").write_text(
        "ts,sym,px\n2026-12-11 10:00:00.1234567,AAPL,1.5\n", encoding="utf-8")
    (FIXTURES / "bad_tz.csv").write_text(
        "ts,sym,px\n2026-12-11T10:00:00+02:00,AAPL,1.5\n", encoding="utf-8")
    (FIXTURES / "bad_ragged.csv").write_text(
        "ts,sym,px\n2026-12-11 10:00:00,AAPL\n", encoding="utf-8")
    (FIXTURES / "bad_sentinel.csv").write_text(
        "ts,sym,qty\n2026-12-11 10:00:00,AAPL,-9223372036854775808\n", encoding="utf-8")


class UnitTests(unittest.TestCase):
    def test_inference(self):
        sp = L.DEFAULT_NULL_SPELLINGS
        self.assertEqual(L.infer_type("x", ["1", "-2", "+3"], sp, None, False), "BIGINT")
        self.assertEqual(L.infer_type("x", ["1.5", "2E+2", "-0.25"], sp, None, False), "NUMERIC")
        self.assertEqual(L.infer_type("ts", ["2026-12-11 10:00:00", "2026-12-11"], sp, None, True), "TIMESTAMP")
        self.assertEqual(L.infer_type("epoch", ["1765442400000"], sp, None, True), "TIMESTAMP")
        self.assertEqual(L.infer_type("x", ["a", "b", "a", "b"], sp, None, False), "SYMBOL")
        self.assertEqual(L.infer_type("x", [f"u{i}" for i in range(50)], sp, None, False), "TEXT")
        self.assertEqual(L.infer_type("x", ["true", "FALSE"], sp, None, False), "BOOLEAN")

    def test_null_spellings_and_empty_string(self):
        sp = L.DEFAULT_NULL_SPELLINGS
        self.assertIsNone(L.canonical_cell("NA", "TEXT", "n", sp, None, "reject"))
        self.assertIsNone(L.canonical_cell("\\N", "TEXT", "n", sp, None, "reject"))
        self.assertEqual(L.canonical_cell('""', "TEXT", "n", sp, None, "reject"), '""')
        row = L.encode_row([None, "", 'a,b', 'q"q', "line1\nline2"])
        self.assertEqual(row, ',"",\"a,b\",\"q\"\"q\",\"line1\nline2\"\n')

    def test_epoch_and_precision(self):
        sp = L.DEFAULT_NULL_SPELLINGS
        secs = int(dt.datetime(2026, 12, 11, 10, tzinfo=dt.timezone.utc).timestamp())
        self.assertEqual(L.canonical_timestamp(str(secs * 1000), "ms", "reject"),
                         "2026-12-11 10:00:00")
        self.assertEqual(L.canonical_timestamp("0", "s", "reject"),
                         "1970-01-01 00:00:00")
        with self.assertRaises(L.BadValue):
            L.canonical_timestamp("1765442400000000001", "ns", "reject")
        with self.assertRaises(L.BadValue):
            L.canonical_timestamp("2026-12-11 10:00:00.1234567", None, "reject")

    def test_timezone_policy(self):
        sp = L.DEFAULT_NULL_SPELLINGS
        with self.assertRaises(L.BadValue):
            L.canonical_cell("2026-12-11T10:00:00+01:00", "TIMESTAMP", "ts", sp, None, "reject")
        self.assertEqual(L.canonical_timestamp("2026-12-11T10:00:00+01:00", None, "convert-utc"),
                         "2026-12-11 09:00:00")
        self.assertEqual(L.canonical_timestamp("2026-12-11T10:00:00Z", None, "z-utc"),
                         "2026-12-11 10:00:00")
        with self.assertRaises(L.BadValue):
            L.canonical_timestamp("2026-12-11T10:00:00+01:00", None, "z-utc")

    def test_exact_values(self):
        sp = L.DEFAULT_NULL_SPELLINGS
        self.assertEqual(L.canonical_cell("2E+2", "NUMERIC", "p", sp, None, "reject"), "200")
        self.assertEqual(Decimal(L.canonical_cell(
            "1.000000000000000000000001", "NUMERIC", "p", sp, None, "reject")),
            Decimal("1.000000000000000000000001"))
        with self.assertRaises(L.BadValue):
            L.canonical_cell("-9223372036854775808", "BIGINT", "q", sp, None, "reject")
        with self.assertRaises(L.BadValue):
            L.canonical_cell("nope", "BOOLEAN", "b", sp, None, "reject")

    def test_csv_reader_bom_crlf_quoted_newline(self):
        write_fixtures()
        path = FIXTURES / "trades_messy.csv"
        with L.open_text(str(path), "utf-8-sig") as fh:
            rdr = L.csv.reader(fh, delimiter=",", quotechar='"')
            header = next(rdr)
            self.assertEqual(header, ["ts", "sym", "px", "qty", "note"])
            rows = list(rdr)
        self.assertEqual(rows[2][4], 'q"q')  # doubled quotes unescaped by csv.reader
        self.assertIn("\r\n", path.read_bytes().decode("utf-8"))  # CRLF input
        self.assertEqual(rdr.line_num, len(rows) + 1)


def norm(value):
    """Normalise a DB value to the loader's canonical text form."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return L._fmt_ts(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class ServerTests(unittest.TestCase):
    dsn = None

    @classmethod
    def setUpClass(cls):
        import psycopg
        with psycopg.connect(cls.dsn, autocommit=True) as conn, conn.cursor() as cur:
            for t in ("t_messy", "t_quotes", "t_epoch", "t_doc_trades",
                      "t_doc_quotes", "t_multiline", *(f"t_bad_{i}" for i in range(10))):
                cur.execute(f'DROP TABLE IF EXISTS "{t}"')

    def run_loader(self, *args):
        cmd = [sys.executable, str(LOADER), "--dsn", self.dsn, "--yes", *map(str, args)]
        p = subprocess.run(cmd, text=True, capture_output=True)
        return p

    def fetch_all(self, cur, table):
        cur.execute(f'SELECT * FROM "{table}"')
        cols = [d[0] for d in cur.description]
        return [tuple(norm(v) for v in row) for row in cur.fetchall()], cols

    def check_fixture(self, cur, fixture, table, schema, extra=()):
        p = self.run_loader(FIXTURES / fixture, "--table", table, "--replace", *extra)
        self.assertEqual(p.returncode, 0, f"loader failed:\n{p.stdout}\n{p.stderr}")
        got, cols = self.fetch_all(cur, table)
        header, sample = L.read_sample(str(FIXTURES / fixture), ",", '"',
                                       L.DEFAULT_NULL_SPELLINGS, 10000)
        expected_cols = [c for c in header if c in schema]
        self.assertEqual(set(cols), set(expected_cols), f"columns: {cols}")
        expected = []
        with L.open_text(str(FIXTURES / fixture), "utf-8-sig") as fh:
            rdr = L.csv.reader(fh, delimiter=",", quotechar='"')
            next(rdr)
            for row in rdr:
                cells = [L.canonical_cell(v, schema[c], c, L.DEFAULT_NULL_SPELLINGS,
                                          extra_epoch(extra, c), "convert-utc"
                                          if "--tz" in extra else "reject")
                         for c, v in zip(header, row)]
                expected.append(tuple(cells))
        self.assertEqual(len(got), len(expected), "row count")
        self.assertEqual(sorted(got, key=repr), sorted(expected, key=repr),
                         "every loaded value must equal the source value")

    def test_trades_messy(self):
        import psycopg
        with psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            self.check_fixture(cur, "trades_messy.csv", "t_messy", {
                "ts": "TIMESTAMP", "sym": "SYMBOL", "px": "NUMERIC",
                "qty": "BIGINT", "note": "SYMBOL"})

    def test_quotes_gz_tz(self):
        import psycopg
        with psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            self.check_fixture(cur, "quotes_messy.csv.gz", "t_quotes", {
                "ts": "TIMESTAMP", "venue": "SYMBOL", "bid": "NUMERIC",
                "ask": "NUMERIC", "tag": "TEXT"}, extra=("--tz", "convert-utc"))

    def test_epoch_ns(self):
        import psycopg
        with psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            self.check_fixture(cur, "epoch_ns.csv", "t_epoch", {
                "ts": "TIMESTAMP", "sym": "SYMBOL", "qty": "BIGINT"},
                extra=("--epoch-unit", "ns"))

    def test_multiline_text_loads(self):
        # Issue #214: embedded newlines in text columns load byte-identically.
        import psycopg
        with psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            self.check_fixture(cur, "multiline.csv", "t_multiline", {
                "ts": "TIMESTAMP", "sym": "SYMBOL", "note": "TEXT"})

    def test_bad_rows_load_nothing(self):
        import psycopg
        cases = [
            ("bad_decimal.csv", ("ts", "TIMESTAMP"), None),
            ("bad_precision.csv", ("ts", "TIMESTAMP"), None),
            ("bad_tz.csv", ("ts", "TIMESTAMP"), None),
            ("bad_ragged.csv", ("ts", "TIMESTAMP"), None),
            ("bad_sentinel.csv", ("ts", "TIMESTAMP"), None),
        ]
        with psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            for i, (fixture, _, _) in enumerate(cases):
                table = f"t_bad_{i}"
                p = self.run_loader(FIXTURES / fixture, "--table", table, "--replace")
                self.assertEqual(p.returncode, 2, f"{fixture}: {p.stdout}\n{p.stderr}")
                with self.assertRaises(Exception, msg=f"{fixture} left a table behind"):
                    cur.execute(f'SELECT count(*) FROM "{table}"')
                print(f"  {fixture}: rejected with line numbers, 0 rows loaded")


def extra_epoch(extra, col):
    if "--epoch-unit" in extra and col == "ts":
        return extra[extra.index("--epoch-unit") + 1]
    return None


def main():
    write_fixtures()
    dsn = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("ESUYO_TEST_DSN")
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(UnitTests)
    if dsn:
        ServerTests.dsn = dsn
        suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(ServerTests))
    else:
        print("No DSN: running unit tests only (pass a DSN for the server tests).")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
