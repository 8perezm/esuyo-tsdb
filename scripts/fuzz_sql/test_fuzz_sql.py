"""Unit tests for the fuzz_sql generator/comparator (no servers needed).

Run:  python3 -m unittest fuzz_sql.test_fuzz_sql   (from scripts/)
"""

from __future__ import annotations

import datetime as dt
import math
import struct
import unittest
from decimal import Decimal

from fuzz_sql import compare as C
from fuzz_sql import gen as G


class TestGenerator(unittest.TestCase):
    def test_deterministic_per_seed(self):
        a = G.gen_queries(7)
        b = G.gen_queries(7)
        self.assertEqual([(q.es_sql, q.pg_sql, q.category) for q in a],
                         [(q.es_sql, q.pg_sql, q.category) for q in b])

    def test_different_seeds_differ(self):
        a = {q.es_sql for q in G.gen_queries(1)}
        b = {q.es_sql for q in G.gen_queries(2)}
        self.assertNotEqual(a, b)

    def test_broad_coverage(self):
        cats = {q.category for q in G.gen_queries(3)}
        for expected in ("expr", "cast", "func", "where", "case", "like",
                         "date", "agg", "window", "join", "subquery", "cte",
                         "setop", "order", "series", "json", "interval",
                         "extension", "error"):
            self.assertIn(expected, cats)

    def test_volume_per_seed(self):
        qs = G.gen_queries(11)
        self.assertGreaterEqual(len(qs), 40)
        sqls = [q.es_sql for q in qs]
        self.assertEqual(len(sqls), len(set(sqls)), "queries must be distinct")

    def test_extension_translations_differ(self):
        ext = [q for q in G.gen_queries(5) if q.category == "extension"]
        self.assertTrue(ext)
        for q in ext:
            self.assertNotEqual(q.es_sql, q.pg_sql)

    def test_dataset_constraints(self):
        ds = G.gen_dataset(4)
        for row in ds.rows:
            self.assertIsNotNone(row["ts"], "designated ts must be non-NULL")
            self.assertIn(row["b"], (True, False), "bool column stores no NULL")
            self.assertNotEqual(row["i2"], -32768)
            self.assertNotEqual(row["u"],
                                "00000000-0000-0000-0000-000000000000")
        # identical SQL text feeds both engines
        self.assertTrue(all(sql for _t, sql in G.insert_sql(ds)))

    def test_dataset_seed_changes_data(self):
        self.assertNotEqual(G.gen_dataset(1).rows, G.gen_dataset(2).rows)


class TestCompare(unittest.TestCase):
    def test_float_tolerance(self):
        self.assertTrue(C.value_equal(1.0, 1.0 + 1e-12))
        self.assertFalse(C.value_equal(1.0, 1.1))

    def test_nan_is_not_null(self):
        self.assertFalse(C.value_equal(float("nan"), None))
        self.assertTrue(C.value_equal(float("nan"), float("nan")))

    def test_numeric_exact_int_equal(self):
        self.assertTrue(C.value_equal(Decimal("1.5000"), Decimal("1.5")))
        self.assertTrue(C.value_equal(3, Decimal("3.0")))

    def test_negative_zero(self):
        self.assertTrue(C.value_equal(-0.0, 0.0))

    def test_unordered_rows_sorted(self):
        a = [(2, "b"), (1, "a")]
        b = [(1, "a"), (2, "b")]
        self.assertTrue(C.rows_equal(C.canon_rows(a, False),
                                     C.canon_rows(b, False)))

    def test_ordered_rows_preserved(self):
        a = [(2,), (1,)]
        b = [(1,), (2,)]
        self.assertFalse(C.rows_equal(C.canon_rows(a, True),
                                      C.canon_rows(b, True)))


def _ok(rows, oids):
    return {"ok": True, "rows": rows, "oids": oids, "err": None, "state": None}


def _err(state, msg="boom"):
    return {"ok": False, "rows": [], "oids": [], "err": msg, "state": state}


class TestClassify(unittest.TestCase):
    def test_wrong_answer_A(self):
        r = C.classify(_ok([(1,)], [23]), _ok([(2,)], [23]), True)
        self.assertEqual(r["class"], "A")

    def test_we_error_B(self):
        r = C.classify(_ok([(1,)], [23]), _err("0A000"), True)
        self.assertEqual(r["class"], "B")

    def test_pg_error_C(self):
        r = C.classify(_err("42883"), _ok([(1,)], [23]), True)
        self.assertEqual(r["class"], "C")

    def test_both_error_same_class_ok(self):
        r = C.classify(_err("22003"), _err("22003"), True)
        self.assertEqual(r["class"], "OK")

    def test_both_error_diff_class_B(self):
        r = C.classify(_err("22P02"), _err("42804"), True)
        self.assertEqual(r["class"], "B")

    def test_oid_only_diff_D(self):
        r = C.classify(_ok([("x",)], [25]), _ok([("x",)], [1043]), True)
        self.assertEqual(r["class"], "D")
        self.assertEqual(C.known_tag(r["detail"]), "text-varchar-oid")

    def test_crash_beats_ok(self):
        es = _err(None, "connection closed")
        es["crash"] = True
        r = C.classify(_ok([(1,)], [23]), es, True)
        self.assertEqual(r["class"], "CRASH")


class TestRawText(unittest.TestCase):
    def test_text_rows_equal_unordered(self):
        self.assertTrue(C.text_rows_equal([("b",), ("a",)],
                                          [("a",), ("b",)], False))
        self.assertFalse(C.text_rows_equal([("a",)], [("a ",)], False))

    def test_raw_client_parses_rowdesc(self):
        # Build a fake simple-query exchange and drive RawClient's parser
        # over a socketpair.
        import socket
        from fuzz_sql.harness import RawClient

        # craft RowDescription: 2 cols (int4 oid 23, text oid 25)
        def field(name, oid):
            b = name.encode() + b"\0" + struct.pack("!ihihih", 0, 0, oid, 4, -1, 0)
            return b
        rd_body = struct.pack("!h", 2) + field("x", 23) + field("y", 25)
        rd = b"T" + struct.pack("!i", len(rd_body) + 4) + rd_body

        def cell(v):
            if v is None:
                return struct.pack("!i", -1)
            b = v.encode()
            return struct.pack("!i", len(b)) + b
        row_body = struct.pack("!h", 2) + cell("42") + cell(None)
        dr = b"D" + struct.pack("!i", len(row_body) + 4) + row_body
        cc = b"C" + struct.pack("!i", 4 + len("SELECT 1\0")) + b"SELECT 1\0"
        zz = b"Z" + struct.pack("!i", 4) + b"I"

        a, b = socket.socketpair()
        # RawClient.__init__ runs a startup exchange; feed it here.
        client = object.__new__(RawClient)
        client.sock = b

        th_payload = rd + dr + cc + zz
        a.sendall(th_payload)
        rows, oids, err = client._until_ready()
        self.assertEqual(rows, [("42", None)])
        self.assertEqual(oids, [23, 25])
        self.assertIsNone(err)
        a.close()
        b.close()


class TestDatasetDDL(unittest.TestCase):
    def test_cluster_clause_only_for_esuyo(self):
        es = G.t_ddl(clustered=True, pg=False)
        pg = G.t_ddl(clustered=True, pg=True)
        self.assertIn("CLUSTER BY", es)
        self.assertNotIn("CLUSTER BY", pg)


if __name__ == "__main__":
    unittest.main()
