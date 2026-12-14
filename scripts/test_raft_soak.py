"""Durable, server-free tests for the Raft soak harness helpers.

Run with:  python3 -m unittest scripts/test_raft_soak.py -v
No psycopg, no server and no Linux-only syscalls are required, so these
also run on the laptop.  They cover the pure logic the long soak relies on
for its exact-once and snapshot-install verdicts.
"""
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import raft_soak as rs  # noqa: E402


class RowAndSqlTests(unittest.TestCase):
    def test_row_is_deterministic_and_crosses_days(self):
        a, b = rs.row(1), rs.row(1)
        self.assertEqual(a, b)
        self.assertEqual(a[0], 1)
        self.assertNotEqual(rs.row(0)[1][:10], rs.row(41)[1][:10])
        self.assertEqual(rs.row(0)[1][:10], rs.row(40)[1][:10])  # 40-day cycle

    def test_batch_sql_has_one_tuple_per_row_with_literal_columns(self):
        sql = rs.batch_sql(0, 2)
        self.assertTrue(sql.startswith("INSERT INTO trades (id, ts, sym, px, qty) VALUES "))
        tuples = sql.split("VALUES ", 1)[1]
        self.assertEqual(tuples.count("),(") + 1, 2)
        first = tuples.split("),(", 1)[0]
        self.assertTrue(first.startswith("(0,'"))
        # id=0, ts quoted, sym quoted, px/qty numeric.
        self.assertEqual(first.split(",")[-1], "1")
        self.assertEqual(rs.sql_literals(rs.row(3))[2].count("."), 1)


class ExactOnceTests(unittest.TestCase):
    def test_empty_table_is_a_valid_prefix(self):
        self.assertEqual(rs.verify_prefix({
            "count": 0, "distinct": 0, "min_id": None, "max_id": 0,
            "sum_id": 0, "sum_px": 0.0, "sum_qty": 0,
        }, -1), [])

    def test_exact_prefix_passes(self):
        n = 100
        px, qty, ids = rs.expected_sums(n)
        stats = {
            "count": n, "distinct": n, "min_id": 0, "max_id": n - 1,
            "sum_id": ids, "sum_px": px, "sum_qty": qty,
        }
        self.assertEqual(rs.verify_prefix(stats, n - 1), [])

    def test_duplicate_id_is_detected(self):
        n = 10
        px, qty, ids = rs.expected_sums(n)
        bad = {
            "count": n, "distinct": n - 1, "min_id": 0, "max_id": n - 1,
            "sum_id": ids, "sum_px": px, "sum_qty": qty,
        }
        problems = rs.verify_prefix(bad, n - 1)
        self.assertTrue(any("DUPLICATE" in p for p in problems), problems)

    def test_gap_and_lost_ack_are_detected(self):
        n = 10
        px, qty, ids = rs.expected_sums(n)
        bad = {
            "count": n - 1, "distinct": n - 1, "min_id": 0, "max_id": n - 1,
            "sum_id": ids, "sum_px": px, "sum_qty": qty,
        }
        problems = rs.verify_prefix(bad, n - 1)
        self.assertTrue(any("LOST ACKED" in p for p in problems), problems)
        self.assertTrue(any("ids are not a dense prefix" in p for p in problems),
                        problems)

    def test_corrupt_sums_are_detected(self):
        n = 10
        px, qty, ids = rs.expected_sums(n)
        bad = {
            "count": n, "distinct": n, "min_id": 0, "max_id": n - 1,
            "sum_id": ids + 1, "sum_px": px + 1, "sum_qty": qty + 1,
        }
        problems = rs.verify_prefix(bad, n - 1)
        self.assertEqual(len(problems), 3, problems)


class ProcAndMetaParsingTests(unittest.TestCase):
    def test_smaps_rollup_splits_anon_and_file_backed(self):
        text = ("Rss:             1000 kB\n"
                "Anonymous:        700 kB\n"
                "Shared_Clean:     250 kB\n"
                "Private_Clean:     50 kB\n")
        anon, filed, rss = rs.parse_smaps_rollup(text)
        self.assertEqual((anon, filed, rss), (700, 300, 1000))

    def test_admin_status_parses_key_value_lines(self):
        st = rs.parse_admin_status("role=leader\nraft_state=leader\napplied_seq=42\n"
                                   "weird=value=with=equals\n")
        self.assertEqual(st["raft_state"], "leader")
        self.assertEqual(st["applied_seq"], "42")
        self.assertEqual(st["weird"], "value=with=equals")

    def test_raft_meta_extracts_all_three_watermarks(self):
        meta = rs.parse_raft_meta(
            '{"purged":{"term":2,"node_id":1,"index":120},'
            '"snapshot":{"term":2,"node_id":1,"index":130},'
            '"snapshot_installed":{"term":2,"node_id":1,"index":130},'
            '"fenced":false}')
        self.assertEqual(meta["purged_index"], 120)
        self.assertEqual(meta["snapshot_index"], 130)
        self.assertEqual(meta["snapshot_installed_index"], 130)
        self.assertFalse(meta["fenced"])

    def test_raft_meta_missing_or_corrupt_is_safe(self):
        self.assertEqual(rs.parse_raft_meta("not json"), {})
        self.assertEqual(rs.parse_raft_meta("{}")["snapshot_installed_index"], 0)

    def test_percentile_on_empty_and_sorted_input(self):
        self.assertEqual(rs.pct([], 99), 0.0)
        self.assertEqual(rs.pct([1, 2, 3, 4], 50), 3)


class RestartGuardTests(unittest.TestCase):
    def test_recently_started_windows_and_unknown_nodes(self):
        now = 10_000.0
        starts = {1: now - 30, 2: now - 300, 3: now - 190}
        self.assertTrue(rs.recently_started(starts, 1, now))        # 30s ago, inside 180
        self.assertFalse(rs.recently_started(starts, 2, now))       # 300s ago, outside
        self.assertTrue(rs.recently_started(starts, 3, now, 200))   # 190s, inside 200
        self.assertFalse(rs.recently_started(starts, 3, now, 180))  # 190s, outside 180
        self.assertFalse(rs.recently_started(starts, 99, now))      # never started

    def test_custom_window_and_zero_age(self):
        starts = {1: 100.0}
        self.assertTrue(rs.recently_started(starts, 1, 100.0, window=30))
        self.assertFalse(rs.recently_started(starts, 1, 130.0, window=30))
        self.assertTrue(rs.recently_started(starts, 1, 129.9, window=30))


class SeqTests(unittest.TestCase):
    def test_seq_is_monotonic_and_unique_across_threads(self):
        seq = rs.Seq(10)
        seen = []
        lock = __import__("threading").Lock()

        def draw():
            for _ in range(200):
                v = seq.increment()
                with lock:
                    seen.append(v)

        threads = [__import__("threading").Thread(target=draw) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(seen), 800)
        self.assertEqual(len(set(seen)), 800)
        self.assertEqual(min(seen), 11)
        self.assertEqual(max(seen), 810)


class DigestTests(unittest.TestCase):
    def test_digest_excludes_wal_and_snapshot_artifacts(self):
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            (d / "2026.12.01").mkdir()
            (d / "2026.12.01" / "trades").write_bytes(b"rows")
            (d / "wal").mkdir()
            (d / "wal" / "seg").write_bytes(b"wal")
            (d / "snapshot.manifest").write_bytes(b"meta")
            (d / ".raft_meta.json").write_bytes(b"meta")
            dig = rs.files_digest(d)
            self.assertEqual(list(dig), ["2026.12.01/trades"])

    def test_digest_detects_a_changed_data_file(self):
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            (d / "trades").write_bytes(b"a")
            before = rs.files_digest(d)
            (d / "trades").write_bytes(b"b")
            self.assertNotEqual(rs.files_digest(d), before)


if __name__ == "__main__":
    unittest.main()
