"""Durable, server-free tests for the gateway failover-load harness helpers.

Run with:  python3 -m unittest scripts/test_gateway_failover_load.py -v
No psycopg, no server and no Linux-only syscalls are needed, so these also
run on the laptop (the Rust build/test still only runs on the Linux server).
"""
import pathlib
import random
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import gateway_failover_load as gfl  # noqa: E402


def pg_row(*fields):
    out = len(fields).to_bytes(2, "big")
    for f in fields:
        if f is None:
            out += (-1).to_bytes(4, "big", signed=True)
        else:
            out += len(f).to_bytes(4, "big") + f
    return out


class FakeExc(Exception):
    def __init__(self, msg, sqlstate=None):
        super().__init__(msg)
        if sqlstate is not None:
            self.sqlstate = sqlstate


class ClassifyTests(unittest.TestCase):
    def test_unknown_sqlstates(self):
        for state in ("25006", "40001", "08000", "08003", "08006", "08007"):
            self.assertEqual(gfl.classify(FakeExc("boom", state)), "unknown")

    def test_unknown_text(self):
        for msg in ("no leader available", "connection closed",
                    "canceling statement due to user request", "timed out"):
            self.assertEqual(gfl.classify(FakeExc(msg)), "unknown")

    def test_rejected_by_default(self):
        self.assertEqual(gfl.classify(FakeExc("syntax error at or near")), "rejected")
        self.assertEqual(gfl.classify(FakeExc("duplicate key value")), "rejected")


class ConsistencyTests(unittest.TestCase):
    def test_strong_modes_require_fresh_read(self):
        for mode in ("leader", "read_your_writes", "seq:123"):
            self.assertIsNone(gfl.consistency_verdict(mode, True, True))
            v = gfl.consistency_verdict(mode, False, True)
            self.assertIsNotNone(v)
            self.assertIn("STALE", v)

    def test_eventual_allows_staleness_but_not_phantoms(self):
        self.assertIsNone(gfl.consistency_verdict("eventual", False, True))
        self.assertIsNone(gfl.consistency_verdict("eventual", True, True))
        v = gfl.consistency_verdict("eventual", True, False)
        self.assertIsNotNone(v)
        self.assertIn("PHANTOM", v)

    def test_strong_phantom_detected(self):
        self.assertIn("PHANTOM", gfl.consistency_verdict("leader", True, False))


class OutcomeTests(unittest.TestCase):
    def test_clean_run_has_no_violations(self):
        self.assertEqual(gfl.verify_outcomes(
            {1, 2}, set(), set(), set(), set(), set(),
            {1, 2}, {1: 1, 2: 1}), [])

    def test_lost_acked_and_rejected_present_detected(self):
        msgs = " ".join(gfl.verify_outcomes(
            {1, 2}, set(), {3}, set(), set(), set(),
            {1, 3}, {1: 1, 3: 1}))
        self.assertIn("LOST ACKED", msgs)
        self.assertIn("REJECTED insert", msgs)

    def test_unknown_outcome_may_commit(self):
        # An 'unknown' insert that landed is not a phantom.
        self.assertEqual(gfl.verify_outcomes(
            set(), {7}, set(), set(), set(), set(), {7}, {7: 1}), [])

    def test_resurrected_delete_and_duplicate_detected(self):
        # Acked delete 4 is still present (resurrected); rejected delete 5
        # wrongly vanished.  Duplicate id 9 was applied twice.
        msgs = " ".join(gfl.verify_outcomes(
            set(), set(), set(), {4}, set(), {5},
            {4}, {4: 1}))
        self.assertIn("RESURRECTED", msgs)
        self.assertIn("REJECTED delete", msgs)
        dup = " ".join(gfl.verify_outcomes(
            {9}, set(), set(), set(), set(), set(), {9}, {9: 2}))
        self.assertIn("DUPLICATE", dup)


class LatencyTests(unittest.TestCase):
    def test_empty(self):
        self.assertEqual(gfl.latency_stats([]),
                         {"n": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "mean": 0.0})

    def test_percentiles(self):
        st = gfl.latency_stats([i / 100.0 for i in range(101)])
        self.assertEqual(st["n"], 101)
        self.assertAlmostEqual(st["p50"], 0.5, places=6)
        self.assertAlmostEqual(st["p95"], 0.95, places=6)
        self.assertAlmostEqual(st["p99"], 0.99, places=6)
        self.assertAlmostEqual(st["mean"], 0.5, places=6)


class PgCopyTests(unittest.TestCase):
    def test_rows_with_null_and_utf8(self):
        def i64(n):
            return n.to_bytes(8, "big", signed=True)
        payload = (gfl.BIN_HEADER
                   + pg_row(i64(11), i64(12), b"I", None, i64(77), b"S\xc3\xa9")
                   + pg_row(i64(13), i64(14), b"D", b"bye", i64(88), b"x"))
        rows = gfl.decode_pgcopy_rows(payload)
        self.assertEqual(len(rows), 2)
        env = gfl.envelope(rows[0])
        self.assertEqual(env[:4], (11, 12, "I", None))
        self.assertEqual(int.from_bytes(env[4][0], "big", signed=True), 77)
        self.assertIsNone(rows[0][3])
        self.assertEqual(rows[0][5], b"S\xc3\xa9")

    def test_incomplete_tail_and_trailer(self):
        row = pg_row(b"a", b"b")
        self.assertEqual(len(gfl.decode_pgcopy_rows(gfl.BIN_HEADER + row + row[:5])), 1)
        payload = gfl.BIN_HEADER + row + b"\xff\xff" + row
        self.assertEqual(len(gfl.decode_pgcopy_rows(payload)), 1)
        self.assertIsNone(gfl.envelope([]))
        self.assertIsNone(gfl.envelope([b"x", b"y"]))


class ScheduleTests(unittest.TestCase):
    def test_deterministic_and_mode_specific(self):
        a = gfl.pick_actions(random.Random(3), "manual", 3, 40)
        b = gfl.pick_actions(random.Random(3), "manual", 3, 40)
        self.assertEqual(a, b)
        self.assertIn("leader_kill_promote", a)
        self.assertNotIn("leader_kill", a)
        raft = gfl.pick_actions(random.Random(5), "raft", 3, 40)
        self.assertIn("leader_kill", raft)
        self.assertNotIn("leader_kill_promote", raft)
        self.assertTrue(set(a) <= {"gateway_restart", "hang", "follower_kill",
                                    "leader_kill_promote"})


class AllocTests(unittest.TestCase):
    def test_unique_monotonic_ids(self):
        h = gfl.History()
        a = h.alloc(5)
        b = h.alloc(3)
        self.assertEqual(a, list(range(gfl.INS_ID_BASE, gfl.INS_ID_BASE + 5)))
        self.assertEqual(b, list(range(gfl.INS_ID_BASE + 5, gfl.INS_ID_BASE + 8)))
        self.assertEqual(len(set(a + b)), 8)


if __name__ == "__main__":
    unittest.main()
