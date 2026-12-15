"""Server-free tests for the crash-torture feature models.

Run with:  python3 -m unittest scripts/test_crash_features.py -v
No psycopg, server or Linux-only syscall is needed, so these run anywhere.
"""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import crash_features as cf  # noqa: E402


def pg_row(fields):
    out = len(fields).to_bytes(2, "big")
    for v in fields:
        if v is None:
            out += (-1).to_bytes(4, "big", signed=True)
        else:
            if isinstance(v, int):
                b = v.to_bytes(8, "big", signed=True)  # BIGINT columns
            else:
                b = v if isinstance(v, bytes) else str(v).encode()
            out += len(b).to_bytes(4, "big") + b
    return out


def pg_copy(rows, trailing=None):
    return cf.BIN_HEADER + b"".join(pg_row(r) for r in rows) + \
        (b"" if trailing is None else trailing)


class WireTests(unittest.TestCase):
    def test_decode_complete_and_ignore_incomplete_tail(self):
        rows = [[b"1", b"S0"], [b"2", None]]
        buf = pg_copy(rows) + pg_row([b"3"])[:6]  # torn trailing row
        got = cf.decode_pgcopy_rows(buf)
        self.assertEqual(got, rows)

    def test_envelope_and_control_rows(self):
        data = pg_copy([
            [7, 0, b"I", None, 42, b"t", b"S1"],
            [8, 0, b"D", b"rebase:feed:8", None, None, None],
            [9, 0, b"X", b"SUBSCRIBE lagged at seq 9", None, None, None],
        ])
        rows = cf.decode_pgcopy_rows(data)
        self.assertEqual(cf.subscription_envelope(rows[0])[:4],
                         (7, 0, "I", None))
        ids, note = cf.subscription_ids(rows)
        self.assertEqual(ids, [42])
        self.assertIn("lagged", note)
        self.assertIsNone(cf.subscription_envelope([b"1"]))


class UpdateTests(unittest.TestCase):
    def test_acked_round_and_one_inflight_are_ok(self):
        n = cf.UPD_N
        for off in (3.0, 4.0):  # 3 acked rounds, 4 with an in-flight 4th
            self.assertEqual(
                cf.check_update(off, off + n - 1, n,
                                n * (n - 1) / 2.0 + off * n, 3, 1), [])
        self.assertNotEqual(cf.check_update(
            2.0, 2.0 + n - 1, n, n * (n - 1) / 2.0 + 2 * n, 3), [])  # lost

    def test_nonuniform_patch_and_partial_count_fail(self):
        n = cf.UPD_N
        self.assertTrue(any("NOT UNIFORM" in m for m in cf.check_update(
            3.0, 3.0 + n - 2, n, 0.0, 3)))
        self.assertTrue(cf.check_update(3.0, 3.0 + n - 1, n - 1, 0.0, 3))

    def test_acked_plus_unknown_rounds(self):
        n = cf.UPD_N
        off = 5.0
        self.assertEqual(cf.check_update(
            off, off + n - 1, n, n * (n - 1) / 2.0 + off * n, 3, 2), [])
        self.assertTrue(cf.check_update(
            off, off + n - 1, n, n * (n - 1) / 2.0 + off * n, 3, 1))


class DeleteTests(unittest.TestCase):
    def test_acked_deletes_absent_and_one_inflight_tolerated(self):
        self.assertEqual(cf.check_delete(list(range(5, cf.DEL_N)), 5, 1), [])
        self.assertEqual(cf.check_delete(list(range(6, cf.DEL_N)), 5, 1), [])

    def test_resurrection_and_more_than_one_missing_fail(self):
        self.assertTrue(any("RESURRECTED" in m for m in
                            cf.check_delete(list(range(4, cf.DEL_N)), 5)))
        self.assertTrue(any("LOST ACKED" in m for m in
                            cf.check_delete(list(range(7, cf.DEL_N)), 5)))
        self.assertTrue(any("PHANTOM" in m for m in
                            cf.check_delete(list(range(5, cf.DEL_N)) + [999], 5)))

    def test_unknown_deletes_use_declared_maybe_budget(self):
        self.assertEqual(cf.check_delete(list(range(7, cf.DEL_N)), 5, 2), [])
        self.assertTrue(cf.check_delete(list(range(8, cf.DEL_N)), 5, 2))


class CopyTests(unittest.TestCase):
    def rows(self, n, offset=0):
        return [(i, cf.copy_px(i)) for i in range(offset, offset + n)]

    def test_acked_prefix_and_unknown_gap(self):
        self.assertEqual(cf.check_copy(self.rows(50), 25, 50), [])
        self.assertEqual(cf.check_copy(self.rows(50), 50, 50), [])
        # batch 25..49 was reserved but never landed, later acked batch did
        gapped = self.rows(25) + self.rows(25, offset=50)
        self.assertEqual(cf.check_copy(gapped, 25, 75), [])

    def test_loss_phantom_duplicate_and_corrupt_px(self):
        self.assertTrue(any("LOST" in m for m in
                            cf.check_copy(self.rows(10), 25, 25)))
        self.assertTrue(any("PHANTOM" in m for m in
                            cf.check_copy(self.rows(75), 25, 50)))
        self.assertTrue(any("DUPLICATE" in m for m in
                            cf.check_copy(self.rows(25) + self.rows(25), 25, 50)))
        bad = self.rows(50)
        bad[7] = (7, bad[7][1] + 1.0)
        self.assertTrue(any("MISMATCH" in m for m in
                            cf.check_copy(bad, 25, 50)))


class AlterTests(unittest.TestCase):
    def test_acked_and_one_extra_column(self):
        self.assertEqual(cf.check_alter(["id", "c1", "c2"], 2, 1), [])
        self.assertEqual(cf.check_alter(["id", "c1", "c2", "c3"], 2, 1), [])

    def test_lost_column_and_too_many_fail(self):
        self.assertTrue(any("LOST" in m for m in
                            cf.check_alter(["id", "c1"], 2)))
        self.assertTrue(any("PHANTOM" in m for m in
                            cf.check_alter(["id", "c1", "c2", "c3", "c4"], 2)))

    def test_unknown_column_uses_declared_maybe_budget(self):
        self.assertEqual(cf.check_alter(["id", "c1", "c2", "c3"], 2, 1), [])
        self.assertTrue(cf.check_alter(["id", "c1", "c2", "c3", "c4"], 2, 1))


class SubscriptionTests(unittest.TestCase):
    def test_exactly_once_pass_and_each_fault_fires(self):
        self.assertEqual(cf.check_subscription([0, 1, 2, 3], 4, 4), [])
        # one reserved FEED_BATCH may have landed (ids 4..28)
        self.assertEqual(cf.check_subscription(list(range(9)), 4, 29), [])
        self.assertTrue(any("DUPLICATE" in m for m in
                            cf.check_subscription([0, 1, 1, 3], 4, 29)))
        self.assertTrue(any("LOST" in m for m in
                            cf.check_subscription([0, 1], 4, 29)))
        self.assertTrue(any("PHANTOM" in m for m in
                            cf.check_subscription(list(range(40)), 4, 29)))

    def test_transient_errors_are_distinguished_from_sql_errors(self):
        self.assertTrue(cf.transient_error("server closed the connection unexpectedly"))
        self.assertTrue(cf.transient_error("ack-mode replicas=1 timeout after 10000ms"))
        self.assertFalse(cf.transient_error("syntax error at or near COMPRESS"))
        self.assertFalse(cf.transient_error("undefined column note"))


class _Column:
    def __init__(self, name):
        self.name = name


class _Cur:
    def __init__(self, cols=(), result=None):
        self.description = [_Column(c) for c in cols] if cols else None
        self.result = result

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def write(self, _text):
        pass

    def copy(self, _sql):
        return _Cur()


class _Conn:
    def __init__(self, cols=()):
        self.cols = cols
        self.executed = []

    def cursor(self):
        return _Cur()

    def execute(self, text):
        self.executed.append(text)
        if text.startswith("SELECT * FROM"):
            return _Cur(cols=self.cols)
        return _Cur()


class WatermarkTests(unittest.TestCase):
    def ops(self, **overrides):
        st = {"upd_rounds": 0, "upd_maybe": 0, "del_next": 0, "del_maybe": 0,
              "cmp_done": 0, "vac_count": 0, "alt_next": 0, "alt_maybe": 0,
              "copy_reserved": 0, "copy_acked": 0,
              "feed_reserved": 0, "feed_acked": 0}
        st.update(overrides)
        return cf.FeatureOps(lambda: 0, state=st)

    def test_copy_gap_is_not_claimed_as_acked(self):
        ops = self.ops(copy_reserved=50, copy_acked=25)  # 25..49 never landed
        ops._op_copy(_Conn())
        self.assertEqual(ops.state["copy_reserved"], 75)
        self.assertEqual(ops.state["copy_acked"], 25)
        rows = [(i, cf.copy_px(i)) for i in list(range(25)) + list(range(50, 75))]
        self.assertEqual(cf.check_copy(rows, 25, 75), [])

    def test_feed_gap_is_not_claimed_as_acked(self):
        ops = self.ops(feed_reserved=25, feed_acked=0)
        ops._op_feed(_Conn())
        self.assertEqual(ops.state["feed_reserved"], 50)
        self.assertEqual(ops.state["feed_acked"], 0)

    def test_alter_reuses_landed_column_without_re_adding(self):
        ops = self.ops(alt_next=0, alt_maybe=1)
        ops._op_alter(_Conn(cols=["id", "c1"]))  # unknown ALTER had landed
        self.assertEqual(ops.state["alt_next"], 1)
        self.assertEqual(ops.state["alt_maybe"], 0)
        self.assertEqual(cf.check_alter(["id", "c1"], 1, 1), [])


class ShapeTests(unittest.TestCase):
    def test_cmp_rows_are_deterministic_and_sorted(self):
        rows = cf.cmp_rows()
        self.assertEqual(len(rows), 3 * cf.CMP_PER_DAY)
        self.assertEqual(rows, sorted(rows))
        self.assertEqual(rows, cf.cmp_rows())

    def test_feed_rows_have_unique_ids(self):
        self.assertEqual([cf.feed_row(i)[0] for i in range(50)], list(range(50)))

    def test_normalise_timestamp_from_driver(self):
        import datetime
        row = (datetime.datetime(2026, 12, 11, 10, 0, 1), "S1", 1.0, 1)
        self.assertEqual(cf.normalise_ts(row),
                         ("2026-12-11 10:00:01", "S1", 1.0, 1))
        self.assertEqual(cf.normalise_ts(cf.cmp_rows()[0]), cf.cmp_rows()[0])


class FailoverStateTests(unittest.TestCase):
    def base(self, **over):
        st = {"upd_rounds": 0, "upd_maybe": 0, "del_next": 0, "del_maybe": 0,
              "cmp_done": 0, "vac_count": 0, "alt_next": 0, "alt_maybe": 0,
              "copy_reserved": 0, "copy_acked": 0,
              "feed_reserved": 0, "feed_acked": 0}
        st.update(over)
        return st

    def test_widens_unknown_budget_and_id_ranges(self):
        pre = self.base(upd_rounds=3, del_next=4, alt_next=2,
                        copy_acked=25, feed_acked=25,
                        copy_reserved=50, feed_reserved=50)
        after = self.base(upd_rounds=5, upd_maybe=1,
                          del_next=4, del_maybe=2,
                          alt_next=3, alt_maybe=1,
                          copy_acked=50, feed_acked=50,
                          copy_reserved=100, feed_reserved=75)
        fo = cf.failover_state(pre, after)
        # acked watermarks stay at the conservative pre-failover snapshot
        self.assertEqual(fo["upd_rounds"], 3)
        self.assertEqual(fo["del_next"], 4)
        self.assertEqual(fo["copy_acked"], 25)
        self.assertEqual(fo["feed_acked"], 25)
        # id ranges from the current (post-window) reservations
        self.assertEqual(fo["copy_reserved"], 100)
        self.assertEqual(fo["feed_reserved"], 75)
        # unknown budget widened to every op acked-or-unknown in the window
        self.assertEqual(fo["upd_maybe"], 5 + 1 - 3)
        self.assertEqual(fo["del_maybe"], 4 + 2 - 4)
        self.assertEqual(fo["alt_maybe"], 3 + 1 - 2)

    def test_unknown_budget_never_goes_negative(self):
        pre = self.base(upd_rounds=5, del_next=3, alt_next=2)
        after = self.base(upd_rounds=2, del_next=1, alt_next=0)
        fo = cf.failover_state(pre, after)
        self.assertEqual(fo["upd_maybe"], 0)
        self.assertEqual(fo["del_maybe"], 0)
        self.assertEqual(fo["alt_maybe"], 0)
        self.assertEqual(fo["upd_rounds"], 5)  # never weaker on acked data


class DdlGateTests(unittest.TestCase):
    """Regression for the torn-scratch-create race.

    A SIGKILL inside scratch CREATE/INSERT/DROP can leave an orphan dir with
    data but no ``.schema``; the gate must park the churn thread before that
    window so the kill lands after the acked victim DDL with scratch absent.
    """

    def test_wait_ddl_safe_parks_before_scratch_window(self):
        import crash_torture as ct

        class FakeConn:
            def __init__(self):
                self.closed = False

            def execute(self, _text):
                return None

            def close(self):
                self.closed = True

        saved = ct.conn
        ct.conn = lambda _port: FakeConn()
        churn = ct.DdlChurn(0)
        try:
            churn.start()
            self.assertTrue(ct.wait_ddl_safe(churn, timeout=3))
            self.assertTrue(churn.at_safe_point.is_set())
            # Parked at the safe point: victim DDL acked, scratch absent.
            self.assertIsNone(churn.scratch_inflight)
            self.assertIsNone(churn.scratch_rows)
            self.assertFalse(churn.halt)
        finally:
            churn.halt = True
            churn.pause_requested = False
            churn.join(timeout=3)
            ct.conn = saved
        self.assertFalse(churn.is_alive())

    def test_wait_ddl_safe_times_out_and_warns(self):
        import threading
        import crash_torture as ct

        class NeverParks:
            def __init__(self):
                self.pause_requested = False
                self.at_safe_point = threading.Event()

        worker = NeverParks()
        warns = []
        saved = ct.warn
        ct.warn = warns.append
        try:
            ok = ct.wait_ddl_safe(worker, timeout=0.05)
        finally:
            ct.warn = saved
        self.assertFalse(ok)
        self.assertTrue(worker.pause_requested)
        self.assertTrue(any("safe point" in w for w in warns))


if __name__ == "__main__":
    unittest.main(verbosity=2)
