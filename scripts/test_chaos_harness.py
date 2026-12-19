"""Durable, server-free tests for the shared chaos harness helpers.

Run with:  python3 -m unittest scripts/test_chaos_harness.py -v
(or ``python3 scripts/test_chaos_harness.py``).  No psycopg, no server, no
Linux-only syscalls are required, so these also run on the laptop.
"""
import os
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402


class BinaryResolutionTests(unittest.TestCase):
    def test_extensionless_wins_and_exe_falls_back(self):
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            (d / "esuyo-server.exe").write_text("fake")
            self.assertEqual(cu.find_binary("server", str(d)),
                             str(d / "esuyo-server.exe"))
            (d / "esuyo-server").write_text("fake-linux")
            self.assertEqual(cu.find_binary("server", str(d)),
                             str(d / "esuyo-server"))
            # A full path also works.
            self.assertEqual(cu.find_binary("server", str(d / "esuyo-server")),
                             str(d / "esuyo-server"))

    def test_env_bin_is_honoured(self):
        with tempfile.TemporaryDirectory() as td:
            d = pathlib.Path(td)
            (d / "esuyo-gateway").write_text("fake")
            old = os.environ.get("ESUYO_BIN")
            os.environ["ESUYO_BIN"] = str(d)
            try:
                self.assertEqual(cu.find_binary("gateway"),
                                 str(d / "esuyo-gateway"))
            finally:
                if old is None:
                    os.environ.pop("ESUYO_BIN", None)
                else:
                    os.environ["ESUYO_BIN"] = old

    def test_missing_binary_is_an_error_not_a_silent_fallback(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            env = {"ESUYO_BIN": "", "ESUYO_TARGET": ""}
            with mock.patch.dict(os.environ, env, clear=False), \
                 mock.patch.object(cu.pathlib.Path, "home", return_value=pathlib.Path(td)), \
                 mock.patch.object(cu.shutil, "which", return_value=None):
                with self.assertRaises(SystemExit):
                    cu.find_binary("server", td)


class PortAndProcessTests(unittest.TestCase):
    def test_free_ports_are_unique_and_bindable(self):
        ports = cu.free_ports(8)
        self.assertEqual(len(ports), 8)
        self.assertEqual(len(set(ports)), 8)
        import socket
        for p in ports:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                s.bind(("127.0.0.1", p))
            finally:
                s.close()
            cu.release_port(p)

    def test_terminate_kills_only_the_processes_we_started(self):
        code = "import time; time.sleep(60)"
        a = cu.spawn([sys.executable, "-c", code])
        b = cu.spawn([sys.executable, "-c", code])
        try:
            cu.terminate(a)
            self.assertIsNotNone(a.poll())
            # The second process, started by us but not targeted, is alive.
            self.assertIsNone(b.poll())
        finally:
            cu.terminate_all([a, b])
        self.assertIsNotNone(b.poll())


class SchemaAuditTests(unittest.TestCase):
    def _make_partition(self, root, header, cols):
        part = root / "2026.12.11" / "trades"
        part.mkdir(parents=True, exist_ok=True)
        (root / "sym").write_text("S0\n")
        (part / ".schema").write_text(header)
        for nm, width in cols:
            (part / nm).write_bytes(b"\x00" * (width * 10))
        return part

    def test_v2_table_version_header_is_not_a_false_error(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            self._make_partition(
                root,
                "#table 6589240559047916766\n#version 2\n"
                "ts:timestamp#1\nsym:symbol#2\npx:double#3\nqty:long#4\n",
                [("ts", 8), ("sym", 4), ("px", 8), ("qty", 8)])
            problems = cu.audit_data_dir(root, strict=True, tag="v2")
            self.assertEqual(problems, [])

    def test_v1_schema_still_accepted(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            self._make_partition(
                root, "ts:timestamp\nsym:symbol\npx:double\nqty:long\n",
                [("ts", 8), ("sym", 4), ("px", 8), ("qty", 8)])
            self.assertEqual(cu.audit_data_dir(root, strict=True, tag="v1"), [])

    def test_torn_column_file_is_detected(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            part = self._make_partition(
                root,
                "#version 2\nts:timestamp#1\nsym:symbol#2\npx:double#3\nqty:long#4\n",
                [("ts", 8), ("sym", 4), ("px", 8), ("qty", 8)])
            with (part / "qty").open("ab") as f:
                f.write(b"\x01")
            problems = cu.audit_data_dir(root, strict=True, tag="torn")
            self.assertTrue(any("not multiple" in p for p in problems), problems)

    def test_malformed_non_header_line_is_reported(self):
        cols, bad = cu.parse_schema_columns("#version 2\nnot-a-column\nqty:long#4\n")
        self.assertEqual(cols, [("qty", "long")])
        self.assertEqual(bad, ["not-a-column"])


class InvariantDetectorTests(unittest.TestCase):
    def row(self, i):
        return (f"t{i}", f"S{i}", float(i), 1)

    def test_lost_acked_row_is_detected(self):
        self.assertIsNotNone(cu.check_acked(9, 10, "inject"))
        self.assertIsNone(cu.check_acked(10, 10, "ok"))
        missed = []
        snap = {"ins": [(1,), (2,)], "cp": [], "del": [], "ddl_cols": [],
                "dropme": [], "rn": [], "seq": []}
        cu.check_client_history(
            "n1", snap,
            [{"op": "insert", "detail": {"ids": [1, 2, 3]}, "outcome": "acked"}],
            missed.append)
        self.assertTrue(any("LOST ACKED" in m for m in missed), missed)

    def test_extra_row_is_detected(self):
        px11 = sum(float(i) for i in range(11))
        err = cu.check_prefix(px11, 11, 10, self.row, "inject")
        self.assertIsNotNone(err)
        self.assertIn("PREFIX MISMATCH", err)

    def test_diverged_follower_is_detected(self):
        snaps = {"n1": {"ins": [1, 2, 3]}, "n2": {"ins": [1, 2, 4]}}
        msgs = cu.check_divergence(snaps, ("ins",), "inject")
        self.assertTrue(msgs)
        self.assertIn("DIVERGENCE ins", msgs[0])
        self.assertEqual(cu.check_divergence(
            {"n1": {"ins": [1, 2]}, "n2": {"ins": [1, 2]}}, ("ins",)), [])

    def test_partial_batch_is_detected(self):
        self.assertIsNotNone(cu.check_batch(13, 5, "inject"))
        self.assertIsNone(cu.check_batch(15, 5, "ok"))

    def test_diskfull_monitor_distinguishes_progress_from_hang(self):
        # A slow run that is still writing must not be reported as hung.
        self.assertEqual(cu.monitor_status(None, True, 100, 90, 90), "progressing")
        # Within the grace period, a stall is not yet a hang.
        self.assertEqual(cu.monitor_status(None, True, 90, 90, 5), "idle")
        # No progress for 20s with the server alive is a real hang.
        self.assertEqual(cu.monitor_status(None, True, 90, 90, 20), "hung")
        # A client error or a dead server ends the monitoring cleanly.
        self.assertEqual(cu.monitor_status("boom", True, 90, 90, 0), "stopped")
        self.assertEqual(cu.monitor_status(None, False, 90, 90, 0), "stopped")

    def test_self_test_proves_all_four_faults_are_nonvacuous(self):
        self.assertEqual(cu.self_test(verbose=False), 0)


class ReconcileRetryTests(unittest.TestCase):
    """A batch that errored client-side may still have landed on the
    leader (ack-mode timeout after log+apply).  The retry decision must
    come from the leader count, never from blind re-execution."""

    def test_not_landed_batch_retries(self):
        self.assertEqual(cu.reconcile_retry(500, 500, 525), "retry")

    def test_landed_batch_advances_without_retry(self):
        self.assertEqual(cu.reconcile_retry(525, 500, 525), "advance")

    def test_partial_batch_fails(self):
        self.assertEqual(cu.reconcile_retry(513, 500, 525), "fail")

    def test_beyond_batch_fails(self):
        self.assertEqual(cu.reconcile_retry(550, 500, 525), "fail")

    def test_lost_rows_fail(self):
        # count below the batch start: previously acked rows are gone.
        self.assertEqual(cu.reconcile_retry(475, 500, 525), "fail")
        self.assertEqual(cu.reconcile_retry(0, 500, 525), "fail")


class _FakeConn:
    """Scripted connection: each execute consumes one scripted outcome."""

    def __init__(self, cluster):
        self.cluster = cluster
        self.closed = False

    def execute(self, sql):
        cl = self.cluster
        rows = sql.count("),(") + 1 if "VALUES" in sql else 0
        cl.executed.append(rows)
        outcome = cl.script.pop(0)
        if outcome == "ok":
            cl.applied += rows
            return None
        if outcome == "timeout_applied":
            # Logged and applied locally, but the client sees an error.
            cl.applied += rows
            raise RuntimeError("ack-mode replicas=1 timeout; logged and applied locally")
        if outcome == "fail_not_applied":
            raise RuntimeError("connection to backend lost during batch execution")
        if outcome == "timeout_count_override":
            raise RuntimeError("ack-mode replicas=1 timeout; logged and applied locally")
        raise AssertionError(f"unknown scripted outcome {outcome!r}")

    def close(self):
        self.closed = True


class _FakeCluster:
    def __init__(self, script, count_override=None):
        self.script = list(script)
        self.count_override = count_override
        self.applied = 0
        self.executed = []
        self.gw_port = 1

    def conn(self, port):
        return _FakeConn(self)

    def leader_port(self):
        return 9999

    def leader_count(self):
        if self.count_override is not None:
            return self.count_override
        return self.applied


class IngestReconcileTests(unittest.TestCase):
    """Ingest(retry_transient=True) against a fake cluster (no server)."""

    def _ingest(self, script, stop=50, count_override=None):
        import importlib.util
        if importlib.util.find_spec("psycopg") is None:
            self.skipTest("psycopg not available in this environment")
        import chaos_cluster as cc
        cl = _FakeCluster(script, count_override=count_override)
        ing = cc.Ingest(cl, 0, stop, retry_transient=True)
        ing.start(); ing.join(timeout=30)
        self.assertFalse(ing.is_alive(), "ingest thread hung")
        return cl, ing

    def test_timed_out_but_applied_batch_is_not_reexecuted(self):
        # Batch 0 lands despite the ack timeout; batch 1 succeeds cleanly.
        cl, ing = self._ingest(["timeout_applied", "ok"])
        self.assertEqual(cl.executed, [25, 25])  # each batch executed exactly once
        self.assertEqual(cl.applied, 50)
        self.assertEqual(ing.acked, 50)
        self.assertEqual(ing.errors, 0)
        self.assertEqual(ing.reconciled, 1)
        self.assertEqual(ing.retries, 0)

    def test_not_applied_batch_is_retried(self):
        cl, ing = self._ingest(["fail_not_applied", "ok", "ok"])
        self.assertEqual(cl.executed, [25, 25, 25])  # batch 0 executed twice, applied once
        self.assertEqual(cl.applied, 50)
        self.assertEqual(ing.acked, 50)
        self.assertEqual(ing.errors, 0)
        self.assertEqual(ing.reconciled, 0)
        self.assertEqual(ing.retries, 1)

    def test_partial_batch_count_fails_without_retry(self):
        cl, ing = self._ingest(["timeout_count_override"], count_override=13)
        self.assertEqual(cl.executed, [25])  # never re-executed
        self.assertEqual(ing.acked, 0)
        self.assertEqual(ing.errors, 1)
        self.assertIn("reconcile failed", ing.last_error)

    def test_lost_acked_rows_fail(self):
        # Batch 0 acked cleanly (applied=25); batch 1 errors and the leader
        # count has dropped below the acked floor: explicit failure.
        cl, ing = self._ingest(["ok", "timeout_count_override"], count_override=0)
        self.assertEqual(cl.executed, [25, 25])
        self.assertEqual(ing.acked, 25)
        self.assertEqual(ing.errors, 1)
        self.assertIn("reconcile failed", ing.last_error)


if __name__ == "__main__":
    unittest.main(verbosity=2)
