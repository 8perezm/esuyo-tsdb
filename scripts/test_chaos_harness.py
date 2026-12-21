"""Durable, server-free tests for the shared chaos harness helpers.

Run with:  python3 -m unittest scripts/test_chaos_harness.py -v
(or ``python3 scripts/test_chaos_harness.py``).  No psycopg, no server, no
Linux-only syscalls are required, so these also run on the laptop.
"""
import contextlib
import io
import os
import pathlib
import sys
import tempfile
import time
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


class _FakeProc:
    def __init__(self, returncode=None):
        self._rc = returncode
        self.pid = 424242

    def poll(self):
        return self._rc

    @property
    def returncode(self):
        return self._rc


class ReadinessTests(unittest.TestCase):
    def test_scaled_timeout_grows_with_load_and_caps(self):
        self.assertEqual(cu.scaled_timeout(120.0, 180.0, load=0.0), 120.0)
        self.assertEqual(cu.scaled_timeout(120.0, 180.0, load=2.0), 120.0)
        self.assertGreater(cu.scaled_timeout(120.0, 180.0, load=6.0), 120.0)
        self.assertEqual(cu.scaled_timeout(120.0, 180.0, load=19.0), 180.0)
        self.assertEqual(cu.scaled_timeout(120.0, 180.0, load=None)
                         if cu.load1() is None else
                         cu.scaled_timeout(120.0, 180.0, load=0.0), 120.0)

    def test_wait_ready_succeeds_after_slow_start(self):
        calls = []

        def probe():
            calls.append(1)
            if len(calls) < 4:
                raise RuntimeError("still healing")

        with contextlib.redirect_stdout(io.StringIO()):
            attempts = cu.wait_ready("nodeX", 12345, _FakeProc(None), probe,
                                     timeout_s=10, poll_s=0.01)
        self.assertEqual(attempts, 4)
        self.assertEqual(len(calls), 4)

    def test_wait_ready_fails_fast_when_process_died(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "nodeX.log"
            log.write_text("boot line\nFATAL exploded marker\n")
            start = time.monotonic()
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                with self.assertRaises(SystemExit) as cm:
                    cu.wait_ready("nodeX", 12345, _FakeProc(3),
                                  lambda: None, workdir=td,
                                  log_paths=[log], timeout_s=60,
                                  poll_s=0.01)
            self.assertLess(time.monotonic() - start, 5)
            self.assertIn("exited code=3", str(cm.exception))
            printed = out.getvalue()
            self.assertIn(str(td), printed)
            self.assertIn("FATAL exploded marker", printed)

    def test_wait_ready_times_out_when_still_starting(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "nodeX.log"
            log.write_text("startup heal in progress\n")

            def probe():
                raise RuntimeError("connection refused")

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                with self.assertRaises(SystemExit) as cm:
                    cu.wait_ready("nodeX", 12345, _FakeProc(None), probe,
                                  workdir=td, log_paths=[log],
                                  timeout_s=0.3, poll_s=0.05)
            self.assertIn("did not become ready", str(cm.exception))
            self.assertIn("startup heal in progress", out.getvalue())

    def test_retry_until_succeeds_after_transient_failures(self):
        state = {"n": 0}

        def fn():
            state["n"] += 1
            if state["n"] < 3:
                raise RuntimeError("no leader yet")
            return "created"

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            result = cu.retry_until("CREATE TABLE via gateway", fn,
                                    timeout_s=10, initial_delay_s=0.01,
                                    max_delay_s=0.02)
        self.assertEqual(result, "created")
        self.assertEqual(state["n"], 3)
        self.assertIn("no leader yet", out.getvalue())

    def test_retry_until_is_bounded(self):
        def fn():
            raise RuntimeError("still no leader")

        out = io.StringIO()
        start = time.monotonic()
        with contextlib.redirect_stdout(out):
            with self.assertRaises(SystemExit) as cm:
                cu.retry_until("CREATE TABLE via gateway", fn,
                               workdir="/tmp/somewhere",
                               timeout_s=0.3, initial_delay_s=0.05,
                               max_delay_s=0.05)
        self.assertLess(time.monotonic() - start, 5)
        self.assertIn("never succeeded", str(cm.exception))

    def test_retry_until_fails_fast_when_watched_process_died(self):
        calls = []

        def fn():
            calls.append(1)
            return "ok"

        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as cm:
                cu.retry_until("CREATE TABLE via gateway", fn,
                               procs=[_FakeProc(2)], timeout_s=60)
        self.assertIn("exited code=2", str(cm.exception))
        self.assertEqual(calls, [])

    def test_log_tail_keeps_only_last_lines(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "n.log"
            log.write_text("\n".join(f"line{i}" for i in range(100)))
            tail = cu.log_tail(log, max_lines=5)
            self.assertEqual(tail.splitlines(),
                             [f"line{i}" for i in range(95, 100)])
            self.assertEqual(cu.log_tail(log.with_name("missing.log")), "")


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


class _FakePgError(Exception):
    def __init__(self, msg, sqlstate="40001"):
        super().__init__(msg)
        self.sqlstate = sqlstate


class _RaftFakeCluster:
    """Scripted cluster for raft_chaos.Ingest (BATCH=50 there)."""

    def __init__(self, script, count_override=None, count_unavailable=False):
        self.script = list(script)
        self.count_override = count_override
        self.count_unavailable = count_unavailable
        self.applied = 0
        self.executed = []

    def conn_factory(self):
        cl = self

        class _Conn:
            closed = False

            def execute(self, sql):
                rows = sql.count("),(") + 1 if "VALUES" in sql else 0
                cl.executed.append(rows)
                outcome = cl.script.pop(0)
                if outcome == "ok":
                    cl.applied += rows
                    return None
                if outcome == "applied_then_40001":
                    cl.applied += rows
                    raise _FakePgError("outcome unknown: write timed out")
                if outcome == "fail_not_applied":
                    raise _FakePgError("connection to backend lost", "08006")
                raise AssertionError(f"unknown scripted outcome {outcome!r}")

            def close(self):
                self.closed = True

        return _Conn()

    def leader_count(self):
        if self.count_unavailable:
            return None
        if self.count_override is not None:
            return self.count_override
        return self.applied


class RaftChaosIngestReconcileTests(unittest.TestCase):
    """raft_chaos resume Ingest (#28/#153): a batch that errors
    client-side after a leader kill may still have landed on the new
    leader. The resume ingest must reconcile against the leader
    count (never blind-retry, never halt on the first transient),
    and must record the SQLSTATE (the old harness discarded it)."""

    def _ingest(self, script, retry=True, **kw):
        import importlib.util
        if importlib.util.find_spec("psycopg") is None:
            self.skipTest("psycopg not available in this environment")
        import raft_chaos as rc
        cl = _RaftFakeCluster(script, **kw)
        ing = rc.Ingest(0, 100, 1, retry_transient=retry,
                        leader_count=cl.leader_count if retry else None,
                        conn_factory=cl.conn_factory)
        ing.start(); ing.join(timeout=30)
        self.assertFalse(ing.is_alive(), "ingest thread hung")
        return cl, ing

    def test_landed_batch_advances_without_reexecuting(self):
        cl, ing = self._ingest(["applied_then_40001", "ok"])
        self.assertEqual(cl.executed, [50, 50])
        self.assertEqual(cl.applied, 100)
        self.assertEqual(ing.acked, 100)
        self.assertEqual(ing.errors, 0)
        self.assertEqual(ing.reconciled, 1)
        self.assertEqual(ing.retries, 0)
        self.assertIn("sqlstate=40001", ing.last_error)

    def test_not_landed_batch_retries_on_fresh_conn(self):
        cl, ing = self._ingest(["fail_not_applied", "ok", "ok"])
        self.assertEqual(cl.executed, [50, 50, 50])
        self.assertEqual(cl.applied, 100)
        self.assertEqual(ing.acked, 100)
        self.assertEqual(ing.errors, 0)
        self.assertEqual(ing.retries, 1)
        self.assertIn("sqlstate=08006", ing.last_error)

    def test_partial_count_fails_without_reexecuting(self):
        cl, ing = self._ingest(["applied_then_40001"], count_override=13)
        self.assertEqual(cl.executed, [50])
        self.assertEqual(ing.acked, 0)
        self.assertEqual(ing.errors, 1)
        self.assertIn("reconcile failed", ing.last_error)
        self.assertIn("sqlstate=40001", ing.last_error)

    def test_unavailable_count_fails_without_reexecuting(self):
        cl, ing = self._ingest(["fail_not_applied"], count_unavailable=True)
        self.assertEqual(cl.executed, [50])
        self.assertEqual(ing.errors, 1)
        self.assertIn("reconcile failed", ing.last_error)

    def test_non_retry_mode_records_sqlstate_and_halts(self):
        cl, ing = self._ingest(["fail_not_applied"], retry=False)
        self.assertEqual(cl.executed, [50])
        self.assertEqual(ing.acked, 0)
        self.assertEqual(ing.errors, 1)
        self.assertIn("sqlstate=08006", ing.last_error)


class PortRespawnTests(unittest.TestCase):
    """Startup-only respawn on a bind conflict (#155): the allocated
    batch can be stolen between free_ports() returning and a child
    binding it, so startup re-runs allocation+spawn with a fresh batch
    -- but ONLY for a dead proc whose log shows EADDRINUSE."""

    EADDR = "FATAL cannot bind: Address already in use (os error 98)\n"

    def test_respawn_succeeds_on_second_attempt_after_bind_conflict(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "node.log"
            dead = _FakeProc(1)
            holder = {"pairs": [(dead, log)], "attempts": 0, "resets": 0}

            def start_once():
                holder["attempts"] += 1
                if holder["attempts"] == 1:
                    log.write_text(self.EADDR)
                    raise SystemExit("node exited before ready")
                return "started"

            def on_respawn():
                holder["resets"] += 1
                log.unlink(missing_ok=True)

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                result = cu.start_cluster_with_respawn(
                    start_once, lambda: holder["pairs"], on_respawn)
            self.assertEqual(result, "started")
            self.assertEqual(holder["attempts"], 2)
            self.assertEqual(holder["resets"], 1)
            self.assertIn("startup port collision", out.getvalue())

    def test_non_collision_death_raises_immediately_no_respawn(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "node.log"
            log.write_text("FATAL bad config, no such flag\n")
            calls = {"attempts": 0, "resets": 0}

            def start_once():
                calls["attempts"] += 1
                raise SystemExit("node exited before ready")

            def on_respawn():
                calls["resets"] += 1

            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(SystemExit):
                    cu.start_cluster_with_respawn(
                        start_once, [(_FakeProc(2), log)], on_respawn)
            self.assertEqual(calls["attempts"], 1)
            self.assertEqual(calls["resets"], 0)

    def test_persistent_collision_exhausts_attempts_then_raises(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "node.log"
            log.write_text(self.EADDR)
            calls = {"attempts": 0, "resets": 0}

            def start_once():
                calls["attempts"] += 1
                raise SystemExit("node exited before ready")

            def on_respawn():
                calls["resets"] += 1
                log.write_text(self.EADDR)  # next batch stolen too

            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(SystemExit):
                    cu.start_cluster_with_respawn(
                        start_once, [(_FakeProc(1), log)], on_respawn,
                        max_attempts=3)
            self.assertEqual(calls["attempts"], 3)
            self.assertEqual(calls["resets"], 2)

    def test_alive_proc_with_eaddrinuse_in_log_does_not_respawn(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "node.log"
            log.write_text(self.EADDR)
            calls = {"attempts": 0}

            def start_once():
                calls["attempts"] += 1
                raise SystemExit("did not become ready (timeout)")

            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(SystemExit):
                    cu.start_cluster_with_respawn(
                        start_once, [(_FakeProc(None), log)],
                        lambda: calls.__setitem__("attempts", 99))
            self.assertEqual(calls["attempts"], 1)

    def test_wipe_raft_meta_files_removes_only_root_meta(self):
        # The server persists raft meta NEXT TO each data dir
        # (<root>/node<N>.raft_meta.json); a respawn that wipes only the
        # data dirs leaves the previous attempt's vote behind and the
        # respawned cluster never elects.  The wipe must take the meta
        # files at the root and nothing else.
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            for name in ("node1.raft_meta.json", "node2.raft_meta.json",
                         "node3.raft_meta.json", "node1.log", "secret.txt"):
                (root / name).write_text("x")
            sub = root / "node1"
            sub.mkdir()
            (sub / "inner.raft_meta.json").write_text("x")
            (sub / ".repl_state").write_text("x")
            removed = cu.wipe_raft_meta_files(root)
            self.assertEqual(removed, 3)
            self.assertEqual(sorted(p.name for p in root.glob("*.raft_meta.json")), [])
            self.assertTrue((root / "node1.log").exists())
            self.assertTrue((root / "secret.txt").exists())
            self.assertTrue((sub / "inner.raft_meta.json").exists())
            self.assertTrue((sub / ".repl_state").exists())

    def test_wipe_raft_meta_files_missing_root_is_noop(self):
        with tempfile.TemporaryDirectory() as td:
            gone = pathlib.Path(td) / "does-not-exist"
            self.assertEqual(cu.wipe_raft_meta_files(gone), 0)

    def test_wait_ready_suppressed_context_prints_nothing(self):
        with tempfile.TemporaryDirectory() as td:
            log = pathlib.Path(td) / "nodeX.log"
            log.write_text("boot line\nFATAL exploded marker\n")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                with self.assertRaises(SystemExit) as cm:
                    cu.wait_ready("nodeX", 12345, _FakeProc(3), lambda: None,
                                  workdir=td, log_paths=[log], timeout_s=60,
                                  poll_s=0.01, print_context=False)
            self.assertEqual(out.getvalue(), "")
            self.assertFalse(hasattr(cm.exception, "_chaos_context_printed"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
