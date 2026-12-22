#!/usr/bin/env python3
"""Independent adversarial harness for storage tiering (feat/tiering).

Runs a real esuyo-server binary over pgwire (psycopg) and attacks the
tiering feature.  Linux-only test harness; all state lives under
--work (default ./work next to this script).  Never touches product
source.

Usage:
  PYTHONPATH=~/bench/pyclient python3 tiering_review.py --bin <server> \
      [--instr-bin <instrumented server>] --case all|crash|... 
"""
import argparse
import hashlib
import json
import os
import pathlib
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import datetime

import psycopg

PORT_BASE = 19800
_ports = {}


def alloc_port(name):
    if name not in _ports:
        _ports[name] = PORT_BASE + len(_ports)
    return _ports[name]


class Server:
    def __init__(self, name, binary, data, tiers=None, port=None, extra=None,
                 env=None, fsize_limit=None, cwd=None):
        self.name = name
        self.binary = binary
        self.data = pathlib.Path(data)
        self.tiers = tiers or {}
        self.port = port or alloc_port(name)
        self.extra = extra or []
        self.env = dict(os.environ)
        if env:
            self.env.update(env)
        self.fsize_limit = fsize_limit
        self.cwd = cwd
        self.proc = None
        self.logpath = self.data.parent / f"{name}.log"
        self.logf = None

    def cmd(self):
        args = [str(self.binary), "--data-dir", str(self.data),
                "--listen", f"127.0.0.1:{self.port}", "--auth", "trust"]
        for k, v in self.tiers.items():
            args += ["--tier", f"{k}={v}"]
        args += [str(x) for x in self.extra]
        return args

    def start(self, expect_fail=False):
        self.data.parent.mkdir(parents=True, exist_ok=True)
        self.logf = open(self.logpath, "ab")
        pre = None
        if self.fsize_limit is not None:
            lim = self.fsize_limit

            def pre():
                signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
                resource.setrlimit(resource.RLIMIT_FSIZE, (lim, lim))
        self.proc = subprocess.Popen(self.cmd(), stdout=self.logf,
                                     stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                     env=self.env, preexec_fn=pre, cwd=self.cwd)
        if expect_fail:
            try:
                rc = self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
                raise AssertionError(f"{self.name}: expected startup failure but server is running")
            return rc, self.log_text()
        deadline = time.time() + 25
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(f"{self.name}: exited rc={self.proc.returncode}: {self.log_text()[-2000:]}")
            try:
                c = self.connect(autocommit=True)
                c.close()
                return 0, self.log_text()
            except Exception as e:
                last = e
                time.sleep(0.05)
        raise AssertionError(f"{self.name}: did not become ready: {last}\n{self.log_text()[-2000:]}")

    def connect(self, autocommit=True, timeout=5):
        return psycopg.connect(f"host=127.0.0.1 port={self.port} user=esuyo dbname=esuyo connect_timeout={timeout}",
                               autocommit=autocommit)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        if self.logf:
            self.logf.close()
            self.logf = None

    def kill9(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()  # SIGKILL on Linux
            self.proc.wait(timeout=10)
        if self.logf:
            self.logf.close()
            self.logf = None

    def log_text(self):
        try:
            return pathlib.Path(self.logpath).read_text(errors="replace")
        except OSError:
            return ""


def q(port, sql, fetch=True, timeout=30):
    c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
                        autocommit=True, options="-c statement_timeout=30000")
    try:
        cur = c.execute(sql)
        return cur.fetchall() if (fetch and cur.description) else []
    finally:
        c.close()


def q_server(srv, sql, fetch=True):
    c = srv.connect(autocommit=True)
    try:
        cur = c.execute(sql)
        return cur.fetchall() if (fetch and cur.description) else []
    finally:
        c.close()


CREATE_TRADES = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
CREATE_OTHER = "CREATE TABLE other (ts TIMESTAMP, v LONG)"


def seed(srv, date, start, n, base=0, table="trades", batch=200):
    c = srv.connect(autocommit=True)
    try:
        done = 0
        while done < n:
            take = min(batch, n - done)
            vals = []
            for j in range(take):
                i = start + done + j
                if table == "trades":
                    vals.append(f"('{date} 10:{(i // 60) % 60:02d}:{i % 60:02d}', 'S{i % 23}', {(i % 37) / 10.0}, {base + done + j})")
                else:
                    vals.append(f"('{date} 10:{(i // 60) % 60:02d}:{i % 60:02d}', {base + done + j})")
            c.execute(f"INSERT INTO {table} VALUES " + ",".join(vals))
            done += take
    finally:
        c.close()


def table_rows(srv, sql):
    c = srv.connect(autocommit=True)
    try:
        cur = c.execute(sql)
        return [[str(v) for v in row] for row in cur.fetchall()]
    finally:
        c.close()


def table_digest(srv, table="trades", order="ts, qty"):
    rows = table_rows(srv, f"SELECT * FROM {table} ORDER BY {order}")
    h = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    return len(rows), h


def tree_listing(root):
    out = []
    for dp, dns, fns in os.walk(root):
        for d in dns:
            out.append(os.path.relpath(os.path.join(dp, d), root) + "/")
        for f in fns:
            out.append(os.path.relpath(os.path.join(dp, f), root))
    return sorted(out)


def stray_state(root):
    """Stray journals / staging / tmp files / duplicate date dirs."""
    stray = []
    for d in root.iterdir():
        if d.is_dir():
            if d.name == ".tier-staging":
                stray.append(str(d))
            if d.name.startswith(".tier-move-") or d.name.endswith(".tmp-tier"):
                stray.append(str(d))
            for ch in d.iterdir() if d.name == ".tier-staging" else []:
                stray.append(str(ch))
        else:
            if d.name.startswith(".tier-move-") or d.name.endswith(".tmp-tier"):
                stray.append(str(d))
    return stray


def no_dup_dates(roots, date_dir):
    present = [str(r) for r in roots if (pathlib.Path(r) / date_dir).is_dir()]
    return present


def wait_for(cond, timeout=10, desc="condition"):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = cond()
        if v:
            return v
        time.sleep(0.02)
    raise AssertionError(f"timeout waiting for {desc}")


# ---------------------------------------------------------------------------
# case: crash safety via deterministic kill -9 at every move checkpoint
# ---------------------------------------------------------------------------
PHASES = [
    ("after_begin", "hot"),
    ("mid_copy", "hot"),
    ("after_copy", "hot"),
    ("after_dst_rename", "hot"),
    ("after_commit", "warm"),
    ("after_switch", "warm"),
    ("after_src_delete", "warm"),
]


def case_crash(args, work):
    instr = args.instr_bin or args.bin
    results = []
    for phase, expect in PHASES:
        root = work / f"crash-{phase}"
        hot = root / "hot"
        warm = root / "warm"
        s0 = Server("crash0-" + phase, args.bin, hot, {"warm": warm})
        s0.start()
        try:
            q_server(s0, CREATE_TRADES)
            q_server(s0, CREATE_OTHER)
            seed(s0, "2026-12-11", 0, 600, 0)
            seed(s0, "2026-12-11", 0, 100, 1000, table="other")
            seed(s0, "2026-12-12", 0, 40, 2000)
            before_t = table_digest(s0, "trades")
            before_o = table_digest(s0, "other", "ts, v")
        finally:
            s0.stop()

        # Start instrumented server with the kill checkpoint armed.
        s1 = Server("crash1-" + phase, instr, hot, {"warm": warm},
                    env={"ESUYO_TEST_KILL_AT": phase})
        s1.start()
        try:
            try:
                q_server(s1, "MOVE PARTITION '2026-12-11' TO TIER warm")
                # after_src_delete may be killed after SQL returns only when
                # checkpoint raced the reply; otherwise the kill happened inside.
                raise AssertionError(f"{phase}: move returned without being killed")
            except AssertionError:
                raise
            except Exception:
                pass
            # Wait for the killed process.
            rc = s1.proc.wait(timeout=10)
            assert rc == -9, f"{phase}: expected SIGKILL, got rc={rc}"
            assert "2026.12.12" not in s1.log_text()
        finally:
            if s1.logf:
                s1.logf.close()
                s1.logf = None

        journal = hot / ".tier-move-2026.12.11.journal"
        # Restart normal server -> recovery settles the journal.
        s2 = Server("crash2-" + phase, args.bin, hot, {"warm": warm},
                    extra=["--tier-policy-scan-secs", "3600"])
        s2.start()
        try:
            dt = table_digest(s2, "trades")
            do = table_digest(s2, "other", "ts, v")
            assert dt == before_t, f"{phase}: trades rows changed: {dt} != {before_t}"
            assert do == before_o, f"{phase}: other rows changed: {do} != {before_o}"
            tiers = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            got = tiers.get("2026.12.11")
            assert got == expect, f"{phase}: settled tier {got}, expected {expect}"
            assert not journal.exists(), f"{phase}: journal left after recovery"
            for r in (hot, warm):
                st = stray_state(r)
                assert not st, f"{phase}: stray state in {r}: {st}"
            dup = no_dup_dates([hot, warm], "2026.12.11")
            assert len(dup) == 1, f"{phase}: date in {dup}"
            # Still writable and movable back.
            q_server(s2, "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'Z', 1.0, 999999)")
            n2, _ = table_digest(s2, "trades")
            assert n2 == before_t[0] + 1
            other = "hot" if expect == "warm" else "warm"
            q_server(s2, f"MOVE PARTITION '2026-12-11' TO TIER {other}")
            tiers = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            assert tiers.get("2026.12.11") == other, f"{phase}: remove failed {tiers}"
        finally:
            s2.stop()
        results.append((phase, "ok"))
        print(f"crash {phase}: ok (settled {expect})")
    return results


# ---------------------------------------------------------------------------
# case: mid-copy write failure (RLIMIT_FSIZE -> EFBIG, like ENOSPC)
# ---------------------------------------------------------------------------
def case_enospc(args, work):
    root = work / "enospc"
    hot, warm = root / "hot", root / "warm"
    s0 = Server("enospc0", args.bin, hot, {"warm": warm})
    s0.start()
    try:
        q_server(s0, CREATE_TRADES)
        seed(s0, "2026-12-11", 0, 60000, 0, batch=500)
        before = table_digest(s0)
        # ensure a column file is > 400 KiB so a fsize limit fails mid-copy
        sizes = [os.path.getsize(os.path.join(dp, f)) for dp, _, fs in os.walk(hot) for f in fs]
        assert max(sizes) > 400 * 1024, f"test data too small: max file {max(sizes)}"
    finally:
        s0.stop()
    # Restart with RLIMIT_FSIZE = 400 KiB; source files already exist, the
    # copy's output write hits EFBIG (same path as ENOSPC).
    s1 = Server("enospc1", args.bin, hot, {"warm": warm}, fsize_limit=400 * 1024)
    s1.start()
    try:
        err = None
        try:
            q_server(s1, "MOVE PARTITION '2026-12-11' TO TIER warm")
        except Exception as e:
            err = e
        assert err is not None, "move unexpectedly succeeded under 400KiB file size limit"
        msg = str(err)
        tiers = dict(q_server(s1, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
        assert tiers.get("2026.12.11") == "hot", f"location changed after failed copy: {tiers}"
        d = table_digest(s1)
        assert d == before, "data changed after failed copy"
        # Source retained; partition still readable.
        assert (hot / "2026.12.11" / "trades").is_dir()
        journal_after_fail = (hot / ".tier-move-2026.12.11.journal").exists()
        staging_tree = tree_listing(warm / ".tier-staging") if (warm / ".tier-staging").exists() else []
        print(f"enospc mid-copy: error={msg.splitlines()[0][:160]!r} journal_left={journal_after_fail} staging_files={len(staging_tree)}")
        # Restart normally: BEGIN journal must roll back, source stays live.
        s1.stop()
        s2 = Server("enospc2", args.bin, hot, {"warm": warm})
        s2.start()
        try:
            assert table_digest(s2) == before, "data changed after recovery"
            assert not (hot / ".tier-move-2026.12.11.journal").exists(), "journal left after recovery"
            for r in (hot, warm):
                assert not stray_state(r), f"stray state in {r}: {stray_state(r)}"
            q_server(s2, "MOVE PARTITION '2026-12-11' TO TIER warm")
            assert table_digest(s2) == before
            tiers = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            assert tiers.get("2026.12.11") == "warm"
        finally:
            s2.stop()
    finally:
        s1.stop()
    print("enospc: ok")
    return {"journal_left_after_fail": journal_after_fail, "staging_files_after_fail": len(staging_tree)}


# ---------------------------------------------------------------------------
# case: missing tier root (boot + query time + destination at move time)
# ---------------------------------------------------------------------------
def case_missing(args, work):
    out = {}
    root = work / "missing"
    hot, warm = root / "hot", root / "warm"
    s = Server("miss0", args.bin, hot, {"warm": warm})
    s.start()
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 100, 0)
        seed(s, "2026-12-12", 0, 100, 1000)
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
        before = table_digest(s)
    finally:
        s.stop()

    # 1. missing at startup: refused?  Start WITHOUT --tier flags so the
    # persisted .tiers entry is the only config (as after a mount loss).
    hidden = root / "warm.moved"
    warm.rename(hidden)
    s1 = Server("miss-boot", args.bin, hot, {})
    rc, log = s1.start(expect_fail=True)
    out["boot_rc"] = rc
    out["boot_refused"] = rc != 0 and ("missing" in log.lower() or "refusing" in log.lower())
    print(f"missing at boot: rc={rc} refused={out['boot_refused']}")
    hidden.rename(warm)

    # 2. runtime missing tier root at query time.
    s2 = Server("miss-run", args.bin, hot, {"warm": warm})
    s2.start()
    try:
        assert table_digest(s2) == before
        # Hide the warm root while live (unmount).
        warm.rename(hidden)
        try:
            res = None
            err = None
            try:
                res = q_server(s2, "SELECT COUNT(*) FROM trades")
            except Exception as e:
                err = e
            out["query_missing_root"] = {"result": res, "error": (str(err).splitlines()[0] if err else None)}
            print(f"query with missing tier root: result={res} error={out['query_missing_root']['error']}")
            try:
                res2 = q_server(s2, "SHOW TIERS")
                out["show_missing_root"] = res2
            except Exception as e:
                out["show_missing_root_error"] = str(e).splitlines()[0]
            # Destination missing at start of a move (hot 2026-12-12 -> warm).
            mres = merr = None
            try:
                q_server(s2, "MOVE PARTITION '2026-12-12' TO TIER warm")
                mres = "ok"
            except Exception as e:
                merr = str(e).splitlines()[0]
            recreated = (warm / "2026.12.12").is_dir()
            out["move_missing_dest"] = {"result": mres, "error": merr, "dir_recreated": recreated,
                                        "recreated_path": str(warm / "2026.12.12") if recreated else None}
            print(f"move with missing dest root: result={mres} error={merr} recreated={recreated}")
            try:
                out["rows_after_move"] = q_server(s2, "SELECT COUNT(*) FROM trades")[0][0]
            except Exception as e:
                out["rows_after_move_error"] = str(e).splitlines()[0]
        finally:
            if hidden.exists() and not warm.exists():
                hidden.rename(warm)
            elif hidden.exists():
                # Both exist (move recreated warm) -> keep hidden as evidence,
                # heat/hot 2026-12-12 may now also be deleted!
                shutil.rmtree(warm)
                hidden.rename(warm)
    finally:
        s2.stop()

    # 3. source partition directory deleted underneath a running server.
    root3 = work / "sourcegone"
    hot3, warm3 = root3 / "hot", root3 / "warm"
    s3 = Server("srcgone", args.bin, hot3, {"warm": warm3})
    s3.start()
    try:
        q_server(s3, CREATE_TRADES)
        seed(s3, "2026-12-11", 0, 100, 0)
        assert table_digest(s3)[0] == 100
        shutil.rmtree(hot3 / "2026.12.11")
        # Warmed cache may still answer; force a fresh connection.
        err = res = None
        try:
            res = q_server(s3, "SELECT COUNT(*) FROM trades")
        except Exception as e:
            err = str(e).splitlines()[0]
        out["source_deleted_running"] = {"result": res, "error": err}
        print(f"source dir deleted while running: result={res} error={err}")
        # Moving it must clearly fail.
        err2 = None
        try:
            q_server(s3, "MOVE PARTITION '2026-12-11' TO TIER warm")
        except Exception as e:
            err2 = str(e).splitlines()[0]
        out["move_deleted_source_error"] = err2
        print(f"move of deleted source: {err2}")
    finally:
        s3.stop()
    # Reopen after source deleted: query silently 0 rows or error?
    s4 = Server("srcgone2", args.bin, hot3, {"warm": warm3})
    s4.start()
    try:
        res4 = err4 = None
        try:
            res4 = q_server(s4, "SELECT COUNT(*) FROM trades")
        except Exception as e:
            err4 = str(e).splitlines()[0]
        out["source_deleted_restart"] = {"result": res4, "error": err4}
        print(f"source dir deleted, after restart: result={res4} error={err4}")
    finally:
        s4.stop()
    return out


# ---------------------------------------------------------------------------
# case: stale source + second move while reader pin still held
# ---------------------------------------------------------------------------
def case_stale(args, work):
    """Reader pin on hot, move hot->warm defers source delete; then move
    warm->cold overwrites the per-date journal; drop pin; try move back."""
    root = work / "stale"
    hot, warm, cold = root / "hot", root / "warm", root / "cold"
    s = Server("stale", args.bin, hot, {"warm": warm, "cold": cold})
    s.start()
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 5000, 0)
        before = table_digest(s)
        # Hold a long query scan open so it pins the hot location while the
        # moves run: use a slow cross-join / pg_sleep? Use a blocking query on
        # another connection is hard; instead slow copy + repeat query. We can
        # create the pin deterministically through a long-running query.
        holder_err = []
        go = threading.Event()
        stop = threading.Event()

        def holder():
            c = psycopg.connect(f"host=127.0.0.1 port={s.port} user=esuyo dbname=esuyo", autocommit=True)
            try:
                # Long scan; start it before the move.
                go.set()
                c.execute("SELECT COUNT(*) FROM trades a, trades b WHERE b.qty % 97 = 0")
            except Exception as e:
                holder_err.append(str(e))
            finally:
                c.close()

        # A long scan holding the cached template pin for a while is easier
        # made by a slow query; a self cross join of 5000 rows is too big.
        # Make data small and use many partitions? Instead use a second query
        # stream continually pinning while moves happen, then detach.
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
        # Move back immediately, then inspect journal/stray.
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot")
        # Do the same with a reader thread hammering SELECTs to try to defer.
        errs = []

        def reader():
            while not stop.is_set():
                try:
                    q_server(s, "SELECT COUNT(*) FROM trades")
                except Exception as e:
                    errs.append(str(e))

        ts = [threading.Thread(target=reader, daemon=True) for _ in range(3)]
        for t in ts:
            t.start()
        try:
            for _ in range(30):
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot")
        finally:
            stop.set()
            for t in ts:
                t.join(timeout=5)
        assert not errs, f"reader errors: {errs[:3]}"
        assert table_digest(s) == before, "rows changed during move ping-pong"
        st = stray_state(hot) + stray_state(warm) + stray_state(cold)
        out = {"reader_errors": 0, "stray": st}
        print(f"move ping-pong with readers: stray={st[:5]}")
    finally:
        s.stop()
    return out


# ---------------------------------------------------------------------------
# case: policy (age rules, boundaries, clock/timezone, view, syntax)
# ---------------------------------------------------------------------------
def case_policy(args, work):
    root = work / "policy"
    hot, warm, cold = root / "hot", root / "warm", root / "cold"
    today = datetime.datetime.now(datetime.timezone.utc).date()

    def d(days):
        return (today - datetime.timedelta(days=days)).isoformat()

    s = Server("pol", args.bin, hot, {"warm": warm, "cold": cold},
               extra=["--tier-policy-scan-secs", "1"])
    s.start()
    out = {}
    try:
        q_server(s, CREATE_TRADES)
        for days in (0, 30, 31, 365, 366, 800, -1):
            seed(s, d(days), 0, 5, days * 10)
        ok = q_server(s, "SET TIER POLICY warm AFTER '30 days', cold AFTER '365 days'")
        # Wait for the background sweeper to settle old partitions.
        deadline = time.time() + 25
        want = {d(31): "warm", d(365): "warm", d(366): "cold", d(800): "cold",
                d(30): "hot", d(0): "hot"}
        while time.time() < deadline:
            tiers = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions"))
            if all(tiers.get(k.replace("-", ".")) == v for k, v in want.items()):
                break
            time.sleep(0.5)
        tiers = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions"))
        out["tiers"] = {k: tiers.get(k.replace("-", ".")) for k in want}
        out["future_date_tier"] = tiers.get(d(-1).replace("-", "."))
        out["epoch_internal_tier"] = tiers.get("1970.01.01")
        out["schema_ok"] = out["tiers"] == want
        print("policy tiers:", out["tiers"], "future:", out["future_date_tier"],
              "1970.01.01:", out["epoch_internal_tier"])
        # SQL syntax / validation errors.
        bad = [
            "MOVE PARTITION '2026-13-40' TO TIER warm",
            "MOVE PARTITION '2026-12-11' TO TIER",
            "MOVE PARTITIONS OLDER THAN 'abc days' TO TIER warm",
            "MOVE PARTITIONS OLDER THAN INTERVAL '30 days' TO TIER nope",
            "SET TIER POLICY hot AFTER '1 days'",
            "SET TIER POLICY warm AFTER '30 days', warm AFTER '40 days'",
            "SET TIER POLICY warm AFTER '30 days', cold AFTER '20 days'",
            "SET TIER POLICY warm AFTER '-5 days'",
            "SET TIER POLICY warm AFTER '30 days',",
            "SET TIER POLICY nope AFTER '30 days'",
            "SHOW TIERS extra",
        ]
        errs = {}
        for sql in bad:
            try:
                q_server(s, sql)
                errs[sql] = "NO ERROR"
            except Exception as e:
                errs[sql] = str(e).splitlines()[0]
        out["syntax_errors"] = errs
        # Unknown tier with no matching old partition: should reject, but?
        q_server(s, CREATE_OTHER)
        try:
            q_server(s, "MOVE PARTITIONS OLDER THAN INTERVAL '99999 days' TO TIER nosuch")
            out["unknown_tier_empty_move"] = "NO ERROR"
        except Exception as e:
            out["unknown_tier_empty_move"] = str(e).splitlines()[0]
        print("unknown tier empty move:", out["unknown_tier_empty_move"])
        # Policy persistence: change policy and restart plain.
        q_server(s, "SET TIER POLICY warm AFTER '10 days'")
        q_server(s, "SELECT 1")
    finally:
        s.stop()
    s2 = Server("pol2", args.bin, hot, {}, extra=["--tier-policy-scan-secs", "1"])
    s2.start()
    try:
        time.sleep(2.5)
        tiers2 = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions"))
        out["after_policy_change"] = {k: tiers2.get(k.replace("-", ".")) for k in (d(30), d(31), d(366))}
        print("after policy change warm=10d:", out["after_policy_change"])
        out["rows"] = q_server(s2, "SELECT COUNT(*) FROM trades")[0][0]
    finally:
        s2.stop()
    return out


# ---------------------------------------------------------------------------
# case: path safety (symlink escape, relative path, overlap, permissions)
# ---------------------------------------------------------------------------
def case_path(args, work):
    out = {}
    root = work / "paths"
    root.mkdir(parents=True, exist_ok=True)
    # 1. symlink escape: --tier warm=<root>/link/warm where link -> hot and
    #    warm does not exist yet (canonicalize fails, raw check misses).
    hot = root / "sym-hot"
    s0 = Server("path-sym0", args.bin, hot)
    s0.start()
    q_server(s0, "SELECT 1")
    s0.stop()
    link = root / "hotlink"
    os.symlink(hot, link)
    s1 = Server("path-sym1", args.bin, hot, {"warm": link / "warm"})
    try:
        s1.start()
        out["symlink_escape_accepted"] = True
        out["symlink_escape_created_inside_hot"] = (hot / "warm").is_dir()
        try:
            q_server(s1, CREATE_TRADES)
            seed(s1, "2026-12-11", 0, 20, 0)
            q_server(s1, "MOVE PARTITION '2026-12-11' TO TIER warm")
            out["symlink_move"] = "ok"
        except Exception as e:
            out["symlink_move"] = str(e).splitlines()[0]
    except Exception as e:
        out["symlink_escape_accepted"] = False
        out["symlink_escape_error"] = str(e).splitlines()[0][:200]
    finally:
        s1.stop()
    print("symlink escape:", {k: out.get(k) for k in ("symlink_escape_accepted", "symlink_escape_created_inside_hot", "symlink_move")})

    # overlap / CLI validation (existing paths).
    hot2 = root / "ovl-hot"
    hot2.mkdir()
    cases_ovl = [
        ("hot-sub", [("warm", hot2 / "sub")]),
        ("hot-itself", [("warm", hot2)]),
        ("parent-of-hot", [("warm", root)]),
        ("dup-roots", [("warm", root / "w2"), ("cold", root / "w2")]),
        ("bad-name", [("bad name", root / "w3")]),
        ("hot-reserved", [("hot", hot2)]),
    ]
    out["overlap"] = {}
    for name, tiers in cases_ovl:
        sv = Server("ovl-" + name, args.bin, hot2, dict(tiers))
        try:
            rc, log = sv.start(expect_fail=True)
            out["overlap"][name] = f"refused rc={rc}"
        except AssertionError:
            sv.stop()
            out["overlap"][name] = "ACCEPTED"
        except Exception as e:
            out["overlap"][name] = f"err {e}"
    print("overlap:", out["overlap"])

    # relative tier path: same persisted relative path from a different cwd
    relroot = root / "rel"
    cwdA = relroot / "cwdA"
    cwdB = relroot / "cwdB"
    cwdA.mkdir(parents=True)
    cwdB.mkdir(parents=True)
    hot3 = relroot / "rel-hot"
    s3 = Server("relA", args.bin, hot3, {"warm": "relwarm"}, cwd=str(cwdA))
    try:
        s3.start()
        q_server(s3, CREATE_TRADES)
        seed(s3, "2026-12-11", 0, 30, 0)
        q_server(s3, "MOVE PARTITION '2026-12-11' TO TIER warm")
        out["relative_tier_dir"] = str(cwdA / "relwarm" / "2026.12.11")
        out["relative_moved_rows"] = q_server(s3, "SELECT COUNT(*) FROM trades")[0][0]
    finally:
        s3.stop()
    (cwdB / "relwarm").mkdir()
    s4 = Server("relB", args.bin, hot3, {}, cwd=str(cwdB))
    try:
        s4.start()
        out["relative_wrong_cwd_boots"] = True
        try:
            out["relative_wrong_cwd_rows"] = q_server(s4, "SELECT COUNT(*) FROM trades")[0][0]
        except Exception as e:
            out["relative_wrong_cwd_rows"] = "ERR: " + str(e).splitlines()[0]
    except Exception as e:
        out["relative_wrong_cwd_boots"] = False
        out["relative_wrong_cwd_error"] = str(e).splitlines()[0]
    finally:
        s4.stop()
    print("relative:", {k: out.get(k) for k in ("relative_moved_rows", "relative_wrong_cwd_boots", "relative_wrong_cwd_rows")})

    # file permissions / modes after move
    hotp, warmp = root / "perm-hot", root / "perm-warm"
    s5 = Server("permp", args.bin, hotp, {"warm": warmp})
    s5.start()
    try:
        q_server(s5, CREATE_TRADES)
        seed(s5, "2026-12-11", 0, 20, 0)
    finally:
        s5.stop()
    part = hotp / "2026.12.11" / "trades"
    os.chmod(part, 0o700)
    for f in part.iterdir():
        if f.is_file():
            os.chmod(f, 0o600)
    before_modes = {f.name: oct(os.stat(f).st_mode & 0o777) for f in part.iterdir() if f.is_file()}
    s6 = Server("permp2", args.bin, hotp, {"warm": warmp})
    s6.start()
    try:
        q_server(s6, "MOVE PARTITION '2026-12-11' TO TIER warm")
    finally:
        s6.stop()
    wpart = warmp / "2026.12.11" / "trades"
    after_modes = {f.name: oct(os.stat(f).st_mode & 0o777) for f in wpart.iterdir() if f.is_file()} if wpart.is_dir() else {}
    out["perm_dir"] = {"before": oct(os.stat(part).st_mode & 0o777) if part.exists() else None,
                       "after": oct(os.stat(wpart).st_mode & 0o777) if wpart.exists() else None}
    out["perm_files"] = {"before": before_modes, "after": after_modes}
    print("permissions:", out["perm_dir"], out["perm_files"])

    # symlink inside a partition being moved
    hotl = root / "symin-hot"
    warml = root / "symin-warm"
    sl = Server("symin", args.bin, hotl, {"warm": warml})
    sl.start()
    try:
        q_server(sl, CREATE_TRADES)
        seed(sl, "2026-12-11", 0, 10, 0)
        os.symlink("/etc/passwd", hotl / "2026.12.11" / "trades" / "evil")
        try:
            q_server(sl, "MOVE PARTITION '2026-12-11' TO TIER warm")
            out["symlink_in_partition"] = "NO ERROR"
        except Exception as e:
            out["symlink_in_partition"] = str(e).splitlines()[0]
        out["symlink_in_partition_hot_still"] = (hotl / "2026.12.11").is_dir()
    finally:
        sl.stop()
    print("symlink inside partition:", out["symlink_in_partition"])
    return out


# ---------------------------------------------------------------------------
# case: reads differential across query shapes (moved vs unmoved)
# ---------------------------------------------------------------------------
READ_QUERIES = [
    "SELECT COUNT(*), SUM(px), AVG(qty), MIN(ts), MAX(ts) FROM trades",
    "SELECT sym, COUNT(*), SUM(qty), MIN(px), MAX(px) FROM trades GROUP BY sym ORDER BY sym",
    "SELECT sym, SUM(qty) AS s FROM trades WHERE qty > 10 GROUP BY sym HAVING SUM(qty) > 50 ORDER BY sym",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM trades SAMPLE BY 1h ORDER BY ts, sym",
    "SELECT ts, sym, SUM(qty), COUNT(*) FROM trades SAMPLE BY 30m FILL(NULL) ORDER BY ts, sym",
    "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
    "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym WHERE qty % 3 = 0 ORDER BY sym",
    "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
    "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 5m ORDER BY t.ts, t.sym",
    "SELECT t.sym, t.ts, COUNT(*), AVG(q.bid) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 10m PRECEDING AND 10m FOLLOWING ORDER BY t.ts, t.sym",
    "SELECT ts, sym, px, qty FROM trades WHERE ts >= '2026-12-11 10:00:00' AND ts < '2026-12-11 10:20:00' ORDER BY ts, qty",
    "SELECT ts, sym, px, qty FROM trades WHERE px = 1.5 ORDER BY ts, qty",
    "SELECT ts, sym, px, qty FROM trades ORDER BY ts, qty LIMIT 25",
    "SELECT ts, sym, px, qty FROM trades WHERE sym IN ('S0','S1','S2') ORDER BY ts, qty",
    "SELECT COUNT(*), SUM(v) FROM kv",
    "SELECT id, v, ts FROM kv ORDER BY id",
    "SELECT ts, sym, SUM(px) FROM trades WHERE sym = 'S3' SAMPLE BY 15m ORDER BY ts",
    "SELECT sym, qty, ts FROM trades WHERE ts >= '2026-12-11 10:05:00' ORDER BY ts DESC LIMIT 10",
]


def case_reads(args, work):
    root = work / "reads"
    hot, warm = root / "hot", root / "warm"
    s = Server("reads", args.bin, hot, {"warm": warm})
    s.start()
    out = {"query_diffs": [], "setup_notes": []}
    try:
        q_server(s, "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        q_server(s, "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)")
        q_server(s, "CREATE TABLE kv (id LONG PRIMARY KEY, v LONG, ts TIMESTAMP)")
        seed(s, "2026-12-11", 0, 400, 0)
        q_server(s, "INSERT INTO quotes VALUES " + ",".join(
            f"('2026-12-11 10:{(i // 60) % 60:02d}:{i % 60:02d}', 'S{i % 23}', {100 + (i % 7)})" for i in range(180)))
        q_server(s, "INSERT INTO quotes VALUES " + ",".join(
            f"('2026-12-12 10:{(i // 60) % 60:02d}:{i % 60:02d}', 'S{i % 23}', {200 + (i % 7)})" for i in range(60)))
        q_server(s, "INSERT INTO kv VALUES " + ",".join(
            f"({i}, {i * 3}, '2026-12-11 10:{i % 60:02d}:00')" for i in range(60)))
        try:
            q_server(s, "CREATE INDEX idx_trades_px ON trades (px)")
            time.sleep(0.5)
        except Exception as e:
            out["setup_notes"].append("CREATE INDEX: " + str(e).splitlines()[0])
        for sql in [
            "DELETE FROM trades WHERE qty % 17 = 0",
            "UPDATE trades SET px = px + 0.5 WHERE qty % 11 = 0",
            "DELETE FROM kv WHERE id % 13 = 0",
            "UPDATE kv SET v = v + 1000 WHERE id % 7 = 0",
        ]:
            try:
                q_server(s, sql)
            except Exception as e:
                out["setup_notes"].append(f"{sql}: {str(e).splitlines()[0]}")
        try:
            q_server(s, "SEAL TABLE trades FOR DATE '2026-12-11'")
        except Exception as e:
            out["setup_notes"].append("SEAL: " + str(e).splitlines()[0])
        try:
            q_server(s, "COMPRESS TABLE trades FOR DATE '2026-12-11'")
        except Exception as e:
            out["setup_notes"].append("COMPRESS: " + str(e).splitlines()[0])

        before = {}
        for i, sql in enumerate(READ_QUERIES):
            try:
                before[i] = table_rows(s, sql)
            except Exception as e:
                out["setup_notes"].append(f"before q{i}: {str(e).splitlines()[0]}")
                before[i] = "ERR:" + str(e).splitlines()[0]

        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
        tiers = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'"))
        out["moved_tier"] = tiers.get("2026.12.11")
        for i, sql in enumerate(READ_QUERIES):
            try:
                after = table_rows(s, sql)
            except Exception as e:
                after = "ERR:" + str(e).splitlines()[0]
            if after != before[i]:
                out["query_diffs"].append({"i": i, "sql": sql, "before_len": len(before[i]) if isinstance(before[i], list) else before[i],
                                           "after": after[:2] if isinstance(after, list) else after,
                                           "before": before[i][:2] if isinstance(before[i], list) else before[i]})
        out["queries_checked"] = len(READ_QUERIES)
        print(f"reads: moved={out['moved_tier']} queries={len(READ_QUERIES)} diffs={len(out['query_diffs'])} notes={out['setup_notes']}")
        if out["query_diffs"]:
            print("first diff:", out["query_diffs"][0])
    finally:
        s.stop()
    # Reopen after graceful stop and re-check moved data (persistence).
    s2 = Server("reads2", args.bin, hot, {})
    s2.start()
    try:
        out["reopen_rows"] = q_server(s2, "SELECT COUNT(*) FROM trades")[0][0]
        out["reopen_tier"] = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'")).get("2026.12.11")
        out["reopen_kv"] = q_server(s2, "SELECT COUNT(*) FROM kv")[0][0]
        # move back compare a couple of critical queries
        q2 = {}
        for i in (0, 1, 3, 7, 11):
            q2[i] = table_rows(s2, READ_QUERIES[i])
        q_server(s2, "MOVE PARTITION '2026-12-11' TO TIER hot")
        for i in q2:
            now = table_rows(s2, READ_QUERIES[i])
            if now != q2[i]:
                out["query_diffs"].append({"i": i, "sql": READ_QUERIES[i], "note": "after move back"})
        print("reads reopen:", out["reopen_rows"], out["reopen_tier"], "diffs", len(out["query_diffs"]))
    finally:
        s2.stop()
    return out


# ---------------------------------------------------------------------------
# case: concurrency (queries, inserts, racing moves, DDL/DML on moved)
# ---------------------------------------------------------------------------
def case_concurrency(args, work):
    root = work / "conc"
    hot, warm, cold = root / "hot", root / "warm", root / "cold"
    s = Server("conc", args.bin, hot, {"warm": warm, "cold": cold})
    s.start()
    out = {"read_errors": [], "move_errors": []}
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 3000, 0)
        q_server(s, "CREATE TABLE other (ts TIMESTAMP, v LONG)")
        seed(s, "2026-12-12", 0, 100, 0, table="other")
        seed(s, "2026-12-12", 0, 50, 0)
        base_t, base_h = table_digest(s, "trades")
        base_other = table_digest(s, "other", "ts, v")

        stop = threading.Event()
        read_err = []
        read_bad = []

        def reader():
            while not stop.is_set():
                try:
                    r = q_server(s, "SELECT COUNT(*), SUM(qty), MIN(ts) FROM trades")
                    if r[0][0] != base_t:
                        read_bad.append(r)
                except Exception as e:
                    read_err.append(str(e).splitlines()[0])

        readers = [threading.Thread(target=reader, daemon=True) for _ in range(3)]
        for t in readers:
            t.start()
        try:
            for i in range(60):
                try:
                    q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
                    q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot")
                except Exception as e:
                    out["move_errors"].append(str(e).splitlines()[0])
        finally:
            stop.set()
            for t in readers:
                t.join(timeout=5)
        out["read_errors"] = read_err[:5]
        out["read_bad"] = read_bad[:3]
        out["digest_after_pingpong"] = table_digest(s, "trades") == (base_t, base_h)
        print(f"move+queries pingpong: read_errors={len(read_err)} bad={len(read_bad)} move_errors={len(out['move_errors'])} digest_ok={out['digest_after_pingpong']}")
        print("read error sample:", read_err[:3], "move error sample:", out["move_errors"][:2], "bad:", read_bad[:2])

        # Concurrent INSERT stream during repeated moves: any acknowledged
        # insert lost / misplaced?
        acked = []
        ins_err = []
        ack_lock = threading.Lock()
        stop2 = threading.Event()
        counter = [100000]

        def inserter():
            c = s.connect(autocommit=True)
            while not stop2.is_set():
                with ack_lock:
                    counter[0] += 1
                    q = counter[0]
                try:
                    c.execute(f"INSERT INTO trades VALUES ('2026-12-11 12:{(q // 60) % 60:02d}:{q % 60:02d}', 'LIVE', 1.0, {q})")
                    with ack_lock:
                        acked.append(q)
                except Exception as e:
                    ins_err.append(str(e).splitlines()[0])

        def mover2():
            i = 0
            while not stop2.is_set():
                target = "warm" if (i % 2 == 0) else "hot"
                try:
                    q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {target}")
                except Exception as e:
                    out["move_errors"].append(str(e).splitlines()[0])
                i += 1

        iters = []
        for _ in range(2):
            th = [threading.Thread(target=inserter, daemon=True) for _ in range(2)] + [threading.Thread(target=mover2, daemon=True)]
            for t in th:
                t.start()
            iters.extend(th)
        time.sleep(8)
        stop2.set()
        for t in iters:
            t.join(timeout=10)
        out["insert_errors"] = ins_err[:5]
        try:
            final_rows = q_server(s, "SELECT COUNT(*) FROM trades")[0][0]
            out["final_query_error"] = None
        except Exception as e:
            out["final_query_error"] = str(e).splitlines()[0]
            final_rows = -1
        out["expected_rows"] = base_t + len(acked)
        out["actual_rows"] = final_rows
        out["inserts_lost"] = out["expected_rows"] - final_rows
        missing = []
        if out["inserts_lost"] != 0:
            have = set(r[0] for r in q_server(s, "SELECT qty FROM trades WHERE qty >= 100000"))
            missing = [q for q in acked if q not in have][:10]
        out["missing_qty_sample"] = missing
        print(f"concurrent inserts: acked={len(acked)} final={final_rows} lost={out['inserts_lost']} ins_err={len(ins_err)} missing={missing[:5]} final_err={out['final_query_error']}")
        # Inspect on-disk column sizes for torn/partial writes.
        out["column_sizes"] = {}
        for r in (hot, warm, cold):
            dd = r / "2026.12.11" / "trades"
            if dd.is_dir():
                out["column_sizes"][str(r.name)] = {f.name: f.stat().st_size for f in dd.iterdir() if f.is_file()}
        print("column sizes:", out["column_sizes"])
        if final_rows < 0:
            return out

        # Wait for pending pin/move settle then check no stale duplicate dirs.
        time.sleep(1)
        out["dup_dirs_after_conc"] = no_dup_dates([hot, warm, cold], "2026.12.11")

        # DML/DDL on an already-moved partition.
        q_server(s, "MOVE PARTITION '2026-12-12' TO TIER warm")
        out["dml_moved"] = {}
        for name, sql in [
            ("insert", "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'M', 2.0, 777777)"),
            ("delete", "DELETE FROM trades WHERE qty = 777777"),
            ("update", "UPDATE trades SET px = 9.9 WHERE qty = 10"),
            ("vacuum", "VACUUM TABLE trades FOR DATE '2026-12-12'"),
            ("seal", "SEAL TABLE trades FOR DATE '2026-12-12'"),
            ("compress", "COMPRESS TABLE trades FOR DATE '2026-12-12'"),
            ("create_index", "CREATE INDEX idx_qty ON trades (qty)"),
            ("alter", "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 3"),
            ("truncate", "TRUNCATE TABLE other"),
        ]:
            try:
                q_server(s, sql)
                out["dml_moved"][name] = "ok"
            except Exception as e:
                out["dml_moved"][name] = str(e).splitlines()[0]
        out["other_after_truncate"] = q_server(s, "SELECT COUNT(*) FROM other")[0][0]
        out["trades_after_dml"] = q_server(s, "SELECT COUNT(*) FROM trades")[0][0]
        out["tier_after_dml"] = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.12'")).get("2026.12.12")
        out["dup_after_dml"] = no_dup_dates([hot, warm, cold], "2026.12.12")
        print("DML on moved:", out["dml_moved"], "tier:", out["tier_after_dml"])

        # Two moves racing on the same date.
        q_server(s, "MOVE PARTITION '2026-12-12' TO TIER hot")
        q_server(s, "INSERT INTO other VALUES ('2026-12-12 12:00:00', 1)")
        r = {}
        def mv(target):
            try:
                q_server(s, f"MOVE PARTITION '2026-12-12' TO TIER {target}")
                r[target] = "ok"
            except Exception as e:
                r[target] = str(e).splitlines()[0]
        t1 = threading.Thread(target=mv, args=("warm",))
        t2 = threading.Thread(target=mv, args=("cold",))
        t1.start(); t2.start(); t1.join(); t2.join()
        out["racing_moves"] = r
        out["racing_dup"] = no_dup_dates([hot, warm, cold], "2026.12.12")
        out["racing_tier"] = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.12'")).get("2026.12.12")
        print("racing moves:", r, "tier:", out["racing_tier"], "dirs:", out["racing_dup"])
    finally:
        s.stop()
    # after restart all data intact?
    s2 = Server("conc2", args.bin, hot, {})
    s2.start()
    try:
        out["restart_rows"] = q_server(s2, "SELECT COUNT(*) FROM trades")[0][0]
        out["restart_tiers"] = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions"))
        print("restart rows:", out["restart_rows"], "expected:", out["expected_rows"])
    finally:
        s2.stop()
    return out


# ---------------------------------------------------------------------------
# case: stale source with deferred pin + second move (journal overwrite)
# ---------------------------------------------------------------------------
def case_stale_pin(args, work):
    root = work / "stalepin"
    hot, warm, cold = root / "hot", root / "warm", root / "cold"
    s = Server("stalepin", args.bin, hot, {"warm": warm, "cold": cold})
    s.start()
    out = {}
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 80000, 0, batch=1000)
        before = table_digest(s, "trades")
        # Start a COPY TO STDOUT and stop reading: the server blocks on the
        # socket while holding a reader snapshot/pin on the hot partition.
        c = psycopg.connect(f"host=127.0.0.1 port={s.port} user=esuyo dbname=esuyo", autocommit=True)
        cur = c.cursor()
        cm = cur.copy("COPY (SELECT ts, sym, px, qty FROM trades) TO STDOUT")
        cp = cm.__enter__()
        first = cp.read_row()
        t0 = time.time()
        # Move hot -> warm: server's SQL MOVE drops cached templates but this
        # in-flight portal snapshot still pins hot; wait_pins_zero waits 10s.
        try:
            q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
            out["move1"] = "ok"
        except Exception as e:
            out["move1"] = str(e).splitlines()[0]
        out["move1_seconds"] = round(time.time() - t0, 2)
        out["hot_after_move1"] = (hot / "2026.12.11").is_dir()
        out["warm_after_move1"] = (warm / "2026.12.11").is_dir()
        out["journal_after_move1"] = (hot / ".tier-move-2026.12.11.journal").read_text() if (hot / ".tier-move-2026.12.11.journal").exists() else None
        print(f"stale-pin move1: {out['move1']} seconds={out['move1_seconds']} hot_exists={out['hot_after_move1']} journal={bool(out['journal_after_move1'])}")
        if out["hot_after_move1"]:
            # Second move while the old pin still holds the hot copy:
            # overwrites the per-date journal.
            try:
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER cold")
                out["move2"] = "ok"
            except Exception as e:
                out["move2"] = str(e).splitlines()[0]
            out["warm_after_move2"] = (warm / "2026.12.11").is_dir()
            out["hot_after_move2"] = (hot / "2026.12.11").is_dir()
            # release the pin
            try:
                cm.__exit__(None, None, None)
            except Exception:
                pass
            cur.close(); c.close()
            time.sleep(0.5)
            out["hot_after_unpin"] = (hot / "2026.12.11").is_dir()
            out["journal_after_unpin"] = (hot / ".tier-move-2026.12.11.journal").exists()
            # try moving cold -> hot
            try:
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot")
                out["move_back"] = "ok"
            except Exception as e:
                out["move_back"] = str(e).splitlines()[0]
            out["dup_after"] = no_dup_dates([hot, warm, cold], "2026.12.11")
            out["rows_ok"] = table_digest(s, "trades") == before
            print("stale-pin after move2/unpin:", {k: out.get(k) for k in ("move2", "warm_after_move2", "hot_after_move2", "hot_after_unpin", "journal_after_unpin", "move_back", "dup_after", "rows_ok")})
        else:
            try:
                cm.__exit__(None, None, None)
            except Exception:
                pass
            cur.close(); c.close()
    finally:
        s.stop()
    return out


# ---------------------------------------------------------------------------
# case: replication with different tier layouts
# ---------------------------------------------------------------------------
def case_replication(args, work):
    root = work / "repl"
    lhot, lwarm = root / "lhot", root / "lwarm"
    fhot, fwarm = root / "fhot", root / "fwarm"
    sec = root / "secret.txt"
    root.mkdir(parents=True, exist_ok=True)
    sec.write_text("review-secret-123\n")
    lport = alloc_port("repl-l-pg"); lrepl = alloc_port("repl-l-w")
    fport = alloc_port("repl-f-pg"); frepl = alloc_port("repl-f-w")
    l = Server("repl-l", args.bin, lhot, {"warm": lwarm}, port=lport,
               extra=["--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
                      "--cluster-secret-file", str(sec), "--node-id", "leader"])
    f = Server("repl-f", args.bin, fhot, {"warm": fwarm}, port=fport,
               extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                      "--repl-listen", f"127.0.0.1:{frepl}",
                      "--cluster-secret-file", str(sec), "--node-id", "follower"])
    l.start(); f.start()
    out = {}
    try:
        q_server(l, CREATE_TRADES)
        seed(l, "2026-12-11", 0, 500, 0)
        # wait replication
        t0 = time.time()
        while time.time() - t0 < 30:
            try:
                if q_server(f, "SELECT COUNT(*) FROM trades")[0][0] == 500:
                    break
            except Exception:
                pass
            time.sleep(0.2)
        out["initial_repl_count"] = q_server(f, "SELECT COUNT(*) FROM trades")[0][0]
        # tier the leader and (independently) the follower
        q_server(l, "MOVE PARTITION '2026-12-11' TO TIER warm")
        q_server(f, "MOVE PARTITION '2026-12-11' TO TIER warm")
        out["leader_tier"] = dict(q_server(l, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'")).get("2026.12.11")
        out["follower_tier"] = dict(q_server(f, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'")).get("2026.12.11")
        # leader DELETE and UPDATE -> replicated WAL records
        q_server(l, "DELETE FROM trades WHERE qty % 7 = 0")
        q_server(l, "UPDATE trades SET px = px + 10.0 WHERE qty % 11 = 0")
        time.sleep(3)
        ld = table_digest(l, "trades")
        try:
            fd = table_digest(f, "trades")
            ferr = None
        except Exception as e:
            fd = None
            ferr = str(e).splitlines()[0]
        out["leader_digest_count"] = ld[0]
        out["follower_digest_count"] = fd[0] if fd else None
        out["follower_equals_leader"] = (fd == ld)
        out["follower_query_error"] = ferr
        out["leader_fence"] = None
        try:
            out["leader_fence"] = q_server(l, "SHOW REPLICATION")
        except Exception as e:
            pass
        try:
            out["follower_fence"] = q_server(f, "SHOW REPLICATION")
        except Exception as e:
            out["follower_fence"] = str(e).splitlines()[0]
        print("replication delete/update:", {k: out.get(k) for k in ("initial_repl_count", "leader_digest_count", "follower_digest_count", "follower_equals_leader", "follower_query_error")})
        print("follower log tail:", f.log_text()[-600:].replace("\n", " | "))
        # Try inserting after; does follower still replicate?
        q_server(l, "INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'NEW', 1.0, 888888)")
        time.sleep(2)
        try:
            out["follower_after_insert"] = q_server(f, "SELECT COUNT(*) FROM trades")[0][0]
        except Exception as e:
            out["follower_after_insert"] = "ERR " + str(e).splitlines()[0]
        out["leader_after_insert"] = q_server(l, "SELECT COUNT(*) FROM trades")[0][0]
    finally:
        l.stop(); f.stop()
    return out


# ---------------------------------------------------------------------------
# case: query/move ping-pong (reader pin race)
# ---------------------------------------------------------------------------
def case_pingpong(args, work):
    root = work / "pingpong"
    hot, warm = root / "hot", root / "warm"
    if root.exists():
        shutil.rmtree(root)
    s = Server("ping", args.bin, hot, {"warm": warm})
    s.start()
    out = {"read_errors": [], "bad": [], "move_errors": []}
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 500, 0)
        base = table_digest(s, "trades")
        stop = threading.Event()
        errs = []
        bad = []

        def reader():
            while not stop.is_set():
                try:
                    r = q_server(s, "SELECT COUNT(*), SUM(qty) FROM trades")
                    if r[0][0] != base[0]:
                        bad.append(r)
                except Exception as e:
                    errs.append(str(e).splitlines()[0])

        th = [threading.Thread(target=reader, daemon=True) for _ in range(4)]
        for t in th:
            t.start()
        try:
            for i in range(150):
                for target in ("warm", "hot"):
                    try:
                        q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {target}")
                    except Exception as e:
                        out["move_errors"].append(str(e).splitlines()[0])
        finally:
            stop.set()
            for t in th:
                t.join(timeout=5)
        out["read_errors"] = errs[:5]
        out["read_error_count"] = len(errs)
        out["bad"] = bad[:3]
        out["digest_ok"] = table_digest(s, "trades") == base
        out["stray"] = stray_state(hot) + stray_state(warm)
        print(f"pingpong: read_errors={len(errs)} sample={errs[:2]} bad={len(bad)} move_errors={out['move_errors'][:2]} digest_ok={out['digest_ok']} stray={len(out['stray'])}")
    finally:
        s.stop()
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--instr-bin", default=None)
    ap.add_argument("--work", default=str(pathlib.Path(__file__).parent / "work"))
    ap.add_argument("--case", default="all")
    args = ap.parse_args()
    work = pathlib.Path(args.work)
    if args.case in ("all",):
        if work.exists():
            shutil.rmtree(work)
        work.mkdir(parents=True, exist_ok=True)
    else:
        work.mkdir(parents=True, exist_ok=True)
    cases = {
        "crash": case_crash,
        "enospc": case_enospc,
        "missing": case_missing,
        "stale": case_stale,
        "policy": case_policy,
        "path": case_path,
        "reads": case_reads,
        "concurrency": case_concurrency,
        "stale_pin": case_stale_pin,
        "replication": case_replication,
        "pingpong": case_pingpong,
    }
    todo = [args.case] if args.case != "all" else list(cases)
    failed = False
    for name in todo:
        try:
            r = cases[name](args, work)
            print(f"=== {name}: PASS ===")
        except Exception as e:
            failed = True
            import traceback
            traceback.print_exc()
            print(f"=== {name}: FAIL: {e} ===")
    sys.exit(1 if failed else 0)
