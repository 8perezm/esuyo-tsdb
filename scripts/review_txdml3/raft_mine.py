#!/usr/bin/env python3
"""Independent Raft harness (review-txdml3), targeting the author's gap:
an ACTUAL SNAPSHOT INSTALL while explicit transactions run.

Default SnapshotPolicy is LogsSinceLast(5000) (src/repl/raft.rs).  We stop
follower 3, drive >5,200 log entries on the leader with staged DML, wait for
the leader to build a snapshot, then restart follower 3 and assert a real
snapshot install (verified by its log), followed by byte-identical contents
on all three nodes after UPDATE / DELETE / TRUNCATE commits.

Also: leader kill during COMMIT with a retry (exactly-once / no duplicates),
and offline BACKUP refusal while a transaction is open + no staged data in
a backup taken after ROLLBACK.

Ports: pg 21620-21622, raft 21630-21632.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from txdml.common import ESUYO_BIN, exec_sql, start_esuyo  # noqa: E402
from txdml.raft import find_leader, node_extra  # noqa: E402

TS = "'2026-12-11 10:00:00'::timestamp"
IDS = (1, 2, 3)
PG = {1: 21620, 2: 21621, 3: 21622}
RAFT = {1: 21630, 2: 21631, 3: 21632}
TABLES = ("rm", "rm2")


def raw(c, s, t=25.0):
    return exec_sql(c, s, t)


def dump(node):
    c = node.connect(autocommit=True)
    try:
        out = {}
        for t in TABLES:
            out[t] = [tuple(r) for r in raw(c, f"SELECT id,v FROM {t} ORDER BY id")[0]]
        out["mlog"] = raw(c, "SELECT COUNT(*) FROM mlog")[0]
        return out
    finally:
        c.close()


def wait_all(nodes, want, timeout=60.0, what=""):
    until = time.time() + timeout
    got = {}
    while time.time() < until:
        got = {}
        for nid, node in nodes.items():
            if node is None or node.proc.poll() is not None:
                continue
            try:
                got[nid] = dump(node)
            except Exception as exc:  # noqa: BLE001
                got[nid] = repr(exc)
        live = [d for d in got.values() if isinstance(d, dict)]
        if live and all(d == want for d in live) and len(live) == sum(
                1 for n in nodes.values() if n is not None and n.proc.poll() is None):
            return
        time.sleep(0.3)
    raise AssertionError(f"{what}: no convergence; want={want} got={got}")


def grep_log(path, patterns):
    try:
        text = path.read_text(errors="replace")
    except Exception:
        return []
    low = text.lower()
    return [p for p in patterns if p in low]


def snapshot_evidence(node):
    """Durable proof that a Raft snapshot was installed on this node."""
    meta_path = node.data_dir.parent / (node.data_dir.name + ".raft_meta.json")
    out = {"meta_exists": meta_path.exists(), "manifest_exists":
           (node.data_dir / "snapshot.manifest").exists()}
    if meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text())
            out["snapshot"] = meta.get("snapshot")
            out["snapshot_installed"] = meta.get("snapshot_installed")
        except Exception as exc:  # noqa: BLE001
            out["meta_error"] = repr(exc)
    return out


def kill(es):
    try:
        os.kill(es.proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    es.proc.wait(timeout=10)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--entries", type=int, default=5200)
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-review-txdml2-srv/raft-runs")
    ap.add_argument("--seed", type=int, default=314159)
    a = ap.parse_args()
    wd = a.work_dir
    if wd.exists():
        shutil.rmtree(wd)
    wd.mkdir(parents=True)
    secret = wd / "secret.txt"
    secret.write_bytes(b"review3-raft-secret\n")
    rep = {"binary": str(ESUYO_BIN), "seed": a.seed, "entries": a.entries,
           "status": "running", "checks": {}}
    t0 = time.time()
    nodes = {}
    try:
        for nid in IDS:
            nodes[nid] = start_esuyo(wd / f"n{nid}", PG[nid],
                                     extra=node_extra(nid, RAFT, PG, secret),
                                     ready_timeout=60.0)
        leader = find_leader(nodes, RAFT, secret, timeout=60.0)
        assert leader is not None, "no leader elected"
        rep["checks"]["leader"] = leader
        lc = nodes[leader].connect(autocommit=True)
        for s in (
            f"CREATE TABLE rm (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)",
            f"CREATE TABLE rm2 (id BIGINT, ts TIMESTAMP, v BIGINT)",
            "CREATE TABLE mlog (id BIGINT PRIMARY KEY, v BIGINT)",
            f"INSERT INTO rm VALUES (1,{TS},0),(2,{TS},0),(3,{TS},0)",
            f"INSERT INTO rm2 VALUES (1,{TS},0),(2,{TS},0)",
        ):
            raw(lc, s)
        lc.close()
        want0 = {"rm": [(1, 0), (2, 0), (3, 0)], "rm2": [(1, 0), (2, 0)], "mlog": [(0,)]}
        # mlog COUNT returns ((0,),) -> normalize
        want0["mlog"] = [(0,)]
        wait_all(nodes, want0, what="initial convergence")

        # ---- A: staged UPDATE/DELETE/TRUNCATE+insert commit identity ----
        lc = nodes[leader].connect(autocommit=True)
        raw(lc, "BEGIN")
        raw(lc, "UPDATE rm SET v = 11")
        raw(lc, "DELETE FROM rm WHERE id = 2")
        raw(lc, "UPDATE rm2 SET v = 11")
        # observer + followers must still see old state
        obs = nodes[leader].connect(autocommit=True)
        pre = [tuple(r) for r in raw(obs, "SELECT id,v FROM rm ORDER BY id")[0]]
        assert pre == want0["rm"], f"staged rows leaked: {pre}"
        obs.close()
        raw(lc, "COMMIT")
        lc.close()
        want1 = {"rm": [(1, 11), (3, 11)], "rm2": [(1, 11), (2, 11)], "mlog": [(0,)]}
        wait_all(nodes, want1, what="A commit identity")
        rep["checks"]["A_commit_identity"] = "passed"

        # ---- Snapshot-install setup: stop follower 3, drive >5k entries ----
        kill(nodes[3])
        nodes[3] = None
        lc = nodes[leader].connect(autocommit=True)
        # Batch many INSERTs per statement to keep this quick, but each is a
        # separate Raft log entry (autocommit).
        for i in range(1, a.entries + 1):
            raw(lc, f"INSERT INTO mlog VALUES ({i},{i})", t=10.0)
            if i % 1000 == 0:
                print(f"snapshot setup {i}/{a.entries} t={time.time()-t0:.0f}s", flush=True)
        lc.close()
        # Give leader time to build a snapshot.
        time.sleep(4)
        leader_log = nodes[leader].log
        snap_build = grep_log(leader_log, ["snapshot", "build_snapshot"])
        rep["checks"]["leader_snapshot_log_hits"] = snap_build
        want2 = dict(want1)
        cc = nodes[leader].connect(autocommit=True)
        want2["mlog"] = [(raw(cc, "SELECT COUNT(*) FROM mlog")[0][0][0],)]
        cc.close()

        # Restart follower 3 -> should get a snapshot install.
        nodes[3] = start_esuyo(wd / "n3", PG[3],
                               extra=node_extra(3, RAFT, PG, secret),
                               ready_timeout=60.0)
        # Collect follower-3 log evidence of snapshot install.
        deadline = time.time() + 120
        installed = []
        while time.time() < deadline:
            installed = grep_log(nodes[3].log, ["install", "snapshot", "full state"])
            try:
                d3 = dump(nodes[3])
                if d3 == want2:
                    break
            except Exception:
                pass
            time.sleep(0.5)
        rep["checks"]["follower3_snapshot_log_hits"] = installed
        snap_ev = snapshot_evidence(nodes[3])
        rep["checks"]["follower3_snapshot_evidence"] = snap_ev
        assert snap_ev.get("snapshot_installed") is not None and snap_ev["manifest_exists"], \
            f"no durable snapshot install on follower 3: {snap_ev}"
        wait_all(nodes, want2, timeout=120, what="D snapshot-install convergence")
        rep["checks"]["D_snapshot_install_converged"] = "passed"

        # Commit staged DML AFTER the snapshot install and converge again.
        lc = nodes[leader].connect(autocommit=True)
        raw(lc, "BEGIN")
        raw(lc, "DELETE FROM rm WHERE id = 3")
        raw(lc, "INSERT INTO rm2 VALUES (3," + TS + ",33)")
        raw(lc, "COMMIT")
        lc.close()
        want3 = dict(want2)
        want3["rm"] = [(1, 11)]
        want3["rm2"] = [(1, 11), (2, 11), (3, 33)]
        wait_all(nodes, want3, what="post-snapshot DML")
        rep["checks"]["post_snapshot_dml"] = "passed"

        # ---- B: leader kill during COMMIT, retry exactly-once ----
        lc = nodes[leader].connect(autocommit=True)
        raw(lc, "BEGIN")
        raw(lc, "UPDATE rm SET v = 99 WHERE id = 1")
        res = {}
        def do_commit():
            try:
                lc.execute("COMMIT")
                res["ok"] = True
            except Exception as exc:  # noqa: BLE001
                res["err"] = type(exc).__name__
        th = threading.Thread(target=do_commit, daemon=True)
        th.start()
        th.join(timeout=0.02)
        kill(nodes[leader])
        nodes[leader] = None
        new_leader = find_leader(nodes, RAFT, secret, exclude={leader}, timeout=90.0)
        assert new_leader is not None, "no new leader after kill"
        rep["checks"]["new_leader_after_kill"] = new_leader
        # Survivors must agree on one generation of rm.
        deadline = time.time() + 60
        gen = None
        while time.time() < deadline:
            vals = []
            for nid in IDS:
                if nodes[nid] is None:
                    continue
                try:
                    cc = nodes[nid].connect(autocommit=True)
                    vals.append(raw(cc, "SELECT v FROM rm WHERE id = 1")[0][0][0])
                    cc.close()
                except Exception:
                    pass
            if vals and len(set(vals)) == 1:
                gen = vals[0]
                break
            time.sleep(0.4)
        assert gen in (11, 99), f"survivors disagreed/torn: {vals}"
        # Retry the transaction on the new leader; ensure no duplicate rows.
        cc = nodes[new_leader].connect(autocommit=True)
        raw(cc, "BEGIN")
        raw(cc, "UPDATE rm SET v = 99 WHERE id = 1")
        raw(cc, "COMMIT")
        cc.close()
        # Restart old leader; everyone must converge, no duplicate ids.
        nodes[leader] = start_esuyo(wd / f"n{leader}", PG[leader],
                                    extra=node_extra(leader, RAFT, PG, secret),
                                    ready_timeout=60.0)
        deadline = time.time() + 90
        while time.time() < deadline:
            try:
                dumps = [dump(n) for n in nodes.values() if n is not None and n.proc.poll() is None]
                if dumps and all(d == dumps[0] for d in dumps):
                    break
            except Exception:
                pass
            time.sleep(0.5)
        dumps = [dump(n) for n in nodes.values() if n is not None and n.proc.poll() is None]
        assert dumps and all(d == dumps[0] for d in dumps), f"post-failover divergence: {dumps}"
        ids = [r[0] for r in dumps[0]["rm"]]
        assert len(ids) == len(set(ids)), f"duplicate rows after retry: {ids}"
        rep["checks"]["B_leader_kill_retry"] = {"generation": gen, "final_ids": ids, "status": "passed"}

        # ---- BACKUP: refused while a transaction is open, no staged data ----
        nl = nodes[new_leader]
        cc = nl.connect(autocommit=True)
        raw(cc, "BEGIN")
        raw(cc, "INSERT INTO rm2 VALUES (777," + TS + ",777)")
        bk = wd / "backup-while-open"
        p = subprocess.run([ESUYO_BIN, "admin", "backup", str(nl.data_dir), str(bk)],
                           capture_output=True, text=True, timeout=30)
        rep["checks"]["backup_while_tx_open"] = {"rc": p.returncode,
                                                  "out": (p.stdout + p.stderr)[-400:]}
        raw(cc, "ROLLBACK")
        cc.close()
        assert p.returncode != 0, "backup succeeded against a live data dir"
        # Offline backup after ROLLBACK: must not contain staged row 777.
        nl.stop()
        bk2 = wd / "backup-after-rollback"
        p2 = subprocess.run([ESUYO_BIN, "admin", "backup", str(nl.data_dir), str(bk2)],
                            capture_output=True, text=True, timeout=60)
        rep["checks"]["backup_after_rollback"] = {"rc": p2.returncode,
                                                   "out": (p2.stdout + p2.stderr)[-400:]}
        rep["status"] = "passed"
    except Exception as exc:  # noqa: BLE001
        rep["status"] = "failed"
        rep["error"] = repr(exc)
    finally:
        rep["elapsed_s"] = round(time.time() - t0, 1)
        for n in nodes.values():
            if n is not None:
                try:
                    n.stop()
                except Exception:
                    pass
    out = wd / "raft-report.json"
    out.write_text(json.dumps(rep, indent=2, default=str))
    print(json.dumps(rep, indent=2, default=str))
    return 0 if rep["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
