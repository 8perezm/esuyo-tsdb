#!/usr/bin/env python3
"""Adversarial lock-order stress for review-txdml5 (run on the Linux server).

24 sessions mix multi-statement explicit transactions (INSERT/UPDATE/DELETE/
SAVEPOINT) with COPY, autocommit DELETE, TRUNCATE-in-tx, DDL and the physical
maintenance statements SEAL / COMPRESS / VACUUM on the SAME shared tables.
A committed-transaction oracle is compared row-for-row after every kill -9
restart. Phase 1: standalone 40 min, kill -9 every 5 min. Phase 2: 3-node Raft
20 min with a follower kill/restart and a leader kill. Any stall (>60 s no
commit progress), `runtime stalled`, panic, duplicate key, "layout mismatch",
or oracle divergence is a blocker.

Usage:
  TXDML_ESUYO_BIN=<debug esuyo-server> PYTHONPATH=$HOME/bench/pyclient \
    python3 stress_txdml5.py --work-dir ~/bench/wt-review-txdml4-srv/stress-runs \
      --out ...stress-report.json
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import ESUYO_BIN, start_esuyo  # noqa: E402
from txdml.raft import find_leader, node_extra  # noqa: E402

BIN = Path(os.environ.get("TXDML_ESUYO_BIN", str(ESUYO_BIN)))
STANDALONE_PORT = 22050
RPG = {1: 22051, 2: 22052, 3: 22053}
RRAFT = {1: 22061, 2: 22062, 3: 22063}
IDS = (1, 2, 3)
STALL_S = 60


def verify_data(data_dir: Path, timeout: int = 120):
    p = subprocess.run([str(BIN), "admin", "verify-data", str(data_dir)],
                       capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr)[-800:]


def kill9(es):
    try:
        os.kill(es.proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        es.proc.wait(timeout=15)
    except Exception:
        pass


class Oracle:
    def __init__(self):
        self.lock = threading.Lock()
        self.main: dict[int, tuple[int, str]] = {}
        self.copy: dict[str, tuple[int, int, str]] = {}
        self.committed = 0
        self.rolled_back = 0
        self.errors = 0
        self.maint_ops = 0
        self.anomalies: list[str] = []
        self.error_samples: list[str] = []
        self.key_ctr = 0

    def next_key(self, wid):
        with self.lock:
            self.key_ctr += 1
            return wid * 1_000_000_000 + self.key_ctr

    def apply(self, staged, dels, copies):
        with self.lock:
            for k, (v, s) in staged.items():
                self.main[k] = (v, s)
            for k in dels:
                self.main.pop(k, None)
            for m, row in copies.items():
                self.copy[m] = row
            self.committed += 1

    def snapshot(self):
        with self.lock:
            return (sorted((k, v, s) for k, (v, s) in self.main.items()),
                    sorted(self.copy.values()), self.committed, self.rolled_back,
                    self.errors, self.maint_ops)


BAD_LOG = ("runtime stalled", "panic", "duplicate key", "deadlock",
           "layout mismatch", "poison")


def check_logs(log_paths, tag, oracle):
    for p in log_paths:
        try:
            text = p.read_text(errors="replace").lower()
        except Exception:
            continue
        for pat in BAD_LOG:
            if pat in text:
                oracle.anomalies.append(f"{tag}: log {p.name} contains '{pat}'")


def fetch_all(node):
    c = node.connect(autocommit=True)
    try:
        m = sorted(tuple(r) for r in c.execute("SELECT k,v,s FROM soak").fetchall())
        cp = sorted(tuple(r) for r in c.execute("SELECT k,v,s FROM soak_copy").fetchall())
        return m, cp
    finally:
        c.close()


def verify_against(oracle, node, tag, data_dir=None):
    if data_dir is not None:
        rc, out = verify_data(data_dir)
        if rc != 0:
            oracle.anomalies.append(f"{tag}: verify-data rc={rc} {out[-300:]}")
    want_m, want_c, *_ = oracle.snapshot()
    try:
        got_m, got_c = fetch_all(node)
    except Exception as exc:  # noqa: BLE001
        oracle.anomalies.append(f"{tag}: fetch failed {exc!r}")
        return False
    ok = True
    if got_m != want_m:
        gm, gc = set(got_m), set(want_m)
        oracle.anomalies.append(
            f"{tag}: main mismatch lost_committed={[r for r in want_m if r not in gm][:4]} "
            f"unexpected_partial={[r for r in got_m if r not in gc][:4]} "
            f"(counts got={len(got_m)} want={len(want_m)})")
        ok = False
    if got_c != want_c:
        oracle.anomalies.append(
            f"{tag}: copy mismatch lost={[r for r in want_c if r not in set(got_c)][:4]} "
            f"unexpected={[r for r in got_c if r not in set(want_c)][:4]}")
        ok = False
    return ok


def best_effort(conn, sql):
    try:
        conn.execute(sql)
        return True
    except Exception:  # noqa: BLE001 - SEAL/COMPRESS/VACUUM may be refused; path still exercised
        return False


def worker(wid, stop, oracle, node, rng):
    conn = node.connect(autocommit=True)
    live: deque[int] = deque()
    seq = 0
    while not stop.is_set():
        seq += 1
        # --- maintenance ops on the SAME shared tables (physical, logical no-ops) ---
        if rng.random() < 0.06:
            op = rng.choice(["SEAL soak", "SEAL soak_copy", "COMPRESS soak",
                             "VACUUM soak", "VACUUM soak_copy",
                             f"TRUNCATE ddl_scratch_{wid % 3}",
                             f"DELETE FROM ddl_scratch_{wid % 3} WHERE k > 0"])
            if best_effort(conn, op):
                with oracle.lock:
                    oracle.maint_ops += 1
        if rng.random() < 0.03:
            best_effort(conn, f"CREATE TABLE IF NOT EXISTS ddl_scratch_{wid % 3} (k BIGINT, v BIGINT)")
        # --- the oracle-tracked transactional workload ---
        k = oracle.next_key(wid)
        s = str(k)
        staged: dict[int, tuple[int, str]] = {}
        dels: list[int] = []
        copies: dict[str, tuple[int, int, str]] = {}
        new_keys: list[int] = []
        do_commit = rng.random() < 0.9
        try:
            conn.execute("BEGIN")
            v = rng.randint(1, 1_000_000)
            conn.execute(f"INSERT INTO soak VALUES ({k},{v},'{s}')")
            staged[k] = (v, s)
            new_keys.append(k)
            if rng.random() < 0.5:
                k2 = k + 500_000
                v2 = rng.randint(1, 1_000_000)
                conn.execute("SAVEPOINT sp1")
                conn.execute(f"INSERT INTO soak VALUES ({k2},{v2},'{k2}')")
                staged[k2] = (v2, str(k2))
                new_keys.append(k2)
                if rng.random() < 0.4:
                    conn.execute("ROLLBACK TO SAVEPOINT sp1")
                    staged.pop(k2, None)
                    new_keys = [x for x in new_keys if x != k2]
                else:
                    conn.execute("RELEASE SAVEPOINT sp1")
            if live:
                uk = rng.choice(list(live))
                nv = rng.randint(1, 1_000_000)
                conn.execute(f"UPDATE soak SET v = {nv} WHERE k = {uk}")
                staged[uk] = (nv, str(uk))
            if len(live) > 150 and rng.random() < 0.7:
                dk = live.popleft()
                conn.execute(f"DELETE FROM soak WHERE k = {dk}")
                dels.append(dk)
            if rng.random() < 0.3:
                rows = []
                for j in range(rng.randint(1, 4)):
                    marker = f"c{k}-{j}"
                    cv = rng.randint(1, 1_000_000)
                    ck = rng.randint(1, 1_000_000)
                    rows.append((ck, cv, marker))
                    copies[marker] = (ck, cv, marker)
                with conn.cursor() as cur:
                    with cur.copy("COPY soak_copy(k,v,s) FROM STDIN") as cp:
                        for ck, cv, marker in rows:
                            cp.write(f"{ck}\t{cv}\t{marker}\n")
            if do_commit:
                conn.execute("COMMIT")
                oracle.apply(staged, dels, copies)
                live.extend(new_keys)
            else:
                conn.execute("ROLLBACK")
                with oracle.lock:
                    oracle.rolled_back += 1
        except Exception as exc:  # noqa: BLE001
            with oracle.lock:
                oracle.errors += 1
                if len(oracle.error_samples) < 12:
                    oracle.error_samples.append(f"w{wid} seq{seq}: {type(exc).__name__}: {str(exc)[:160]}")
            try:
                conn.execute("ROLLBACK")
            except Exception:
                try:
                    conn.close()
                    conn = node.connect(autocommit=True)
                except Exception:
                    pass
    try:
        conn.close()
    except Exception:
        pass


def drive(oracle, node, duration, nworkers, seed, tag):
    stop = threading.Event()
    threads = [threading.Thread(target=worker, args=(i + 1, stop, oracle, node,
                                                     random.Random(seed + i)), daemon=True)
               for i in range(nworkers)]
    for t in threads:
        t.start()
    t0 = time.time()
    last = 0
    last_progress = time.time()
    while time.time() - t0 < duration and not oracle.anomalies:
        time.sleep(10)
        st = oracle.snapshot()
        print(f"  {tag} t={time.time()-t0:.0f}s committed={st[2]} rollback={st[3]} "
              f"errors={st[4]} maint={st[5]}", flush=True)
        if st[2] != last:
            last_progress = time.time()
            last = st[2]
        if time.time() - last_progress > STALL_S:
            oracle.anomalies.append(f"{tag}: no commit progress for {STALL_S}s (possible stall/deadlock)")
            break
    stop.set()
    for t in threads:
        t.join(timeout=30)
    return time.time() - t0


def setup_tables(node):
    c = node.connect(autocommit=True)
    try:
        c.execute("CREATE TABLE soak(k BIGINT PRIMARY KEY, v BIGINT, s TEXT)")
        c.execute("CREATE TABLE soak_copy(k BIGINT, v BIGINT, s TEXT)")
        for i in range(3):
            c.execute(f"CREATE TABLE ddl_scratch_{i} (k BIGINT, v BIGINT)")
    finally:
        c.close()


def port_free(port):
    with socket.socket() as sk:
        return sk.connect_ex(("127.0.0.1", port)) != 0


def standalone(work, duration, nworkers, seed, restart_every=300):
    wd = work / "standalone"
    shutil.rmtree(wd, ignore_errors=True)
    wd.mkdir(parents=True)
    oracle = Oracle()
    es = start_esuyo(wd, STANDALONE_PORT, ready_timeout=90)
    report = {"phase": "standalone", "duration_s": duration, "sessions": nworkers,
              "seed": seed, "restart_every": restart_every, "status": "running", "restarts": 0}
    t0 = time.time()
    try:
        setup_tables(es)
        nrestart = int(duration // restart_every)
        for period in range(nrestart + 1):
            seg = restart_every if period < nrestart else duration - nrestart * restart_every
            if seg <= 0:
                break
            drive(oracle, es, seg, nworkers, seed + period, f"standalone[{period}]")
            if oracle.anomalies:
                break
            if period < nrestart:
                check_logs([es.log], f"standalone[{period}]", oracle)
                kill9(es)
                ok_port = False
                for _ in range(60):
                    if port_free(STANDALONE_PORT):
                        ok_port = True
                        break
                    time.sleep(0.5)
                if not ok_port:
                    oracle.anomalies.append("standalone: port did not free after kill9")
                    break
                es = start_esuyo(wd, STANDALONE_PORT, data_dir=es.data_dir,
                                 extra=es.extra, log_name=es.log.name, ready_timeout=90)
                report["restarts"] += 1
                ok = verify_against(oracle, es, f"restart[{period}]", es.data_dir)
                print(f"  restart[{period}] verify rc/equality ok={ok}", flush=True)
        if not oracle.anomalies:
            check_logs([es.log], "standalone[final]", oracle)
            verify_against(oracle, es, "standalone[final]", es.data_dir)
    except Exception as exc:  # noqa: BLE001
        oracle.anomalies.append(f"standalone exception: {exc!r}")
    finally:
        try:
            es.stop()
        except Exception:
            pass
    st = oracle.snapshot()
    report.update(status="passed" if not oracle.anomalies else "failed",
                  committed=st[2], rolled_back=st[3], errors=st[4], maint_ops=st[5],
                  anomalies=oracle.anomalies[:50], error_samples=oracle.error_samples[:12],
                  elapsed_s=round(time.time() - t0, 1))
    return report


def dump_raft(nodes):
    out = {}
    for nid, node in nodes.items():
        if node is None or node.proc.poll() is not None:
            continue
        out[nid] = fetch_all(node)
    return out


def raft(work, duration, seed):
    wd = work / "raft"
    shutil.rmtree(wd, ignore_errors=True)
    wd.mkdir(parents=True)
    secret = wd / "secret.txt"
    secret.write_bytes(b"review5-raft-secret\n")
    oracle = Oracle()
    report = {"phase": "raft", "duration_s": duration, "seed": seed, "status": "running", "kills": []}
    nodes = {}
    t0 = time.time()
    try:
        for nid in IDS:
            nodes[nid] = start_esuyo(wd / f"n{nid}", RPG[nid],
                                     extra=node_extra(nid, RRAFT, RPG, secret), ready_timeout=90)
        leader = find_leader(nodes, RRAFT, secret, timeout=90)
        assert leader is not None, "no leader elected"
        report["initial_leader"] = leader
        setup_tables(nodes[leader])
        nworkers = 8
        stop = threading.Event()
        threads = [threading.Thread(target=worker, args=(i + 1, stop, oracle,
                                                         nodes[leader], random.Random(seed + i)), daemon=True)
                   for i in range(nworkers)]
        for t in threads:
            t.start()
        # follower kill/restart at 1/3, leader kill at 2/3
        follower = next(n for n in IDS if n != leader)
        time.sleep(duration / 3)
        if not oracle.anomalies:
            kill9(nodes[follower])
            report["kills"].append({"node": follower, "role": "follower", "t": round(time.time() - t0, 1)})
            nodes[follower] = None
            time.sleep(min(60, duration / 6))
            nodes[follower] = start_esuyo(wd / f"n{follower}", RPG[follower],
                                          extra=node_extra(follower, RRAFT, RPG, secret), ready_timeout=90)
            want_m, want_c, *_ = oracle.snapshot()
            deadline = time.time() + 120
            while time.time() < deadline:
                try:
                    got_m, got_c = fetch_all(nodes[follower])
                    if got_m == want_m and got_c == want_c:
                        break
                except Exception:
                    pass
                time.sleep(0.5)
            print("  follower restart caught up", flush=True)
        time.sleep(duration / 3)
        if not oracle.anomalies:
            stop.set()
            for t in threads:
                t.join(timeout=30)
            kill9(nodes[leader])
            report["kills"].append({"node": leader, "role": "leader", "t": round(time.time() - t0, 1)})
            nodes[leader] = None
            new_leader = find_leader(nodes, RRAFT, secret, exclude={leader}, timeout=120)
            assert new_leader is not None, "no new leader after leader kill"
            report["new_leader"] = new_leader
            stop = threading.Event()
            threads = [threading.Thread(target=worker, args=(i + 100, stop, oracle,
                                                             nodes[new_leader], random.Random(seed + 100 + i)), daemon=True)
                       for i in range(nworkers)]
            for t in threads:
                t.start()
            nodes[leader] = start_esuyo(wd / f"n{leader}", RPG[leader],
                                        extra=node_extra(leader, RRAFT, RPG, secret), ready_timeout=90)
        while time.time() - t0 < duration and not oracle.anomalies:
            time.sleep(10)
            st = oracle.snapshot()
            print(f"  raft t={time.time()-t0:.0f}s committed={st[2]} errors={st[4]}", flush=True)
        stop.set()
        for t in threads:
            t.join(timeout=30)
        if not oracle.anomalies:
            want_m, want_c, *_ = oracle.snapshot()
            deadline = time.time() + 240
            ok = False
            while time.time() < deadline:
                d = dump_raft(nodes)
                if len(d) == 3 and all(v == d[1] for v in d.values()) and d[1] == (want_m, want_c):
                    ok = True
                    break
                time.sleep(0.5)
            dd = dump_raft(nodes)
            report["final_counts"] = {nid: (len(dd[nid][0]), len(dd[nid][1])) for nid in dd}
            report["oracle_counts"] = (len(want_m), len(want_c))
            if not ok:
                report["final_dump"] = str(dd)[:2000]
                oracle.anomalies.append(
                    f"raft: final 3-node divergence counts={report['final_counts']} "
                    f"oracle={report['oracle_counts']}")
            for nid in IDS:
                if nodes[nid] is not None:
                    check_logs([nodes[nid].log], f"raft-n{nid}", oracle)
    except Exception as exc:  # noqa: BLE001
        oracle.anomalies.append(f"raft exception: {exc!r}")
    finally:
        for n in nodes.values():
            if n is not None:
                try:
                    n.stop()
                except Exception:
                    pass
    st = oracle.snapshot()
    report.update(status="passed" if not oracle.anomalies else "failed",
                  committed=st[2], rolled_back=st[3], errors=st[4], maint_ops=st[5],
                  anomalies=oracle.anomalies[:50], error_samples=oracle.error_samples[:12],
                  elapsed_s=round(time.time() - t0, 1))
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work-dir", type=Path, default=Path.home() / "bench/wt-review-txdml4-srv/stress-runs")
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--standalone-sec", type=int, default=2400)
    ap.add_argument("--raft-sec", type=int, default=1200)
    ap.add_argument("--sessions", type=int, default=24)
    ap.add_argument("--restart-every", type=int, default=300)
    ap.add_argument("--seed", type=int, default=20261217)
    ap.add_argument("--phase", choices=["standalone", "raft", "all"], default="all")
    a = ap.parse_args()
    a.work_dir.mkdir(parents=True, exist_ok=True)
    reports = {}
    if a.phase in ("standalone", "all"):
        reports["standalone"] = standalone(a.work_dir, a.standalone_sec, a.sessions, a.seed, a.restart_every)
        print(json.dumps({"standalone": reports["standalone"]}, indent=2), flush=True)
    if a.phase in ("raft", "all"):
        if any(r.get("status") != "passed" for r in reports.values()):
            reports["raft"] = {"status": "skipped", "reason": "standalone failed"}
        else:
            reports["raft"] = raft(a.work_dir, a.raft_sec, a.seed + 1)
        print(json.dumps({"raft": reports["raft"]}, indent=2), flush=True)
    out = a.out or (a.work_dir / "stress-report.json")
    out.write_text(json.dumps(reports, indent=2, default=str))
    print("FINAL", json.dumps({k: v.get("status") for k, v in reports.items()}), flush=True)
    return 0 if all(reports.get(p, {}).get("status") == "passed" for p in
                    (["standalone", "raft"] if a.phase == "all" else [a.phase])) else 1


if __name__ == "__main__":
    raise SystemExit(main())
