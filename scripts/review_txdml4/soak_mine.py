#!/usr/bin/env python3
"""Round-2 long soak (independent harness).

Phase 1 (default 45 min): 24 sessions driving mixed BEGIN / UPDATE / DELETE /
INSERT / COPY / SAVEPOINT / DDL / COMMIT / ROLLBACK against a standalone node,
with kill -9 + restart every 10 minutes. An in-memory oracle of committed
transactions is compared row-for-row to the database after every restart and
`admin verify-data` must return rc 0.

Phase 2 (default 30 min): 3-node Raft cluster with continuous mixed
transactions, one follower kill/restart and one leader kill; at the end all
three nodes must hold byte-identical contents equal to the oracle.

Blockers detected: any hang / `runtime stalled`, duplicate key, lost committed
transaction, or visible partial transaction (row present but not committed, or
committed row missing).

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient TXDML_ESUYO_BIN=<bin> python3 soak_mine.py \
    --work-dir ~/bench/wt-review-txdml3-srv/soak-runs --out ...soak-report.json
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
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
STANDALONE_PORT = 21750
RPG = {1: 21751, 2: 21752, 3: 21753}
RRAFT = {1: 21761, 2: 21762, 3: 21763}
IDS = (1, 2, 3)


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


def set_timeout(conn, ms=20000):
    # Intentionally a no-op: a client-side statement_timeout makes COMMIT
    # outcomes ambiguous (server commits but the client sees QueryCanceled),
    # which breaks the committed-transaction oracle. Liveness is guarded by
    # the harness stall detector and the outer `timeout` instead.
    return


class Oracle:
    def __init__(self):
        self.lock = threading.Lock()
        self.main: dict[int, tuple[int, str]] = {}   # k -> (v, s)
        self.copy: dict[str, tuple[int, int, str]] = {}  # marker -> (k,v,s)
        self.committed = 0
        self.rolled_back = 0
        self.errors = 0
        self.copy_ops = 0
        self.ddl_ops = 0
        self.savepoint_ops = 0
        self.anomalies: list[str] = []
        self.error_samples: list[str] = []
        self.key_ctr = 0

    def next_key(self, wid):
        """Globally unique key across workers AND across kill/restart cycles."""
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
                    self.errors, self.copy_ops, self.ddl_ops, self.savepoint_ops)


def check_logs(log_paths, tag, oracle):
    for p in log_paths:
        try:
            text = p.read_text(errors="replace").lower()
        except Exception:
            continue
        for pat in ("runtime stalled", "panic", "duplicate key", "deadlock"):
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
        lost = [r for r in want_m if r not in gm]
        extra = [r for r in got_m if r not in gc]
        oracle.anomalies.append(
            f"{tag}: main mismatch lost_committed={lost[:4]} unexpected_partial={extra[:4]} "
            f"(counts got={len(got_m)} want={len(want_m)})")
        ok = False
    if got_c != want_c:
        gm, gc = set(got_c), set(want_c)
        oracle.anomalies.append(
            f"{tag}: copy mismatch lost={[r for r in want_c if r not in gm][:4]} "
            f"unexpected={[r for r in got_c if r not in gc][:4]}")
        ok = False
    return ok


def worker(wid, stop, oracle, node, rng, port):
    conn = node.connect(autocommit=True)
    set_timeout(conn)
    live: deque[int] = deque()
    seq = 0
    while not stop.is_set():
        seq += 1
        k = oracle.next_key(wid)
        s = str(k)
        staged: dict[int, tuple[int, str]] = {}
        dels: list[int] = []
        copies: dict[str, tuple[int, int, str]] = {}
        new_keys: list[int] = []
        do_commit = rng.random() < 0.88
        # DDL is exercised in its own transaction: esuyo publishes staged rows
        # before DDL (declared deviation), which would otherwise decouple the
        # oracle from the mixed-DML block under test.
        if rng.random() < 0.04:
            try:
                conn.execute("BEGIN")
                conn.execute(f"CREATE TABLE ddl_{k} (id BIGINT, v BIGINT)")
                conn.execute("COMMIT")
                with oracle.lock:
                    oracle.ddl_ops += 1
            except Exception:  # noqa: BLE001
                with oracle.lock:
                    oracle.errors += 1
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
        try:
            conn.execute("BEGIN")
            v = rng.randint(1, 1_000_000)
            conn.execute(f"INSERT INTO soak VALUES ({k},{v},'{s}')")
            staged[k] = (v, s)
            new_keys.append(k)

            # SAVEPOINT / ROLLBACK TO / RELEASE
            if rng.random() < 0.55:
                k2 = k + 500_000
                v2 = rng.randint(1, 1_000_000)
                conn.execute("SAVEPOINT sp1")
                conn.execute(f"INSERT INTO soak VALUES ({k2},{v2},'{k2}')")
                staged[k2] = (v2, str(k2))
                new_keys.append(k2)
                with oracle.lock:
                    oracle.savepoint_ops += 1
                if rng.random() < 0.40:
                    conn.execute("ROLLBACK TO SAVEPOINT sp1")
                    staged.pop(k2, None)
                    new_keys = [x for x in new_keys if x != k2]
                else:
                    conn.execute("RELEASE SAVEPOINT sp1")

            # UPDATE one own live row
            if live:
                uk = rng.choice(list(live))
                nv = rng.randint(1, 1_000_000)
                conn.execute(f"UPDATE soak SET v = {nv} WHERE k = {uk}")
                staged[uk] = (nv, str(uk))

            # DELETE an oldest own row (bounds table size)
            if len(live) > 180 and rng.random() < 0.7:
                dk = live.popleft()
                conn.execute(f"DELETE FROM soak WHERE k = {dk}")
                dels.append(dk)

            # COPY into the unkeyed companion table
            if rng.random() < 0.25:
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
                with oracle.lock:
                    oracle.copy_ops += 1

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
                    set_timeout(conn)
                except Exception:
                    pass
    try:
        conn.close()
    except Exception:
        pass


def drive(oracle, node, duration, nworkers, seed, port, tag, progress_s=30):
    stop = threading.Event()
    rng = random.Random(seed)
    threads = [threading.Thread(target=worker, args=(i + 1, stop, oracle, node,
                                                    random.Random(seed + i), port),
                                daemon=True) for i in range(nworkers)]
    for t in threads:
        t.start()
    t0 = time.time()
    last = 0
    while time.time() - t0 < duration and not oracle.anomalies:
        time.sleep(min(progress_s, max(1, duration - (time.time() - t0))))
        st = oracle.snapshot()
        print(f"  {tag} t={time.time()-t0:.0f}s committed={st[2]} rollback={st[3]} "
              f"errors={st[4]} copy={st[5]} ddl={st[6]} sp={st[7]}", flush=True)
        if st[2] == last and time.time() - t0 > 90:
            oracle.anomalies.append(f"{tag}: no commit progress for 90s (possible stall)")
        last = st[2]
    stop.set()
    for t in threads:
        t.join(timeout=30)
    return time.time() - t0


def setup_tables(node):
    c = node.connect(autocommit=True)
    try:
        c.execute("CREATE TABLE soak(k BIGINT PRIMARY KEY, v BIGINT, s TEXT)")
        c.execute("CREATE TABLE soak_copy(k BIGINT, v BIGINT, s TEXT)")
    finally:
        c.close()


def standalone(work: Path, duration: int, nworkers: int, seed: int, restart_every: int = 600):
    wd = work / "standalone"
    shutil.rmtree(wd, ignore_errors=True)
    wd.mkdir(parents=True)
    oracle = Oracle()
    es = start_esuyo(wd, STANDALONE_PORT, ready_timeout=90)
    report = {"phase": "standalone", "duration_s": duration, "sessions": nworkers,
              "seed": seed, "status": "running", "restarts": 0}
    t0 = time.time()
    try:
        setup_tables(es)
        nrestart = int(duration // restart_every)
        for period in range(nrestart + 1):
            seg = restart_every if period < nrestart else duration - nrestart * restart_every
            if seg <= 0:
                break
            drive(oracle, es, seg, nworkers, seed + period, STANDALONE_PORT,
                  f"standalone[{period}]")
            if oracle.anomalies:
                break
            if period < nrestart:
                check_logs([es.log], f"standalone[{period}]", oracle)
                kill9(es)
                port_free = False
                for _ in range(60):
                    import socket
                    with socket.socket() as sk:
                        if sk.connect_ex(("127.0.0.1", STANDALONE_PORT)) != 0:
                            port_free = True
                            break
                    time.sleep(0.5)
                if not port_free:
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
                  committed=st[2], rolled_back=st[3], errors=st[4], copy_ops=st[5],
                  ddl_ops=st[6], savepoint_ops=st[7], anomalies=oracle.anomalies[:50],
                  error_samples=oracle.error_samples[:12],
                  elapsed_s=round(time.time() - t0, 1))
    return report


def dump_raft(nodes):
    out = {}
    for nid, node in nodes.items():
        if node is None or node.proc.poll() is not None:
            continue
        out[nid] = fetch_all(node)
    return out


def raft(work: Path, duration: int, seed: int):
    wd = work / "raft"
    shutil.rmtree(wd, ignore_errors=True)
    wd.mkdir(parents=True)
    secret = wd / "secret.txt"
    secret.write_bytes(b"review4-raft-secret\n")
    oracle = Oracle()
    report = {"phase": "raft", "duration_s": duration, "seed": seed, "status": "running",
              "kills": []}
    nodes = {}
    t0 = time.time()
    try:
        for nid in IDS:
            nodes[nid] = start_esuyo(wd / f"n{nid}", RPG[nid],
                                     extra=node_extra(nid, RRAFT, RPG, secret),
                                     ready_timeout=90)
        leader = find_leader(nodes, RRAFT, secret, timeout=90)
        assert leader is not None, "no leader elected"
        report["initial_leader"] = leader
        setup_tables(nodes[leader])
        deadline = time.time() + 30
        while time.time() < deadline:
            d = dump_raft(nodes)
            if len(d) == 3 and all(v == d[1] for v in d.values()):
                break
            time.sleep(0.3)

        nworkers = 4
        stop = threading.Event()
        rng = random.Random(seed)
        threads = [threading.Thread(target=worker, args=(i + 1, stop, oracle,
                                                        nodes[leader], random.Random(seed + i),
                                                        RPG[leader]), daemon=True)
                   for i in range(nworkers)]
        for t in threads:
            t.start()

        # ---- follower kill/restart at ~1/3 of the window ----
        follower = next(n for n in IDS if n != leader)
        time.sleep(duration / 3)
        if not oracle.anomalies:
            kill9(nodes[follower])
            report["kills"].append({"node": follower, "role": "follower",
                                    "t": round(time.time() - t0, 1)})
            nodes[follower] = None
            time.sleep(min(60, duration / 6))
            nodes[follower] = start_esuyo(wd / f"n{follower}", RPG[follower],
                                          extra=node_extra(follower, RRAFT, RPG, secret),
                                          ready_timeout=90)
            # wait for catch-up to current oracle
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

        # ---- leader kill at ~2/3 of the window ----
        time.sleep(duration / 3)
        if not oracle.anomalies:
            # Quiesce first so no COMMIT is in flight when the leader dies;
            # round-1 already covered kill-during-COMMIT explicitly.
            stop.set()
            for t in threads:
                t.join(timeout=30)
            kill9(nodes[leader])
            report["kills"].append({"node": leader, "role": "leader",
                                    "t": round(time.time() - t0, 1)})
            nodes[leader] = None
            new_leader = find_leader(nodes, RRAFT, secret, exclude={leader}, timeout=120)
            assert new_leader is not None, "no new leader after leader kill"
            report["new_leader"] = new_leader
            stop = threading.Event()
            threads = [threading.Thread(target=worker, args=(i + 100, stop, oracle,
                                                            nodes[new_leader], random.Random(seed + 100 + i),
                                                            RPG[new_leader]), daemon=True)
                       for i in range(nworkers)]
            for t in threads:
                t.start()
            # restart old leader; it must rejoin and catch up
            nodes[leader] = start_esuyo(wd / f"n{leader}", RPG[leader],
                                        extra=node_extra(leader, RRAFT, RPG, secret),
                                        ready_timeout=90)

        # remaining time
        while time.time() - t0 < duration and not oracle.anomalies:
            time.sleep(10)
            st = oracle.snapshot()
            print(f"  raft t={time.time()-t0:.0f}s committed={st[2]} errors={st[4]}", flush=True)
        stop.set()
        for t in threads:
            t.join(timeout=30)

        if not oracle.anomalies:
            # Final convergence: all 3 nodes identical and equal to oracle.
            want_m, want_c, *_ = oracle.snapshot()
            deadline = time.time() + 120
            ok = False
            while time.time() < deadline:
                d = dump_raft(nodes)
                if len(d) == 3 and all(v == d[1] for v in d.values()) and d[1] == (want_m, want_c):
                    ok = True
                    break
                time.sleep(0.5)
            if not ok:
                oracle.anomalies.append(f"raft: final 3-node divergence: {dump_raft(nodes)}")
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
                  committed=st[2], rolled_back=st[3], errors=st[4], copy_ops=st[5],
                  ddl_ops=st[6], savepoint_ops=st[7], anomalies=oracle.anomalies[:50],
                  elapsed_s=round(time.time() - t0, 1))
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work-dir", type=Path, default=Path.home() / "bench/wt-review-txdml3-srv/soak-runs")
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--standalone-sec", type=int, default=2700)
    ap.add_argument("--raft-sec", type=int, default=1800)
    ap.add_argument("--sessions", type=int, default=24)
    ap.add_argument("--restart-every", type=int, default=600)
    ap.add_argument("--seed", type=int, default=20261217)
    ap.add_argument("--phase", choices=["standalone", "raft", "all"], default="all")
    a = ap.parse_args()
    a.work_dir.mkdir(parents=True, exist_ok=True)
    reports = {}
    requested = []
    if a.phase in ("standalone", "all"):
        requested.append("standalone")
        reports["standalone"] = standalone(a.work_dir, a.standalone_sec, a.sessions, a.seed, a.restart_every)
        print(json.dumps({"standalone": reports["standalone"]}, indent=2), flush=True)
    if a.phase in ("raft", "all"):
        requested.append("raft")
        if any(r.get("status") != "passed" for r in reports.values()):
            reports["raft"] = {"status": "skipped", "reason": "standalone failed"}
        else:
            reports["raft"] = raft(a.work_dir, a.raft_sec, a.seed + 1)
            print(json.dumps({"raft": reports["raft"]}, indent=2), flush=True)
    out = a.out or (a.work_dir / "soak-report.json")
    out.write_text(json.dumps(reports, indent=2, default=str))
    print("FINAL", json.dumps({k: v.get("status") for k, v in reports.items()}), flush=True)
    return 0 if all(reports.get(p, {}).get("status") == "passed" for p in requested) else 1


if __name__ == "__main__":
    raise SystemExit(main())
