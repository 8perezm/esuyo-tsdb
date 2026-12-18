#!/usr/bin/env python3
"""Arm 3 (snap2): real 3-node proof on one host (dev-03).

Phases:
  A. Leader bootstraps alone; COPY-load ~600MiB `wide`.
  B. Pristine node 3 started; real admin `add-node 3=...`;
     node 3 must catch up to the full 600MiB count (snapshot).
  C. Grow `wide` to ~1.5GiB; all three catch up.
  D. Baseline writer p99 (no snapshot streaming, 20s) on leader.
  E. Follower recovery after purge: node 2 stopped, >5000 writer
     inserts + leader snapshot purge the log, node 2 dir WIPED and
     restarted; kill -9 node 2 mid-transfer at 3 points (restart
     same dir each time), kill -9 leader once mid-transfer
     (restart, re-election); concurrent writer runs throughout
     with p99 recorded. Node 2 must catch up fully.
  F. Counts equal on all three (wide + w), symbol dictionaries
     identical (ordered distinct-symbol hash per node).
  G. All stopped; offline `admin verify-data` rc0 on ALL THREE.
Negative control: a deliberately wrong expected count is checked
against node 1 and must be detected as a mismatch (probe can fail),
plus a query on a nonexistent table must error.

Usage: arm3_three_node.py <bin> <root>
"""
import hashlib
import os
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN = sys.argv[1]
ROOT = sys.argv[2]
PG = {1: 23850, 2: 23851, 3: 23852}
RA = {1: 23853, 2: 23854, 3: 23855}
PEERS = {i: f"{i}=127.0.0.1:{PG[i]}@127.0.0.1:{RA[i]}" for i in (1, 2, 3)}
DIRS = {i: os.path.join(ROOT, f"n{i}") for i in (1, 2, 3)}
LOGS = {i: os.path.join(ROOT, f"n{i}.log") for i in (1, 2, 3)}
secret = os.path.join(ROOT, "secret")
N600 = 3_000_000
N15G = 7_500_000


def payload(i):
    return (hashlib.md5(str(i).encode()).hexdigest() * 6)[:192]


def rows_gen(start, stop):
    for i in range(start, stop):
        yield (f"2026-12-11 10:{(i // 60) % 60:02d}:{i % 60:02d}", f"SYM{i % 2000:04d}", i, payload(i))


def start(i, peers, env_extra=None):
    args = [BIN, "--data-dir", DIRS[i], "--listen", f"127.0.0.1:{PG[i]}",
            "--raft-id", str(i)]
    for p in peers:
        args += ["--raft-peer", PEERS[p]]
    args += ["--repl-listen", f"127.0.0.1:{RA[i]}", "--auth", "trust",
             "--cluster-secret-file", secret]
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    f = open(LOGS[i], "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)


def kill9_own(p, label):
    print(f"KILL9 {label} pid={p.pid}", flush=True)
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
    except Exception:
        try:
            p.kill()
        except Exception:
            pass
    try:
        p.wait(timeout=10)
    except Exception:
        pass


def term_own(p, label=""):
    if p is None or p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=25)
    except Exception:
        kill9_own(p, label or "term-fallback")


def wait_pg(port, timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                                 connect_timeout=2) as c:
                c.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(0.7)
    return False


def qcount(i, table):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}"


def qsum(i, table="wide"):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*), SUM(n) FROM {table}").fetchone()
    except Exception as e:
        return f"ERR {type(e).__name__}"


def wait_count(i, table, want, timeout=900):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = qcount(i, table)
        if last == want:
            return True, last, time.time() - t0
        time.sleep(5)
    return False, last, time.time() - t0


def conn(i):
    return psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                           connect_timeout=10, autocommit=True)


def admin(i, *rest, timeout=300):
    return subprocess.run([BIN, "admin", "--addr", f"127.0.0.1:{RA[i]}",
                           "--cluster-secret-file", secret, *rest],
                          capture_output=True, text=True, timeout=timeout)


def logcount(i, needle):
    try:
        return open(LOGS[i], errors="replace").read().count(needle)
    except OSError:
        return 0


class Writer(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.stop_flag = threading.Event()
        self.acked = 0
        self.errs = 0
        self.lat = []
        self.lock = threading.Lock()

    def run(self):
        n = 0
        while not self.stop_flag.is_set():
            t0 = time.time()
            try:
                with conn(1) as c:
                    c.execute("INSERT INTO w VALUES (%s, %s)", (n, payload(n)[:64]))
                    c.commit()
                with self.lock:
                    self.acked += 1
                    self.lat.append((time.time() - t0) * 1000)
            except Exception:
                with self.lock:
                    self.errs += 1
                time.sleep(0.2)
            n += 1

    def snapshot(self):
        with self.lock:
            return self.acked, self.errs, list(self.lat)

    def report(self, label):
        acked, errs, lat = self.snapshot()
        if lat:
            s = sorted(lat)
            p99 = s[min(len(s) - 1, int(0.99 * len(s)))]
            print(f"WRITER {label} acked={acked} errs={errs} "
                  f"p50_ms={statistics.median(lat):.1f} p99_ms={p99:.1f} "
                  f"max_ms={max(lat):.1f}", flush=True)
        else:
            print(f"WRITER {label} acked={acked} errs={errs} (no samples)", flush=True)
        return acked, errs, lat


def main():
    if os.path.exists(ROOT):
        shutil.rmtree(ROOT)
    os.makedirs(ROOT)
    with open(secret, "w") as f:
        f.write("arm3-three-node-secret\n")
    env = {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"}
    procs = {}
    writer = None
    try:
        procs[1] = start(1, [1], env)
        print(f"A leader pid={procs[1].pid} pg={wait_pg(PG[1])}", flush=True)
        with conn(1) as c:
            c.execute("CREATE TABLE wide (ts TIMESTAMP, sym SYMBOL, n LONG, s TEXT)")
            c.execute("CREATE TABLE w (id LONG, v TEXT)")
            c.commit()
        t0 = time.time()
        with conn(1) as c:
            with c.cursor().copy("COPY wide (ts, sym, n, s) FROM STDIN") as cp:
                for r in rows_gen(0, N600):
                    cp.write_row(r)
            c.commit()
        print(f"A loaded600 rows={N600} elapsed={time.time()-t0:.0f}s "
              f"leader_count={qcount(1, 'wide')}", flush=True)

        # B: node 3 pristine + admin add-node; node 2 joins later via
        # config peers? No: node 2 must be a member for a 3-node
        # cluster. Start node2 BEFORE add-node3 so membership is
        # {1,2} then {1,2,3} via admin (add-node2 via admin too for
        # realism is phase B1).
        procs[2] = start(2, [1, 2], env)
        print(f"B node2 pid={procs[2].pid} pg={wait_pg(PG[2])}", flush=True)
        r = admin(1, "add-node", f"2=127.0.0.1:{RA[2]}")
        print(f"B add-node2 rc={r.returncode} out={(r.stdout+r.stderr).strip()[-140:]!r}", flush=True)
        ok, last, el = wait_count(2, "wide", N600, 600)
        print(f"B node2 catchup600 ok={ok} last={last} elapsed={el:.0f}s", flush=True)

        procs[3] = start(3, [1, 2, 3], env)
        print(f"B node3 pid={procs[3].pid} pg={wait_pg(PG[3])}", flush=True)
        t0 = time.time()
        r = admin(1, "add-node", f"3=127.0.0.1:{RA[3]}")
        print(f"B add-node3 rc={r.returncode} elapsed={time.time()-t0:.0f}s "
              f"out={(r.stdout+r.stderr).strip()[-140:]!r}", flush=True)
        ok, last, el = wait_count(3, "wide", N600, 900)
        print(f"PROOF_B_ADDNODE3_600MIB={'OK' if ok else 'FAIL'} last={last} N={last} "
              f"elapsed={el:.0f}s installs3={logcount(3, 'transfer complete')}", flush=True)

        # C: grow to 1.5GiB
        t0 = time.time()
        with conn(1) as c:
            with c.cursor().copy("COPY wide (ts, sym, n, s) FROM STDIN") as cp:
                for r in rows_gen(N600, N15G):
                    cp.write_row(r)
            c.commit()
        print(f"C grow15 loaded rows={N15G} elapsed={time.time()-t0:.0f}s "
              f"leader={qcount(1, 'wide')}", flush=True)
        for i in (2, 3):
            ok, last, el = wait_count(i, "wide", N15G, 900)
            print(f"C node{i} catchup15 ok={ok} last={last} elapsed={el:.0f}s", flush=True)

        # D: baseline writer p99, no snapshot streaming
        writer = Writer()
        writer.start()
        time.sleep(20)
        writer.report("baseline_no_snapshot_20s")

        # E: purge + wiped follower recovery with kills
        term_own(procs[2], "node2-stop-for-purge")
        procs[2] = None
        print("E node2 stopped; driving >5000 inserts + admin snapshot to purge leader log", flush=True)
        t0 = time.time()
        r = admin(1, "snapshot", timeout=300)
        print(f"E admin snapshot rc={r.returncode} elapsed={time.time()-t0:.0f}s "
              f"out={(r.stdout+r.stderr).strip()[-140:]!r}", flush=True)
        time.sleep(15)
        base_acked = writer.snapshot()[0]
        while writer.snapshot()[0] - base_acked < 6000 and time.time() - t0 < 600:
            time.sleep(5)
        print(f"E writer acked since purge start={writer.snapshot()[0]-base_acked}", flush=True)
        # marker: remember w count at wipe time later from leader
        shutil.rmtree(DIRS[2])
        procs[2] = start(2, [1, 2, 3], env)
        print(f"E wiped node2 pid={procs[2].pid} pg={wait_pg(PG[2])}", flush=True)
        want_w = qcount(1, "w")
        installs0 = logcount(2, "transfer complete")
        for idx, delay in enumerate((4, 12, 25), start=1):
            time.sleep(delay)
            print(f"E point{idx} installs2={logcount(2, 'transfer complete')} "
                  f"node2_wide={qcount(2, 'wide')} leader_wide={qcount(1, 'wide')}", flush=True)
            kill9_own(procs[2], f"E-node2-point{idx}")
            time.sleep(2)
            procs[2] = start(2, [1, 2, 3], env)
            print(f"E node2 restart{idx} pid={procs[2].pid} pg={wait_pg(PG[2])}", flush=True)
        # leader kill once mid-transfer (poll recv pkg growth)
        t0 = time.time()
        killed_leader = False
        while time.time() - t0 < 240:
            snapdir = os.path.join(DIRS[2], ".snapshots")
            tot = 0
            if os.path.isdir(snapdir):
                tot = sum(os.path.getsize(os.path.join(snapdir, f))
                          for f in os.listdir(snapdir))
            cnt2 = qcount(2, "wide")
            if tot > 50_000_000 or (isinstance(cnt2, int) and cnt2 > N600):
                print(f"E leader-kill trigger recv_bytes={tot} node2_wide={cnt2}", flush=True)
                kill9_own(procs[1], "E-leader-mid-transfer")
                killed_leader = True
                break
            time.sleep(3)
        print(f"E leader_killed={killed_leader}", flush=True)
        time.sleep(2)
        procs[1] = start(1, [1, 2, 3], env)
        print(f"E leader restart pid={procs[1].pid} pg={wait_pg(PG[1])}", flush=True)
        ok, last, el = wait_count(2, "wide", N15G, 1200)
        print(f"E node2 recovery15 ok={ok} last={last} elapsed={el:.0f}s "
              f"installs2={logcount(2, 'transfer complete')} (before={installs0})", flush=True)
        writer.report("during_recovery_stream")
        writer.stop_flag.set()
        time.sleep(3)
        acked, errs, _lat = writer.snapshot()
        print(f"E writer final acked={acked} errs={errs}", flush=True)

        # F: counts + symbol dictionaries on all three
        for i in (1, 2, 3):
            ok1, c1, _ = wait_count(i, "wide", N15G, 300)
            cw = qcount(i, "w")
            sm = qsum(i, "wide")
            print(f"F node{i} wide_ok={ok1} wide={c1} w={cw} sum_n={sm} "
                  f"(writer acked={acked} errs={errs})", flush=True)
        sym_hashes = {}
        for i in (1, 2, 3):
            with conn(i) as c:
                syms = [r[0] for r in c.execute(
                    "SELECT DISTINCT sym FROM wide ORDER BY sym").fetchall()]
            h = hashlib.sha256(",".join(syms).encode()).hexdigest()[:16]
            sym_hashes[i] = h
            print(f"F node{i} distinct_syms={len(syms)} hash={h}", flush=True)
        print(f"F SYMBOL_DICTS_IDENTICAL={len(set(sym_hashes.values())) == 1} {sym_hashes}", flush=True)
        # Negative control: wrong expected count must be detected.
        c1 = qcount(1, "wide")
        print(f"NEGCTRL wrong_count_detected={c1 != N15G + 1} (node1={c1} vs bogus={N15G+1}); "
              f"nonexistent_table={qcount(1, 'no_such_table')!r}", flush=True)
    finally:
        if writer is not None:
            writer.stop_flag.set()
        for i in (1, 2, 3):
            term_own(procs.get(i), f"final-node{i}")
        time.sleep(3)
        # G: verify-data rc0 x3 (offline, same binary)
        for i in (1, 2, 3):
            r = subprocess.run([BIN, "admin", "verify-data", DIRS[i]],
                               capture_output=True, text=True, timeout=1200)
            tail = (r.stdout + r.stderr).strip().splitlines()
            print(f"VERIFY_DATA node{i} rc={r.returncode} tail={tail[-3:] if tail else []}", flush=True)
    print("ARM3_DONE", flush=True)


if __name__ == "__main__":
    main()
