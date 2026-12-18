#!/usr/bin/env python3
"""Corrected F negative control (dev-03, own tiny cluster, ports 23220-3).

Force a snapshot-only catch-up: 6000 single-row inserts (past the
LogsSinceLast(5000) snapshot policy), admin snapshot, then a fresh
follower. Phase 1: leader install timeout 1000ms vs follower install
delay 3000ms -> add-node must NOT cleanly succeed (leader log must show
repeated snapshot stream attempt failures / timeouts) within the gracetee
window. Phase 2 (positive control): restart leader with the default
120s timeout, same follower dir -> catches up (rows == 6000) and the
follower log shows a completed transfer.
Usage: supplement_fneg.py <new-bin> <base>
"""
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

NEW_BIN = sys.argv[1]
BASE = sys.argv[2]
PG1, R1, PG2, R2 = 23220, 23221, 23222, 23223
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"


def start(args, log, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    f = open(log, "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)


def kill9(p, label):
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


def term(p, label=""):
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=15)
    except Exception:
        kill9(p, label)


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


def count_rows(port, table):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {e}"


def main():
    if os.path.exists(BASE):
        shutil.rmtree(BASE)
    os.makedirs(BASE)
    secret = os.path.join(BASE, "secret")
    open(secret, "w").write("snap1-fneg-secret\n")
    n1, n2 = os.path.join(BASE, "n1"), os.path.join(BASE, "n2")
    L1, L2 = os.path.join(BASE, "n1.log"), os.path.join(BASE, "n2.log")

    def leader(env):
        return start([NEW_BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}",
                      "--raft-id", "1", "--raft-peer", PEER1,
                      "--repl-listen", f"127.0.0.1:{R1}",
                      "--auth", "trust", "--cluster-secret-file", secret], L1, env)

    def follower():
        return start([NEW_BIN, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}",
                      "--raft-id", "2", "--raft-peer", PEER1, "--raft-peer", PEER2,
                      "--repl-listen", f"127.0.0.1:{R2}",
                      "--auth", "trust", "--cluster-secret-file", secret], L2,
                     {"ESUYO_SNAPSHOT_INSTALL_DELAY_MS": "3000"})

    def admin(args, timeout=180):
        try:
            r = subprocess.run([NEW_BIN, "admin", "--addr", f"127.0.0.1:{R1}",
                                "--cluster-secret-file", secret] + args,
                               capture_output=True, text=True, timeout=timeout)
            return r.returncode, (r.stdout + r.stderr).strip()[-200:]
        except subprocess.TimeoutExpired:
            return -99, "timeout"

    p1 = leader({"ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS": "1000"})
    print(f"Fneg leader pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                         autocommit=True) as conn:
        t_end = time.time() + 180
        while True:
            try:
                conn.execute("CREATE TABLE t (ts TIMESTAMP, v BIGINT)")
                break
            except Exception:
                if time.time() > t_end:
                    raise
                time.sleep(2)
        with conn.cursor() as cur:
            with cur.copy("COPY t FROM STDIN") as cp:
                for _ in range(60):
                    cp.write("2026-12-11 10:00:00\t1\n" * 100)
    # 6000 rows in 60 COPY chunks = ~65 log entries only; add 6000 single
    # inserts to pass the 5000-entry snapshot policy threshold.
    with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                         autocommit=True) as conn:
        for i in range(6000):
            conn.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', %s)", (i,))
    want = count_rows(PG1, "t")
    print(f"Fneg leader rows={want}", flush=True)
    rc, out = admin(["snapshot"])
    print(f"Fneg admin snapshot rc={rc} {out!r}", flush=True)
    time.sleep(3)

    p2 = follower()
    print(f"Fneg follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    time.sleep(3)
    rc, out = admin(["add-node", f"2=127.0.0.1:{R2}"], timeout=90)
    got = count_rows(PG2, "t")
    print(f"NEG_F2_SLOW_INSTALL rc={rc} out={out!r} follower_rows={got} want={want}",
          flush=True)
    time.sleep(30)
    got2 = count_rows(PG2, "t")
    l1 = open(L1, errors="replace").read()
    l2 = open(L2, errors="replace").read()
    print(f"NEG_F2_AFTER_GRACE follower_rows={got2} "
          f"leader_stream_fails={l1.count('snapshot stream attempt')} "
          f"follower_installs={l2.count('transfer complete')}", flush=True)

    # Positive control: default timeout leader, same follower dir.
    kill9(p1, "Fneg leader phase1")
    time.sleep(2)
    p1 = leader({})
    print(f"Fpos leader pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    t0 = time.time()
    ok = False
    while time.time() - t0 < 300:
        got = count_rows(PG2, "t")
        if got == want:
            ok = True
            break
        time.sleep(3)
    l2 = open(L2, errors="replace").read()
    print(f"POS_F_DEFAULT_TIMEOUT={'OK' if ok else 'FAIL'} N={want} "
          f"follower_installs={l2.count('transfer complete')}", flush=True)
    term(p2, "Fneg follower")
    term(p1, "Fneg leader")
    print("SUPPLEMENT_FNEG_DONE", flush=True)


if __name__ == "__main__":
    main()
