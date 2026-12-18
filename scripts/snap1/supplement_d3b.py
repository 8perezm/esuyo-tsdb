#!/usr/bin/env python3
"""D3-clean: leader stays up (snapshot cached via admin snapshot), follower
wiped+started, kill -9 follower mid-transfer at +3/+10/+25s, restart same
dir each time; final restart must catch up to the known leader counts.
Usage: supplement_d3b.py <new-bin> <main-root> <want_wide> <want_w>
"""
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

NEW_BIN = sys.argv[1]
ROOT = sys.argv[2]
WANT_WIDE = int(sys.argv[3])
WANT_W = int(sys.argv[4])
PG1, R1, PG2, R2 = 23220, 23221, 23222, 23223
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"
n1 = os.path.join(ROOT, "n1")
n2 = os.path.join(ROOT, "n2")
secret = os.path.join(ROOT, "secret")
L1 = os.path.join(ROOT, "n1.log")
L2 = os.path.join(ROOT, "n2.log")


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
        p.wait(timeout=20)
    except Exception:
        kill9(p, label)


def wait_tcp(port, timeout=120):
    import socket
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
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


def installs():
    try:
        return open(L2, errors="replace").read().count("transfer complete")
    except OSError:
        return 0


def main():
    p1 = start([NEW_BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}",
                "--raft-id", "1", "--raft-peer", PEER1,
                "--repl-listen", f"127.0.0.1:{R1}",
                "--auth", "trust", "--cluster-secret-file", secret],
               L1, {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"})
    print(f"D3b leader pid={p1.pid} tcp={wait_tcp(PG1)}", flush=True)
    time.sleep(10)
    r = subprocess.run([NEW_BIN, "admin", "--addr", f"127.0.0.1:{R1}",
                        "--cluster-secret-file", secret, "snapshot"],
                       capture_output=True, text=True, timeout=300)
    print(f"D3b admin snapshot rc={r.returncode} {(r.stdout+r.stderr).strip()[-120:]!r}",
          flush=True)
    time.sleep(5)
    if os.path.exists(n2):
        shutil.rmtree(n2)

    def follower():
        return start([NEW_BIN, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}",
                      "--raft-id", "2", "--raft-peer", PEER1, "--raft-peer", PEER2,
                      "--repl-listen", f"127.0.0.1:{R2}",
                      "--auth", "trust", "--cluster-secret-file", secret], L2)

    inst0 = installs()
    p2 = follower()
    print(f"D3b follower0 pid={p2.pid} tcp={wait_tcp(PG2)} installs_before={inst0}",
          flush=True)
    for idx, delay in enumerate((3, 10, 25), start=1):
        time.sleep(delay)
        inst = installs()
        kill9(p2, f"follower-D3bpoint{idx}")
        time.sleep(2)
        p2 = follower()
        print(f"D3b follower restart{idx} pid={p2.pid} tcp={wait_tcp(PG2)} "
              f"installs_at_kill={inst}", flush=True)
    t0 = time.time()
    ok = False
    last = None
    while time.time() - t0 < 900:
        gw, gwd = count_rows(PG2, "wide"), count_rows(PG2, "w")
        last = (gw, gwd)
        if gw == WANT_WIDE and gwd == WANT_W:
            ok = True
            break
        if int(time.time() - t0) % 30 < 5:
            print(f"D3b poll follower=({gw},{gwd}) elapsed={time.time()-t0:.0f}s "
                  f"installs={installs()}", flush=True)
        time.sleep(5)
    print(f"PROOF_D3B_KILL_FOLLOWER_X3={'OK' if ok else 'FAIL'} "
          f"want=({WANT_WIDE},{WANT_W}) last={last} installs_total={installs()}",
          flush=True)
    term(p2, "D3b follower final")
    term(p1, "D3b leader final")
    time.sleep(3)
    for label, rootd in (("n1", n1), ("n2", n2)):
        r = subprocess.run([NEW_BIN, "admin", "verify-data", rootd],
                           capture_output=True, text=True, timeout=900)
        tail = (r.stdout + r.stderr).strip().splitlines()
        print(f"VERIFY_DATA {label} rc={r.returncode} tail={tail[-3:] if tail else []}",
              flush=True)

    def first_col(rootd):
        for dp, _dns, fns in os.walk(rootd):
            for fn in sorted(fns):
                if ".col" in fn:
                    return os.path.join(dp, fn)
        return None

    f1_, f2_ = first_col(n1), first_col(n2)
    if f1_ and f2_:
        rel1 = os.path.relpath(f1_, n1)
        other = os.path.join(n2, rel1)
        if os.path.exists(other):
            h = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()  # noqa: E731
            print(f"FILE_SHA256 rel={rel1} equal={h(f1_) == h(other)} "
                  f"leader={h(f1_)[:16]} follower={h(other)[:16]}", flush=True)
    print("SUPPLEMENT_D3B_DONE", flush=True)


if __name__ == "__main__":
    main()
