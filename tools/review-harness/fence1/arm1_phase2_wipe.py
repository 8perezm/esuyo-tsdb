#!/usr/bin/env python3
"""Arm1 phase2: on an existing jointbig dataset (COPY 1.5GiB + DELETE),
term both, wipe follower, leader restart (D3 ordering), wiped follower,
poll wide==WANT up to OBSERVE secs; strace diag on stall (own pid).
Usage: arm1_phase2_wipe.py <bin> <root> <want_wide> [observe_secs]"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN, ROOT, WANT = sys.argv[1], sys.argv[2], int(sys.argv[3])
OBSERVE = int(sys.argv[4]) if len(sys.argv) > 4 else 330
PG1, R1, PG2, R2 = 23600, 23601, 23602, 23603  # fence1 port range (snap2 used 23220s)
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"
n1, n2 = os.path.join(ROOT, "n1"), os.path.join(ROOT, "n2")
secret = os.path.join(ROOT, "secret")
L1, L2 = os.path.join(ROOT, "n1.log"), os.path.join(ROOT, "n2.log")


def start(args, log, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    f = open(log, "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)


def term_own(p):
    if p is None or p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=20)
    except Exception:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception:
            pass


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.7)
    return False


def count_rows(port):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute("SELECT COUNT(*) FROM wide").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}"


def snap_listing(root):
    d = os.path.join(root, ".snapshots")
    out = []
    if os.path.isdir(d):
        for fn in sorted(os.listdir(d)):
            try:
                out.append(f"{fn}={os.path.getsize(os.path.join(d, fn))}")
            except OSError:
                out.append(f"{fn}=?")
    return ",".join(out[:6]) or "(none)"


def diag(pid):
    print(f"DIAG follower pid={pid}", flush=True)
    try:
        for tid in sorted(os.listdir(f"/proc/{pid}/task")):
            try:
                w = open(f"/proc/{pid}/task/{tid}/wchan").read().strip()
                comm = open(f"/proc/{pid}/task/{tid}/comm").read().strip()
            except OSError:
                continue
            print(f"DIAG tid={tid} comm={comm} wchan={w}", flush=True)
    except OSError as e:
        print(f"DIAG /proc failed {e}", flush=True)
    out = os.path.join(ROOT, "strace-phase2.txt")
    subprocess.run(["timeout", "25", "strace", "-f", "-p", str(pid), "-o", out],
                   capture_output=True, timeout=60)
    try:
        lines = open(out, errors="replace").read().splitlines()
        print(f"DIAG strace_lines={len(lines)}", flush=True)
        for ln in lines[-10:]:
            print(f"DIAG strace_tail: {ln[:200]}", flush=True)
    except OSError as e:
        print(f"DIAG strace read failed {e}", flush=True)
    for path in (L1, L2):
        try:
            for ln in open(path, errors="replace").read().splitlines()[-6:]:
                print(f"DIAG {os.path.basename(path)}: {ln[:200]}", flush=True)
        except OSError:
            pass


# stop any prior servers on these dirs by explicit pid list from argv env
for pid_s in os.environ.get("ARM1_OLD_PIDS", "").split(","):
    if pid_s.strip().isdigit():
        p = int(pid_s)
        try:
            os.killpg(os.getpgid(p), signal.SIGTERM)
            print(f"termed old pid={p}", flush=True)
        except Exception as e:
            print(f"term old {p} failed {e}", flush=True)
time.sleep(3)
if os.path.exists(n2):
    shutil.rmtree(n2)
print("PHASE2 wiped follower; leader restart", flush=True)
p1 = start([BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}", "--raft-id", "1",
            "--raft-peer", PEER1, "--repl-listen", f"127.0.0.1:{R1}", "--auth", "trust",
            "--cluster-secret-file", secret], L1, {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"})
print(f"PHASE2 leader pid={p1.pid} tcp={wait_tcp(PG1)}", flush=True)
p2 = start([BIN, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}", "--raft-id", "2",
            "--raft-peer", PEER1, "--raft-peer", PEER2, "--repl-listen", f"127.0.0.1:{R2}",
            "--auth", "trust", "--cluster-secret-file", secret], L2)
print(f"PHASE2 follower pid={p2.pid} tcp={wait_tcp(PG2)} snaps=[{snap_listing(n2)}]", flush=True)
t0 = time.time()
caught = False
last = None
while time.time() - t0 < OBSERVE:
    gw = count_rows(PG2)
    last = gw
    if gw == WANT:
        caught = True
        break
    el = time.time() - t0
    if int(el) % 30 < 6:
        txt1 = open(L1, errors="replace").read() if os.path.exists(L1) else ""
        txt2 = open(L2, errors="replace").read() if os.path.exists(L2) else ""
        print(f"PHASE2 poll t={el:.0f}s follower={gw} leader={count_rows(PG1)} "
              f"installs={txt2.count('transfer complete')} "
              f"stream_fails={txt1.count('snapshot stream attempt')} "
              f"snaps=[{snap_listing(n2)}]", flush=True)
    time.sleep(5)
print(f"PHASE2_RESULT caught_up={caught} want={WANT} last={last}", flush=True)
if not caught:
    diag(p2.pid)
term_own(p2)
term_own(p1)
print("PHASE2_DONE", flush=True)
