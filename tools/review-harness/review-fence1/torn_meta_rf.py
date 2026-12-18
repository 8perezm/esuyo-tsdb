#!/usr/bin/env python3
"""Torn / truncated `.raft_meta.json` probe on a fenced node.

Wipes node2's data dir (meta survives -> fenced), then truncates the
surviving meta to half and restarts node2. A safe node must either boot
still-fenced and refuse a stale vote, or refuse to boot; it must NOT come
up unfenced with an empty log and grant votes freely.
Usage: torn_meta_rf.py <bin> <workdir> [base_port]
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN, ROOT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
BASE = int(sys.argv[3]) if len(sys.argv) > 3 else 24000
PIDS = {}


def pg(i):
    return BASE + 2 * (i - 1)


def start(i):
    args = [BIN, "--data-dir", os.path.join(ROOT, f"n{i}"),
            "--listen", f"127.0.0.1:{pg(i)}", "--raft-id", str(i),
            "--repl-listen", f"127.0.0.1:{pg(i)+1}", "--auth", "trust",
            "--cluster-secret-file", os.path.join(ROOT, "secret"),
            "--raft-peer", f"1=127.0.0.1:{pg(1)}@127.0.0.1:{pg(1)+1}",
            "--raft-peer", f"2=127.0.0.1:{pg(2)}@127.0.0.1:{pg(2)+1}"]
    p = subprocess.Popen(args, stdout=open(os.path.join(ROOT, f"n{i}.torn.log"), "ab"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    PIDS[i] = p


def kill(i, sig=signal.SIGKILL):
    p = PIDS.get(i)
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), sig)
            p.wait(timeout=10)
        except Exception:
            pass
    PIDS.pop(i, None)


def wait_tcp(port, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except Exception:
            time.sleep(0.3)
    return False


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    open(os.path.join(ROOT, "secret"), "w").write("rfence1-torn-secret" * 3)
    try:
        for i in (1, 2):
            start(i)
        for i in (1, 2):
            assert wait_tcp(pg(i)), f"n{i} never listened"
        t0 = time.time()
        while time.time() - t0 < 60:
            try:
                with psycopg.connect(f"host=127.0.0.1 port={pg(1)} user=esuyo dbname=esuyo",
                                     connect_timeout=3) as c:
                    c.execute("CREATE TABLE t (n LONG)")
                    for v in range(40):
                        c.execute(f"INSERT INTO t VALUES ({v})")
                    c.commit()
                break
            except Exception:
                time.sleep(1)
        time.sleep(5)
        for i in (1, 2):
            kill(i, signal.SIGTERM)
        shutil.rmtree(os.path.join(ROOT, "n2"))
        mpath = os.path.join(ROOT, "n2.raft_meta.json")
        m = json.load(open(mpath))
        assert m.get("committed"), "no committed point"
        # Truncate the surviving meta to simulate a torn write.
        with open(mpath, "r+b") as f:
            f.truncate(len(open(mpath, "rb").read()) // 2)
        start(2)
        listened = wait_tcp(pg(2), 15)
        alive = PIDS[2].poll() is None
        # Either no boot, or boot still holding a fence/no vote point.
        post = None
        try:
            post = json.load(open(mpath))
        except Exception as e:
            post = f"unparseable:{type(e).__name__}"
        safe = (not listened) or (isinstance(post, dict) and
                                  (post.get("fenced") is True or post.get("vote") is None))
        print(f"RESULT listened={listened} alive={alive} post_meta={str(post)[:200]} "
              f"verdict={'SAFE' if safe else 'VIOLATION'}", flush=True)
        sys.exit(0 if safe else 1)
    except Exception as e:
        print(f"RESULT ERROR {type(e).__name__}:{e}", flush=True)
        sys.exit(1)
    finally:
        for i in (1, 2):
            kill(i)


if __name__ == "__main__":
    main()
