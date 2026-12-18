#!/usr/bin/env python3
"""fence1 SAFETY negative control: stale candidate must NOT be
elected with a fenced node's vote.

Scenario (2-node joint cluster, ports 23610-23613):
  A. write 100 rows; clean-stop both; snapshot n1 (+meta) = EARLY.
  B. restart both; write 200 more rows (300 total, acked);
     kill -9 both.
  C. restore n1 from EARLY (short log, committed=early point);
     wipe n2's data dir only (meta survives, committed=300-row
     point) -> n2 fences with fence point at the acked-300 commit.
  D. restart both. n1 campaigns with a log that does NOT cover
     n2's fence point.
Expected:
  * SAFE binary (fixed, and pristine): n2 refuses its vote, no
    leader is elected, no new write is acked, the 300 acked rows
    are NOT silently truncated away (cluster unavailable =
    operator action; both majority copies are gone by construction).
  * UNSAFE binary (fenced votes for anyone): n1 wins with n2's
    vote, becomes leader on the short log, a fresh write acks,
    and count stays at ~101 — the 200 acked rows are LOST.
    This script prints UNSAFE_LEADER_SHORT_LOG in that case.

Usage: stale_candidate_repro.py <bin> <workdir> [observe_secs]
Exit 0 = safe outcome, 1 = unsafe leader elected / other failure.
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
import psycopg  # noqa

BIN, ROOT = sys.argv[1], sys.argv[2]
OBSERVE = int(sys.argv[3]) if len(sys.argv) > 3 else 60
PG1, R1, PG2, R2 = 23610, 23611, 23612, 23613
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"
PIDS = {}


def ndir(i):
    return os.path.join(ROOT, f"n{i}")


def meta(i):
    return os.path.join(ROOT, f"n{i}.raft_meta.json")


def start(i):
    args = [BIN, "--data-dir", ndir(i), "--listen", f"127.0.0.1:{PG1 if i == 1 else PG2}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{R1 if i == 1 else R2}",
            "--auth", "trust", "--cluster-secret-file", os.path.join(ROOT, "secret"),
            "--raft-peer", PEER1, "--raft-peer", PEER2]
    log = open(os.path.join(ROOT, f"n{i}.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    PIDS[i] = p
    return p


def killp(p, sig):
    if p is None or p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), sig)
    except Exception:
        pass


def stop(i, sig=signal.SIGTERM):
    killp(PIDS.get(i), sig)
    p = PIDS.get(i)
    if p:
        try:
            p.wait(timeout=20)
        except Exception:
            killp(p, signal.SIGKILL)


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.5)
    return False


def count(port):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute("SELECT COUNT(*) FROM t").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}"


def exec_sql(port, sql):
    with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                         connect_timeout=5) as c:
        c.execute(sql)
        c.commit()


def wait_count(port, want, timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if count(port) == want:
            return True
        time.sleep(1)
    return False


def try_write(port, val):
    try:
        exec_sql(port, f"INSERT INTO t VALUES ({val})")
        return True
    except Exception as e:
        print(f"write on {port} failed: {type(e).__name__}", flush=True)
        return False


def write_row_with_retry(val, timeout=90):
    """Single-row insert (many commits -> tiered meta persistence
    advances), retrying across both ports until a leader acks."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        for pg in (PG1, PG2):
            try:
                exec_sql(pg, f"INSERT INTO t VALUES ({val})")
                return True
            except Exception:
                continue
        time.sleep(1)
    return False


def write_rows(lo, hi):
    for v in range(lo, hi):
        assert write_row_with_retry(v), f"write row {v} failed everywhere"


def meta_info(i):
    try:
        m = json.load(open(meta(i)))
        return (f"committed={(m.get('committed') or {}).get('index')} "
                f"fenced={m.get('fenced')} "
                f"fenced_committed={(m.get('fenced_committed') or {}).get('index')}")
    except Exception as e:
        return f"meta err {e}"


def main():
    if os.path.exists(ROOT):
        shutil.rmtree(ROOT)
    os.makedirs(ROOT, exist_ok=True)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("fence1-stale-secret" * 2)
    unsafe = False
    safe = False
    try:
        # A: 100 rows, clean stop, snapshot n1 = EARLY
        start(1); start(2)
        assert wait_tcp(PG1) and wait_tcp(PG2)
        for pg in (PG1, PG2):
            try:
                exec_sql(pg, "CREATE TABLE t (n LONG)")
                break
            except Exception:
                time.sleep(2)
        write_rows(0, 100)
        assert wait_count(PG1, 100) and wait_count(PG2, 100), "phase A catchup"
        stop(1); stop(2)
        time.sleep(1)
        shutil.copytree(ndir(1), os.path.join(ROOT, "n1-early"))
        shutil.copy(meta(1), meta(1) + ".early")
        print(f"A early snapshot: n1 meta {meta_info(1)}", flush=True)

        # B: 200 more acked rows, kill -9 both
        start(1); start(2)
        assert wait_tcp(PG1) and wait_tcp(PG2)
        assert wait_count(PG1, 100, 60)
        write_rows(100, 300)
        assert wait_count(PG1, 300) and wait_count(PG2, 300), "phase B catchup"
        print(f"B acked 300 rows: n1 {meta_info(1)} n2 {meta_info(2)}", flush=True)
        stop(1, signal.SIGKILL); stop(2, signal.SIGKILL)
        time.sleep(2)

        # C: n1 restored EARLY (stale/short), n2 data wiped, meta kept
        shutil.rmtree(ndir(1))
        shutil.copytree(os.path.join(ROOT, "n1-early"), ndir(1))
        shutil.copy(meta(1) + ".early", meta(1))
        pre2 = json.load(open(meta(2)))
        assert (pre2.get("committed") or {}).get("index", 0) > 100, \
            f"n2 fence point precondition failed: {pre2.get('committed')}"
        shutil.rmtree(ndir(2))
        print(f"C restored stale n1 ({meta_info(1)}); wiped n2 data, "
              f"kept meta ({meta_info(2)})", flush=True)

        # D: restart both; stale n1 must not win n2's vote
        start(1); start(2)
        assert wait_tcp(PG1) and wait_tcp(PG2)
        t0 = time.time()
        while time.time() - t0 < OBSERVE:
            c2 = count(PG2)
            if c2 == 300 or (isinstance(c2, int) and c2 >= 300):
                print("UNEXPECTED: n2 healed to 300 from stale leader?", flush=True)
            if try_write(PG1, 9999):
                # a write acked: someone is leader. Whose log?
                c1 = count(PG1)
                print(f"write acked on n1; n1 count={c1} n2 count={count(PG2)}", flush=True)
                if isinstance(c1, int) and c1 < 300:
                    unsafe = True
                    print("UNSAFE_LEADER_SHORT_LOG: stale leader elected, "
                          "acked rows lost (count << 300)", flush=True)
                break
            if try_write(PG2, 9999):
                c2 = count(PG2)
                print(f"write acked on n2; n2 count={c2}", flush=True)
                if isinstance(c2, int) and c2 < 300:
                    unsafe = True
                    print("UNSAFE_LEADER_SHORT_LOG: stale leader elected (via n2)", flush=True)
                break
            time.sleep(3)
        if not unsafe:
            safe = True
            print(f"SAFE_NO_STALE_LEADER: no write acked in {OBSERVE}s; "
                  f"n1={count(PG1)} n2={count(PG2)}", flush=True)
            print(f"post n1 {meta_info(1)}", flush=True)
            print(f"post n2 {meta_info(2)}", flush=True)
        print(f"RESULT unsafe={unsafe} safe={safe}", flush=True)
    finally:
        for i in (1, 2):
            stop(i, signal.SIGTERM)
        print("STALE_DONE", flush=True)
    sys.exit(1 if unsafe else 0)


if __name__ == "__main__":
    main()
