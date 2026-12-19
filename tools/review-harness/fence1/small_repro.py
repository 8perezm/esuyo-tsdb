#!/usr/bin/env python3
"""fence1 small deterministic reproducer (2-node deadlock / 3-node heal).

Usage: small_repro.py <bin> <workdir> [rows] [observe_secs] [nodes]

2-node flow: joint cluster {1,2} from the start, write `rows`,
kill -9 both, wipe node2's DATA DIR only (sibling
`<root>.raft_meta.json` survives with committed=index N), restart
node1 alone, then node2. Poll for node2 count == rows and a fresh
write replicating, bounded by observe_secs. On pristine main the
2-node case deadlocks (node2 fenced, never votes; node1 campaigns
forever) and this prints recovered=False. On the fixed binary it
recovers in seconds.

3-node flow: same but node3 present; node2 wiped, node1+node3 form
the quorum, heal node2. Expected to recover even on pristine.

Ports: FENCE_PORT_BASE env (default 23600); PG/Raft per node.
Only processes started here are killed (by pgid). No pkill.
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
ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 300
OBSERVE = int(sys.argv[4]) if len(sys.argv) > 4 else 120
NODES = int(sys.argv[5]) if len(sys.argv) > 5 else 2
BASE = int(os.environ.get("FENCE_PORT_BASE", "23600"))

# node i (1-based): PG = BASE + 2*(i-1), raft = +1
def pg(i):
    return BASE + 2 * (i - 1)


def raft(i):
    return BASE + 2 * (i - 1) + 1


def peer(i):
    return f"{i}=127.0.0.1:{pg(i)}@127.0.0.1:{raft(i)}"


def ndir(i):
    return os.path.join(ROOT, f"n{i}")


def meta(i):
    return os.path.join(ROOT, f"n{i}.raft_meta.json")


PROCS = []


def start(i):
    args = [BIN, "--data-dir", ndir(i), "--listen", f"127.0.0.1:{pg(i)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{raft(i)}",
            "--auth", "trust",
            "--cluster-secret-file", os.path.join(ROOT, "secret")]
    for j in range(1, NODES + 1):
        args += ["--raft-peer", peer(j)]
    log = open(os.path.join(ROOT, f"n{i}.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                         start_new_session=True)
    PROCS.append(p)
    print(f"started n{i} pid={p.pid}", flush=True)
    return p


PIDS = {}


def start_node(i):
    p = start(i)
    PIDS[i] = p
    return p


def kill_pid(p, sig):
    if p is None or p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), sig)
    except Exception as e:
        print(f"kill failed: {e}", flush=True)


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.5)
    return False


def count_rows(port):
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
    last = None
    while time.time() - t0 < timeout:
        last = count_rows(port)
        if last == want:
            return True
        time.sleep(1)
    print(f"wait_count port={port} want={want} last={last}", flush=True)
    return False


def meta_info(i):
    try:
        m = json.load(open(meta(i)))
        c = m.get("committed") or {}
        v = m.get("vote") or {}
        return (f"committed_index={c.get('index')} fenced={m.get('fenced')} "
                f"fenced_committed={(m.get('fenced_committed') or {}).get('index')} "
                f"vote_term={(v.get('leader_id') or {}).get('term')}")
    except Exception as e:
        return f"meta unreadable: {e}"


def main():
    os.makedirs(ROOT, exist_ok=True)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("fence1-small-repro-secret" * 2)
    t0 = time.time()
    recovered = False
    try:
        for i in range(1, NODES + 1):
            start_node(i)
            assert wait_tcp(pg(i)), f"n{i} never listened"
        # write on whichever node accepts (poll node1 first, then others)
        leader_port = None
        for i in range(1, NODES + 1):
            try:
                exec_sql(pg(i), "CREATE TABLE t (n LONG)")
                leader_port = pg(i)
                break
            except Exception as e:
                print(f"create on n{i} failed: {type(e).__name__}", flush=True)
                time.sleep(2)
        assert leader_port, "no node accepted CREATE TABLE"
        print(f"leader_port={leader_port}", flush=True)
        # batched inserts of 50
        n = 0
        while n < ROWS:
            vals = ",".join(f"({k})" for k in range(n, min(n + 50, ROWS)))
            exec_sql(leader_port, f"INSERT INTO t VALUES {vals}")
            n += 50
        for i in range(1, NODES + 1):
            assert wait_count(pg(i), ROWS, 120), f"n{i} initial catch-up failed"
        print(f"initial rows={ROWS} on all nodes t={time.time()-t0:.1f}s", flush=True)
        print(f"pre-kill n2 meta: {meta_info(2)}", flush=True)

        # kill -9 every node we started
        for i in range(1, NODES + 1):
            kill_pid(PIDS[i], signal.SIGKILL)
        for i in range(1, NODES + 1):
            try:
                PIDS[i].wait(timeout=20)
            except Exception:
                pass
        time.sleep(2)
        print(f"killed -9 all nodes t={time.time()-t0:.1f}s", flush=True)

        # wipe node2 DATA DIR only; sibling meta survives
        pre = json.load(open(meta(2)))
        assert (pre.get("committed") or {}).get("index", 0) > 0, \
            f"precondition: n2 meta committed missing: {pre.get('committed')}"
        shutil.rmtree(ndir(2))
        print(f"wiped n2 data dir; meta kept committed_index="
              f"{(pre.get('committed') or {}).get('index')}", flush=True)

        restart_t0 = time.time()
        # restart survivors first (node1, and node3 if present), then wiped node2
        start_node(1)
        assert wait_tcp(pg(1))
        if NODES >= 3:
            start_node(3)
            assert wait_tcp(pg(3))
        time.sleep(3)
        start_node(2)
        assert wait_tcp(pg(2))
        print(f"restarted all; polling heal bound={OBSERVE}s", flush=True)

        # poll: node2 healed to ROWS and a fresh write replicates to it
        deadline = time.time() + OBSERVE
        wrote = False
        while time.time() < deadline:
            if count_rows(pg(2)) == ROWS:
                # fresh write via node1 or node3 (whoever leads)
                for lp in ([pg(1), pg(3)] if NODES >= 3 else [pg(1)]):
                    try:
                        exec_sql(lp, f"INSERT INTO t VALUES ({ROWS + 777})")
                        wrote = True
                        print(f"fresh write acked on port {lp}", flush=True)
                        break
                    except Exception as e:
                        print(f"write on {lp} failed: {type(e).__name__}", flush=True)
                if wrote and count_rows(pg(2)) == ROWS + 1:
                    recovered = True
                    break
            time.sleep(2)
        elapsed = time.time() - restart_t0
        print(f"RESULT nodes={NODES} recovered={recovered} rows={ROWS} "
              f"restart_to_heal_s={elapsed:.1f} n1={count_rows(pg(1))} "
              f"n2={count_rows(pg(2))} "
              + (f"n3={count_rows(pg(3))} " if NODES >= 3 else ""), flush=True)
        print(f"post n1 meta: {meta_info(1)}", flush=True)
        print(f"post n2 meta: {meta_info(2)}", flush=True)
    finally:
        for p in list(PIDS.values()):
            kill_pid(p, signal.SIGTERM)
        time.sleep(2)
        for p in list(PIDS.values()):
            kill_pid(p, signal.SIGKILL)
        print("SMALL_REPRO_DONE", flush=True)
    sys.exit(0 if recovered else 1)


if __name__ == "__main__":
    main()
