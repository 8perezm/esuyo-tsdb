#!/usr/bin/env python3
"""Corrected fenced-node never-vote-twice probe (3-node cluster).

Phase 1: 3-node cluster, wipe node2's data dir (meta survives), let
node1 win with node2's covering fenced vote. Read the term T and the
`committed` flag of the vote node2 recorded for node1.

Phase 2: stop all, RE-WIPE node2 and restore meta to a genuinely fenced
state with a committed vote (T, node1) and a covering fence point; rewind
node3's persisted vote to T-1 so it campaigns at the SAME term T for
itself (a different candidate). Start node2 + node3 only.

A safe node must refuse the same-term vote for a different candidate
(the `fenced_may_vote` own-vote rule, backed by Openraft's persisted
vote). It may grant only at a strictly higher term. The probe inspects
node2's final persisted vote: a committed vote (T, 3) is the classic
double-vote / split-brain hazard.

Usage: doublevote_rf.py <bin> <workdir> [observe_secs] [base_port]
Exit 0 = safe, 1 = double-vote violation or harness error.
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
OBSERVE = int(sys.argv[3]) if len(sys.argv) > 3 else 30
BASE = int(sys.argv[4]) if len(sys.argv) > 4 else 24030
ROWS = 60
PIDS = {}


def pg(i):
    return BASE + 2 * (i - 1)


def raft(i):
    return BASE + 2 * (i - 1) + 1


def d(i):
    return os.path.join(ROOT, f"n{i}")


def mf(i):
    return os.path.join(ROOT, f"n{i}.raft_meta.json")


def start(i):
    args = [BIN, "--data-dir", d(i), "--listen", f"127.0.0.1:{pg(i)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{raft(i)}",
            "--auth", "trust", "--cluster-secret-file", os.path.join(ROOT, "secret")]
    for j in (1, 2, 3):
        args += ["--raft-peer", f"{j}=127.0.0.1:{pg(j)}@127.0.0.1:{raft(j)}"]
    p = subprocess.Popen(args, stdout=open(os.path.join(ROOT, f"n{i}.log"), "ab"),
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


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.4)
    return False


def sql(port, q):
    with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                         connect_timeout=4) as c:
        c.execute(q)
        c.commit()


def count(port):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=4) as c:
            return c.execute("SELECT COUNT(*) FROM t").fetchone()[0]
    except Exception:
        return None


def wait_count(port, want, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if count(port) == want:
            return True
        time.sleep(1)
    return False


def load(i):
    with open(mf(i)) as f:
        return json.load(f)


def store(i, m):
    tmp = mf(i) + ".rf"
    with open(tmp, "w") as f:
        json.dump(m, f)
    os.replace(tmp, mf(i))


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("rfence1-doublevote-secret" * 3)
    try:
        for i in (1, 2, 3):
            start(i)
        for i in (1, 2, 3):
            assert wait_tcp(pg(i)), f"n{i} never listened"
        for attempt in range(30):
            try:
                sql(pg(1), "CREATE TABLE t (n LONG)")
                break
            except Exception:
                time.sleep(1)
        for v in range(ROWS):
            ok = False
            for i in (1, 2, 3):
                try:
                    sql(pg(i), f"INSERT INTO t VALUES ({v})")
                    ok = True
                    break
                except Exception:
                    pass
            assert ok, f"row {v} not acked"
        for i in (1, 2, 3):
            assert wait_count(pg(i), ROWS, 120), f"n{i} initial catchup"
        for i in (1, 2, 3):
            kill(i, signal.SIGTERM)
        # wipe node2 data, keep meta; restart all -> node2 heals with vote
        shutil.rmtree(d(2))
        for i in (1, 2, 3):
            start(i)
        for i in (1, 2, 3):
            assert wait_tcp(pg(i))
        assert wait_count(pg(2), ROWS, 90), "phase1 no heal"
        m2 = load(2)
        v2 = m2.get("vote") or {}
        T = (v2.get("leader_id") or {}).get("term")
        N = (v2.get("leader_id") or {}).get("node_id")
        print(f"PHASE1 vote=(t{T},n{N},committed={v2.get('committed')}) "
              f"fenced={m2.get('fenced')} point={(m2.get('fenced_committed') or {}).get('index')}",
              flush=True)
        assert T and N, "phase1 vote missing"
        for i in (1, 2, 3):
            kill(i)

        # Phase 2: node2 genuinely fenced with a COMMITTED vote (T, N);
        # node3 rewinds to T-1 so it campaigns at T for itself.
        shutil.rmtree(d(2))
        m2 = load(2)
        m2.update({"fenced": True,
                   "fenced_committed": {"leader_id": {"term": 1, "node_id": N},
                                        "index": ROWS + 1},
                   "vote": {"leader_id": {"term": T, "node_id": N}, "committed": True}})
        for k in ("committed", "purged", "snapshot", "snapshot_installed"):
            m2[k] = None
        store(2, m2)
        m3 = load(3)
        m3["vote"] = {"leader_id": {"term": T - 1, "node_id": 1}, "committed": False}
        store(3, m3)
        start(2)
        start(3)
        assert wait_tcp(pg(2)) and wait_tcp(pg(3))
        t0 = time.time()
        double = False
        seen = []
        while time.time() - t0 < OBSERVE:
            v = (load(2).get("vote") or {})
            seen.append(((v.get("leader_id") or {}).get("term"),
                         (v.get("leader_id") or {}).get("node_id"), v.get("committed")))
            if ((v.get("leader_id") or {}).get("term") == T
                    and (v.get("leader_id") or {}).get("node_id") == 3
                    and v.get("committed")):
                double = True
                break
            time.sleep(1)
        final = load(2).get("vote")
        c2 = count(pg(2))
        ok = (not double) and c2 in (ROWS, ROWS + 1, None)
        print(f"RESULT T={T} double_vote_committed_same_term={double} "
              f"final_n2_vote={final} votes_seen={seen[:6]} n2_rows={c2} "
              f"verdict={'SAFE' if ok else 'VIOLATION'}", flush=True)
        sys.exit(0 if ok else 1)
    except Exception as e:
        print(f"RESULT ERROR {type(e).__name__}:{e} verdict=VIOLATION", flush=True)
        sys.exit(1)
    finally:
        for i in (1, 2, 3):
            kill(i)


if __name__ == "__main__":
    main()
