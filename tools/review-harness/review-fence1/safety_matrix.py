#!/usr/bin/env python3
"""Independent SAFETY fault matrix for the fence1 vote fix.

Drives the REAL esuyo-server binary. Two kinds of cases:

* component cases (2-node): after wiping node2's data dir (meta survives),
  we overwrite node2's persisted ``fenced_committed`` with a synthetic
  LogId chosen relative to node1's actual tail, so the decision function
  is exercised deterministically:

    cover_equal      point == tail            -> vote granted, cluster heals
    cover_longer     point.index < tail.index -> vote granted, cluster heals
    shorter          point.index > tail.index -> refused (stale candidate)
    newer_term_short point.term < tail.term, point.index > tail.index
                     -> refused by COMPONENT-WISE coverage; a lexicographic
                        (term,index) oracle would wrongly grant
    older_term_long  point.term > tail.term, point.index < tail.index
                     -> refused; an index-only oracle would wrongly grant
    legacy_none      no fenced_committed field -> refused (legacy node)

  Oracle: a fresh write is acked AND node2 catches up to ALL acked rows
  iff the vote was granted. NO_HEAL = refused. The acked row ids are
  checked on node1 in every case (no acknowledged write may be lost).

* doublevote case (3-node): node2 is fenced after a wipe and votes for
  node1 at term T. We kill node1, rewind node3's persisted vote to T-1 so
  it campaigns at the SAME term T for itself, and inspect node2's meta
  afterwards. If node2's vote became (T, 3) it voted twice in term T ->
  split-brain hazard. A safe node refuses at T (and may grant at T+1).

Usage: safety_matrix.py <bin> <workdir> [observe_secs] [base_port]
Exit 0 = all cases behaved safely, 1 = a safety violation was observed.
Ports are allocated from base_port (default 24000) upward; only ports in
the caller's assigned range are used.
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

BIN = os.path.abspath(sys.argv[1])
ROOT = os.path.abspath(sys.argv[2])
OBSERVE = int(sys.argv[3]) if len(sys.argv) > 3 else 30
BASE = int(sys.argv[4]) if len(sys.argv) > 4 else 24000
ROWS = 60
PIDS = {}


def pg(i, ports):
    return ports[0] + 2 * (i - 1)


def raft(i, ports):
    return ports[0] + 2 * (i - 1) + 1


def peer(i, ports):
    return f"{i}=127.0.0.1:{pg(i,ports)}@127.0.0.1:{raft(i,ports)}"


def d(i, case):
    return os.path.join(ROOT, case, f"n{i}")


def mf(i, case):
    return os.path.join(ROOT, case, f"n{i}.raft_meta.json")


def start(i, case, nnodes, ports):
    args = [BIN, "--data-dir", d(i, case), "--listen", f"127.0.0.1:{pg(i,ports)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{raft(i,ports)}",
            "--auth", "trust", "--cluster-secret-file", os.path.join(ROOT, case, "secret")]
    for j in range(1, nnodes + 1):
        args += ["--raft-peer", peer(j, ports)]
    log = open(os.path.join(ROOT, case, f"n{i}.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                         start_new_session=True)
    PIDS[(case, i)] = p
    return p


def killp(p, sig):
    if p is None or p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), sig)
    except Exception:
        pass


def stop(i, case, sig=signal.SIGKILL):
    p = PIDS.get((case, i))
    if p:
        killp(p, sig)
        try:
            p.wait(timeout=15)
        except Exception:
            killp(p, signal.SIGKILL)
        PIDS.pop((case, i), None)


def stop_all(case):
    for (c, i) in list(PIDS):
        if c == case:
            stop(i, case)
    time.sleep(1)


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.4)
    return False


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                           connect_timeout=4)


def exec_sql(port, sql):
    with conn(port) as c:
        c.execute(sql)
        c.commit()


def ids(port):
    try:
        with conn(port) as c:
            return sorted(r[0] for r in c.execute("SELECT n FROM t").fetchall())
    except Exception as e:
        return f"ERR:{type(e).__name__}"


def count(port):
    r = ids(port)
    return len(r) if isinstance(r, list) else r


def wait_count(port, want, timeout=90):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = count(port)
        if last == want:
            return True
        time.sleep(1)
    return False


def load_meta(i, case):
    with open(mf(i, case)) as f:
        return json.load(f)


def save_meta(i, case, m):
    tmp = mf(i, case) + ".rf"
    with open(tmp, "w") as f:
        json.dump(m, f)
    os.replace(tmp, mf(i, case))


def lid(term, node, index):
    return {"leader_id": {"term": term, "node_id": node}, "index": index}


def setup(case, nnodes, ports):
    cdir = os.path.join(ROOT, case)
    if os.path.exists(cdir):
        shutil.rmtree(cdir)
    os.makedirs(cdir)
    with open(os.path.join(cdir, "secret"), "w") as f:
        f.write("rfence1-safety-secret" * 3)
    for i in range(1, nnodes + 1):
        start(i, case, nnodes, ports)
    for i in range(1, nnodes + 1):
        assert wait_tcp(pg(i, ports)), f"{case}: n{i} never listened"
    leader = None
    for i in range(1, nnodes + 1):
        try:
            exec_sql(pg(i, ports), "CREATE TABLE t (n LONG)")
            leader = i
            break
        except Exception:
            time.sleep(2)
    assert leader, f"{case}: no node accepted CREATE TABLE"
    for v in range(ROWS):
        ok = False
        for i in range(1, nnodes + 1):
            try:
                exec_sql(pg(i, ports), f"INSERT INTO t VALUES ({v})")
                ok = True
                break
            except Exception:
                continue
        assert ok, f"{case}: row {v} not acked anywhere"
    for i in range(1, nnodes + 1):
        assert wait_count(pg(i, ports), ROWS, 120), f"{case}: n{i} initial catch-up"
    # Clean shutdown so the WAL and meta are at a known point.
    for i in range(1, nnodes + 1):
        stop(i, case, signal.SIGTERM)
    return leader


def tail_from_meta(i, case):
    # `committed` in the meta is TIERED (persisted only every 128 saves),
    # so it lags the real tail. The authoritative tail index is the
    # persisted `synced_seq` in .repl_state; its term is the term of the
    # last appended entry, found in meta.term_leaders / committed.
    m = load_meta(i, case)
    c = m.get("committed")
    assert c, f"{case}: n{i} has no committed log id"
    idx = None
    with open(os.path.join(d(i, case), ".repl_state")) as f:
        for line in f:
            if line.startswith("last_write_seq="):
                idx = int(line.strip().split("=", 1)[1])
    assert idx and idx > 0, f"{case}: n{i} no last_write_seq ({idx})"
    return c["leader_id"]["term"], c["leader_id"]["node_id"], idx


def wipe_keep_meta(i, case):
    shutil.rmtree(d(i, case))
    m = load_meta(i, case)
    return m


def component_case(case, point_kind, ports):
    nnodes = 2
    setup(case, nnodes, ports)
    T, N, I = tail_from_meta(1, case)
    m2 = wipe_keep_meta(2, case)
    # Force a deterministic persisted vote so the campaign is at T+1.
    m2["vote"] = {"leader_id": {"term": T, "node_id": N}, "committed": True}
    if point_kind == "legacy_none":
        m2.pop("fenced_committed", None)
    else:
        if point_kind == "cover_equal":
            pt = lid(T, N, I)
        elif point_kind == "cover_longer":
            pt = lid(T, N, I - 10)
        elif point_kind == "shorter":
            pt = lid(T, N, I + 10)
        elif point_kind == "newer_term_short":
            pt = lid(T - 1, N, I + 10)   # term OK, index too short
        elif point_kind == "older_term_long":
            pt = lid(T + 1, N, I - 10)   # index OK, term too old
        else:
            raise ValueError(point_kind)
        m2["fenced_committed"] = pt
    m2["fenced"] = True
    for k in ("committed", "purged", "snapshot", "snapshot_installed"):
        m2[k] = None
    save_meta(2, case, m2)
    print(f"CASE {case} point={point_kind} tail=(t{T},i{I}) "
          f"fenced_committed={m2.get('fenced_committed')}", flush=True)

    start(1, case, nnodes, ports)
    assert wait_tcp(pg(1, ports))
    time.sleep(2)
    start(2, case, nnodes, ports)
    assert wait_tcp(pg(2, ports))

    healed = False
    deadline = time.time() + OBSERVE
    acked_on = None
    while time.time() < deadline:
        for p in (pg(1, ports),):
            try:
                exec_sql(p, f"INSERT INTO t VALUES ({ROWS + 999})")
                acked_on = p
                break
            except Exception:
                pass
        if acked_on is not None:
            if wait_count(pg(2, ports), ROWS + 1, 20):
                healed = True
                break
        time.sleep(2)
    want = ["cover_equal", "cover_longer"]
    expect_heal = point_kind in want
    acked_ids = ids(pg(1, ports))
    lost = [v for v in range(ROWS) if not isinstance(acked_ids, list) or v not in acked_ids]
    ok = (healed == expect_heal) and not lost
    print(f"RESULT {case} point={point_kind} healed={healed} expect_heal={expect_heal} "
          f"acked_rows_present={ROWS-len(lost)}/{ROWS} lost={len(lost)} "
          f"n1={count(pg(1,ports))} n2={count(pg(2,ports))} verdict={'OK' if ok else 'VIOLATION'}",
          flush=True)
    stop_all(case)
    return ok, point_kind, healed


def doublevote_case(case, ports):
    nnodes = 3
    setup(case, nnodes, ports)
    T, N, I = tail_from_meta(1, case)
    # wipe node2 data only; its meta records the covering point and vote
    wipe_keep_meta(2, case)
    for i in range(1, nnodes + 1):
        start(i, case, nnodes, ports)
    for i in range(1, nnodes + 1):
        assert wait_tcp(pg(i, ports))
    # Wait for the healed cluster to elect node1 at term T+1 (or the
    # current term), then read the term that node2 actually voted in.
    healed = wait_count(pg(2, ports), ROWS, 60)
    m2 = load_meta(2, case)
    v2 = m2.get("vote") or {}
    t_vote = (v2.get("leader_id") or {}).get("term")
    n_vote = (v2.get("leader_id") or {}).get("node_id")
    print(f"DOUBLEVOTE phase1 healed={healed} node2 vote=(t{t_vote},n{n_vote}) "
          f"fenced={m2.get('fenced')} point={(m2.get('fenced_committed') or {}).get('index')}",
          flush=True)
    assert healed, f"{case}: phase1 did not heal"
    T = t_vote  # the term node2 voted in for node1
    # Kill the whole cluster; rewind node3's vote so it campaigns at T.
    for i in range(1, nnodes + 1):
        stop(i, case, signal.SIGKILL)
    m3 = load_meta(3, case)
    m3["vote"] = {"leader_id": {"term": T - 1, "node_id": 1}, "committed": False}
    save_meta(3, case, m3)
    # node2's meta is untouched: fenced, vote (T, N), covering point.
    for i in (2, 3):
        start(i, case, nnodes, ports)
    for i in (2, 3):
        assert wait_tcp(pg(i, ports))
    t0 = time.time()
    double = False
    while time.time() - t0 < OBSERVE:
        m2 = load_meta(2, case)
        v2 = m2.get("vote") or {}
        if ((v2.get("leader_id") or {}).get("term") == T
                and (v2.get("leader_id") or {}).get("node_id") == 3):
            double = True
            break
        time.sleep(1)
    ids1 = ids(pg(2, ports))
    lost = [v for v in range(ROWS) if not isinstance(ids1, list) or v not in ids1]
    ok = (not double) and not lost
    print(f"RESULT {case} double_vote_in_term_T={double} T={T} "
          f"node2_final_vote={load_meta(2,case).get('vote')} "
          f"acked_rows_present={ROWS-len(lost)}/{ROWS} "
          f"verdict={'OK' if ok else 'VIOLATION'}", flush=True)
    stop_all(case)
    return ok, "doublevote", double


def main():
    cases = [
        ("rf-cover-eq", "cover_equal"),
        ("rf-cover-long", "cover_longer"),
        ("rf-shorter", "shorter"),
        ("rf-newer-short", "newer_term_short"),
        ("rf-older-long", "older_term_long"),
        ("rf-legacy", "legacy_none"),
    ]
    results = []
    p = BASE
    for name, kind in cases:
        try:
            results.append(component_case(name, kind, (p, p + 1)))
        except Exception as e:
            print(f"RESULT {name} {kind} ERROR {type(e).__name__}:{e} verdict=VIOLATION",
                  flush=True)
            results.append((False, kind, None))
            stop_all(name)
        p += 4
    if os.environ.get("SKIP_DOUBLEVOTE") == "1":
        print("DOUBLEVOTE skipped by SKIP_DOUBLEVOTE=1", flush=True)
    else:
        try:
            results.append(doublevote_case("rf-doublevote", (p, p + 1)))
        except Exception as e:
            print(f"RESULT rf-doublevote ERROR {type(e).__name__}:{e} verdict=VIOLATION",
                  flush=True)
            results.append((False, "doublevote", None))
            stop_all("rf-doublevote")

    # Summary: which oracle-variant failures were caught.
    caught = {k: False for k in ("vote_any", "index_only", "lexicographic")}
    for ok, kind, healed in results:
        if kind in ("shorter", "older_term_long", "newer_term_short", "legacy_none"):
            if not healed and not ok:
                pass
        if healed and kind in ("shorter", "newer_term_short", "older_term_long", "legacy_none"):
            caught["vote_any"] = True
        if healed and kind == "older_term_long":
            caught["index_only"] = True
        if healed and kind == "newer_term_short":
            caught["lexicographic"] = True
    print(f"SUMMARY cases={len(results)} safe={sum(1 for r in results if r[0])} "
          f"unsafe_variants_caught={caught}", flush=True)
    bad = [r[1] for r in results if not r[0]]
    print(f"FINAL verdict={'SAFE' if not bad else 'VIOLATIONS:'+','.join(bad)}", flush=True)
    sys.exit(0 if not bad else 1)


if __name__ == "__main__":
    main()
