#!/usr/bin/env python3
"""Startup availability of the vote-downgrade / heal fix.

Measures time-to-leader and acked-row preservation across: (a) five clean
full-cluster restarts, (b) a leader kill + re-election, and (c) a rolling
restart (one node at a time). Prints per-event unavailability in ms and
verifies all inserted ids survive. Run with the ESUYO_BIN under test; run
twice (main vs fixed) and compare the unavailability column.

Usage:
  ESUYO_BIN=... PYTHONPATH=$HOME/bench/pyclient python3 restart_availability.py \
      --work /dev/shm/rpl4-avail --restarts 5
"""
import argparse, pathlib, shutil, sys, time
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import common
import raft_powerloss as rp

def conn_ok(port):
    import psycopg
    try:
        with common.conn(port) as c:
            c.execute("SELECT 1")
        return True
    except Exception:
        return False

def wait_leader_write(ports, marker, timeout=30, setup=False):
    """Try INSERT marker (or CREATE TABLE if setup) through each port;
    return (elapsed, port) or (None, None)."""
    import psycopg
    stmt = ("CREATE TABLE IF NOT EXISTS t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
            if setup else
            f"INSERT INTO t (id, ts, sym, px) VALUES ({marker},'2026-12-11 10:00:00','SA',1.0)")
    t0 = time.time()
    while time.time() - t0 < timeout:
        for p in ports:
            try:
                with common.conn(p) as c:
                    c.execute(stmt)
                return time.time() - t0, p
            except Exception:
                pass
        time.sleep(0.1)
    return None, None

def all_ids(ports):
    import psycopg
    for p in ports:
        try:
            with common.conn(p) as c:
                return sorted(r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall())
        except Exception:
            continue
    return None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", required=True)
    ap.add_argument("--restarts", type=int, default=5)
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    (work / "secret.txt").write_text("rpl4-avail-secret")
    peers = []; ports = {}; raftaddrs = {}
    for nid in (1, 2, 3):
        ports[nid] = common.free_port(); raftaddrs[nid] = f"127.0.0.1:{common.free_port()}"
        peers.append((nid, ports[nid], raftaddrs[nid]))
    procs = {}
    def start_all():
        for nid in (1, 2, 3):
            data = work / f"n{nid}"
            args = rp.node_args(nid, ports[nid], raftaddrs[nid], peers) + [
                "--cluster-secret-file", str(work / "secret.txt")]
            p, _ = common.start_server(data, ports[nid], args, work=work,
                                      logname=f"avail-n{nid}.log", node_id=None)
            procs[nid] = p
    def stop_all():
        for p in list(procs.values()): common.kill_proc(p)
        procs.clear()
    def start_one(nid):
        data = work / f"n{nid}"
        args = rp.node_args(nid, ports[nid], raftaddrs[nid], peers) + [
            "--cluster-secret-file", str(work / "secret.txt")]
        procs[nid], _ = common.start_server(data, ports[nid], args, work=work,
                                           logname=f"avail-n{nid}.log", node_id=None)

    try:
        start_all()
        dt, lp = wait_leader_write(list(ports.values()), 0, setup=True)
        print(f"initial election: leader_port={lp} unavail={dt}", flush=True)
        if dt is None: return 2
        # seed rows 1..50 through the leader
        with common.conn(lp) as c:
            for s in range(1, 51):
                c.execute(f"INSERT INTO t VALUES ({s},'2026-12-11 10:00:00','S{s%5}',{s}.5)")
        marker = 100
        for r in range(a.restarts):
            stop_all(); start_all()
            dt, lp2 = wait_leader_write(list(ports.values()), marker)
            marker += 1
            ids = all_ids(list(ports.values()))
            ok = ids is not None and all(i in ids for i in range(1, 51))
            print(f"clean restart {r+1}: unavail={dt} leader_port={lp2} rows_ok={ok} rows={len(ids) if ids else None}", flush=True)
            if not ok: print("FAIL: lost seeded rows after clean restart", flush=True)
        # leader kill
        leader_nid = [n for n,p in ports.items() if p == lp2]
        if leader_nid:
            common.kill_proc(procs[leader_nid[0]]); procs.pop(leader_nid[0], None)
            dt, lp3 = wait_leader_write([p for n,p in ports.items() if n != leader_nid[0]], marker)
            marker += 1
            ids = all_ids(list(ports.values()))
            ok = ids is not None and all(i in ids for i in range(1, 51))
            print(f"leader kill (nid {leader_nid[0]}): unavail={dt} rows_ok={ok}", flush=True)
            start_one(leader_nid[0])
            time.sleep(2)
        # rolling restart
        for nid in (1, 2, 3):
            common.kill_proc(procs.get(nid)); procs.pop(nid, None)
            start_one(nid)
            dt, _ = wait_leader_write(list(ports.values()), marker); marker += 1
            print(f"rolling restart nid {nid}: unavail={dt}", flush=True)
        ids = all_ids(list(ports.values()))
        ok = ids is not None and all(i in ids for i in range(1, 51))
        print(f"final rolling rows_ok={ok} rows={len(ids) if ids else None}", flush=True)
        return 0 if ok else 1
    finally:
        stop_all()

if __name__ == "__main__":
    sys.exit(main())
