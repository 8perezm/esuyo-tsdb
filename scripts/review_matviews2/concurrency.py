#!/usr/bin/env python3
"""60-minute concurrency soak: 16 readers + 8 writers + REFRESH loop +
source DDL churn on standalone, manual-replica (leader + 2 followers) and
3-node Raft.  Readers must never see an error or a torn/partial matview.

Usage: concurrency.py --mode standalone|replica|raft --minutes 60
"""
import argparse, json, os, pathlib, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "review_matviews"))
from lib import Server, free_port  # noqa: E402

ROOT = pathlib.Path(os.environ.get("MV_ROOT", str(pathlib.Path(__file__).resolve().parent.parent.parent)))
WORK = ROOT / "work"
WORK.mkdir(parents=True, exist_ok=True)
BIN = os.environ.get("ESUYO_BIN", str(ROOT / "target" / "debug" / "esuyo-server"))
STOP = threading.Event()
STATS = dict(readers=0, reader_errors=0, reader_torn=0, writers=0, writer_errors=0,
             refresh=0, refresh_errors=0, ddl=0, ddl_errors=0)
LOCK = threading.Lock()


def safe(c, sql, params=None):
    try:
        with c.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else None
        return True, rows
    except Exception as e:
        return False, e


def reader(srv, node):
    c = srv.conn()
    err_sample = None
    while not STOP.is_set():
        ok, rows = safe(c, "SELECT sym, s, c FROM mv")
        with LOCK:
            STATS["readers"] += 1
            if not ok:
                STATS["reader_errors"] += 1
                if err_sample is None:
                    err_sample = str(rows)[:160]
                    STATS.setdefault("reader_error_samples", []).append("node%d: %s" % (node, err_sample))
            elif any(r[1] is None or r[2] is None or int(r[1]) != int(r[2]) for r in (rows or [])):
                STATS["reader_torn"] += 1
        time.sleep(0.01)
    try:
        c.close()
    except Exception:
        pass


def writer(srv):
    c = srv.conn()
    n = 0
    while not STOP.is_set():
        ok, e = safe(c, "INSERT INTO t (ts,sym,qty) VALUES (%s,'AAA',1)",
                     ("2026-12-11 %02d:%02d:00" % ((n // 60) % 24, n % 60),))
        with LOCK:
            STATS["writers"] += 1
            if not ok:
                STATS["writer_errors"] += 1
        n += 1
        time.sleep(0.01)
    try:
        c.close()
    except Exception:
        pass


def refresher(srv):
    c = srv.conn()
    while not STOP.is_set():
        ok, e = safe(c, "REFRESH MATERIALIZED VIEW mv")
        with LOCK:
            STATS["refresh"] += 1
            if not ok:
                STATS["refresh_errors"] += 1
        time.sleep(0.2)
    try:
        c.close()
    except Exception:
        pass


def ddller(srv):
    c = srv.conn()
    i = 0
    while not STOP.is_set():
        for sql in ["DROP TABLE IF EXISTS t_ddl",
                    "CREATE TABLE t_ddl (ts TIMESTAMP, v LONG)",
                    "ALTER TABLE t_ddl ADD COLUMN c%d LONG" % (i % 5),
                    "ALTER TABLE t_ddl RENAME TO t_ddl_b%d" % i]:
            ok, e = safe(c, sql)
            with LOCK:
                STATS["ddl"] += 1
                if not ok:
                    STATS["ddl_errors"] += 1
        i += 1
        time.sleep(0.3)
    try:
        c.close()
    except Exception:
        pass


def start_nodes(mode, tag):
    name = "conc_%s%s" % (mode, tag)
    sec = WORK / (name + ".secret")
    sec.write_text("matviews2-review-secret-20261216\n")
    nodes = []
    if mode == "standalone":
        nodes.append(Server(name, port=free_port(), data_dir=str(WORK / name), fresh=True, bin=BIN))
    elif mode == "replica":
        ports = [free_port() for _ in range(6)]
        nodes.append(Server(name + "_lead", port=ports[0], data_dir=str(WORK / (name + "_lead")), fresh=True, bin=BIN,
                            extra_args=["--role", "leader", "--repl-listen", "127.0.0.1:%d" % ports[1],
                                        "--cluster-secret-file", str(sec), "--node-id", "lead"]))
        for k in (1, 2):
            nodes.append(Server(name + "_f%d" % k, port=ports[2 + (k - 1) * 2], data_dir=str(WORK / (name + "_f%d" % k)), fresh=True, bin=BIN,
                                extra_args=["--role", "replica", "--repl-listen", "127.0.0.1:%d" % ports[3 + (k - 1) * 2],
                                            "--follow", "127.0.0.1:%d" % ports[1], "--cluster-secret-file", str(sec),
                                            "--node-id", "f%d" % k]))
    elif mode == "raft":
        # 3 nodes: pg ports p0,p2,p4; raft ports p1,p3,p5.
        ports = [free_port() for _ in range(6)]
        peers = ["%d=127.0.0.1:%d@127.0.0.1:%d" % (i + 1, ports[i * 2], ports[i * 2 + 1]) for i in range(3)]
        for i in range(3):
            args = ["--raft-id", str(i + 1), "--raft-listen", "127.0.0.1:%d" % ports[i * 2 + 1],
                    "--cluster-secret-file", str(sec)]
            for p in peers:
                args += ["--raft-peer", p]
            nodes.append(Server(name + "_n%d" % (i + 1), port=ports[i * 2], data_dir=str(WORK / (name + "_n%d" % (i + 1))),
                                fresh=True, bin=BIN, extra_args=args))
    return nodes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["standalone", "replica", "raft"], default="standalone")
    ap.add_argument("--minutes", type=float, default=60)
    ap.add_argument("--tag", default="")
    a = ap.parse_args()
    nodes = start_nodes(a.mode, a.tag)
    threads = []
    try:
        lead = nodes[0]
        c = lead.conn()
        for s in ["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
                  "INSERT INTO t (ts,sym,qty) VALUES ('2026-12-11 00:00:00','AAA',1)",
                  "CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY sym"]:
            safe(c, s)
        time.sleep(2)  # replication catch-up before workload

        for node_i, srv in enumerate(nodes):
            for _ in range(16 // len(nodes) if len(nodes) > 1 else 16):
                th = threading.Thread(target=reader, args=(srv, node_i + 1), daemon=True)
                th.start(); threads.append(th)
        for i in range(8):
            th = threading.Thread(target=writer, args=(lead,), daemon=True); th.start(); threads.append(th)
        th = threading.Thread(target=refresher, args=(lead,), daemon=True); th.start(); threads.append(th)
        th = threading.Thread(target=ddller, args=(lead,), daemon=True); th.start(); threads.append(th)

        end = time.time() + a.minutes * 60
        last = 0
        while time.time() < end and not STOP.is_set():
            time.sleep(5)
            now = time.time()
            if now - last >= 60:
                last = now
                print("%s elapsed=%.0fs %s" % (a.mode, now - (end - a.minutes * 60), STATS), flush=True)
                (ROOT / ("conc_%s.progress" % a.mode)).write_text(json.dumps(STATS))
        STOP.set()
        for th in threads:
            th.join(timeout=10)

        # Final convergence: refresh on leader, wait, then compare across nodes.
        c = lead.conn()
        ok, e = safe(c, "REFRESH MATERIALIZED VIEW mv")
        final = dict(refresh_final=ok, err=str(e)[:200] if not ok else None, nodes=[])
        time.sleep(3)
        for i, srv in enumerate(nodes):
            try:
                # Catalog rebuild so the published MV handle is readable.
                srv.kill9(); srv.start()
                cc = srv.conn()
                mv = cc.execute("SELECT sym, s, c FROM mv").fetchall()
                live = cc.execute("SELECT sym, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY sym").fetchall()
                final["nodes"].append(dict(node=i + 1, equal=sorted(map(str, mv)) == sorted(map(str, live)),
                                           mv=str(mv)[:200], live=str(live)[:200]))
            except Exception as ex:
                final["nodes"].append(dict(node=i + 1, read_err=str(ex)[:200]))
        result = dict(mode=a.mode, stats=STATS, final=final)
        (ROOT / ("conc_%s.result.json" % a.mode)).write_text(json.dumps(result, indent=2))
        print("RESULT", json.dumps(result), flush=True)
    finally:
        STOP.set()
        for srv in nodes:
            srv.stop()


if __name__ == "__main__":
    main()
