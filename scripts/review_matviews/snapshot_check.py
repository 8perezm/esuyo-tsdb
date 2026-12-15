#!/usr/bin/env python3
import sys, os, time, subprocess, pathlib
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted, WORK, free_port, BIN

def sh(cmd, timeout=30):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout or "") + (p.stderr or "")

def start_raft(name, sec, lp, rp):
    return Server(name, port=lp, extra_args=["--raft-id","1","--raft-listen",f"127.0.0.1:{rp}","--cluster-secret-file",str(sec)])

def main():
    sec = WORK / "snap.secret"; sec.write_text("snap-review-secret")
    lp, rp = free_port(), free_port()
    srv = start_raft("snap1", sec, lp, rp)
    try:
        time.sleep(2.0)
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        print("create", try_sql(c, f"CREATE MATERIALIZED VIEW mv AS {Q}"), flush=True)
        # scenario A: restart WITHOUT snapshot
        print("--- restart without snapshot ---", flush=True)
        c = srv.restart()
        for i in range(3):
            print(" select after plain restart", i, try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:30:00','AAA',7)")
        print(" refresh", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        print(" select", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        print("--- snapshot then restart ---", flush=True)
        rc, out = sh([str(BIN), "admin", "--addr", f"127.0.0.1:{rp}", "--cluster-secret-file", str(sec), "snapshot"])
        print("snapshot rc=", rc, out.strip()[:120], flush=True)
        # check snapshot dirs after a moment
        time.sleep(0.5)
        snap = [str(p.relative_to(srv.dir)) for p in srv.dir.rglob("*") if "snap" in p.name.lower() or "raft" in p.name.lower()]
        print("snap/raft entries:", snap[:20], flush=True)
        c = srv.restart()
        for i in range(4):
            print(" select after snapshot restart", i, try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        print(" pg_class mv:", try_sql(c, "SELECT relname, relkind FROM pg_class WHERE relname='mv'"), flush=True)
        print(" .matviews:", [p.name for p in (srv.dir/".matviews").glob("*")] if (srv.dir/".matviews").exists() else None, flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 11:15:00','CCC',9)")
        print(" refresh2", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        print(" select2", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        # snapshot again + restart again
        rc, out = sh([str(BIN), "admin", "--addr", f"127.0.0.1:{rp}", "--cluster-secret-file", str(sec), "snapshot"])
        print("snapshot2 rc=", rc, out.strip()[:120], flush=True)
        c = srv.restart()
        print(" select after snapshot2 restart", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        print(" select retry", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    finally:
        srv.stop()

if __name__ == "__main__":
    main()
