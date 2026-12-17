#!/usr/bin/env python3
"""Live probes: surface syntax + status + simple client behaviours."""
import os, subprocess, sys, time, socket
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ["ESUYO_BIN"]
ROOT = os.path.expanduser(os.environ.get("RB_ROOT", "~/bench/wt-review-backup/run/probe1"))
PORT = int(os.environ.get("RB_PORT", "19701"))

def start(extra=None, user="esuyo", auth="trust"):
    os.makedirs(ROOT, exist_ok=True)
    data = os.path.join(ROOT, "data")
    args = [BIN, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
            "--user", user, "--auth", auth, "--wal-sync", "none"]
    if extra: args += extra
    log = open(os.path.join(ROOT, "server.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
        except OSError: time.sleep(0.1)
    return p, data

def conn(user="esuyo", db="esuyo"):
    return psycopg.connect(host="127.0.0.1", port=PORT, user=user, dbname=db,
                           autocommit=True, connect_timeout=5)

def try_sql(cur, sql):
    try:
        cur.execute(sql)
        rows = cur.fetchall() if cur.description else []
        return f"OK rows={rows!r} tag={cur.pgresult}"
    except Exception as e:
        return f"ERR {type(e).__name__}: {str(e).splitlines()[0][:220]}"

def main():
    p, data = start()
    print("pid", p.pid)
    try:
        c = conn(); cur = c.cursor()
        for sql in [
            "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00','A',1.0,10)",
            "SHOW esuyo_status",
            "SHOW esuyo_role",
            "SELECT * FROM t",
            "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
            "INSERT INTO k VALUES (1, 11) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            "CREATE INDEX ix_t_sym ON t (sym)",
            "CREATE FUNCTION dbl(x LONG) RETURNS LONG AS $$ SELECT x * 2 $$",
            "SELECT dbl(21)",
            "CREATE ROLE alice",
            "CREATE USER bob WITH PASSWORD 'secret123'",
            "CREATE MATERIALIZED VIEW mv AS SELECT * FROM t",
            "ALTER TABLE t ADD CONSTRAINT ck_qty CHECK (qty > 0)",
            "ALTER TABLE k ADD CHECK (v > 0)",
            "COMPRESS TABLE t",
            "SEAL TABLE t",
            "VACUUM t",
            "PREPARE q1 AS SELECT 1",
            "\\d t",
        ]:
            print(f"{sql[:70]!r} -> {try_sql(cur, sql)}")
        dest = os.path.join(ROOT, "bk1")
        print("BACKUP ->", try_sql(cur, f"BACKUP TO '{dest}'"))
        print("files:", sorted(os.listdir(dest)) if os.path.isdir(dest) else "no dest")
        if os.path.isdir(dest):
            print(open(os.path.join(dest, ".esuyo-backup-manifest")).read()[:1500])
            # modes
            for root_, dirs, files in os.walk(dest):
                for f in files[:3]:
                    fp = os.path.join(root_, f)
                    print("mode", oct(os.stat(fp).st_mode & 0o777), fp.replace(dest, ""))
                break
            print("dest mode", oct(os.stat(dest).st_mode & 0o777))
            print("data walk top:", sorted(os.listdir(os.path.join(dest, "data")))[:30])
        # non-admin user under trust auth
        try:
            c2 = conn(user="alice"); cur2 = c2.cursor()
            print("alice BACKUP ->", try_sql(cur2, f"BACKUP TO '{ROOT}/bk-alice'"))
            print("alice SELECT ->", try_sql(cur2, "SELECT * FROM t"))
        except Exception as e:
            print("alice conn ERR", e)
        # in-tx backup
        c3 = conn(); cur3 = c3.cursor()
        cur3.execute("BEGIN")
        print("in-tx BACKUP ->", try_sql(cur3, f"BACKUP TO '{ROOT}/bk-tx'"))
        try: cur3.execute("COMMIT")
        except Exception as e: print("commit err", e)
        # status seq tracking
        cur.execute("INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00','B',2.0,20)")
        print("status after insert ->", try_sql(cur, "SHOW esuyo_status"))
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill(); p.wait(timeout=5)
        print("server log tail:")
        print(open(os.path.join(ROOT, "server.log")).read()[-1500:])

if __name__ == "__main__":
    main()
