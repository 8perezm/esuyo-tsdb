#!/usr/bin/env python3
"""psycopg through esuyo-gateway against a leader-only cluster. Ports 22966-22968."""
import os, pathlib, subprocess, sys, time
import psycopg

W = pathlib.Path(os.path.expanduser("~/bench/wt-review-constraints4-srv"))
BIN = str(W / "target/debug/esuyo-server")
GW = str(W / "target/debug/esuyo-gateway")
ROOT = W / "gw"; ROOT.mkdir(exist_ok=True)
SEC = ROOT / "secret.txt"; SEC.write_text("rc4-secret")
LPG, LREPL, GPG = 22966, 22967, 22968
procs = []

def start(args, name):
    lf = open(ROOT / f"{name}.log", "ab")
    p = subprocess.Popen(args, stdout=lf, stderr=lf, start_new_session=True, close_fds=True)
    procs.append(p); return p

def wait(port, name):
    for _ in range(150):
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=1",
                            autocommit=True).close()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"{name} did not start")

def q(c, sql):
    try:
        with c.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall() if cur.description else None
            return {"ok": True, "rows": rows, "status": cur.statusmessage}
    except Exception as e:
        return {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                "message": str(e).splitlines()[0]}

try:
    start([BIN, "--data-dir", str(ROOT / "leader"), "--listen", f"127.0.0.1:{LPG}",
           "--auth", "trust", "--user", "esuyo", "--role", "leader",
           "--repl-listen", f"127.0.0.1:{LREPL}", "--cluster-secret-file", str(SEC)], "leader")
    wait(LPG, "leader")
    start([GW, "--listen", f"127.0.0.1:{GPG}", "--node",
           f"127.0.0.1:{LPG}@127.0.0.1:{LREPL}", "--auth", "trust",
           "--backend-auth", "trust", "--cluster-secret-file", str(SEC)], "gateway")
    wait(GPG, "gateway")
    c = psycopg.connect(f"host=127.0.0.1 port={GPG} user=esuyo dbname=esuyo", autocommit=True)
    print("gateway_version", q(c, "SELECT version()"))
    print("gateway_nodes", q(c, "SELECT * FROM esuyo_gateway_nodes"))
    print("create", q(c, "CREATE TABLE gw_t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG CHECK (v > 0))"))
    print("insert_ok", q(c, "INSERT INTO gw_t VALUES ('2026-01-01 00:00:00', 1, 5)"))
    print("dup_pk", q(c, "INSERT INTO gw_t VALUES ('2026-01-01 00:00:00', 1, 6)"))
    print("check_bad", q(c, "INSERT INTO gw_t VALUES ('2026-01-01 00:00:00', 2, -1)"))
    print("select", q(c, "SELECT id, v FROM gw_t ORDER BY id"))
    print("begin", q(c, "BEGIN"))
    print("tx_insert", q(c, "INSERT INTO gw_t VALUES ('2026-01-01 00:00:00', 3, 7)"))
    print("tx_dup", q(c, "INSERT INTO gw_t VALUES ('2026-01-01 00:00:00', 3, 8)"))
    print("rollback", q(c, "ROLLBACK"))
    print("select_after", q(c, "SELECT id, v FROM gw_t ORDER BY id"))
    c.close()
    print("GATEWAY_PROBE_OK")
finally:
    for p in procs:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill(); p.wait(timeout=5)
