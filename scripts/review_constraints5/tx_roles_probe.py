#!/usr/bin/env python3
"""Live explicit-tx constraint semantics + roles probe. Port 22969.
Each case runs in its own transaction (PG failed-block semantics)."""
import os, pathlib, subprocess, sys, time
import psycopg

W = pathlib.Path(os.path.expanduser("~/bench/wt-review-constraints4-srv"))
BIN = str(W / "target/debug/esuyo-server")
ROOT = W / "txprobe"; ROOT.mkdir(exist_ok=True)
PORT = 22969
D = "2026-01-01 00:00:00"
out = []

def start():
    lf = open(ROOT / "srv.log", "ab")
    return subprocess.Popen([BIN, "--data-dir", str(ROOT / "data"), "--listen", f"127.0.0.1:{PORT}",
                             "--auth", "trust", "--user", "esuyo", "--max-connections", "200"],
                            stdout=lf, stderr=lf, start_new_session=True, close_fds=True)

def wait():
    for _ in range(100):
        try:
            psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=1").close(); return
        except Exception: time.sleep(0.2)
    raise RuntimeError("server did not start")

def rec(name, got, want):
    ok = got == want
    out.append((name, got, want, ok))
    print(f"{'PASS' if ok else 'FAIL'} {name}: got={got} want={want}", flush=True)

p = start()
try:
    wait()
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
    def step(sql):
        try:
            with c.cursor() as cur: cur.execute(sql); return "OK"
        except Exception as e: return getattr(e, "sqlstate", "ERR")
    step("CREATE TABLE tx (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG CHECK (v > 0), n LONG NOT NULL)")
    step(f"INSERT INTO tx VALUES ('{D}', 1, 10, 1)")
    step(f"INSERT INTO tx VALUES ('{D}', 2, 20, 2)")

    step("BEGIN"); rec("dup_of_committed", step(f"INSERT INTO tx VALUES ('{D}',1,11,1)"), "23505"); step("ROLLBACK")
    step("BEGIN"); rec("dup_of_staged", [step(f"INSERT INTO tx VALUES ('{D}',3,30,3)"), step(f"INSERT INTO tx VALUES ('{D}',3,31,3)")], ["OK","23505"]); step("ROLLBACK")
    step("BEGIN"); rec("check_in_block", step(f"INSERT INTO tx VALUES ('{D}',4,-1,4)"), "23514"); step("ROLLBACK")
    step("BEGIN"); rec("notnull_in_block", step(f"INSERT INTO tx VALUES ('{D}',5,5,NULL)"), "23502"); step("ROLLBACK")
    step("BEGIN"); step(f"INSERT INTO tx VALUES ('{D}',1,11,1)")
    rec("failed_block_25P02", step(f"INSERT INTO tx VALUES ('{D}',6,6,6)"), "25P02"); step("ROLLBACK")
    with c.cursor() as cur: cur.execute("SELECT count(*) FROM tx"); n = cur.fetchone()[0]
    rec("rollback_restores", n, 2)

    step("BEGIN"); step("DELETE FROM tx WHERE id=2")
    rec("delete_frees_key", step(f"INSERT INTO tx VALUES ('{D}',2,22,2)"), "OK"); step("ROLLBACK")

    # Key update via a UNIQUE secondary index (PK column updates are
    # refused on main too: key columns immutable).
    step("CREATE TABLE txu (ts TIMESTAMP, id LONG, k LONG, v LONG)")
    step("CREATE UNIQUE INDEX txu_k ON txu (k)")
    step(f"INSERT INTO txu VALUES ('{D}',1,10,1)")
    step(f"INSERT INTO txu VALUES ('{D}',2,20,2)")
    step("BEGIN"); step("UPDATE txu SET k=30 WHERE id=1")
    rec("updated_key_old_free", step(f"INSERT INTO txu VALUES ('{D}',3,10,3)"), "OK")
    rec("updated_key_new_dup", step(f"INSERT INTO txu VALUES ('{D}',4,30,4)"), "23505"); step("ROLLBACK")

    step("BEGIN"); step("SAVEPOINT s1")
    rec("sp_insert", step(f"INSERT INTO tx VALUES ('{D}',7,7,7)"), "OK")
    step("ROLLBACK TO SAVEPOINT s1")
    rec("sp_rollback_frees_key", step(f"INSERT INTO tx VALUES ('{D}',7,8,8)"), "OK"); step("COMMIT")

    step("CREATE ROLE reader LOGIN")
    r = psycopg.connect(f"host=127.0.0.1 port={PORT} user=reader dbname=esuyo", autocommit=True)
    def rstep(sql):
        try:
            with r.cursor() as cur: cur.execute(sql); return "OK"
        except Exception as e: return getattr(e, "sqlstate", "ERR")
    rec("role_denied_before_check", rstep(f"INSERT INTO tx VALUES ('{D}',8,-1,8)"), "42501")
    r.close(); c.close()
    print(f"SUMMARY N={len(out)} PASS={sum(1 for x in out if x[3])} FAIL={sum(1 for x in out if not x[3])}")
finally:
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill(); p.wait(timeout=5)
