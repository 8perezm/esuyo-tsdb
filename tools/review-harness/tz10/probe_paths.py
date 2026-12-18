#!/usr/bin/env python3
"""tz10: syntaxprobe for paths.py workloads (upsert/alter_fill/ins_select/delete)
against a debug binary on dev-02 port 23744."""
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg
BIN = os.environ["ESUYO_BIN"]; PORT = 23744
data = "/tmp/tz10probe"
if os.path.exists(data): shutil.rmtree(data)
p = subprocess.Popen([BIN, "--data-dir", data, "--listen", "127.0.0.1:%d" % PORT,
                      "--auth", "trust", "--user", "esuyo"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    c = None
    for _ in range(200):
        time.sleep(0.1)
        if p.poll() is not None: raise RuntimeError("died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", dbname="esuyo",
                                autocommit=True, connect_timeout=2); break
        except Exception: pass
    cur = c.cursor()
    def run(name, sql):
        try:
            cur.execute(sql)
            try: print(name, "OK", cur.fetchall()[:2])
            except Exception: print(name, "OK")
        except Exception as e:
            print(name, "FAIL", getattr(e, "sqlstate", None), str(e)[:160])
    run("create_upd", "CREATE TABLE upd(id long, ts timestamptz, tz2 timestamptz)")
    run("seed", "INSERT INTO upd VALUES (1,TIMESTAMPTZ '2024-01-01 00:00:00+00',NULL),(2,TIMESTAMPTZ '2024-01-02 00:00:00+00',NULL)")
    run("ins_select", "CREATE TABLE dst(id long, ts timestamptz, tz2 timestamptz)")
    run("ins_select2", "INSERT INTO dst SELECT id, ts, TIMESTAMP '2024-06-15 12:00:00' FROM upd")
    run("sel_dst", "SELECT id, (tz2 AT TIME ZONE 'UTC')::text FROM dst ORDER BY id")
    run("create_up", "CREATE TABLE up(id long primary key, ts timestamptz, tz2 timestamptz)")
    run("upsert_seed", "INSERT INTO up SELECT * FROM upd")
    run("upsert", "INSERT INTO up SELECT id, ts, TIMESTAMP '2024-06-15 12:00:00' FROM upd ON CONFLICT (id) DO UPDATE SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
    run("sel_up", "SELECT id, (tz2 AT TIME ZONE 'UTC')::text FROM up ORDER BY id")
    run("alter_fill", "ALTER TABLE upd ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
    run("sel_alter", "SELECT id, (zz AT TIME ZONE 'UTC')::text FROM upd ORDER BY id")
    run("alter_drop", "ALTER TABLE upd DROP COLUMN zz")
    run("delete", "DELETE FROM upd WHERE ts < TIMESTAMPTZ '2024-01-01 12:00:00+00'")
    run("sel_after_del", "SELECT count(*) FROM upd")
    c.close()
finally:
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    shutil.rmtree(data, ignore_errors=True)
print("PROBE_DONE")
