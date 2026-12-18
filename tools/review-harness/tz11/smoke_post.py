#!/usr/bin/env python3
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg
BIN = os.path.expanduser("~/bench/wt-tz11-lap/bin/esuyo-server-branch-post")
PORT = 23741
DATA = "/dev/shm/tz11-smoke"
if os.path.exists(DATA): shutil.rmtree(DATA, ignore_errors=True)
p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", "127.0.0.1:%d" % PORT,
                      "--auth", "trust", "--user", "esuyo"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    c = None
    for _ in range(240):
        time.sleep(0.1)
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", dbname="esuyo",
                                autocommit=True, connect_timeout=2); break
        except Exception: pass
    assert c, "no connect"
    cur = c.cursor()
    cur.execute("CREATE TABLE t(id long, ts timestamptz)")
    cur.execute("INSERT INTO t VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00')")
    cur.execute("SET TIME ZONE 'America/New_York'")
    cur.execute("ALTER TABLE t ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
    cur.execute("SET TIME ZONE 'UTC'")
    cur.execute("SELECT id, ts, zz FROM t ORDER BY id")
    rows = cur.fetchall()
    print("ROWS", rows)
    assert str(rows[0][2]).startswith("2024-06-15 16:00:00"), rows
    # binary copy smoke
    import struct
    from datetime import datetime, timezone
    epoch2000 = datetime(2000, 1, 1, tzinfo=timezone.utc)
    out = bytearray(b"PGCOPY\n\xff\r\n\0"); out += struct.pack("!ii", 0, 0)
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    for i in range(3):
        out += struct.pack("!h", 2)
        us = int(((base + __import__('datetime').timedelta(seconds=i)) - epoch2000).total_seconds() * 1000000)
        out += struct.pack("!iq", 8, us); out += struct.pack("!id", 8, float(i))
    out += struct.pack("!h", -1)
    cur.execute("DROP TABLE IF EXISTS b")
    cur.execute("CREATE TABLE b(ts timestamptz, v double)")
    with cur.copy("COPY b FROM STDIN (FORMAT binary)") as cp: cp.write(bytes(out))
    cur.execute("SELECT count(*), min(ts), max(v) FROM b")
    print("BINROWS", cur.fetchone())
    print("SMOKE_OK")
finally:
    p.terminate()
    try: p.wait(timeout=10)
    except Exception: p.kill()
    if os.path.exists(DATA): shutil.rmtree(DATA, ignore_errors=True)
