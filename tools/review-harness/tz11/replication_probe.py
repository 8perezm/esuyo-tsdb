#!/usr/bin/env python3
"""tz11 replication probe: manual leader->follower stream, ALTER fill instants.

Leader (role leader, repl-listen 23731) executes ALTER ADD COLUMN ...
DEFAULT TIMESTAMP '...' under America/New_York; follower (role replica,
follow leader) has default zone UTC and must read back the SAME
instants. Also covers DEFAULT now() fill equality.

Env: ESUYO_BIN (required), TAG. Ports 23721/23722 (pg).
"""
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ["ESUYO_BIN"]
TAG = os.environ.get("TAG", "x")
D1, D2 = "/dev/shm/tz11repl1", "/dev/shm/tz11repl2"
for d in (D1, D2):
    if os.path.exists(d): shutil.rmtree(d, ignore_errors=True)

def start_leader():
    args = [BIN, "--data-dir", D1, "--listen", "127.0.0.1:23721",
            "--auth", "trust", "--user", "esuyo",
            "--role", "leader", "--repl-listen", "127.0.0.1:23731",
            "--node-id", "1", "--repl-insecure-loopback"]
    lf = open(D1 + ".log", "w")
    return subprocess.Popen(args, stdout=lf, stderr=subprocess.STDOUT)

def start_follower():
    args = [BIN, "--data-dir", D2, "--listen", "127.0.0.1:23722",
            "--auth", "trust", "--user", "esuyo",
            "--role", "replica", "--follow", "127.0.0.1:23731",
            "--repl-listen", "off",
            "--node-id", "2", "--repl-insecure-loopback"]
    lf = open(D2 + ".log", "w")
    return subprocess.Popen(args, stdout=lf, stderr=subprocess.STDOUT)

def connect(port, tries=300):
    for _ in range(tries):
        try:
            return psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                   dbname="esuyo", autocommit=True, connect_timeout=2)
        except Exception:
            time.sleep(0.2)
    raise SystemExit("no connect on %d" % port)

def read_rows(cur, timeout=40):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("SELECT id, zz FROM r ORDER BY id")
            rows = [(r[0], str(r[1])) for r in cur.fetchall()]
            if rows and all(z != "None" for _, z in rows):
                return rows
            last = rows
        except Exception as e:
            last = str(e).splitlines()[0] if str(e) else "err"
        time.sleep(0.5)
    return last

def main():
    p1 = start_leader()
    p2 = start_follower()
    try:
        c1 = connect(23721); c2 = connect(23722)
        cur1, cur2 = c1.cursor(), c2.cursor()
        cur1.execute("DROP TABLE IF EXISTS r")
        cur1.execute("CREATE TABLE r(id long, ts timestamptz)")
        cur1.execute("INSERT INTO r VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00'), (3, TIMESTAMPTZ '2024-01-03 00:00:00+00')")
        cur1.execute("SET TIME ZONE 'America/New_York'")
        cur1.execute("ALTER TABLE r ADD COLUMN zz timestamptz DEFAULT TIMESTAMP '2024-06-15 12:00:00'")
        leader_rows = read_rows(cur1)
        follower_rows = read_rows(cur2)
        print("TAG=%s leader_wall=%s" % (TAG, leader_rows))
        print("TAG=%s follower_wall=%s" % (TAG, follower_rows))
        same_wall = leader_rows == follower_rows
        # now() fill
        cur1.execute("DROP TABLE IF EXISTS r")
        cur1.execute("CREATE TABLE r(id long, ts timestamptz)")
        cur1.execute("INSERT INTO r VALUES (1, TIMESTAMPTZ '2024-01-01 00:00:00+00'), (2, TIMESTAMPTZ '2024-01-02 00:00:00+00')")
        cur1.execute("SET TIME ZONE 'America/New_York'")
        cur1.execute("ALTER TABLE r ADD COLUMN zz timestamptz DEFAULT now()")
        leader_now = read_rows(cur1)
        follower_now = read_rows(cur2)
        print("TAG=%s leader_now=%s" % (TAG, leader_now))
        print("TAG=%s follower_now=%s" % (TAG, follower_now))
        same_now = leader_now == follower_now
        print("RESULT TAG=%s SAME_WALL=%s SAME_NOW=%s" % (TAG, same_wall, same_now))
    finally:
        for p in (p1, p2):
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill()
        for d in (D1, D2):
            if os.path.exists(d): shutil.rmtree(d, ignore_errors=True)

if __name__ == "__main__":
    main()
