#!/usr/bin/env python3
"""Memory limit '0' semantics: SET, CLI flag, session scope, COPY charging."""
import os, sys, io, time, socket, subprocess
import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
PORT = 19881
LIMIT = int(os.environ.get("LIMIT", "1048576"))   # 1 MiB: small enough to trip quickly
NCOPY = int(os.environ.get("NCOPY", "100000"))
os.makedirs(WORK, exist_ok=True)


def start(flag):
    log = open(os.path.join(WORK, f"srv-{flag}.log"), "ab")
    p = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, f"data-{flag}"), "--auth", "trust",
                          "--listen", f"127.0.0.1:{PORT}", "--query-memory-limit-bytes", str(flag)],
                         stdout=log, stderr=log)
    for _ in range(400):
        if p.poll() is not None:
            raise RuntimeError("server exited")
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1):
                time.sleep(0.3)
                return p
        except OSError:
            time.sleep(0.15)
    raise RuntimeError("port never came up")


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=10)


def ex(cur, q):
    try:
        cur.execute(q)
        r = cur.fetchall() if cur.description else cur.rowcount
        return ("ok", None, r)
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e)[:160])


def copy_unique(cur, table, n):
    txt = "".join(f"{i},{i}\n" for i in range(n))
    try:
        bio = io.BytesIO(txt.encode())
        with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20):
                cp.write(ch)
        return ("ok", None, None)
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e)[:160])


fails = []
srv = start(LIMIT)
try:
    c = conn(); cur = c.cursor()
    print("SHOW default:", ex(cur, "SHOW esuyo_query_memory_limit")[:2], flush=True)
    st, ss, msg = ex(cur, "CREATE TABLE mq (a LONG, v LONG)")
    assert st == "ok", (ss, msg)
    st, ss, msg = ex(cur, "CREATE UNIQUE INDEX uq_mq ON mq (a)")
    assert st == "ok", (ss, msg)
    r1 = copy_unique(cur, "mq", NCOPY)
    print("COPY @operator limit:", r1[:2], flush=True)
    if r1[0] != "err" or r1[1] != "53200":
        fails.append(f"operator-limit-not-enforced {r1[:2]}")
    st, ss, msg = ex(cur, "SET esuyo_query_memory_limit = 0")
    print("SET 0:", (st, ss, str(msg)[:60]), flush=True)
    show0 = ex(cur, "SHOW esuyo_query_memory_limit")
    print("SHOW after SET 0:", show0[:2], show0[2], flush=True)
    if st != "ok" or show0[2][0][0] != "0":
        fails.append(f"SET0/SHOW {st} {show0[:2]}")
    ex(cur, "DELETE FROM mq")
    r2 = copy_unique(cur, "mq", NCOPY)
    print("COPY @SET 0:", r2[:2], flush=True)
    if r2[0] != "ok":
        fails.append(f"SET0-not-disabled {r2[:2]}")
    # session scope: a fresh session must still see the operator limit
    c2 = conn(); cur2 = c2.cursor()
    # Fresh table + enough keys to exceed the operator limit (>1 MiB of
    # unique keys); the SET-0 session must not leak into this session.
    ex(cur2, "CREATE TABLE mq2 (a LONG, v LONG)")
    ex(cur2, "CREATE UNIQUE INDEX uq_mq2 ON mq2 (a)")
    r3 = copy_unique(cur2, "mq2", NCOPY)
    print("fresh session COPY @operator limit:", r3[:2], flush=True)
    if r3[0] != "err" or r3[1] != "53200":
        fails.append(f"SET0-leaked-to-other-session {r3[:2]}")
    st, ss, _ = ex(cur, "SET esuyo_query_memory_limit = 1048576")
    ex(cur, "DELETE FROM mq")
    r4 = copy_unique(cur, "mq", 1000)
    print("COPY @SET 1MiB:", r4[:2], flush=True)
    if r4[0] != "err" or r4[1] != "53200":
        fails.append(f"SET-positive-not-enforced {r4[:2]}")
    st, ss, _ = ex(cur, "SET esuyo_query_memory_limit = 'not-a-number'")
    print("SET invalid:", (st, ss), flush=True)
    c.close(); c2.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()

# CLI flag 0
srv = start(0)
try:
    c = conn(); cur = c.cursor()
    show = ex(cur, "SHOW esuyo_query_memory_limit")
    st, _, msg = ex(cur, "CREATE TABLE mq (a LONG, v LONG)")
    ex(cur, "CREATE UNIQUE INDEX uq_mq ON mq (a)")
    r = copy_unique(cur, "mq", NCOPY)
    print("CLI 0 SHOW:", show[:2], "COPY:", r[:2], flush=True)
    if show[2][0][0] != "0" or r[0] != "ok":
        fails.append(f"CLI0 {show[:2]} {r[:2]}")
    # Role/privilege surface: can an ordinary login lower its GUC?
    role = ex(cur, "CREATE ROLE ordinary LOGIN")
    print("CREATE ROLE:", role[:2], flush=True)
    c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()

print(f"SUMMARY memlimit fails={len(fails)}", flush=True)
for f in fails:
    print(f"FAILURE {f}", flush=True)
sys.exit(1 if fails else 0)
