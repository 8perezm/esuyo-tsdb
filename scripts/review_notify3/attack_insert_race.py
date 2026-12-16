"""Focused autocommit INSERT/COPY vs ALTER/DROP/RENAME race diagnostics."""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import NEW_PORT, conn, sql, code

NEW = NEW_PORT


def race(label, ddl, explicit, delay=0.06):
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS ia")
        sql(c, "DROP TABLE IF EXISTS ia_ren")
        sql(c, "CREATE TABLE ia (ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "INSERT INTO ia VALUES ('2026-12-11 09:00:00',0,0)")
    a = conn(NEW)
    res = {}
    cols = "(ts, id, v)" if explicit else ""

    def run():
        t0 = time.time()
        try:
            sql(a, f"INSERT INTO ia {cols} SELECT ts,id,v FROM big")
            res["ins"] = ("ok", round(time.time() - t0, 3))
        except Exception as e:
            res["ins"] = (code(e), str(e).splitlines()[0][:160],
                          round(time.time() - t0, 3))

    th = threading.Thread(target=run, daemon=True)
    th.start()
    time.sleep(delay)
    b = conn(NEW)
    b_ddl = None
    try:
        sql(b, ddl)
    except Exception as e:
        b_ddl = (code(e), str(e).splitlines()[0][:120])
    th.join(timeout=25)
    b.close(); a.close()
    with conn(NEW) as chk:
        try:
            cnt = sql(chk, "SELECT count(*) FROM ia")
            cols_now = [r[0] for r in sql(
                chk, "SELECT column_name FROM information_schema.columns "
                     "WHERE table_name='ia' ORDER BY ordinal_position")]
        except Exception as e:
            cnt = (code(e), str(e)[:80]); cols_now = None
        sql(chk, "DROP TABLE IF EXISTS ia_ren")
    print(f"{label}: insert={res.get('ins')} ddl={b_ddl} count={cnt} cols={cols_now}", flush=True)


def main():
    with conn(NEW) as c:
        cnt = sql(c, "SELECT count(*) FROM big")
        if not cnt or cnt[0][0] != 1000000:
            sql(c, "DROP TABLE IF EXISTS big")
            sql(c, "CREATE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)")
            with c.cursor() as cur:
                with cur.copy("COPY big FROM STDIN") as cp:
                    chunk = []
                    for i in range(1, 1000001):
                        chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                        if len(chunk) >= 20000:
                            cp.write("".join(chunk)); chunk = []
                    if chunk:
                        cp.write("".join(chunk))
    race("ALTER implicit", "ALTER TABLE ia ADD COLUMN z LONG DEFAULT 7", False)
    race("ALTER explicit", "ALTER TABLE ia ADD COLUMN z LONG DEFAULT 7", True)
    race("DROP COLUMN implicit", "ALTER TABLE ia DROP COLUMN v", False)
    race("RENAME implicit", "ALTER TABLE ia RENAME TO ia_ren", False)
    race("RENAME explicit", "ALTER TABLE ia RENAME TO ia_ren", True)

    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS ia")
        sql(c, "CREATE TABLE ia (ts TIMESTAMP, id LONG, v DOUBLE)")
    res = {}

    def copyrun():
        t0 = time.time()
        try:
            c = conn(NEW)
            with c.cursor() as cur:
                with cur.copy("COPY ia FROM STDIN") as cp:
                    for i in range(1, 1000001):
                        cp.write(f"2026-12-11 10:00:00\t{i}\t{i}\n")
            c.close()
            res["copy"] = ("ok", round(time.time() - t0, 3))
        except Exception as e:
            res["copy"] = (code(e), str(e).splitlines()[0][:140],
                           round(time.time() - t0, 3))

    th = threading.Thread(target=copyrun, daemon=True)
    th.start()
    time.sleep(0.05)
    b = conn(NEW)
    bd = None
    try:
        sql(b, "ALTER TABLE ia ADD COLUMN z LONG DEFAULT 7")
    except Exception as e:
        bd = (code(e), str(e)[:120])
    th.join(timeout=30)
    b.close()
    with conn(NEW) as chk:
        cnt = sql(chk, "SELECT count(*) FROM ia")
    print(f"COPY vs ALTER: copy={res.get('copy')} ddl={bd} count={cnt}", flush=True)


if __name__ == "__main__":
    main()
