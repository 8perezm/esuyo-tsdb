"""Autocommit UPDATE/DELETE vs DDL races: verify every racing writer either
returns retryable 40001 or the DDL is blocked (57014), never silent partial."""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import NEW_PORT, conn, sql, code

NEW = NEW_PORT


def load_big(n):
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS big")
        sql(c, "DROP TABLE IF EXISTS big2")
        sql(c, "CREATE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)")
        with c.cursor() as cur:
            with cur.copy("COPY big FROM STDIN") as cp:
                chunk = []
                for i in range(1, n + 1):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                    if len(chunk) >= 50000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))


def err_of(fn):
    try:
        fn()
        return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:100]


def main():
    n = 4000000
    print(f"=== autocommit UPDATE/DELETE vs DDL, {n} rows, DDL sent 20ms after start ===", flush=True)
    scenarios = [
        ("UPDATE", "UPDATE big SET v = v + 1",
         "CREATE OR REPLACE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)"),
        ("UPDATE", "UPDATE big SET v = v + 1",
         "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7"),
        ("UPDATE", "UPDATE big SET v = v + 1", "DROP TABLE big"),
        ("UPDATE", "UPDATE big SET v = v + 1", "ALTER TABLE big RENAME TO big2"),
        ("UPDATE", "UPDATE big SET v = v + 1", "TRUNCATE TABLE big"),
        ("DELETE", "DELETE FROM big",
         "CREATE OR REPLACE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)"),
        ("DELETE", "DELETE FROM big",
         "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7"),
        ("DELETE", "DELETE FROM big", "DROP TABLE big"),
        ("DELETE", "DELETE FROM big", "ALTER TABLE big RENAME TO big2"),
        ("DELETE", "DELETE FROM big", "TRUNCATE TABLE big"),
    ]
    for kind, stmt, ddl in scenarios:
        load_big(n)
        a = conn(NEW)
        b = conn(NEW)
        sql(b, "SET statement_timeout = '400ms'")
        out = {}
        t0 = time.time()

        def run():
            ts = time.time()
            try:
                sql(a, stmt)
                out["res"] = ("ok", round(time.time() - ts, 3), round(time.time() - t0, 3))
            except Exception as e:
                out["res"] = (code(e) or str(e)[:60], round(time.time() - ts, 3),
                              round(time.time() - t0, 3))

        th = threading.Thread(target=run, daemon=True)
        th.start()
        time.sleep(0.02)
        td = time.time()
        de = err_of(lambda: sql(b, ddl))
        ddl_dur = round(time.time() - td, 3)
        ddl_end = round(time.time() - t0, 3)
        th.join(timeout=20)
        # inspect state
        try:
            with conn(NEW) as chk:
                try:
                    cnt = sql(chk, "SELECT count(*) FROM big")
                    cols = sql(chk, "SELECT column_name FROM information_schema.columns "
                                    "WHERE table_name='big' ORDER BY ordinal_position")
                    # check whether update applied on remaining rows? just count
                except Exception as e:
                    cnt = ("ERR", code(e) or str(e)[:60]); cols = None
                try:
                    sql(chk, "DROP TABLE IF EXISTS big2")
                except Exception:
                    pass
        except Exception as e:
            cnt = ("ERR2", str(e)[:60]); cols = None
        print(f"  {kind} vs {ddl[:33]:33}: stmt={out.get('res')} ddl={de} "
              f"ddl_dur={ddl_dur} ddl_end={ddl_end} count={cnt} cols={cols}", flush=True)
        a.close(); b.close()


if __name__ == "__main__":
    main()
