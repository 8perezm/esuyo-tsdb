"""Deterministic slow INSERT vs DDL retry/duplicate + error-code probes."""
import sys, os, threading, time
sys.path.insert(0, os.path.dirname(__file__))
from rn3 import NEW_PORT, conn, sql, code

NEW = NEW_PORT


def ensure_big(n=1000000):
    with conn(NEW) as c:
        exists = sql(c, "SELECT count(*) FROM big")
        if exists and exists[0][0] == n:
            return
        sql(c, "DROP TABLE IF EXISTS big")
        sql(c, "CREATE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)")
        with c.cursor() as cur:
            with cur.copy("COPY big FROM STDIN") as cp:
                chunk = []
                for i in range(1, n + 1):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                    if len(chunk) >= 20000:
                        cp.write("".join(chunk)); chunk = []
                if chunk: cp.write("".join(chunk))


def one_race(label, ddl, delay, n=1000000, explicit_cols=True):
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS t")
        sql(c, "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)")
    a = conn(NEW)
    res = {}
    t0 = time.time()
    def run():
        s = time.time()
        try:
            cols = "(ts, id, v)" if explicit_cols else ""
            sql(a, f"INSERT INTO t {cols} SELECT ts, id, v FROM big")
            res["res"] = ("ok", round(time.time() - s, 3))
        except Exception as e:
            res["res"] = (code(e) or str(e).splitlines()[0][:100], round(time.time() - s, 3))
        res["t1"] = round(time.time() - t0, 3)
    th = threading.Thread(target=run, daemon=True)
    th.start()
    time.sleep(delay)
    b = conn(NEW)
    sql(b, "SET statement_timeout = '2500ms'")
    ddl_res = None
    td = time.time()
    try:
        sql(b, ddl)
        ddl_res = "ok"
    except Exception as e:
        ddl_res = code(e) or str(e).splitlines()[0][:100]
    ddl_dur = round(time.time() - td, 3)
    ddl_at = round(time.time() - t0, 3)
    th.join(timeout=20)
    b.close(); a.close()
    with conn(NEW) as chk:
        total = sql(chk, "SELECT count(*) FROM t")
        dups = sql(chk, "SELECT count(*) FROM (SELECT ts,id,v,count(*) c FROM t GROUP BY ts,id,v HAVING count(*)>1) x")
        schema = sql(chk, "SELECT column_name FROM information_schema.columns WHERE table_name='t' ORDER BY ordinal_position")
    print(f"{label} delay={delay}: insert={res.get('res')} end_at={res.get('t1')} "
          f"ddl={ddl_res} ddl_at={ddl_at} ddl_dur={ddl_dur} total={total} dups={dups} schema={schema}", flush=True)


def main():
    ensure_big()
    for delay in (0.05, 0.15, 0.4):
        one_race("TRUNCATE", "TRUNCATE TABLE t", delay)
    for delay in (0.05, 0.15, 0.4):
        one_race("ALTER ADD", "ALTER TABLE t ADD COLUMN z LONG DEFAULT 7", delay)
    for delay in (0.05, 0.15, 0.4):
        one_race("DROP+CREATE", "DROP TABLE t; CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)", delay, explicit_cols=False)


if __name__ == "__main__":
    main()
