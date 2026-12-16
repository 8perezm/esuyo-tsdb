"""Adversarial tests for layout_generation, SEAL/COMPRESS, explicit-tx
rechecks, and autocommit INSERT retry safety.
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import NEW_PORT, conn, sql, code, Raw, err_code, ready_status, wait_until

NEW = NEW_PORT


def reset(tables=("t", "c", "d", "big")):
    with conn(NEW) as c:
        for tbl in tables:
            sql(c, f"DROP TABLE IF EXISTS {tbl}")
        if "t" in tables:
            sql(c, "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)")
        if "c" in tables:
            sql(c, "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)")
        if "d" in tables:
            sql(c, "CREATE TABLE d (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)")


def setup_c():
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS c")
        sql(c, "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)")
        sql(c, "INSERT INTO c VALUES ('2026-12-09 10:00:00','A',1),"
               "('2026-12-10 10:00:00','B',2),('2026-12-11 10:00:00','C',3)")


def setup_d():
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS d")
        sql(c, "CREATE TABLE d (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)")
        sql(c, "INSERT INTO d VALUES ('2026-12-08 10:00:00','A',1),"
               "('2026-12-09 10:00:00','B',2),('2026-12-10 10:00:00','C',3)")


def err_of(fn):
    try:
        fn()
        return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:120]


def t_ddl_same_table():
    print("=== SEAL / COMPRESS / CTAS lock coverage on same table ===", flush=True)
    cases = []

    setup_c()
    a = conn(NEW)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM c FOR UPDATE")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '500ms'")
    t0 = time.time()
    ec = err_of(lambda: sql(b, "SEAL TABLE c FOR DATE '2026-12-10'"))
    dur = time.time() - t0
    print(f"  SEAL c while c FOR UPDATE held: err={ec} dur={dur:.2f}s", flush=True)
    cases.append(("SEAL blocks behind FOR UPDATE on same table", ec == "57014", ec))
    sql(a, "ROLLBACK")
    a.close()
    b.close()

    # COMPRESS an older date (2026-12-09) while d' FOR UPDATE held.
    setup_d()
    a = conn(NEW)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM d FOR UPDATE")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '500ms'")
    t0 = time.time()
    ec = err_of(lambda: sql(b, "COMPRESS TABLE d FOR DATE '2026-12-09'"))
    dur = time.time() - t0
    print(f"  COMPRESS d while d FOR UPDATE held: err={ec} dur={dur:.2f}s", flush=True)
    cases.append(("COMPRESS blocks behind FOR UPDATE on same table", ec == "57014", ec))
    sql(a, "ROLLBACK")
    a.close()
    b.close()

    # CREATE OR REPLACE TABLE ... AS SELECT (CTAS) while t FOR UPDATE held.
    reset(("t",))
    with conn(NEW) as c:
        sql(c, "INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10)")
    a = conn(NEW)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM t FOR UPDATE")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '500ms'")
    ec1 = err_of(lambda: sql(b, "CREATE OR REPLACE TABLE t AS SELECT * FROM t"))
    ec2 = err_of(lambda: sql(b, "CREATE TABLE t2 AS SELECT * FROM t"))
    print(f"  CREATE OR REPLACE TABLE AS while t locked: {ec1}; CREATE TABLE AS: {ec2}", flush=True)
    cases.append(("CREATE OR REPLACE TABLE AS blocks", ec1 == "57014", ec1))
    sql(a, "ROLLBACK")
    a.close(); b.close()
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS t2")
    return cases


def t_explicit_tx_ddl():
    print("=== explicit-tx writes vs SEAL/COMPRESS/VACUUM/CREATE INDEX/ALTER ===", flush=True)
    out = []

    # staged INSERT then SEAL on a different date and same date
    for seal_date in ("2026-12-10", "2026-12-11"):
        setup_c()
        a = conn(NEW)
        sql(a, "BEGIN")
        sql(a, "INSERT INTO c VALUES ('2026-12-10 12:00:00','Z',99)")
        b = conn(NEW)
        sql(b, "SET statement_timeout = '1000ms'")
        ddl_err = err_of(lambda: sql(b, f"SEAL TABLE c FOR DATE '{seal_date}'"))
        commit_err = None
        try:
            sql(a, "COMMIT")
        except Exception as e:
            commit_err = code(e)
            try: sql(a, "ROLLBACK")
            except Exception: pass
        with conn(NEW) as chk:
            rows = sql(chk, "SELECT ts, sym, v FROM c ORDER BY ts, sym")
        print(f"  staged INSERT then SEAL {seal_date}: ddl={ddl_err} commit={commit_err} rows={rows}", flush=True)
        out.append((f"staged INSERT vs SEAL {seal_date}", ddl_err, commit_err, rows))
        a.close(); b.close()

    # explicit UPDATE then SEAL
    setup_c()
    a = conn(NEW)
    sql(a, "BEGIN")
    sql(a, "UPDATE c SET v = 42 WHERE sym = 'B'")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '1000ms'")
    ddl_err = err_of(lambda: sql(b, "SEAL TABLE c FOR DATE '2026-12-10'"))
    commit_err = None
    try:
        sql(a, "COMMIT")
    except Exception as e:
        commit_err = code(e)
        try: sql(a, "ROLLBACK")
        except Exception: pass
    with conn(NEW) as chk:
        rows = sql(chk, "SELECT sym, v FROM c ORDER BY sym")
    print(f"  UPDATE then SEAL 12-10: ddl={ddl_err} commit={commit_err} rows={rows}", flush=True)
    out.append(("UPDATE vs SEAL 12-10", ddl_err, commit_err, rows))
    a.close(); b.close()

    # explicit UPDATE then COMPRESS
    setup_d()
    a = conn(NEW)
    sql(a, "BEGIN")
    sql(a, "UPDATE d SET v = 77 WHERE sym = 'B'")
    b = conn(NEW)
    sql(b, "SET statement_timeout = '1000ms'")
    ddl_err = err_of(lambda: sql(b, "COMPRESS TABLE d FOR DATE '2026-12-09'"))
    commit_err = None
    try:
        sql(a, "COMMIT")
    except Exception as e:
        commit_err = code(e)
        try: sql(a, "ROLLBACK")
        except Exception: pass
    with conn(NEW) as chk:
        rows = sql(chk, "SELECT sym, v FROM d ORDER BY sym")
    print(f"  UPDATE then COMPRESS 12-09: ddl={ddl_err} commit={commit_err} rows={rows}", flush=True)
    out.append(("UPDATE vs COMPRESS", ddl_err, commit_err, rows))
    a.close(); b.close()

    # explicit UPDATE then VACUUM FULL and CREATE INDEX
    for label, ddl in [("VACUUM FULL", "VACUUM FULL c"),
                       ("CREATE INDEX", "CREATE INDEX idx_c_v ON c (v)")]:
        setup_c()
        a = conn(NEW); sql(a, "BEGIN"); sql(a, "UPDATE c SET v = 55 WHERE sym = 'B'")
        b = conn(NEW); sql(b, "SET statement_timeout = '1000ms'")
        ddl_err = err_of(lambda: sql(b, ddl))
        commit_err = None
        try: sql(a, "COMMIT")
        except Exception as e:
            commit_err = code(e)
            try: sql(a, "ROLLBACK")
            except Exception: pass
        with conn(NEW) as chk:
            rows = sql(chk, "SELECT sym, v FROM c ORDER BY sym")
        print(f"  UPDATE then {label}: ddl={ddl_err} commit={commit_err} rows={rows}", flush=True)
        out.append((f"UPDATE vs {label}", ddl_err, commit_err, rows))
        a.close(); b.close()
    return out


def t_insert_retry_duplicates():
    print("=== autocommit INSERT racing DDL: retry duplicate check ===", flush=True)
    # Build source big table 300k rows.
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS big2")
        sql(c, "CREATE TABLE big2 (ts TIMESTAMP, id LONG, v DOUBLE)")
        with c.cursor() as cur:
            with cur.copy("COPY big2 FROM STDIN") as cp:
                chunk = []
                for i in range(1, 300001):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                    if len(chunk) >= 10000:
                        cp.write("".join(chunk)); chunk = []
                if chunk: cp.write("".join(chunk))
    for label, ddl in [
        ("TRUNCATE", "TRUNCATE TABLE t"),
        ("ALTER ADD", "ALTER TABLE t ADD COLUMN z LONG DEFAULT 7"),
        ("SEAL", "SEAL TABLE c FOR DATE '2026-12-10'"),
    ]:
        with conn(NEW) as c:
            sql(c, "DROP TABLE IF EXISTS t")
            if label == "SEAL":
                setup_c()
                src = "c"
            else:
                sql(c, "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)")
                src = "big2"
        a = conn(NEW)
        result = {}
        def run_insert():
            t0 = time.time()
            try:
                sql(a, f"INSERT INTO {src if src=='c' else 't'} SELECT ts, id, v FROM big2"
                       if src != "c" else
                       "INSERT INTO c SELECT ts, 'Q', v FROM big2 LIMIT 100000")
                result["res"] = ("ok", round(time.time() - t0, 2))
            except Exception as e:
                result["res"] = (code(e) or str(e).splitlines()[0][:80], round(time.time() - t0, 2))
        th = threading.Thread(target=run_insert, daemon=True)
        th.start()
        time.sleep(0.05)
        b = conn(NEW)
        sql(b, "SET statement_timeout = '2000ms'")
        ddl_err = err_of(lambda: sql(b, ddl if label != "SEAL" else "SEAL TABLE c FOR DATE '2026-12-10'"))
        th.join(timeout=15)
        b.close()
        with conn(NEW) as chk:
            tbl = "c" if label == "SEAL" else "t"
            total = sql(chk, f"SELECT count(*) FROM {tbl}")
            dup = None
            if label != "SEAL":
                dup = sql(chk, "SELECT count(*) FROM (SELECT ts,id,v,count(*) c FROM t GROUP BY ts,id,v HAVING count(*)>1) x")
            else:
                dup = sql(chk, "SELECT count(*) FROM (SELECT ts,sym,v,count(*) c FROM c GROUP BY ts,sym,v HAVING count(*)>1) x")
        print(f"  INSERT vs {label}: insert={result.get('res')} ddl={ddl_err} total={total} dup_groups={dup}", flush=True)
        a.close()


def t_false_40001_insert_workload():
    print("=== plain concurrent INSERT into open partition while SEAL/COMPRESS older date ===", flush=True)
    # Loader writes the newest/open date 2026-12-11 with unique v while the
    # sealer SEALs/COMPRESSes the older 2026-12-10 partition (valid target).
    setup_c()
    stop = threading.Event()
    counts = {"ok": 0, "err": {}, "err_samples": []}

    def loader(tid):
        w = conn(NEW)
        i = 0
        while not stop.is_set():
            i += 1
            try:
                sql(w, f"INSERT INTO c VALUES ('2026-12-11 10:30:00','A',{tid * 1000000 + i})")
                counts["ok"] += 1
            except Exception as e:
                ec = code(e) or str(e)[:40]
                counts["err"][ec] = counts["err"].get(ec, 0) + 1
                if len(counts["err_samples"]) < 5:
                    counts["err_samples"].append((ec, str(e).splitlines()[0][:100]))
        w.close()

    ths = [threading.Thread(target=loader, args=(tid,), daemon=True) for tid in range(4)]
    for t in ths: t.start()
    b = conn(NEW)
    i = 0
    t0 = time.time()
    while time.time() - t0 < 4:
        i += 1
        try:
            sql(b, "SEAL TABLE c FOR DATE '2026-12-10'")
        except Exception as e:
            ec = code(e) or str(e)[:40]
            counts["err"]["SEAL:" + ec] = counts["err"].get("SEAL:" + ec, 0) + 1
        if i % 3 == 0:
            try:
                sql(b, "COMPRESS TABLE c FOR DATE '2026-12-10'")
            except Exception as e:
                ec = code(e) or str(e)[:40]
                counts["err"]["COMPRESS:" + ec] = counts["err"].get("COMPRESS:" + ec, 0) + 1
    stop.set()
    for t in ths: t.join(timeout=5)
    b.close()
    print(f"  insert ok={counts['ok']} errors={counts['err']} samples={counts['err_samples']}", flush=True)
    with conn(NEW) as chk:
        rows = sql(chk, "SELECT count(*) FROM c WHERE ts = '2026-12-11 10:30:00'")
        dup = sql(chk, "SELECT count(*) FROM (SELECT ts,sym,v,count(*) c FROM c GROUP BY ts,sym,v HAVING count(*)>1) x")
    print(f"  final loader_rows={rows} (expected ok={counts['ok']}) dup_groups={dup}", flush=True)


if __name__ == "__main__":
    which = sys.argv[1:] or ["all"]
    if "all" in which or "ddl" in which:
        t_ddl_same_table()
    if "all" in which or "tx" in which:
        t_explicit_tx_ddl()
    if "all" in which or "retry" in which:
        t_insert_retry_duplicates()
    if "all" in which or "load" in which:
        t_false_40001_insert_workload()
