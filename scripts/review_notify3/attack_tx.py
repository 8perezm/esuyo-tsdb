"""Explicit-tx semantics vs DDL/layout changes and rollback atomicity."""
import sys, os, time
sys.path.insert(0, os.path.dirname(__file__))
from rn3 import NEW_PORT, conn, sql, code

NEW = NEW_PORT


def fresh():
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS txq")
        sql(c, "CREATE TABLE txq (ts TIMESTAMP, id LONG, v DOUBLE)")
        sql(c, "INSERT INTO txq VALUES ('2026-12-11 10:00:00',1,10)")


def err_of(fn):
    try:
        fn(); return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:120]


def t_rollback():
    print("=== explicit tx rollback visibility ===", flush=True)
    fresh()
    with conn(NEW) as c:
        sql(c, "BEGIN"); sql(c, "UPDATE txq SET v=99 WHERE id=1"); sql(c, "ROLLBACK")
        print("  UPDATE rollback rows:", sql(c, "SELECT id,v FROM txq"), flush=True)
        sql(c, "BEGIN"); sql(c, "DELETE FROM txq WHERE id=1"); sql(c, "ROLLBACK")
        print("  DELETE rollback rows:", sql(c, "SELECT id,v FROM txq"), flush=True)
        sql(c, "BEGIN"); sql(c, "INSERT INTO txq VALUES ('2026-12-11 10:00:00',2,20)"); sql(c, "ROLLBACK")
        print("  INSERT rollback rows:", sql(c, "SELECT id,v FROM txq"), flush=True)
        # commit failure after immediate UPDATE raced by ALTER: is update undone?
        sql(c, "BEGIN"); sql(c, "UPDATE txq SET v=99 WHERE id=1")
        with conn(NEW) as b:
            sql(b, "ALTER TABLE txq ADD COLUMN z LONG DEFAULT 7")
        ce = err_of(lambda: sql(c, "COMMIT"))
        try: sql(c, "ROLLBACK")
        except Exception: pass
        print("  UPDATE then ALTER commit_err=", ce, "rows:", sql(c, "SELECT id,v,z FROM txq"), flush=True)


def t_staged_index_race():
    print("=== staged INSERT vs CREATE UNIQUE INDEX ===", flush=True)
    fresh()
    a = conn(NEW)
    sql(a, "BEGIN")
    ec_ins = err_of(lambda: sql(a, "INSERT INTO txq VALUES ('2026-12-11 10:30:00',2,20)"))
    b = conn(NEW)
    ec_idx = err_of(lambda: sql(b, "CREATE UNIQUE INDEX uq_txq_id ON txq (id)"))
    ce = err_of(lambda: sql(a, "COMMIT"))
    try: sql(a, "ROLLBACK")
    except Exception: pass
    with conn(NEW) as c:
        rows = sql(c, "SELECT id,v FROM txq ORDER BY id")
        dup_ec = err_of(lambda: sql(c, "INSERT INTO txq VALUES ('2026-12-11 11:00:00',2,30)"))
        rows2 = sql(c, "SELECT id,v FROM txq ORDER BY id")
    print(f"  ins={ec_ins} idx={ec_idx} commit={ce} rows={rows} dup_insert={dup_ec} rows2={rows2}", flush=True)
    a.close(); b.close()


def t_staged_ddl():
    print("=== staged INSERT vs RENAME / VACUUM FULL / DROP COLUMN / CREATE INDEX ===", flush=True)
    cases = [
        ("RENAME", "ALTER TABLE txq RENAME TO txq2", "SELECT id,v FROM txq2 ORDER BY id"),
        ("VACUUM FULL", "VACUUM FULL txq", "SELECT id,v FROM txq ORDER BY id"),
        ("DROP COLUMN", "ALTER TABLE txq DROP COLUMN v", "SELECT id FROM txq ORDER BY id"),
        ("CREATE INDEX", "CREATE INDEX ix_txq_v ON txq (v)", "SELECT id,v FROM txq ORDER BY id"),
        ("ALTER RENAME COLUMN", "ALTER TABLE txq RENAME COLUMN v TO vv", "SELECT id,vv FROM txq ORDER BY id"),
    ]
    for label, ddl, check in cases:
        fresh()
        a = conn(NEW); sql(a, "BEGIN")
        ie = err_of(lambda: sql(a, "INSERT INTO txq VALUES ('2026-12-11 10:30:00',2,20)"))
        b = conn(NEW)
        de = err_of(lambda: sql(b, ddl))
        ce = err_of(lambda: sql(a, "COMMIT"))
        try: sql(a, "ROLLBACK")
        except Exception: pass
        b.close(); a.close()
        with conn(NEW) as c:
            chk_err = None
            try: rows = sql(c, check)
            except Exception as e:
                rows = None; chk_err = code(e) or str(e)[:80]
            # cleanup renamed table
            try: sql(c, "DROP TABLE IF EXISTS txq2")
            except Exception: pass
        print(f"  {label}: ins={ie} ddl={de} commit={ce} rows={rows} err={chk_err}", flush=True)


def t_update_delete_ddl():
    print("=== explicit UPDATE/DELETE vs RENAME / VACUUM FULL / CREATE INDEX / SEAL ===", flush=True)
    for label, ddl in [
        ("RENAME", "ALTER TABLE txq RENAME TO txq2"),
        ("VACUUM FULL", "VACUUM FULL txq"),
        ("CREATE INDEX", "CREATE INDEX ix_txq_v ON txq (v)"),
    ]:
        fresh()
        a = conn(NEW); sql(a, "BEGIN")
        se = err_of(lambda: sql(a, "UPDATE txq SET v=99 WHERE id=1"))
        b = conn(NEW)
        de = err_of(lambda: sql(b, ddl))
        ce = err_of(lambda: sql(a, "COMMIT"))
        try: sql(a, "ROLLBACK")
        except Exception: pass
        b.close(); a.close()
        with conn(NEW) as c:
            tbl = "txq2" if label == "RENAME" and de is None else "txq"
            try: rows = sql(c, f"SELECT id,v FROM {tbl} ORDER BY id")
            except Exception as e: rows = ("ERR", code(e) or str(e)[:80])
            try: sql(c, "DROP TABLE IF EXISTS txq2")
            except Exception: pass
        print(f"  UPDATE {label}: stmt={se} ddl={de} commit={ce} rows={rows}", flush=True)


if __name__ == "__main__":
    t_rollback()
    t_staged_index_race()
    t_staged_ddl()
    t_update_delete_ddl()
