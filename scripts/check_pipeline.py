"""psycopg 3 pipeline mode, transactions and aborted-state recovery.

Usage: python3 scripts/check_pipeline.py [port]   (default 15432)
Exits non-zero on the first failed check.
"""
import sys
import psycopg

fail = 0


def ck(n, c, d=""):
    global fail
    print(f"[{'PASS' if c else 'FAIL'}] {n} {d}")
    if not c:
        fail += 1


port = sys.argv[1] if len(sys.argv) > 1 else "15432"
conn = psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo password=x", autocommit=True)
cur = conn.cursor()
cur.execute("DROP TABLE IF EXISTS pipe_t")
cur.execute("CREATE TABLE pipe_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")

# psycopg pipeline mode: deferred inserts + select in one sync
try:
    with conn.pipeline():
        for i in range(5):
            cur.execute("INSERT INTO pipe_t VALUES (%s,%s,%s,%s)",
                        (f"2026-12-11 10:0{i}:00", "PIPE", 100.0 + i, i))
        cur.execute("SELECT count(*) FROM pipe_t WHERE sym='PIPE'")
        n = cur.fetchone()[0]
    ck("pipeline insert+select", n == 5, f"n={n}")
except Exception as e:
    ck("pipeline insert+select", False, f"{type(e).__name__}: {e}")

# pipeline with error in middle: prefix commits, rest discarded, conn usable
try:
    with conn.pipeline():
        cur.execute("INSERT INTO pipe_t VALUES ('2026-12-11 11:00:00','PIPE',1.0,1)")
        cur.execute("SELECT * FROM no_such_table_xyz")
        cur.execute("INSERT INTO pipe_t VALUES ('2026-12-11 11:01:00','PIPE',2.0,2)")
    ck("pipeline error raises", False)
except Exception as e:
    ck("pipeline error raises", True, f"{type(e).__name__} state={getattr(e, 'sqlstate', None)}")
cur.execute("SELECT count(*) FROM pipe_t WHERE sym='PIPE'")
ck("pipeline prefix committed only (6)", cur.fetchone()[0] == 6, "")

# explicit transaction: commit persists, rollback is a documented no-op
conn.autocommit = False
cur.execute("INSERT INTO pipe_t VALUES ('2026-12-11 12:00:00','TX',1.0,1)")
conn.commit()
cur.execute("INSERT INTO pipe_t VALUES ('2026-12-11 12:01:00','TX2',1.0,1)")
conn.rollback()
conn.commit()
conn.autocommit = True
cur.execute("SELECT count(*) FROM pipe_t WHERE sym='TX'")
ck("tx commit persists", cur.fetchone()[0] == 1)
cur.execute("SELECT count(*) FROM pipe_t WHERE sym='TX2'")
ck("tx rollback deviation remains", cur.fetchone()[0] == 1)

# failed tx: error inside tx then query -> 25P02 until rollback
conn.autocommit = False
try:
    cur.execute("SELECT * FROM no_such_table_xyz")
except Exception:
    pass
try:
    cur.execute("SELECT 1")
    ck("failed tx 25P02 gate", False, "query succeeded inside failed tx")
except Exception as e:
    ck("failed tx 25P02 gate", getattr(e, "sqlstate", None) == "25P02", f"state={getattr(e, 'sqlstate', None)}")
conn.rollback()
conn.autocommit = True
cur.execute("SELECT 1")
ck("usable after rollback", cur.fetchone()[0] == 1)
conn.close()
print("FAILURES=", fail)
sys.exit(1 if fail else 0)
