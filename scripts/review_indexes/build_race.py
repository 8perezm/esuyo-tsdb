#!/usr/bin/env python3
"""Background build vs concurrent writes and DDL cancellation; many indexes."""
import concurrent.futures
import sys
import time

from lib import (Server, q, one, try_sql, accept, reject, sorted_rows,
                 wait_index_ready, explain)

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def seed_bulk(c, n, base=0, extra_col=False):
    cols = "a, v" if not extra_col else "a, v, b"
    data = []
    for i in range(base, base + n):
        row = f"{i}\t{i*2}"
        if extra_col:
            row += f"\t{i%7}"
        data.append(row)
    with c.cursor() as cur:
        with cur.copy(f"COPY t ({cols}) FROM STDIN") as cp:
            cp.write("\n".join(data) + "\n")


def main():
    ap = __import__("argparse").ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("build-race", port=args.port).wait_ready()
    c = srv.conn()

    def fresh(extra_col=False):
        accept(c, "DROP TABLE IF EXISTS t")
        accept(c, "CREATE TABLE t (a LONG, v LONG, b LONG)" if extra_col
               else "CREATE TABLE t (a LONG, v LONG)")

    try:
        # 1. Build while writes continue: nothing missed.
        fresh()
        seed_bulk(c, 200000)
        accept(c, "CREATE UNIQUE INDEX uq ON t (a)")
        new_keys = list(range(300000, 303000))

        def insert(k):
            cc = srv.conn()
            try:
                ok, res = try_sql(cc, f"INSERT INTO t VALUES ({k}, {k*2})")
                cc.close()
                return ok, res.code if not ok else None
            except Exception as ex:
                return False, repr(ex)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            results = list(ex.map(insert, new_keys))
        check("all concurrent inserts during build accepted",
              all(ok for ok, _ in results),
              repr([r for r in results if not r[0]][:3]))
        wait_index_ready(c, "SELECT v FROM t WHERE a = 300000", "uq")
        # Verify every appended key is visible through the index scan path.
        bad = []
        for k in new_keys[::17]:
            want = [(k, k * 2)]
            got = sorted_rows(q(c, f"SELECT a, v FROM t WHERE a = {k}"))
            if got != want:
                bad.append((k, got[:2]))
        check("no rows missed by build/append race", not bad, repr(bad[:5]))
        # Duplicates of appended keys must be rejected after build.
        e = try_sql(c, "INSERT INTO t VALUES (300000, -1)")
        check("unique includes appended keys", not e[0] and e[1].code == "23505", repr(e[1]))
        cnt = one(c, "SELECT count(*) FROM t")
        check("no duplicate rows after race", cnt == 200000 + len(new_keys), str(cnt))

        # 2. DROP INDEX during build must cancel it cleanly.
        fresh()
        seed_bulk(c, 200000)
        accept(c, "CREATE INDEX ix_a ON t (a)")
        accept(c, "DROP INDEX ix_a")
        time.sleep(0.4)
        names = [r[0] for r in q(c, "SELECT indexname FROM pg_indexes WHERE tablename='t'")]
        check("DROP INDEX during build leaves no index", names == [], repr(names))
        got = q(c, "SELECT v FROM t WHERE a = 123")
        check("queries fine after DROP during build", got == [(246,)], repr(got))
        accept(c, "CREATE INDEX ix_a ON t (a)")
        wait_index_ready(c, "SELECT v FROM t WHERE a = 123", "ix_a")
        check("re-CREATE after cancelled build works",
              q(c, "SELECT v FROM t WHERE a = 123") == [(246,)])

        # 3. DROP TABLE during build.
        fresh()
        seed_bulk(c, 200000)
        accept(c, "CREATE UNIQUE INDEX uq ON t (a)")
        accept(c, "DROP TABLE t")
        time.sleep(0.4)
        check("DROP TABLE during build: table gone",
              one(c, "SELECT count(*) FROM pg_class WHERE relname='t'") == 0)
        fresh()
        accept(c, "INSERT INTO t VALUES (1, 10), (1, 20)")  # no stale enforcement
        check("DROP TABLE during build: no stale unique",
              one(c, "SELECT count(*) FROM t") == 2)

        # 4. ALTER RENAME COLUMN during build retargets the definition.
        fresh(extra_col=True)
        seed_bulk(c, 100000, extra_col=True)
        accept(c, "CREATE UNIQUE INDEX uq ON t (a)")
        accept(c, "ALTER TABLE t RENAME COLUMN a TO aa")
        defs = [r[0] for r in q(c, "SELECT indexdef FROM pg_indexes WHERE indexname='uq'")]
        check("rename during build rewrites definition",
              bool(defs) and '"aa"' in defs[0], repr(defs))
        e = try_sql(c, "INSERT INTO t VALUES (5, -1, 0)")
        check("unique retargeted to renamed column",
              not e[0] and e[1].code == "23505", repr(e[1]))
        wait_index_ready(c, "SELECT v FROM t WHERE aa = 5", "uq")
        check("renamed column query correct",
              q(c, "SELECT v FROM t WHERE aa = 5") == [(10,)])

        # 4b. ALTER TYPE during build drops the index.
        accept(c, "ALTER TABLE t ALTER COLUMN aa TYPE DOUBLE")
        names = [r[0] for r in q(c, "SELECT indexname FROM pg_indexes WHERE tablename='t'")]
        check("retype during build drops index", names == [], repr(names))
        accept(c, "INSERT INTO t VALUES (5.0, -2, 0)")
        check("no stale enforcement after retype",
              one(c, "SELECT count(*) FROM t WHERE v = -2") == 1)

        # 5. Many indexes on one table.
        fresh()
        seed_bulk(c, 20000)
        for i, col in enumerate(["a", "v"]):
            accept(c, f"CREATE INDEX ix{i} ON t ({col})")
        accept(c, "CREATE UNIQUE INDEX uq_a ON t (a)")
        check("many indexes registered",
              len([r[0] for r in q(c, "SELECT indexname FROM pg_indexes WHERE tablename='t'")]) == 3)
        e = try_sql(c, "INSERT INTO t VALUES (1, -1)")
        check("many indexes: unique enforced", not e[0] and e[1].code == "23505", repr(e[1]))
        check("many indexes: query correct", q(c, "SELECT v FROM t WHERE a = 123") == [(246,)])
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-800:])
        print(tb, flush=True)
    finally:
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
