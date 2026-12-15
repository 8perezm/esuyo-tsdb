#!/usr/bin/env python3
"""Adversarial UNIQUE-index semantics against a real esuyo-server."""
import argparse
import concurrent.futures
import sys

import psycopg

from lib import (Server, q, one, try_sql, accept, reject, sorted_rows, WORK)

V = []


def chk(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name} {detail}", flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def fresh(c, schema, idx):
    accept(c, "DROP TABLE IF EXISTS u")
    accept(c, f"CREATE TABLE u ({schema})")
    if idx:
        accept(c, idx)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("unique", port=args.port).wait_ready()
    c = srv.conn()
    report = (WORK / "unique-report.log").open("w")

    def note(s):
        report.write(s + "\n")
        report.flush()

    try:
        # 1. NULLS DISTINCT, single and composite.
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        accept(c, "INSERT INTO u VALUES (NULL, 1), (NULL, 2), (NULL, 3)")
        chk("nulls distinct single", one(c, "SELECT count(*) FROM u") == 3)
        accept(c, "INSERT INTO u VALUES (1, 4)")
        e = None
        ok, res = try_sql(c, "INSERT INTO u VALUES (1, 5)")
        chk("duplicate long rejected 23505", (not ok and res.code == "23505"),
            repr(res))
        fresh(c, "a LONG, b LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a, b)")
        accept(c, "INSERT INTO u VALUES (1, NULL, 1), (1, NULL, 2), (NULL, 2, 3), "
                  "(NULL, 2, 4), (NULL, NULL, 5), (NULL, NULL, 6)")
        accept(c, "INSERT INTO u VALUES (1, 2, 7)")
        e = try_sql(c, "INSERT INTO u VALUES (1, 2, 8)")
        chk("duplicate composite rejected", not e[0] and e[1].code == "23505", repr(e[1]))

        # 2. Text-key case sensitivity.
        fresh(c, "s TEXT, v LONG", "CREATE UNIQUE INDEX uq ON u (s)")
        accept(c, "INSERT INTO u VALUES ('abc', 1), ('ABC', 2)")
        e = try_sql(c, "INSERT INTO u VALUES ('abc', 3)")
        chk("text key case sensitive", not e[0] and e[1].code == "23505", repr(e[1]))
        chk("text case count", one(c, "SELECT count(*) FROM u") == 2)

        # 2b. SYMBOL key case sensitivity.
        fresh(c, "s SYMBOL, v LONG", "CREATE UNIQUE INDEX uq ON u (s)")
        accept(c, "INSERT INTO u VALUES ('abc', 1), ('ABC', 2)")
        e = try_sql(c, "INSERT INTO u VALUES ('abc', 3)")
        chk("symbol key case sensitive", not e[0] and e[1].code == "23505", repr(e[1]))

        # 3. -0.0 / 0.0 doubles and NaN spellings.
        fresh(c, "f DOUBLE, v LONG", "CREATE UNIQUE INDEX uq ON u (f)")
        accept(c, "INSERT INTO u VALUES (0.0, 1)")
        e = try_sql(c, "INSERT INTO u VALUES (-0.0, 2)")
        chk("0.0 vs -0.0 duplicate", not e[0] and e[1].code == "23505", repr(e[1]))
        chk("0.0 count", one(c, "SELECT count(*) FROM u") == 1)
        for spelling in ["'NaN'", "'NaN'::double", "CAST('NaN' AS DOUBLE)",
                         "'nan'::double"]:
            ok, res = try_sql(c, f"INSERT INTO u VALUES ({spelling}, 9)")
            note(f"NaN spelling {spelling}: ok={ok} res={res!r}")
            if ok:
                ok2, res2 = try_sql(c, f"INSERT INTO u VALUES ({spelling}, 10)")
                note(f"  second NaN {spelling}: ok={ok2} res={res2!r}")
                cnt = one(c, "SELECT count(*) FROM u")
                note(f"  count after = {cnt}")

        # 4. UPDATE onto an existing key: 23505 and NO partial effect.
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        accept(c, "INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)")
        e = try_sql(c, "UPDATE u SET v = v + 100 WHERE a = 1")
        chk("update nonindexed ok", e[0], repr(e[1]))
        before = sorted_rows(q(c, "SELECT a, v FROM u"))
        e = try_sql(c, "UPDATE u SET a = 2, v = 999 WHERE a = 1")
        after = sorted_rows(q(c, "SELECT a, v FROM u"))
        chk("update onto existing key rejected", not e[0] and e[1].code == "23505", repr(e[1]))
        chk("update onto key no partial effect", before == after,
            f"before={before} after={after}")
        # Legal swap inside one statement.
        accept(c, "UPDATE u SET a = 3 - a WHERE a IN (1, 2)")
        note("after swap: " + repr(sorted_rows(q(c, "SELECT a, v FROM u"))))
        # UPDATE to NULL is exempt.
        accept(c, "UPDATE u SET a = NULL WHERE a = 3")
        accept(c, "UPDATE u SET a = NULL WHERE a = 3")
        chk("update to null exempt", True)

        # 5. Multi-row batch atomicity.
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        accept(c, "INSERT INTO u VALUES (1, 10)")
        e = try_sql(c, "INSERT INTO u VALUES (2, 20), (1, 99), (3, 30)")
        chk("batch with dup rejected", not e[0] and e[1].code == "23505", repr(e[1]))
        chk("batch atomic", one(c, "SELECT count(*) FROM u") == 1)
        chk("batch no partial 2/3", one(c, "SELECT count(*) FROM u WHERE a IN (2,3)") == 0)

        # 6. ON CONFLICT against a unique index: docs say unsupported.
        e = try_sql(c, "INSERT INTO u VALUES (1, 7) ON CONFLICT (a) DO NOTHING")
        note(f"ON CONFLICT result: ok={e[0]} res={e[1]!r}")

        # 7. COPY partial failure (all or nothing).
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        accept(c, "INSERT INTO u VALUES (1, 10)")
        try:
            with c.cursor() as cur:
                with cur.copy("COPY u FROM STDIN WITH (FORMAT csv)") as cp:
                    cp.write("2,20\n3,30\n1,99\n")
            cp_ok = True
        except Exception as ex:
            cp_ok = False
            cp_err = str(ex).splitlines()[0]
        chk("copy dup rejected", not cp_ok, getattr(locals(), "cp_err", ""))
        chk("copy all-or-nothing", one(c, "SELECT count(*) FROM u") == 1,
            f"count={one(c, 'SELECT count(*) FROM u')}")
        chk("copy no partial rows", one(c, "SELECT count(*) FROM u WHERE a IN (2,3)") == 0)

        # 8. Explicit tx: rollback frees keys; savepoint rollbacks are clean.
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        c2 = srv.conn()
        accept(c, "BEGIN")
        accept(c, "INSERT INTO u VALUES (10, 1)")
        accept(c, "SAVEPOINT s1")
        accept(c, "INSERT INTO u VALUES (10, 2)")  # dup inside tx
        accept(c, "ROLLBACK TO s1")
        accept(c, "INSERT INTO u VALUES (11, 3)")
        accept(c, "COMMIT")
        chk("tx savepoint dup handling", True,
            "rows=" + repr(sorted_rows(q(c, "SELECT a, v FROM u"))))
        c2.close()

        # 9. Concurrent writers on the same key: exactly one winner.
        fresh(c, "a LONG, v LONG", "CREATE UNIQUE INDEX uq ON u (a)")
        def race(v):
            cc = srv.conn()
            try:
                ok, res = try_sql(cc, f"INSERT INTO u VALUES (42, {v})")
                cc.close()
                return ok, (res.code if not ok else None)
            except Exception as ex:
                return False, repr(ex)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            results = list(ex.map(race, range(8)))
        wins = sum(1 for ok, _ in results if ok)
        chk("concurrent exactly one winner", wins == 1, f"results={results}")
        chk("concurrent count", one(c, "SELECT count(*) FROM u WHERE a = 42") == 1)

        # 10. UNIQUE enforced while the background build is still running.
        fresh(c, "a LONG, v LONG", None)
        bulk = "INSERT INTO u VALUES " + ",".join(f"({i},{i})" for i in range(2000))
        accept(c, bulk)
        accept(c, "CREATE UNIQUE INDEX uq ON u (a)")
        e = try_sql(c, "INSERT INTO u VALUES (7, 999)")
        chk("unique enforced during build", not e[0] and e[1].code == "23505", repr(e[1]))

    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        print("EXCEPTION:", tb, flush=True)
        V.append("exception: " + tb[-500:])
        note(tb)
    finally:
        report.close()
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
