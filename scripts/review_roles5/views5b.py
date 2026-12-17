"""Round-5 advanced view attacks: plan-cache staleness across REVOKE,
side-effecting/error-based leaks, COPY, CREATE OR REPLACE, and functions.
"""
from __future__ import annotations
import util, time

R = util.Result()
PGU = "miguel"
ESU = "esuyo"


def pgo(sql, user=PGU, pw="pgpw", fetch=False, autocommit=True):
    return util.outcome(lambda: (lambda c: (c.execute(sql).fetchall() if fetch else c.execute(sql), c.close())[0])(
        util.pgconn(user, pw)))


def eso(sql, user=ESU, pw="bootpw", fetch=False):
    return util.outcome(lambda: (lambda c: (c.execute(sql).fetchall() if fetch else c.execute(sql), c.close())[0])(
        util.esconn(user, pw)))


def both(label, pgsql, essql, pgargs=(), esargs=(), fetch=True):
    pg = util.outcome(lambda: util.pgconn(*pgargs).execute(pgsql).fetchall() if fetch
                      else util.pgconn(*pgargs).execute(pgsql))
    es = util.outcome(lambda: util.esconn(*esargs).execute(essql).fetchall() if fetch
                      else util.esconn(*esargs).execute(essql))
    R.add("adv", label, pg, es)
    return pg, es


def main():
    # ---- 1. PREPARE / EXECUTE across REVOKE (SQL-level plan cache) ----
    for kind in ("PG", "ES"):
        admin, pw = (PGU, "pgpw") if kind == "PG" else (ESU, "bootpw")
        conn = util.pgconn if kind == "PG" else util.esconn
        a = conn(admin, pw)
        for s in ["DROP VIEW IF EXISTS r5pv", "DROP TABLE IF EXISTS r5pt",
                  "DROP ROLE IF EXISTS r5pr", "CREATE ROLE r5pr LOGIN PASSWORD 'pw'",
                  "CREATE TABLE r5pt(id int, secret text)",
                  "INSERT INTO r5pt VALUES (1,'a'),(2,'b')",
                  "CREATE VIEW r5pv AS SELECT id FROM r5pt",
                  "GRANT SELECT ON r5pv TO r5pr"]:
            try: a.execute(s)
            except Exception as e: R.info("prep-setup", f"{kind}:{s[:30]}", str(e)[:120])
        a.close()
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        r = conn("r5pr", "pw")
        # PREPARE + first EXECUTE
        o1 = util.outcome(lambda: r.execute("PREPARE r5pp AS SELECT * FROM r5pv"))
        o2 = util.outcome(lambda: r.execute("EXECUTE r5pp").fetchall())
        # REVOKE from another session
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("REVOKE SELECT ON r5pv FROM r5pr"); adm.close()
        o3 = util.outcome(lambda: r.execute("EXECUTE r5pp").fetchall())
        R.fact("prep", f"{kind}:prepared_after_revoke", o3, "err",
               f"prepare={o1} first_exec={o2}")
        r.close()

    # ---- 2. Extended protocol (psycopg3 auto-prepare) across REVOKE ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("GRANT SELECT ON r5pv TO r5pr"); adm.close()
        dsn = (f"host=127.0.0.1 port={19951 if kind=='PG' else 19952} user=r5pr password=pw "
               f"dbname={'postgres' if kind=='PG' else 'esuyo'}")
        import psycopg
        c = psycopg.connect(dsn, autocommit=True, prepare_threshold=1)
        for i in range(7):
            o = util.outcome(lambda: c.execute("SELECT * FROM r5pv WHERE id=%s", (1,)).fetchall())
            if i == 6:
                R.fact("extended", f"{kind}:before_revoke_iter{i}", o, "ok")
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("REVOKE SELECT ON r5pv FROM r5pr"); adm.close()
        o = util.outcome(lambda: c.execute("SELECT * FROM r5pv WHERE id=%s", (1,)).fetchall())
        R.fact("extended", f"{kind}:after_revoke_prepared", o, "err")
        c.close()

    # ---- 3. Cursor across REVOKE (same transaction) ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("GRANT SELECT ON r5pv TO r5pr"); adm.close()
        import psycopg
        dsn = (f"host=127.0.0.1 port={19951 if kind=='PG' else 19952} user=r5pr password=pw "
               f"dbname={'postgres' if kind=='PG' else 'esuyo'}")
        c = psycopg.connect(dsn, autocommit=False)
        try:
            cur = c.cursor()
            cur.execute("DECLARE rc CURSOR FOR SELECT * FROM r5pv")
            f1 = util.outcome(lambda: cur.execute("FETCH 1 FROM rc").fetchall())
            adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
            adm.execute("REVOKE SELECT ON r5pv FROM r5pr"); adm.close()
            f2 = util.outcome(lambda: cur.execute("FETCH ALL FROM rc").fetchall())
            R.fact("cursor", f"{kind}:fetch_after_revoke", f2, "ok",
                   f"first_fetch={f1} (PG allows open cursor to finish)")
        except Exception as e:
            R.info("cursor", kind, str(e)[:160])
        c.close()

    # ---- 4. COPY (SELECT ... FROM view) TO STDOUT ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("GRANT SELECT ON r5pv TO r5pr"); adm.close()
        import io
        import psycopg
        dsn = (f"host=127.0.0.1 port={19951 if kind=='PG' else 19952} user=r5pr password=pw "
               f"dbname={'postgres' if kind=='PG' else 'esuyo'}")
        c = psycopg.connect(dsn, autocommit=True)
        try:
            with c.cursor() as cur:
                with cur.copy("COPY (SELECT * FROM r5pv) TO STDOUT") as cp:
                    data = cp.read()
            o = ("ok", f"rows:{len(data.splitlines())}")
        except Exception as e:
            o = util.outcome(lambda: (_ for _ in ()).throw(e))
        R.fact("copy", f"{kind}:copy_view_to", o, "ok")
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("REVOKE SELECT ON r5pv FROM r5pr"); adm.close()
        try:
            with c.cursor() as cur:
                with cur.copy("COPY (SELECT * FROM r5pv) TO STDOUT") as cp:
                    data = cp.read()
            o2 = ("ok", f"rows:{len(data.splitlines())}")
        except Exception as e:
            o2 = util.outcome(lambda: (_ for _ in ()).throw(e))
        R.fact("copy", f"{kind}:copy_view_after_revoke", o2, "err")
        c.close()

    # ---- 5. CREATE OR REPLACE VIEW privilege checks ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("GRANT CREATE ON SCHEMA public TO r5pr") if kind == "PG" else None
        adm.close()
        r = conn("r5pr", "pw")
        # r5pr does not own r5pv; OR REPLACE should be denied
        o = util.outcome(lambda: r.execute("CREATE OR REPLACE VIEW r5pv AS SELECT id,secret FROM r5pt"))
        R.fact("replace", f"{kind}:nonowner_replace_view", o, "err")
        r.close()

    # ---- 6. UDF in view / leak surface (report capability, don't assume) ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        for s in ["DROP FUNCTION IF EXISTS r5leak(int)",
                  "CREATE TABLE IF NOT EXISTS r5log(x int)"]:
            try: adm.execute(s)
            except Exception: pass
        fn = ("CREATE FUNCTION r5leak(x int) RETURNS int LANGUAGE plpgsql AS "
              "$$ BEGIN INSERT INTO r5log VALUES(x); RETURN x; END $$") if kind == "PG" else \
             ("CREATE FUNCTION r5leak(x int) RETURNS int LANGUAGE SQL AS $$ SELECT 1/(x-x) $$")
        o = util.outcome(lambda: adm.execute(fn))
        R.info("udf", f"{kind}:create_udf", str(o)[:140])
        if o[0] == "ok":
            adm.execute("CREATE OR REPLACE VIEW r5pv2 AS SELECT id FROM r5pt")
            adm.execute("GRANT SELECT ON r5pv2 TO r5pr")
            r = conn("r5pr", "pw")
            o2 = util.outcome(lambda: r.execute("SELECT * FROM r5pv2 WHERE r5leak(id)>0").fetchall())
            R.info("udf", f"{kind}:udf_in_outer_where", str(o2)[:160])
            r.close()
        adm.close()

    # ---- 7. Materialized view support probe ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        o = util.outcome(lambda: adm.execute("CREATE MATERIALIZED VIEW r5mv AS SELECT * FROM r5pt"))
        R.info("matview", kind, str(o)[:140])
        adm.close()

    # ---- 8. EXPLAIN ANALYZE leak surface ----
    for kind in ("PG", "ES"):
        conn = util.pgconn if kind == "PG" else util.esconn
        adm = conn(PGU, "pgpw") if kind == "PG" else conn(ESU, "bootpw")
        adm.execute("GRANT SELECT ON r5pv TO r5pr"); adm.close()
        r = conn("r5pr", "pw")
        o = util.outcome(lambda: r.execute("EXPLAIN (ANALYZE) SELECT * FROM r5pv").fetchall())
        R.info("explain-analyze", kind, str(o)[:200])
        r.close()

    R.save(util.os.path.join(util.ROOT, "run/views5b.json"))
    print("SUMMARY", R.summary())
    for r in R.rows:
        if r["severity"] in ("SECURITY", "AVAIL"):
            print(r["severity"], r["label"], r["note"][:160], "| PG", str(r["pg"])[:120], "| ES", str(r["es"])[:120])
    print("--- INFO ---")
    for r in R.rows:
        if r["severity"] == "INFO":
            print(r["label"], "::", r["note"][:180])


if __name__ == "__main__":
    main()
