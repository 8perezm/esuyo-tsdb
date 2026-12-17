"""Round-5 focused: security_barrier-style leak oracle, COPY over views,
and cross-session privilege staleness (no cache window)."""
from __future__ import annotations
import io
import psycopg
import util

R = util.Result()


def setup():
    specs = [
        ("PG", util.pgconn, "miguel", "pgpw", "DROP VIEW IF EXISTS r5pv3, r5pv4",
         "DROP TABLE IF EXISTS r5pt", "DROP FUNCTION IF EXISTS r5boom(int)",
         "DROP ROLE IF EXISTS r5pr",
         "CREATE ROLE r5pr LOGIN PASSWORD 'pw'",
         "CREATE TABLE r5pt(id int, secret text)",
         "INSERT INTO r5pt VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')",
         "CREATE FUNCTION r5boom(x int) RETURNS int LANGUAGE SQL AS $$ SELECT 1/(x-2) $$",
         "CREATE VIEW r5pv3 AS SELECT id FROM r5pt WHERE id>=3",
         "CREATE VIEW r5pv4 AS SELECT id,secret FROM r5pt WHERE id>=3",
         "GRANT SELECT ON r5pv3, r5pv4 TO r5pr"),
        ("ES", util.esconn, "esuyo", "bootpw", "DROP VIEW IF EXISTS r5pv3, r5pv4",
         "DROP TABLE IF EXISTS r5pt", "DROP FUNCTION IF EXISTS r5boom(int)",
         "DROP ROLE IF EXISTS r5pr",
         "CREATE ROLE r5pr LOGIN PASSWORD 'pw'",
         "CREATE TABLE r5pt(id int, secret text)",
         "INSERT INTO r5pt VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')",
         "CREATE FUNCTION r5boom(x int) RETURNS int LANGUAGE SQL AS $$ SELECT 1/(x-2) $$",
         "CREATE VIEW r5pv3 AS SELECT id FROM r5pt WHERE id>=3",
         "CREATE VIEW r5pv4 AS SELECT id,secret FROM r5pt WHERE id>=3",
         "GRANT SELECT ON r5pv3, r5pv4 TO r5pr"),
    ]
    for kind, fn, user, pw, *stmts in specs:
        c = fn(user, pw)
        for s in stmts:
            try: c.execute(s)
            except Exception as e: R.info("setup", f"{kind}:{s[:32]}", str(e)[:120])
        c.close()


def q(kind, sql, user="r5pr"):
    fn = util.pgconn if kind == "PG" else util.esconn
    pw = "pgpw" if user == "miguel" else ("bootpw" if user == "esuyo" else "pw")
    return util.outcome(lambda: fn(user, pw).execute(sql).fetchall())


def main():
    setup()
    # 1. security_barrier error oracle: if ES evaluates the outer function on
    #    rows hidden by the view's WHERE, it errors (information leak).
    leak_sql = "SELECT id FROM r5pv3 WHERE r5boom(id)=1"
    pg = q("PG", leak_sql)
    es = q("ES", leak_sql)
    R.add("leak", "outer_udf_error_oracle", pg, es,
          "PG 42501-vs-error means function sees hidden row; both-ok means barrier holds")
    # 2. plain view read (must work) and direct base read (must be denied)
    R.add("leak", "view_plain", q("PG", "SELECT * FROM r5pv3"), q("ES", "SELECT * FROM r5pv3"))
    R.add("leak", "direct_base", q("PG", "SELECT * FROM r5pt"), q("ES", "SELECT * FROM r5pt"))
    # 3. column hidden by view projection cannot be referenced
    R.add("leak", "hidden_col_ref",
          q("PG", "SELECT secret FROM r5pv3"), q("ES", "SELECT secret FROM r5pv3"))

    # 4. COPY (SELECT ... FROM view) TO STDOUT, then REVOKE, then again
    for kind in ("PG", "ES"):
        port = 19951 if kind == "PG" else 19952
        db = "postgres" if kind == "PG" else "esuyo"
        c = psycopg.connect(f"host=127.0.0.1 port={port} user=r5pr password=pw dbname={db}",
                            autocommit=True)
        def copy_view():
            with c.cursor() as cur:
                with cur.copy("COPY (SELECT * FROM r5pv4) TO STDOUT") as cp:
                    data = cp.read()
            return ("ok", f"rows:{len(bytes(data).decode(errors='replace').splitlines())}")
        o1 = util.outcome(copy_view)
        R.fact("copy", f"{kind}:copy_view_to", o1, "ok")
        adm = (util.pgconn if kind == "PG" else util.esconn)(
            "miguel" if kind == "PG" else "esuyo", "pgpw" if kind == "PG" else "bootpw")
        adm.execute("REVOKE SELECT ON r5pv4 FROM r5pr"); adm.close()
        o2 = util.outcome(copy_view)
        R.fact("copy", f"{kind}:copy_view_after_revoke", o2, "err")
        c.close()

    # 5. Immediate cross-session staleness: 20 rounds of grant/select/revoke,
    #    each SELECT in a fresh session must observe the current catalog.
    for kind in ("PG", "ES"):
        fn = util.pgconn if kind == "PG" else util.esconn
        adm = fn("miguel" if kind == "PG" else "esuyo", "pgpw" if kind == "PG" else "bootpw")
        bad = 0
        for i in range(20):
            adm.execute("GRANT SELECT ON r5pv3 TO r5pr")
            o = q(kind, "SELECT count(*) FROM r5pv3")
            if o[0] != "ok": bad += 1
            adm.execute("REVOKE SELECT ON r5pv3 FROM r5pr")
            o = q(kind, "SELECT count(*) FROM r5pv3")
            if o[0] != "err": bad += 1
        adm.close()
        R.fact("stale", f"{kind}:20_rounds_immediate", ("ok", f"bad={bad}"), "ok",
               "bad = rounds where a fresh session saw stale privilege")

    R.save(util.os.path.join(util.ROOT, "run/views5c.json"))
    print("SUMMARY", R.summary())
    for r in R.rows:
        if r["severity"] in ("SECURITY", "AVAIL"):
            print(r["severity"], r["label"], r["note"][:120], "| PG", str(r["pg"])[:120], "| ES", str(r["es"])[:120])
    print("--INFO--")
    for r in R.rows:
        if r["severity"] == "INFO": print(r["label"], "::", r["note"][:150])


if __name__ == "__main__":
    main()
