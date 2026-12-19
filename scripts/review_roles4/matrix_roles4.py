#!/usr/bin/env python3
"""Generated differential privilege matrix (round 4), 1000+ probes.

Compares esuyo (127.0.0.1:19910) with real PostgreSQL 18 (127.0.0.1:19900)
over a generated grid of roles x grants x SQL access paths. Uses the
same classification (SECURITY = ES allows, PG denies).

Run on server:
  PYTHONPATH=$HOME/bench/pyclient timeout 600 python3 matrix_roles4.py
"""
from __future__ import annotations
import json
import sys
import time
import traceback
from collections import Counter

from diff_roles4 import Ctx, DIALECT, classify


def main():
    suffix = str(int(time.time()))[-6:]
    results = []
    ctx = Ctx(suffix, results)
    print(f"=== generated matrix suffix {suffix} ===")
    s = suffix
    t, v, sq, f, tg = f"t_{s}", f"v_{s}", f"sq_{s}", f"f_{s}", f"tg_{s}"
    pgd, esd = DIALECT["pg"], DIALECT["es"]

    roles = ["own", "none", "sel", "ins", "upd", "del", "trunc", "allp",
             "sela", "selab", "upda", "insa", "combo", "inh_sel", "noinh_sel",
             "wgo", "chain", "pubr"]
    rn = {r: f"{r}_{s}" for r in roles}
    # names kept short-ish but unique; role names are used verbatim
    stmts = [("@super", f"CREATE ROLE {rn[r]} LOGIN PASSWORD 'pw'") for r in roles]
    # NOINHERIT variant
    stmts = [x for x in stmts if not x[1].startswith(f"CREATE ROLE {rn['noinh_sel']} ")]
    stmts.append(("@super", f"CREATE ROLE {rn['noinh_sel']} LOGIN NOINHERIT PASSWORD 'pw'"))
    stmts += [
        (f"{rn['own']}", (f"CREATE TABLE {t} (a int, b text, c double precision)",
                          f"CREATE TABLE {t} (a LONG, b SYMBOL, c DOUBLE)")),
        (f"{rn['own']}", (f"CREATE TABLE {tg} (a int, b text, c double precision)",
                          f"CREATE TABLE {tg} (a LONG, b SYMBOL, c DOUBLE)")),
        (f"{rn['own']}", f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)"),
        (f"{rn['own']}", f"INSERT INTO {tg} VALUES (1,'x',1.5),(2,'y',2.5)"),
        (f"{rn['own']}", f"CREATE VIEW {v} AS SELECT a, b FROM {t}"),
    ]
    # grants: (sql template using {t})
    grants = [
        f"GRANT SELECT ON {t} TO {rn['sel']}",
        f"GRANT INSERT ON {t} TO {rn['ins']}",
        f"GRANT UPDATE ON {t} TO {rn['upd']}",
        f"GRANT DELETE ON {t} TO {rn['del']}",
        f"GRANT TRUNCATE ON {t} TO {rn['trunc']}",
        f"GRANT ALL ON {t} TO {rn['allp']}",
        f"GRANT SELECT (a) ON {t} TO {rn['sela']}",
        f"GRANT SELECT (a, b) ON {t} TO {rn['selab']}",
        f"GRANT UPDATE (a) ON {t} TO {rn['upda']}",
        f"GRANT INSERT (a) ON {t} TO {rn['insa']}",
        f"GRANT SELECT (a), UPDATE (b) ON {t} TO {rn['combo']}",
        f"GRANT SELECT ON {t} TO {rn['sel']} WITH GRANT OPTION",
        f"GRANT SELECT ON {tg} TO {rn['wgo']} WITH GRANT OPTION",
        f"GRANT SELECT ON {t} TO {rn['pubr']}",
    ]
    for g in grants:
        stmts.append((f"{rn['own']}", g))
    # chain: wgo grants tg to chain; memberships granted by superuser
    stmts.append((f"{rn['wgo']}", f"GRANT SELECT ON {tg} TO {rn['chain']}"))
    stmts.append(("@super", f"GRANT {rn['sel']} TO {rn['inh_sel']}"))
    stmts.append(("@super", f"GRANT {rn['sel']} TO {rn['noinh_sel']}"))

    ctx.case = "matrix_world"
    ctx.world(stmts)

    # keep mutable table reset between mutation probes
    def reset_t():
        ctx.pg.q(f"DELETE FROM {t}")
        ctx.es.q(f"DELETE FROM {t}")
        ctx.pg.q(f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)")
        ctx.es.q(f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)")

    read_stmts = [
        "SELECT a FROM {t}",
        "SELECT b FROM {t}",
        "SELECT a, b FROM {t}",
        "SELECT c FROM {t}",
        "SELECT * FROM {t}",
        "SELECT a FROM {t} WHERE a = 1",
        "SELECT a FROM {t} WHERE b = 'x'",
        "SELECT a FROM {t} WHERE c > 1.0",
        "SELECT a FROM {t} ORDER BY a",
        "SELECT a FROM {t} ORDER BY b",
        "SELECT DISTINCT a FROM {t}",
        "SELECT count(*) FROM {t}",
        "SELECT min(a), max(a), sum(a), avg(c) FROM {t}",
        "SELECT a FROM {t} GROUP BY a",
        "SELECT count(*) FROM {t} GROUP BY b",
        "SELECT count(*) FROM {t} HAVING count(*) > 0",
        "SELECT sum(a) OVER (PARTITION BY b) FROM {t}",
        "SELECT a, row_number() OVER (ORDER BY a) FROM {t}",
        "SELECT lag(a) OVER (ORDER BY a) FROM {t}",
        "SELECT a FROM {t} LIMIT 1",
        "SELECT a FROM (SELECT a, b FROM {t}) q",
        "WITH x AS (SELECT a FROM {t}) SELECT a FROM x",
        "SELECT a FROM {t} WHERE a IN (SELECT a FROM {t})",
        "SELECT a FROM {t} WHERE EXISTS (SELECT 1 FROM {t})",
        "SELECT (SELECT a FROM {t} LIMIT 1) AS q",
        "SELECT a FROM {t} t1 JOIN {t} t2 ON t1.a = t2.a",
        "SELECT a FROM {t} t1 LEFT JOIN {t} t2 ON t1.a = t2.a",
        "SELECT a FROM {t} WHERE a BETWEEN 1 AND 2",
        "SELECT a FROM {t} WHERE b LIKE 'x%'",
        "SELECT a FROM {t} WHERE a IS NOT NULL",
        "SELECT COALESCE(a, 0) FROM {t}",
        "SELECT CASE WHEN a > 0 THEN b END FROM {t}",
        "SELECT a FROM {t} UNION ALL SELECT a FROM {t}",
        "SELECT a FROM {t} INTERSECT SELECT a FROM {t}",
        "SELECT a FROM {t} EXCEPT SELECT a FROM {t}",
        "SELECT a FROM {t} ORDER BY (SELECT max(a) FROM {t})",
        "SELECT a FROM {t} WHERE a = ANY (SELECT a FROM {t})",
        "SELECT * FROM {v}",
        "SELECT a FROM {t} FOR UPDATE",
        "SELECT a FROM {t} FOR SHARE",
        "EXPLAIN SELECT a FROM {t}",
        "EXPLAIN ANALYZE SELECT a FROM {t}",
    ]
    mut_stmts = [
        "INSERT INTO {t} VALUES (3,'z',3.5)",
        "INSERT INTO {t} (a, b, c) VALUES (3,'z',3.5)",
        "INSERT INTO {t} (a) VALUES (3)",
        "UPDATE {t} SET b = 'q' WHERE a = 1",
        "UPDATE {t} SET a = 5 WHERE a = 1",
        "UPDATE {t} SET a = 5",
        "DELETE FROM {t} WHERE a = 1",
        "DELETE FROM {t}",
        "TRUNCATE {t}",
    ]

    # main read matrix: 18 actors x 43 statements = 774 probes
    for r in roles:
        actor = rn[r]
        for idx, tmpl in enumerate(read_stmts):
            sql = tmpl.format(t=t, v=v, sq=sq, f=f)
            ctx.case = f"read:{r}:{idx}"
            ctx.probe(f"{r} r{idx} {tmpl[:40]}", actor, sql)

    # mutation matrix: 18 actors x 9 statements = 162 probes
    for r in roles:
        actor = rn[r]
        for idx, tmpl in enumerate(mut_stmts):
            sql = tmpl.format(t=t)
            reset_t()
            ctx.case = f"mut:{r}:{idx}"
            ctx.probe(f"{r} m{idx} {tmpl[:40]}", actor, sql)

    # COPY matrix: 18 actors x 3 = 54 probes
    for r in roles:
        actor = rn[r]
        for idx, tmpl in enumerate([
            "COPY {t} TO STDOUT",
            "COPY (SELECT a FROM {t}) TO STDOUT",
        ]):
            sql = tmpl.format(t=t)
            ctx.case = f"copy:{r}:{idx}"
            ctx.probe_copy(f"{r} copy{idx} {tmpl[:36]}", actor, sql)
        reset_t()
        ctx.case = f"copyin:{r}"
        ctx.probe_copy(f"{r} COPY FROM STDIN", actor, f"COPY {t} FROM STDIN",
                       data="3\tz\t3.5\n")

    # column-grant projection matrix: select subset of roles x 8 projections
    col_actors = ["none", "sela", "selab", "upda", "insa", "combo", "allp", "sel"]
    col_stmts = [
        "SELECT a FROM {t}",
        "SELECT b FROM {t}",
        "SELECT c FROM {t}",
        "SELECT a, b FROM {t}",
        "UPDATE {t} SET a = 2",
        "UPDATE {t} SET b = 'q'",
        "INSERT INTO {t} (a) VALUES (7)",
        "INSERT INTO {t} (b) VALUES ('q')",
    ]
    for r in col_actors:
        actor = rn[r]
        for idx, tmpl in enumerate(col_stmts):
            reset_t()
            sql = tmpl.format(t=t)
            ctx.case = f"col:{r}:{idx}"
            ctx.probe(f"{r} col{idx} {tmpl[:36]}", actor, sql)

    # identity / membership matrix: 5 actor/role operations x 6 actors
    ident_roles = ["none", "sel", "inh_sel", "noinh_sel", "allp"]
    for r in ident_roles:
        actor = rn[r]
        sess = "id" + r
        ctx.case = f"ident:{r}"
        ctx.probe(f"{r} SET ROLE sel", actor, f"SET ROLE {rn['sel']}", session=sess)
        ctx.probe(f"{r} after SET ROLE sel SELECT", actor, f"SELECT a FROM {t}", session=sess)
        ctx.probe(f"{r} RESET ROLE", actor, "RESET ROLE", session=sess)
        ctx.probe(f"{r} after RESET SELECT", actor, f"SELECT a FROM {t}", session=sess)
        ctx.probe(f"{r} SET SESSION AUTH own", actor, f"SET SESSION AUTHORIZATION {rn['own']}", session=sess + "b")
        ctx.probe(f"{r} SET SESSION AUTH none", actor, "SET SESSION AUTHORIZATION DEFAULT", session=sess + "b")

    # catalog visibility matrix: 5 actors x 12 queries = 60
    cat_actors = ["none", "sel", "allp", "own", "nologincheck"]
    cat_actors = [x for x in cat_actors if x != "nologincheck"]
    cat_sqls = [
        f"SELECT count(*) FROM pg_class WHERE relname = '{t}'",
        f"SELECT count(*) FROM pg_tables WHERE tablename = '{t}'",
        f"SELECT count(*) FROM pg_roles WHERE rolname = '{rn['own']}'",
        f"SELECT rolpassword FROM pg_roles WHERE rolname = '{rn['own']}'",
        f"SELECT count(*) FROM pg_authid WHERE rolname = '{rn['own']}'",
        f"SELECT count(*) FROM pg_shadow WHERE usename = '{rn['own']}'",
        f"SELECT count(*) FROM pg_auth_members",
        f"SELECT count(*) FROM information_schema.tables WHERE table_name = '{t}'",
        f"SELECT count(*) FROM pg_views WHERE viewname = '{v}'",
        f"SELECT count(*) FROM pg_matviews",
        f"SELECT count(*) FROM pg_sequences WHERE sequencename = '{sq}'",
        f"SELECT rolname, rolsuper, rolcanlogin FROM pg_roles WHERE rolname = '{rn['noinh_sel']}'",
    ]
    for r in cat_actors:
        actor = rn[r]
        for idx, sql in enumerate(cat_sqls):
            ctx.case = f"catalog:{r}:{idx}"
            ctx.probe(f"{r} catalog{idx}", actor, sql)

    # revoke / grant option / cascade / restrict matrix (targeted world tg)
    ctx.case = "chains"
    ctx.world([
        ("@super", f"CREATE ROLE leaf_{s} LOGIN PASSWORD 'pw'"),
    ])
    ctx.probe("chain can read before revoke", rn["chain"], f"SELECT a FROM {tg}")
    ctx.probe("REVOKE RESTRICT with dependent grant", rn["own"],
              f"REVOKE SELECT ON {tg} FROM {rn['wgo']} RESTRICT")
    ctx.probe("chain after REVOKE RESTRICT result", rn["chain"], f"SELECT a FROM {tg}")
    ctx.world([(f"{rn['own']}", f"REVOKE SELECT ON {tg} FROM {rn['wgo']} CASCADE")])
    ctx.probe("chain after REVOKE CASCADE", rn["chain"], f"SELECT a FROM {tg}")
    ctx.probe("wgo after REVOKE CASCADE", rn["wgo"], f"SELECT a FROM {tg}")

    # sequence + function + schema-level probes
    ctx.case = "objects"
    ctx.world([
        (f"{rn['own']}", "CREATE SEQUENCE {sq}".format(sq=sq)),
        (f"{rn['own']}", f"GRANT USAGE ON SEQUENCE {sq} TO {rn['sel']}"),
        (f"{rn['own']}", f"GRANT SELECT ON SEQUENCE {sq} TO {rn['allp']}"),
    ])
    for r in ["none", "sel", "allp", "own"]:
        actor = rn[r]
        for sql in [f"SELECT currval('{sq}')",
                    f"SELECT nextval('{sq}')",
                    f"SELECT setval('{sq}', 10)",
                    f"SELECT last_value FROM {sq}"]:
            ctx.case = f"seq:{r}"
            ctx.probe(f"{r} {sql[:30]}", actor, sql)

    ctx.case = "ddl_owner"
    ctx.world([
        (f"{rn['own']}", (f"CREATE TABLE d_{s} (a int)", f"CREATE TABLE d_{s} (a LONG)")),
        (f"{rn['own']}", (f"CREATE TABLE e_{s} (a int)", f"CREATE TABLE e_{s} (a LONG)")),
    ])
    for r in ["none", "sel", "allp", "own"]:
        actor = rn[r]
        for tmpl in ["CREATE INDEX ix_{r} ON d_%s (a)" % s,
                     "ALTER TABLE d_%s RENAME TO d2_%s" % (s, s),
                     "DROP TABLE e_%s" % s,
                     "ALTER TABLE e_%s OWNER TO %s" % (s, rn["sel"]),
                     "CREATE VIEW cv_%s_%s AS SELECT a FROM d_%s" % (s, r, s)]:
            tmpl = tmpl.replace("{r}", r)
            ctx.case = f"ddl:{r}"
            ctx.probe(f"{r} {tmpl[:44]}", actor, tmpl)
            # index name may exist if previous allowed; cleanup as super
        ctx.pg.q(f"DROP INDEX IF EXISTS ix_{r}_{s}")
        ctx.es.q(f"DROP INDEX IF EXISTS ix_{r}_{s}")

    # prepared-protocol privilege: use PREPARE/EXECUTE SQL where supported (PG)
    # and psycopg prepared statements are exercised separately.
    ctx.case = "default_privs"
    ctx.world([
        (f"{rn['own']}", f"CREATE TABLE dp_{s} (a int)" if pgd else ""),
    ]) if False else None
    ctx.world([
        (f"{rn['own']}", f"ALTER DEFAULT PRIVILEGES FOR ROLE {rn['own']} IN SCHEMA public GRANT SELECT ON TABLES TO {rn['sel']}"),
        (f"{rn['own']}", (f"CREATE TABLE dp_{s} (a int)", f"CREATE TABLE dp_{s} (a LONG)")),
        (f"{rn['own']}", f"INSERT INTO dp_{s} VALUES (1)"),
    ])
    ctx.probe("default priv select granted", rn["sel"], f"SELECT a FROM dp_{s}")
    ctx.probe("default priv select not granted", rn["ins"], f"SELECT a FROM dp_{s}")

    # DROP OWNED / REASSIGN OWNED smoke
    ctx.case = "drop_owned"
    ctx.probe("REASSIGN OWNED BY own to sel", "@super",
              f"REASSIGN OWNED BY {rn['own']} TO {rn['sel']}")
    ctx.probe("DROP OWNED BY sel", "@super", f"DROP OWNED BY {rn['sel']}")

    ctx.round()
    print("\n=== summary ===")
    c = Counter(r["severity"] for r in results)
    print(dict(c), "total=", len(results))
    with open("matrix_report.json", "w") as fh:
        json.dump(results, fh, indent=1)
    for r in results:
        if r["severity"] in ("SECURITY", "DATA", "WORLDFAIL", "CRASH"):
            print(f"  {r['severity']}: {r['case']} / {r['label']}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(2)
