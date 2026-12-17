"""Hunt for unauthorized reads: COPY(query), view creation, UDF bodies,
prepared statement across SET ROLE, catalog introspection."""
import util, traceback

R = util.Result()
OUT = "results/leaks-report.json"


def world():
    util.fresh_world_pg(); util.fresh_world_es()
    for c in (util.pgconn(), util.esconn()):
        c.execute("GRANT SELECT ON t TO mem_r")


def rec(g, n, pg, es):
    sev = R.add(g, n, pg, es)
    util.show(f"{g}/{n}", pg, es, sev, R.rows[-1]["note"])


def sc_copy_query_no_priv():
    g = "copyquery"
    world()
    def cp(sql, side):
        c = util.esconn("plain_r","pw") if side=="es" else util.pgconn("plain_r")
        with c.cursor() as cur:
            with cur.copy(sql) as cp2:
                return cp2.read()[:20]
    for n, sql in [
        ("copy_table", "COPY t TO STDOUT"),
        ("copy_query", "COPY (SELECT a FROM t) TO STDOUT"),
        ("copy_query_join", "COPY (SELECT a FROM t JOIN t t2 ON t.a=t2.a) TO STDOUT"),
    ]:
        rec(g, n, util.outcome(lambda: cp(sql,"pg")), util.outcome(lambda: cp(sql,"es")))


def sc_create_view_obfuscation():
    g = "viewobf"
    world()
    obfs = [
        ("plain",        "CREATE VIEW bad1 AS SELECT a FROM t"),
        ("qualified",    "CREATE VIEW bad2 AS SELECT a FROM public.t"),
        ("quoted",       'CREATE VIEW bad3 AS SELECT a FROM "t"'),
        ("alias",        "CREATE VIEW bad4 AS SELECT x.a FROM t x"),
        ("derived",      "CREATE VIEW bad5 AS SELECT a FROM (SELECT a FROM t) d"),
        ("scalar_sub",   "CREATE VIEW bad6 AS SELECT (SELECT a FROM t LIMIT 1) AS x"),
        ("cte",          "CREATE VIEW bad7 AS WITH x AS (SELECT a FROM t) SELECT a FROM x"),
        ("union",        "CREATE VIEW bad8 AS SELECT a FROM t UNION SELECT a FROM t"),
    ]
    for n, sql in obfs:
        pg = util.outcome(lambda: util.pgconn("plain_r").execute(sql))
        es = util.outcome(lambda: util.esconn("plain_r","pw").execute(sql))
        rec(g, n, pg, es)
    # After creation attempts, can plain_r read any view? (PG definer rights)
    for n in ["bad1","bad2","bad3","bad4","bad5","bad6","bad7","bad8"]:
        pg = util.outcome(lambda: util.pgconn("plain_r").execute(f"SELECT * FROM {n}"))
        es = util.outcome(lambda: util.esconn("plain_r","pw").execute(f"SELECT * FROM {n}"))
        if pg[0]=="ok" or es[0]=="ok":
            rec(g, "read_"+n, pg, es)


def sc_udf_body():
    g = "udfbody"
    world()
    # create a table-function whose body reads t; caller has no SELECT on t
    for c, body in [(util.pgconn(), "CREATE FUNCTION leak() RETURNS TABLE(a int) LANGUAGE sql AS $$ SELECT a FROM t $$"),
                    (util.esconn(), "CREATE FUNCTION leak() RETURNS TABLE(a long) AS $$ SELECT a FROM t $$")]:
        try: c.execute(body)
        except Exception as e: print("create fn note:", repr(e)[:140])
    for n, sql in [("tv_call","SELECT * FROM leak()"), ("tv_in_from","SELECT a FROM leak()")]:
        pg = util.outcome(lambda: util.pgconn("plain_r").execute(sql))
        es = util.outcome(lambda: util.esconn("plain_r","pw").execute(sql))
        rec(g, n, pg, es)


def sc_prepared_setrole():
    g = "prepsetrole"
    world()
    # superuser prepares, then SET ROLE to plain_r, execute cached stmt
    for side in ["pg","es"]:
        connf = (lambda: util.pgconn("super_r")) if side=="pg" else (lambda: util.esconn("super_r","pw"))
        c = connf(); cur = c.cursor()
        before = util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True).fetchall())
        util.outcome(lambda: cur.execute("SET ROLE plain_r"))
        after = util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True).fetchall())
        print(f"  {side} before={before} after_setrole={after}")
    # Compare: PG should deny after SET ROLE; ES?
    res={}
    for side in ["pg","es"]:
        world()
        connf = (lambda: util.pgconn("super_r")) if side=="pg" else (lambda: util.esconn("super_r","pw"))
        c=connf(); cur=c.cursor()
        cur.execute("SELECT a FROM t", prepare=True).fetchall()
        cur.execute("SET ROLE plain_r")
        res[side]=util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True).fetchall())
    rec(g, "execute_after_setrole", res["pg"], res["es"])


SCENARIOS=[sc_copy_query_no_priv, sc_create_view_obfuscation, sc_udf_body, sc_prepared_setrole]

if __name__=="__main__":
    for fn in SCENARIOS:
        try:
            print(f"\n===== {fn.__name__} =====", flush=True); fn()
        except Exception:
            print("!! crashed:", traceback.format_exc(), flush=True)
    import os
    os.makedirs("results",exist_ok=True); R.save(OUT)
    print("\nSUMMARY",R.summary())
    for r in R.defects(): print(f"  [{r['severity']}] {r['group']}/{r['label']}: {r['note']}")
    print("saved",OUT)
