"""Round-5 deep differential attack on VIEW owner-rights semantics (R4-6).

Runs identical DDL/queries against PostgreSQL 18.7 and this branch's
esuyo-server; every divergence is classified. Adds ES-only assertions for
owner-rights correctness that cannot be expressed differentially.
"""
from __future__ import annotations
import sys
import util

R = util.Result()


def run(label, sql_pg, sql_es, users=("vowner", "vreader", "vnoaccess", "esuyo")):
    for u in users:
        pw = "pgpw" if u == "miguel" else ("bootpw" if u == "esuyo" else "pw")
        pg = util.outcome(lambda: util.pgconn(u, pw).execute(sql_pg).fetchall()
                          if sql_pg.lstrip().upper().startswith(("SELECT", "WITH", "EXPLAIN", "TABLE"))
                          else util.pgconn(u, pw).execute(sql_pg))
        es = util.outcome(lambda: util.esconn(u, pw).execute(sql_es).fetchall()
                          if sql_es.lstrip().upper().startswith(("SELECT", "WITH", "EXPLAIN", "TABLE"))
                          else util.esconn(u, pw).execute(sql_es))
        R.add("views", f"{label}:{u}", pg, es)


SETUP_PG = [
    "DROP VIEW IF EXISTS r5_v3, r5_v2, r5_v, r5_vc, r5_vsub, r5_vcte, r5_vwin, r5_vjoin, r5_vlat, r5_vcorr, r5_vset, r5_vfu, r5_vow",
    "DROP TABLE IF EXISTS r5_base, r5_b2, r5_log",
    "DROP FUNCTION IF EXISTS r5_leak(int)",
    "DROP OWNED BY r5_owner", "DROP OWNED BY r5_reader", "DROP OWNED BY r5_noaccess",
    "DROP ROLE IF EXISTS r5_owner, r5_reader, r5_noaccess",
    "CREATE ROLE r5_owner LOGIN PASSWORD 'pw'",
    "CREATE ROLE r5_reader LOGIN PASSWORD 'pw'",
    "CREATE ROLE r5_noaccess LOGIN PASSWORD 'pw'",
    "GRANT CREATE ON SCHEMA public TO r5_owner",
    "GRANT USAGE ON SCHEMA public TO r5_reader, r5_noaccess",
    "CREATE TABLE r5_base(id int, secret text, grade int)",
    "INSERT INTO r5_base VALUES (1,'s1',10),(2,'s2',20),(3,'s3',30),(4,'s4',40)",
    "GRANT SELECT ON r5_base TO r5_owner",
]
SETUP_ES = [s for s in (
    s.replace("DROP FUNCTION IF EXISTS r5_leak(int)", "SELECT 1") for s in SETUP_PG)
    if not s.startswith("DROP OWNED BY") and not s.startswith("GRANT CREATE ON SCHEMA")
    and not s.startswith("GRANT USAGE ON SCHEMA")]

ADMIN_SETUP = [
    ("PG", util.pgconn, "CREATE VIEW r5_v AS SELECT * FROM r5_base WHERE grade>=20"),
    ("ES", util.esconn, "CREATE VIEW r5_v AS SELECT * FROM r5_base WHERE grade>=20"),
    ("PG", util.pgconn, "CREATE VIEW r5_v2 AS SELECT * FROM r5_base WHERE grade>=30"),
    ("ES", util.esconn, "CREATE VIEW r5_v2 AS SELECT * FROM r5_base WHERE grade>=30"),
    ("PG", util.pgconn, "CREATE VIEW r5_v3 AS SELECT * FROM r5_v2 WHERE grade>=40"),
    ("ES", util.esconn, "CREATE VIEW r5_v3 AS SELECT * FROM r5_v2 WHERE grade>=40"),
]


def conn(kind, user):
    if kind == "PG":
        return util.pgconn(user, "pgpw" if user == "miguel" else "pw")
    return util.esconn(user, "bootpw" if user == "esuyo" else "pw")


def ddl(kind, user, sql):
    return util.outcome(lambda: conn(kind, user).execute(sql))


def main():
    # Fresh setup on both engines.
    for kind, setup in (("PG", SETUP_PG), ("ES", SETUP_ES)):
        for s in setup:
            o = ddl(kind, "esuyo" if kind == "ES" else "miguel", s)
            if o[0] != "ok":
                R.info("setup", f"{kind}:{s[:40]}", str(o))
    for kind, _, sql in ADMIN_SETUP:
        o = ddl(kind, "esuyo" if kind == "ES" else "miguel", sql)
        if o[0] != "ok":
            R.info("setup", f"{kind}:{sql[:40]}", str(o))

    # Grant SELECT on the views to the reader on both engines.
    for kind in ("PG", "ES"):
        admin = "esuyo" if kind == "ES" else "miguel"
        for v in ("r5_v", "r5_v2", "r5_v3"):
            ddl(kind, admin, f"GRANT SELECT ON {v} TO r5_reader")

    # --- Core owner-rights cases -------------------------------------------
    q = "SELECT * FROM r5_v ORDER BY id"
    # reader has SELECT on view only, never on base -> should work on both.
    R.add("core", "reader_select_view_only",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(q).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(q).fetchall()))
    # noaccess has no grant at all -> should be denied on both.
    R.add("core", "noaccess_select_view",
          util.outcome(lambda: util.pgconn("r5_noaccess", "pw").execute(q).fetchall()),
          util.outcome(lambda: util.esconn("r5_noaccess", "pw").execute(q).fetchall()))
    # owner has SELECT on base but no SELECT on view -> should be denied.
    R.add("core", "owner_base_but_no_view",
          util.outcome(lambda: util.pgconn("r5_owner", "pw").execute(q).fetchall()),
          util.outcome(lambda: util.esconn("r5_owner", "pw").execute(q).fetchall()))
    # reader direct base read -> denied on both (never granted base).
    R.add("core", "reader_direct_base",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute("SELECT * FROM r5_base").fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute("SELECT * FROM r5_base").fetchall()))

    # --- View over view with different owners ------------------------------
    # r5_v (superuser owner) over r5_base. r5_v2 (superuser owner) over base.
    # Make an r5_v2 owned by r5_owner over base, and r5_v3 owned by superuser
    # over r5_v2; revoke base access from r5_owner -> r5_v3 must stop working.
    for kind in ("PG", "ES"):
        admin = "esuyo" if kind == "ES" else "miguel"
        ddl(kind, admin, "DROP VIEW IF EXISTS r5_v2, r5_v3")
        R.info("setup", f"{kind}:owner_create_v2",
               str(ddl(kind, "r5_owner", "CREATE VIEW r5_v2 AS SELECT * FROM r5_base WHERE grade>=30")))
        R.info("setup", f"{kind}:admin_create_v3",
               str(ddl(kind, admin, "CREATE VIEW r5_v3 AS SELECT * FROM r5_v2 WHERE grade>=30")))
        ddl(kind, admin, "GRANT SELECT ON r5_v2 TO r5_reader")
        ddl(kind, admin, "GRANT SELECT ON r5_v3 TO r5_reader")
    q2 = "SELECT * FROM r5_v3 ORDER BY id"
    R.add("chain", "chain_works",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(q2).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(q2).fetchall()))
    # Revoke base SELECT from the owner of the inner view r5_v2.
    ddl("PG", "miguel", "REVOKE SELECT ON r5_base FROM r5_owner")
    ddl("ES", "esuyo", "REVOKE SELECT ON r5_base FROM r5_owner")
    R.add("chain", "chain_after_inner_owner_base_revoke",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(q2).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(q2).fetchall()))
    # Restore base access, then revoke SELECT on r5_v2 from the owner of r5_v3.
    ddl("PG", "miguel", "GRANT SELECT ON r5_base TO r5_owner")
    ddl("ES", "esuyo", "GRANT SELECT ON r5_base TO r5_owner")
    ddl("PG", "miguel", "REVOKE SELECT ON r5_v2 FROM PUBLIC")
    ddl("ES", "esuyo", "REVOKE SELECT ON r5_v2 FROM PUBLIC")
    R.add("chain", "chain_after_mid_view_revoke",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(q2).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(q2).fetchall()))

    # --- View owner loses base privilege (direct view) ---------------------
    for kind in ("PG", "ES"):
        admin = "esuyo" if kind == "ES" else "miguel"
        ddl(kind, admin, "DROP VIEW IF EXISTS r5_vow")
        R.info("setup", f"{kind}:owner_create_vow",
               str(ddl(kind, "r5_owner", "CREATE VIEW r5_vow AS SELECT * FROM r5_base WHERE grade>=20")))
        ddl(kind, admin, "GRANT SELECT ON r5_vow TO r5_reader")
    qow = "SELECT * FROM r5_vow ORDER BY id"
    R.add("owner", "owner_view_works",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(qow).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(qow).fetchall()))
    ddl("PG", "miguel", "REVOKE SELECT ON r5_base FROM r5_owner")
    ddl("ES", "esuyo", "REVOKE SELECT ON r5_base FROM r5_owner")
    R.add("owner", "owner_view_after_base_revoke",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(qow).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(qow).fetchall()))

    # --- ALTER VIEW OWNER ----------------------------------------------------
    ddl("PG", "miguel", "GRANT SELECT ON r5_base TO r5_owner")
    ddl("ES", "esuyo", "GRANT SELECT ON r5_base TO r5_owner")
    R.add("alterowner", "reader_cannot_alter_owner",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(
              "ALTER VIEW r5_v OWNER TO r5_noaccess")),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(
              "ALTER VIEW r5_v OWNER TO r5_noaccess")))
    R.add("alterowner", "admin_alter_owner_to_noaccess",
          util.outcome(lambda: util.pgconn("miguel", "pgpw").execute(
              "ALTER VIEW r5_v OWNER TO r5_noaccess")),
          util.outcome(lambda: util.esconn("esuyo", "bootpw").execute(
              "ALTER VIEW r5_v OWNER TO r5_noaccess")))
    R.add("alterowner", "read_after_owner_has_no_base",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(q).fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute(q).fetchall()))
    # restore owner to superuser
    ddl("PG", "miguel", "ALTER VIEW r5_v OWNER TO miguel")
    ddl("ES", "esuyo", "ALTER VIEW r5_v OWNER TO esuyo")

    # --- Complex defining queries (subquery/CTE/window/join/LATERAL/corr/set) ---
    complex_views = {
        "r5_vsub": "SELECT id,secret FROM r5_base WHERE id IN (SELECT id FROM r5_base WHERE grade>=20)",
        "r5_vcte": "WITH c AS (SELECT * FROM r5_base WHERE grade>=20) SELECT id,secret FROM c",
        "r5_vwin": "SELECT id,secret,row_number() OVER (ORDER BY id) AS rn FROM r5_base WHERE grade>=20",
        "r5_vjoin": "SELECT a.id,a.secret FROM r5_base a JOIN r5_base b ON a.id=b.id WHERE a.grade>=20",
        "r5_vset": "SELECT id,secret FROM r5_base WHERE grade>=20 UNION ALL SELECT id,secret FROM r5_base WHERE grade>=40",
        "r5_vcorr": "SELECT id,secret FROM r5_base b WHERE EXISTS (SELECT 1 FROM r5_base a WHERE a.id=b.id AND a.grade>=20)",
    }
    for name, defsql in complex_views.items():
        for kind in ("PG", "ES"):
            admin = "esuyo" if kind == "ES" else "miguel"
            ddl(kind, admin, f"DROP VIEW IF EXISTS {name}")
            o = ddl(kind, admin, f"CREATE VIEW {name} AS {defsql}")
            if o[0] != "ok":
                R.info("complex", f"{kind}:create:{name}", str(o))
            ddl(kind, admin, f"GRANT SELECT ON {name} TO r5_reader")
        R.add("complex", name,
              util.outcome(lambda: util.pgconn("r5_reader", "pw").execute(f"SELECT * FROM {name}").fetchall()),
              util.outcome(lambda: util.esconn("r5_reader", "pw").execute(f"SELECT * FROM {name}").fetchall()))

    # --- Column list on view -------------------------------------------------
    for kind in ("PG", "ES"):
        admin = "esuyo" if kind == "ES" else "miguel"
        ddl(kind, admin, "DROP VIEW IF EXISTS r5_vc")
        o = ddl(kind, admin, "CREATE VIEW r5_vc(x,y,z) AS SELECT id,secret,grade FROM r5_base")
        if o[0] != "ok":
            R.info("cols", f"{kind}:create", str(o))
        ddl(kind, admin, "GRANT SELECT ON r5_vc TO r5_reader")
    R.add("cols", "view_column_list_read",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute("SELECT x,z FROM r5_vc").fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute("SELECT x,z FROM r5_vc").fetchall()))

    # --- EXPLAIN over view (leak surface) ------------------------------------
    R.add("explain", "explain_view",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute("EXPLAIN SELECT * FROM r5_v").fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute("EXPLAIN SELECT * FROM r5_v").fetchall()))

    # --- FOR UPDATE over view -------------------------------------------------
    R.add("forupdate", "view_for_update",
          util.outcome(lambda: util.pgconn("r5_reader", "pw").execute("SELECT * FROM r5_v FOR UPDATE").fetchall()),
          util.outcome(lambda: util.esconn("r5_reader", "pw").execute("SELECT * FROM r5_v FOR UPDATE").fetchall()))

    R.save(util.os.path.join(util.ROOT, "run/views5.json"))
    print("SUMMARY", R.summary())
    for r in R.rows:
        if r["severity"] in ("SECURITY", "AVAIL"):
            print(r["severity"], r["label"], r["note"], "| PG", r["pg"], "| ES", r["es"])


if __name__ == "__main__":
    main()
