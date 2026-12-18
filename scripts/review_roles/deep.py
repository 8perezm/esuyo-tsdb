"""Deeper adversarial probes: prepared statements across REVOKE, view rights,
grant-option chains, membership cycles, role rename, live-session drop, etc."""
from __future__ import annotations
import os, sys, traceback
import util

R = util.Result()
OUT = os.path.join(os.path.dirname(__file__), "results", "deep-report.json")


def world(memberships=True):
    util.fresh_world_pg()
    util.fresh_world_es()
    if memberships:
        for s in ["GRANT own_r TO mem_r", "GRANT own_r TO noinh_r"]:
            try: util.pgconn().execute(s)
            except Exception: pass
            try: util.esconn().execute(s)
            except Exception: pass


def rec(g, name, pg, es):
    sev = R.add(g, name, pg, es)
    util.show(f"{g}/{name}", pg, es, sev, R.rows[-1]["note"])
    return sev


def sc_prepared_revoke():
    g = "prepared"
    world()
    for side in ["pg", "es"]:
        c = util.pgconn() if side == "pg" else util.esconn()
        c.execute("GRANT SELECT ON t TO plain_r")
    # Prepare on a plain_r connection, revoke, re-execute cached statement.
    for side in ["pg", "es"]:
        connf = (lambda: util.pgconn("plain_r")) if side == "pg" else (lambda: util.esconn("plain_r", "pw"))
        c = connf()
        cur = c.cursor()
        try:
            before = util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True))
        except Exception as e:
            before = ("err", "XXXX", repr(e)[:120])
        (util.pgconn() if side == "pg" else util.esconn()).execute("REVOKE SELECT ON t FROM plain_r")
        after = util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True))
        # a fresh statement must be denied in both
        fresh = util.outcome(lambda: connf().execute("SELECT a FROM t"))
        rec(g, side + "_before", before, ("ok", "") if side == "es" else before)
        rec(g, side + "_after_revoke", after, fresh)  # compare revoke vs fresh baseline
    # Cross-compare the actual after-revoke outcomes of the two engines
    # (captured above against their own fresh baselines); print both.


def sc_prepared_revoke_cross():
    g = "prepared_cross"
    res = {}
    for side in ["pg", "es"]:
        world()
        (util.pgconn() if side == "pg" else util.esconn()).execute("GRANT SELECT ON t TO plain_r")
        connf = (lambda: util.pgconn("plain_r")) if side == "pg" else (lambda: util.esconn("plain_r", "pw"))
        c = connf(); cur = c.cursor()
        cur.execute("SELECT a FROM t", prepare=True).fetchall()
        (util.pgconn() if side == "pg" else util.esconn()).execute("REVOKE SELECT ON t FROM plain_r")
        res[side] = util.outcome(lambda: cur.execute("SELECT a FROM t", prepare=True).fetchall())
    rec(g, "execute_after_revoke", res["pg"], res["es"])


def sc_view_rights():
    g = "view_rights"
    world()
    # Grant SELECT on the view only; no privilege on base table t.
    util.pgconn().execute("GRANT SELECT ON v TO plain_r")
    util.esconn().execute("GRANT SELECT ON v TO plain_r")
    for name, sql in [
        ("view_cols", "SELECT a FROM v"),
        ("view_star", "SELECT * FROM v"),
        ("view_where", "SELECT a FROM v WHERE a=1"),
        ("base_direct", "SELECT a FROM t"),
    ]:
        pg = util.outcome(lambda: util.pgconn("plain_r").execute(sql))
        es = util.outcome(lambda: util.esconn("plain_r", "pw").execute(sql))
        rec(g, name, pg, es)


def sc_grant_option():
    g = "grantopt"
    world(memberships=False)
    util.pgconn().execute("GRANT SELECT ON t TO mem_r WITH GRANT OPTION")
    util.esconn().execute("GRANT SELECT ON t TO mem_r WITH GRANT OPTION")
    # mem_r grants onward to plain_r
    pg1 = util.outcome(lambda: util.pgconn("mem_r").execute("GRANT SELECT ON t TO plain_r"))
    es1 = util.outcome(lambda: util.esconn("mem_r", "pw").execute("GRANT SELECT ON t TO plain_r"))
    rec(g, "grant_onward", pg1, es1)
    pg2 = util.outcome(lambda: util.pgconn("plain_r").execute("SELECT a FROM t"))
    es2 = util.outcome(lambda: util.esconn("plain_r", "pw").execute("SELECT a FROM t"))
    rec(g, "onward_select", pg2, es2)
    # revoke from mem_r CASCADE -> downstream grant should disappear in PG
    util.pgconn().execute("REVOKE SELECT ON t FROM mem_r CASCADE")
    util.esconn().execute("REVOKE SELECT ON t FROM mem_r CASCADE")
    pg3 = util.outcome(lambda: util.pgconn("plain_r").execute("SELECT a FROM t"))
    es3 = util.outcome(lambda: util.esconn("plain_r", "pw").execute("SELECT a FROM t"))
    rec(g, "after_revoke_cascade", pg3, es3)


def sc_cycles():
    g = "cycles"
    world()
    for label, sql in [
        ("cycle_grant", "GRANT mem_r TO own_r"),
        ("self_grant",  "GRANT mem_r TO mem_r"),
    ]:
        pg = util.outcome(lambda: util.pgconn().execute(sql))
        es = util.outcome(lambda: util.esconn().execute(sql))
        rec(g, label, pg, es)


def sc_rename():
    g = "rename"
    world(memberships=False)
    util.pgconn().execute("GRANT SELECT ON t TO plain_r")
    util.esconn().execute("GRANT SELECT ON t TO plain_r")
    # table rename keeps grants
    util.pgconn().execute("ALTER TABLE t RENAME TO t2")
    util.esconn().execute("ALTER TABLE t RENAME TO t2")
    pg = util.outcome(lambda: util.pgconn("plain_r").execute("SELECT a FROM t2"))
    es = util.outcome(lambda: util.esconn("plain_r", "pw").execute("SELECT a FROM t2"))
    rec(g, "table_rename_keeps_grant", pg, es)
    # role rename keeps grants (need fresh world since t renamed)
    world(memberships=False)
    util.pgconn().execute("GRANT SELECT ON t TO plain_r")
    util.esconn().execute("GRANT SELECT ON t TO plain_r")
    util.pgconn().execute("ALTER ROLE plain_r RENAME TO renamed_r")
    util.esconn().execute("ALTER ROLE plain_r RENAME TO renamed_r")
    pg = util.outcome(lambda: util.pgconn("renamed_r").execute("SELECT a FROM t"))
    es = util.outcome(lambda: util.esconn("renamed_r", "pw").execute("SELECT a FROM t"))
    rec(g, "role_rename_keeps_grant", pg, es)


def sc_drop_live_session():
    g = "livesession"
    world(memberships=False)
    # open a session as plain_r, then drop the role from superuser
    pgc = util.pgconn("plain_r"); esc = util.esconn("plain_r", "pw")
    util.pgconn().execute("DROP ROLE plain_r")
    util.esconn().execute("DROP ROLE plain_r")
    pg = util.outcome(lambda: pgc.execute("SELECT 1"))
    es = util.outcome(lambda: esc.execute("SELECT 1"))
    rec(g, "after_drop_role_selected_1", pg, es)


def sc_copy_from():
    g = "copyfrom"
    world(memberships=False)
    util.pgconn().execute("GRANT INSERT ON t TO plain_r")
    util.esconn().execute("GRANT INSERT ON t TO plain_r")
    def cp(sql, user, is_es):
        conn = util.esconn(user, "pw") if is_es else util.pgconn(user)
        with conn.cursor() as cur:
            with cur.copy(sql) as c:
                c.write("10\tx\t9.5\n")
    for name, sql in [("copy_from", "COPY t FROM STDIN")]:
        pg = util.outcome(lambda: cp(sql, "plain_r", False))
        es = util.outcome(lambda: cp(sql, "plain_r", True))
        rec(g, name, pg, es)


def sc_introspection():
    g = "introspect"
    world(memberships=False)
    util.pgconn().execute("GRANT SELECT ON t TO plain_r")
    util.esconn().execute("GRANT SELECT ON t TO plain_r")
    cases = [
        ("has_select", "SELECT has_table_privilege('plain_r','t','SELECT')"),
        ("has_insert", "SELECT has_table_privilege('plain_r','t','INSERT')"),
        ("pg_has_role", "SELECT pg_has_role('own_r','USAGE')"),
        ("current_user", "SELECT current_user"),
        ("session_user", "SELECT session_user"),
    ]
    for name, sql in cases:
        pg = util.outcome(lambda: util.pgconn("plain_r").execute(sql))
        es = util.outcome(lambda: util.esconn("plain_r", "pw").execute(sql))
        rec(g, name, pg, es)


SCENARIOS = [sc_prepared_revoke_cross, sc_view_rights, sc_grant_option, sc_cycles,
             sc_rename, sc_drop_live_session, sc_copy_from, sc_introspection]


def main():
    only = sys.argv[1:]
    for fn in SCENARIOS:
        if only and fn.__name__ not in only:
            continue
        try:
            print(f"\n===== {fn.__name__} =====", flush=True)
            fn()
        except Exception:
            print(f"!! {fn.__name__} crashed:\n{traceback.format_exc()}", flush=True)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    R.save(OUT)
    print("\n===== SUMMARY =====", R.summary())
    for r in R.defects():
        print(f"  [{r['severity']}] {r['group']}/{r['label']}: {r['note']}")
    print("saved:", OUT)


if __name__ == "__main__":
    main()
