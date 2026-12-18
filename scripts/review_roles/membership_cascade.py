"""REVOKE of role membership with CASCADE — downstream memberships."""
import util

def setup():
    util.fresh_world_pg(); util.fresh_world_es()
    for c in (util.pgconn(), util.esconn()):
        c.execute("GRANT own_r TO mem_r WITH ADMIN OPTION")
    # extra grantee
    for c, s in [(util.pgconn(), "CREATE ROLE leaf_r LOGIN"),
                 (util.esconn(), "CREATE ROLE leaf_r LOGIN PASSWORD 'pw'")]:
        try: c.execute(s)
        except Exception: pass
    util.pgconn("mem_r").execute("GRANT own_r TO leaf_r")
    util.esconn("mem_r", "pw").execute("GRANT own_r TO leaf_r")

def sel(side, user):
    f = (lambda: util.pgconn(user)) if side=="pg" else (lambda: util.esconn(user,"pw"))
    return util.outcome(lambda: f().execute("SELECT a FROM t"))

for rev in ["REVOKE own_r FROM mem_r CASCADE", "REVOKE own_r FROM mem_r"]:
    setup()
    print("REVOKE:", rev)
    print(" before leaf_r select: PG", sel("pg","leaf_r"), "ES", sel("es","leaf_r"))
    pr = util.outcome(lambda: util.pgconn().execute(rev))
    er = util.outcome(lambda: util.esconn().execute(rev))
    print(" revoke result        : PG", pr, "ES", er)
    print(" after  leaf_r select: PG", sel("pg","leaf_r"), "ES", sel("es","leaf_r"))
    print(" vulnerable:", sel("es","leaf_r")[0]=="ok" and sel("pg","leaf_r")[0]!="ok")
    print()
