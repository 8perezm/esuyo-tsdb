"""Minimal repro + variants for REVOKE ... CASCADE stale-grant behaviour."""
import util
import psycopg


def setup():
    util.fresh_world_pg(); util.fresh_world_es()
    for c in (util.pgconn(), util.esconn()):
        c.execute("GRANT SELECT ON t TO mem_r WITH GRANT OPTION")
        c.execute("GRANT SELECT ON t TO mem_r2") if False else None
    # create an extra grantee
    for c, cmd in [(util.pgconn(), "CREATE ROLE leaf_r LOGIN"),
                   (util.esconn(), "CREATE ROLE leaf_r LOGIN PASSWORD 'pw'")]:
        try: c.execute(cmd)
        except Exception: pass
    util.pgconn().execute("GRANT SELECT ON t TO mem_r WITH GRANT OPTION")
    util.esconn().execute("GRANT SELECT ON t TO mem_r WITH GRANT OPTION")


def run(label, revoke_sql):
    setup()
    # mem_r (grant option holder) grants to leaf_r
    util.pgconn("mem_r").execute("GRANT SELECT ON t TO leaf_r")
    util.esconn("mem_r", "pw").execute("GRANT SELECT ON t TO leaf_r")
    bo = util.outcome(lambda: util.pgconn("leaf_r").execute("SELECT a FROM t"))
    eo = util.outcome(lambda: util.esconn("leaf_r", "pw").execute("SELECT a FROM t"))
    print(f"{label} BEFORE revoke: PG={bo} ES={eo}")
    pgr = util.outcome(lambda: util.pgconn().execute(revoke_sql))
    esr = util.outcome(lambda: util.esconn().execute(revoke_sql))
    print(f"{label} REVOKE stmt   : PG={pgr} ES={esr}")
    bo = util.outcome(lambda: util.pgconn("leaf_r").execute("SELECT a FROM t"))
    eo = util.outcome(lambda: util.esconn("leaf_r", "pw").execute("SELECT a FROM t"))
    print(f"{label} AFTER revoke  : PG={bo} ES={eo}")
    print(f"{label} vulnerable={eo[0]=='ok' and bo[0]!='ok'}")
    print()


if __name__ == "__main__":
    run("CASCADE", "REVOKE SELECT ON t FROM mem_r CASCADE")
    run("RESTRICT", "REVOKE SELECT ON t FROM mem_r RESTRICT")
    run("PLAIN", "REVOKE SELECT ON t FROM mem_r")
    run("GRANT_OPTION_FOR", "REVOKE GRANT OPTION FOR SELECT ON t FROM mem_r CASCADE")
