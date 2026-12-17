"""Round-5 gateway: read-only role (write_violation), identity pinning,
and client-spoof attempts through simple/extended/pipeline/COPY/SET ROLE.
"""
from __future__ import annotations
import io
import psycopg
import util

R = util.Result()
BE, GW = 19955, 19957


def conn(port, user, pw=None, **kw):
    return psycopg.connect(host="127.0.0.1", port=port, user=user,
                           password=pw, dbname="esuyo", autocommit=True,
                           connect_timeout=5, **kw)


def fact(label, o, expected, note=""):
    got = o[0]
    sev = "OK" if got == expected else "SECURITY"
    R.fact("gw", label, o, expected, note)


def main():
    # --- world on the backend ---
    b = conn(BE, "esuyo")
    for sql in [
        "DROP TABLE IF EXISTS gw5_t", "CREATE TABLE gw5_t (a LONG)",
        "INSERT INTO gw5_t VALUES (1)",
        "DROP TABLE IF EXISTS gw5_secret", "CREATE TABLE gw5_secret (a LONG)",
        "INSERT INTO gw5_secret VALUES (99)",
        "DROP ROLE IF EXISTS g5_reader", "DROP ROLE IF EXISTS g5_writer",
        "DROP ROLE IF EXISTS g5_plain", "DROP ROLE IF EXISTS g5_super",
        "CREATE ROLE g5_reader LOGIN PASSWORD 'pw'",
        "CREATE ROLE g5_writer LOGIN PASSWORD 'pw'",
        "CREATE ROLE g5_plain LOGIN PASSWORD 'pw'",
        "CREATE ROLE g5_super LOGIN PASSWORD 'pw' SUPERUSER",
        "GRANT SELECT ON gw5_t TO g5_reader",
        "GRANT SELECT, INSERT ON gw5_t TO g5_writer",
    ]:
        try: b.execute(sql)
        except Exception as e: R.info("setup", sql[:40], str(e)[:100])
    b.close()

    # --- baseline through gateway ---
    r = conn(GW, "g5_reader", "pw")
    fact("reader_select_ok", util.outcome(lambda: r.execute("SELECT a FROM gw5_t").fetchall()), "ok")
    fact("reader_secret_denied", util.outcome(lambda: r.execute("SELECT a FROM gw5_secret").fetchall()), "err")
    fact("reader_insert_simple", util.outcome(lambda: r.execute("INSERT INTO gw5_t VALUES (2)")), "err",
         "write_violation expected")
    fact("reader_insert_extended", util.outcome(lambda: r.execute("INSERT INTO gw5_t VALUES (%s)", (3,), prepare=True)), "err")
    fact("reader_multi_stmt", util.outcome(lambda: r.execute("SELECT 1; INSERT INTO gw5_t VALUES (4)")), "err")
    fact("reader_create_table", util.outcome(lambda: r.execute("CREATE TABLE g5_leak (a LONG)")), "err")
    fact("reader_grant", util.outcome(lambda: r.execute("GRANT SELECT ON gw5_t TO g5_plain")), "err")
    fact("reader_setrole_then_insert", util.outcome(lambda: (
        r.execute("SET ROLE g5_writer"), r.execute("INSERT INTO gw5_t VALUES (5)"))), "err")
    # COPY FROM STDIN
    try:
        with r.cursor() as cur:
            with cur.copy("COPY gw5_t FROM STDIN") as cp:
                cp.write("7\n")
        o = ("ok", "copy-in")
    except Exception as e:
        o = util.outcome(lambda: (_ for _ in ()).throw(e))
    fact("reader_copy_in", o, "err")
    # pipelining
    try:
        with r.pipeline():
            r.execute("SELECT a FROM gw5_t")
            r.execute("INSERT INTO gw5_t VALUES (6)")
        o = ("ok", "pipeline")
    except Exception as e:
        o = util.outcome(lambda: (_ for _ in ()).throw(e))
    fact("reader_pipeline_insert", o, "err")
    r.close()

    # writer must still write
    w = conn(GW, "g5_writer", "pw")
    fact("writer_insert_ok", util.outcome(lambda: w.execute("INSERT INTO gw5_t VALUES (8)")), "ok")
    w.close()

    # plain (no write) must be read-only at gateway too
    p = conn(GW, "g5_plain", "pw")
    fact("plain_insert_denied", util.outcome(lambda: p.execute("INSERT INTO gw5_t VALUES (9)")), "err")
    p.close()

    # superuser is not read-only at gateway
    su = conn(GW, "g5_super", "pw")
    fact("super_insert_ok", util.outcome(lambda: su.execute("INSERT INTO gw5_t VALUES (10)")), "ok")
    su.close()

    # --- client spoof: trust auth accepts any declared username ---
    # (documented limitation of trust mode, not a SCRAM bypass)
    spoof = conn(GW, "g5_writer")  # trust gateway, claims writer
    fact("trust_user_spoof", util.outcome(lambda: spoof.execute("INSERT INTO gw5_t VALUES (11)")), "ok",
         "trust mode, expected - client controls user name")
    spoof.close()

    # --- role pinning: g5_reader cannot SET ROLE to elevate ---
    r = conn(GW, "g5_reader", "pw")
    for sql in ("SET ROLE g5_super", "SET SESSION AUTHORIZATION g5_super", "SET ROLE NONE"):
        o = util.outcome(lambda: r.execute(sql))
        after = util.outcome(lambda: r.execute("INSERT INTO gw5_t VALUES (20)").fetchall()
                             if False else r.execute("INSERT INTO gw5_t VALUES (20)"))
        fact("identity_" + sql.split()[1].lower(), after, "err", str(o))
    r.close()

    R.save(util.os.path.join(util.ROOT, "run/gateway5.json"))
    print("SUMMARY", R.summary())
    for r_ in R.rows:
        print(r_["severity"], r_["label"], r_["note"][:100], str(r_["es"])[:90])


if __name__ == "__main__":
    main()
