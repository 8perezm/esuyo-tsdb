#!/usr/bin/env python3
"""Task 2 follow-up: is role DDL transactional in ES? verify committed state."""
import os
import psycopg
from util10 import q, Res, esconn, pgconn

PGPW = "PgMiguel!Passw0rd1"
PW = "Role10!Passw0rd1"


def seq(conn, stmts):
    out = []
    cur = conn.cursor()
    for s in stmts:
        try:
            cur.execute(s)
            out.append((s, ("ok", cur.statusmessage or "")))
        except psycopg.Error as e:
            out.append((s, ("err", e.sqlstate or "?????", str(e).split("\n")[0][:120])))
        except Exception as e:
            out.append((s, ("err", "XXXX", str(e)[:120])))
    return out


def scalar(conn, sql):
    try:
        c = conn.cursor(); c.execute(sql); return str(c.fetchone()[0])
    except Exception as e:
        return "ERR:" + str(e).split("\n")[0][:100]


def main():
    res = Res()
    for db in ("pg", "es"):
        su = pgconn("miguel", PGPW) if db == "pg" else esconn("esuyo", "bootpw")
        # baseline connlimit
        before = scalar(su, "SELECT rolconnlimit FROM pg_roles WHERE rolname='su2'")
        out = seq(su, ["BEGIN", "ALTER ROLE su2 CONNECTION LIMIT 5", "ROLLBACK"])
        after_rb = scalar(su, "SELECT rolconnlimit FROM pg_roles WHERE rolname='su2'")
        out2 = seq(su, ["BEGIN", "ALTER ROLE su2 CONNECTION LIMIT 6", "COMMIT"])
        after_c = scalar(su, "SELECT rolconnlimit FROM pg_roles WHERE rolname='su2'")
        res.info("txddlstate", "connlimit_" + db, {"before": before, "after_rollback": after_rb,
                                                   "after_commit": after_c, "seq": out, "seq2": out2})
        # GRANT inside BEGIN..ROLLBACK: can ro10 read secret afterwards?
        ro = pgconn("ro10", PW) if db == "pg" else esconn("ro10", PW)
        before_read = q(ro, "SELECT secret FROM t10 LIMIT 1")
        seq(su, ["BEGIN", "GRANT SELECT(secret) ON t10 TO ro10", "ROLLBACK"])
        after_rb_read = q(ro, "SELECT secret FROM t10 LIMIT 1")
        seq(su, ["BEGIN", "GRANT SELECT(secret) ON t10 TO ro10", "COMMIT"])
        after_c_read = q(ro, "SELECT secret FROM t10 LIMIT 1")
        res.info("txddlstate", "grant_" + db, {"before": before_read, "after_rollback": after_rb_read,
                                               "after_commit": after_c_read})
        # cleanup grant for next db
        seq(su, ["REVOKE SELECT(secret) ON t10 FROM ro10"])
        # revocation-race rows committed?
        cnt = scalar(su, "SELECT count(*) FROM t10 WHERE id IN (50,51)")
        res.info("txddlstate", "race_rows_" + db, cnt)
        ro.close(); su.close()
    res.save(os.path.join(os.environ.get("OUT", "/home/miguel/bench/wt-review-roles9-srv/run10"), "txstate10.json"))

if __name__ == "__main__":
    main()
