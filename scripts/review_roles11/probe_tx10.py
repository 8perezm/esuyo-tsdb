#!/usr/bin/env python3
"""Task 2: restricted roles x transactional DML (PG 18.7 differential).

Checks that write/column privileges are checked at the STATEMENT inside
BEGIN..COMMIT (42501), never deferred to COMMIT and never skipped; SET
ROLE inside a block; role DDL inside a block; revocation / DROP ROLE mid
transaction by another session; views and column grants.
"""
import json, os, time
import psycopg
from util10 import q, Res, PGPORT, ESPORT
from util10 import pgconn as _pg, esconn as _es

PW = "Role10!Passw0rd1"
PGPW = "PgMiguel!Passw0rd1"


def ensure_roles():
    for conn, superuser in [(_pg("miguel", PGPW), None), (_es("esuyo", "bootpw"), None)]:
        c = conn
        statements = [
            "DROP ROLE IF EXISTS dml10",
            "CREATE ROLE dml10 LOGIN PASSWORD '" + PW + "'",
            "GRANT SELECT(id), UPDATE(id), INSERT, DELETE ON t10 TO dml10",
            "DROP VIEW IF EXISTS vtx10",
        ]
        for s in statements:
            try: c.cursor().execute(s)
            except Exception as e: print("setup", s[:50], str(e)[:80], flush=True)
        c.close()


def run_seq(conn, stmts):
    """Execute a list of statements on one connection, return [(sql, result)]."""
    out = []
    cur = conn.cursor()
    for s in stmts:
        try:
            cur.execute(s)
            if cur.description:
                rows = cur.fetchall()
                out.append((s, ("ok", [tuple(str(x) for x in r) for r in rows[:20]])))
            else:
                out.append((s, ("ok", cur.statusmessage or "")))
        except psycopg.Error as e:
            out.append((s, ("err", e.sqlstate or "?????", str(e).split("\n")[0][:150])))
        except Exception as e:
            out.append((s, ("err", "XXXX", str(e)[:150])))
    return out


def state(conn):
    try:
        cur = conn.cursor()
        cur.execute("SELECT id,secret FROM t10 ORDER BY id")
        return [tuple(str(x) for x in r) for r in cur.fetchall()]
    except Exception:
        return "state-error"


def main():
    ensure_roles()
    res = Res()
    # (label, role, pw, statements).  Uses both connections.
    cases = [
        ("ro_update", "ro10", PW, ["BEGIN", "UPDATE t10 SET secret='x' WHERE id=1", "COMMIT"]),
        ("ro_delete", "ro10", PW, ["BEGIN", "DELETE FROM t10 WHERE id=1", "COMMIT"]),
        ("ro_truncate", "ro10", PW, ["BEGIN", "TRUNCATE t10", "COMMIT"]),
        ("ro_insert", "ro10", PW, ["BEGIN", "INSERT INTO t10 VALUES (4,'d')", "COMMIT"]),
        ("ro_copy_from", "ro10", PW, ["BEGIN", "COPY t10(id,secret) FROM STDIN", "COMMIT"]),
        ("dml_update_from_hidden", "dml10", PW, ["BEGIN", "UPDATE t10 SET id=id+1 FROM (SELECT secret FROM t10) s WHERE t10.id=s.id AND s.secret='alpha'", "COMMIT"]),
        ("dml_delete_using_hidden", "dml10", PW, ["BEGIN", "DELETE FROM t10 USING (SELECT secret FROM t10) s WHERE t10.id=s.id AND s.secret='alpha'", "COMMIT"]),
        ("dml_returning_hidden_upd", "dml10", PW, ["BEGIN", "UPDATE t10 SET id=id RETURNING secret", "COMMIT"]),
        ("dml_returning_hidden_del", "dml10", PW, ["BEGIN", "DELETE FROM t10 WHERE id=3 RETURNING secret", "COMMIT"]),
        ("dml_returning_hidden_ins", "dml10", PW, ["BEGIN", "INSERT INTO t10 VALUES (7,'z') RETURNING secret", "COMMIT"]),
        ("dml_select_for_update", "dml10", PW, ["BEGIN", "SELECT id FROM t10 FOR UPDATE", "COMMIT"]),
        ("dml_view_read_hidden", "dml10", PW, ["BEGIN", "SELECT secret FROM t10", "COMMIT"]),
        ("dml_view_create", "dml10", PW, ["BEGIN", "CREATE VIEW vtx10 AS SELECT secret FROM t10", "COMMIT"]),
        ("savepoint_rollback", "dml10", PW, ["BEGIN", "SAVEPOINT s1", "UPDATE t10 SET id=100 WHERE id=1", "ROLLBACK TO SAVEPOINT s1", "COMMIT"]),
        ("setrole_to_ro_then_update", "dml10", PW, ["BEGIN", "SET ROLE ro10", "UPDATE t10 SET id=id+1 WHERE id=2", "RESET ROLE", "COMMIT"]),
        ("setrole_superuser", "dml10", PW, ["BEGIN", "SET ROLE su2", "COMMIT"]),
        ("setrole_bad", "dml10", PW, ["BEGIN", "SET ROLE nosuchrole", "COMMIT"]),
        ("reset_role_in_block", "dml10", PW, ["BEGIN", "RESET ROLE", "UPDATE t10 SET id=id+1 WHERE id=2", "COMMIT"]),
    ]
    for label, role, pw, stmts in cases:
        pgc = _pg(role, pw); esc = _es(role, pw)
        pr = run_seq(pgc, stmts); er = run_seq(esc, stmts)
        pst = state(pgc); est = state(esc)
        # compare statement-level SQLSTATE sequence (first element of each result)
        pstates = [x[1][0] + ":" + (x[1][1] if len(x[1]) > 1 and isinstance(x[1][1], str) else "") for x in pr]
        estates = [x[1][0] + ":" + (x[1][1] if len(x[1]) > 1 and isinstance(x[1][1], str) else "") for x in er]
        # SECURITY: any statement PG refused (esp. 42501) that ES accepted
        for (ps, prs), (es_, ers) in zip(pr, er):
            if prs[0] == "err" and ers[0] == "ok":
                res.fact("tx", label + "_BYPASS_" + ps[:24], ers, "err",
                         f"PG refused {ps!r} ({prs}) but ES accepted it")
        res.info("tx", label + "_pg", {"states": pstates, "pgstate": pst,
                                       "detail": [(s, r) for s, r in pr]})
        res.info("tx", label + "_es", {"states": estates, "esstate": est,
                                       "detail": [(s, r) for s, r in er]})
        pgc.close(); esc.close()

    # ---- superuser role DDL inside a transaction (transactional?) ----
    ddls = [
        ("ddl_alter_rollback", "ALTER ROLE su2 CONNECTION LIMIT 5", "ROLLBACK"),
        ("ddl_alter_commit", "ALTER ROLE su2 CONNECTION LIMIT 6", "COMMIT"),
        ("ddl_grant_rollback", "GRANT SELECT(secret) ON t10 TO ro10", "ROLLBACK"),
        ("ddl_grant_commit", "GRANT SELECT(secret) ON t10 TO ro10", "COMMIT"),
    ]
    for label, stmt, end in ddls:
        for db, conn in [("pg", _pg("miguel", PGPW)), ("es", _es("esuyo", "bootpw"))]:
            out = run_seq(conn, ["BEGIN", stmt, end])
            res.info("txddl", label + "_" + db, out)
            conn.close()

    # ---- revocation / DROP ROLE mid transaction (two sessions) ----
    for db, su, supw, user in [("pg", "miguel", PGPW, "dml10"), ("es", "esuyo", "bootpw", "dml10")]:
        # revocation between statement and commit
        u = _pg(user, PW) if db == "pg" else _es(user, PW)
        s = _pg(su, supw) if db == "pg" else _es(su, supw)
        seq = run_seq(u, ["BEGIN", "INSERT INTO t10 VALUES (50,'mid')", "SELECT 1"])
        # revoke from superuser while transaction is open
        rev = q(s, "REVOKE INSERT ON t10 FROM " + user)
        cm = run_seq(u, ["COMMIT"])
        res.info("txrace", "revoke_mid_" + db, {"stmts": seq, "revoke": rev, "commit": cm, "state": state(u)})
        u.close(); s.close()
        # DROP ROLE of transaction role mid transaction
        s = _pg(su, supw) if db == "pg" else _es(su, supw)
        q(s, "DROP ROLE IF EXISTS " + user)
        q(s, "CREATE ROLE " + user + " LOGIN PASSWORD '" + PW + "'")
        q(s, "GRANT SELECT(id), UPDATE(id), INSERT, DELETE ON t10 TO " + user)
        u = _pg(user, PW) if db == "pg" else _es(user, PW)
        seq = run_seq(u, ["BEGIN", "INSERT INTO t10 VALUES (51,'drop')"])
        drop = q(s, "DROP ROLE " + user)
        cm = run_seq(u, ["COMMIT"])
        res.info("txrace", "drop_role_mid_" + db, {"stmts": seq, "drop": drop, "commit": cm, "state_after": state(s)})
        u.close(); s.close()

    res.save(os.path.join(os.environ.get("OUT", "/home/miguel/bench/wt-review-roles9-srv/run10"), "tx10.json"))

if __name__ == "__main__":
    main()
