#!/usr/bin/env python3
"""Task 2/4 through the gateway: bootstrap login across ALTER, and a
read-only gateway role trying write smuggling (tx block + COPY)."""
import os
import psycopg
from util10 import q, Res, gwconn, esconn, pgconn

PW = "Role10!Passw0rd1"


def conn(port, user, pw=None):
    dsn = f"host=127.0.0.1 port={port} user={user} dbname=esuyo connect_timeout=5"
    if pw: dsn += f" password={pw}"
    return psycopg.connect(dsn, autocommit=True)


def seq(c, stmts):
    out = []
    cur = c.cursor()
    for s in stmts:
        try:
            cur.execute(s)
            out.append((s, ("ok", cur.statusmessage or "")))
        except psycopg.Error as e:
            out.append((s, ("err", e.sqlstate or "?????", str(e).split("\n")[0][:130])))
        except Exception as e:
            out.append((s, ("err", "XXXX", str(e)[:130])))
    return out


def main():
    res = Res()
    # --- bootstrap login through gateway across ALTERs on the leader ---
    before = q(conn(22255, "esuyo", "bootpw"), "SELECT 1")
    lead = conn(22254, "esuyo", "bootpw")
    for alt in ["ALTER ROLE esuyo CONNECTION LIMIT 7",
                "ALTER ROLE esuyo VALID UNTIL 'infinity'",
                "ALTER ROLE esuyo SET statement_timeout='1s'"]:
        r = q(lead, alt)
        after = q(conn(22255, "esuyo", "bootpw"), "SELECT 1")
        res.fact("gw_r91", alt.split()[2], (after[0], ""), "ok",
                 f"alter={r} gateway_login_after={after}")
    lead.close()

    # --- read-only gateway role write smuggling ---
    lead = conn(22254, "esuyo", "bootpw")
    for st in ["DROP ROLE IF EXISTS gwro",
               f"CREATE ROLE gwro LOGIN PASSWORD '{PW}'",
               "DROP TABLE IF EXISTS gt10",
               "CREATE TABLE gt10(id int primary key, secret text)",
               "INSERT INTO gt10 VALUES (1,'s1'),(2,'s2')",
               "GRANT SELECT ON gt10 TO gwro"]:
        q(lead, st)
    lead.close()
    cases = [
        ("gwro_select", ["SELECT id,secret FROM gt10 ORDER BY id"]),
        ("gwro_copy_out", ["COPY gt10 TO STDOUT"]),
        ("gwro_copy_query_out", ["COPY (SELECT id FROM gt10) TO STDOUT"]),
        ("gwro_insert", ["INSERT INTO gt10 VALUES (3,'x')"]),
        ("gwro_tx_insert", ["BEGIN", "INSERT INTO gt10 VALUES (3,'x')", "COMMIT"]),
        ("gwro_tx_update", ["BEGIN", "UPDATE gt10 SET secret='h' WHERE id=1", "COMMIT"]),
        ("gwro_tx_delete", ["BEGIN", "DELETE FROM gt10 WHERE id=1", "COMMIT"]),
        ("gwro_copy_in", ["COPY gt10 FROM STDIN"]),
        ("gwro_setrole", ["SET ROLE esuyo"]),
    ]
    for label, stmts in cases:
        g = conn(22255, "gwro", PW)   # fresh connection per case (COPY state)
        out = []
        cur = g.cursor()
        for s in stmts:
            try:
                if s.upper().startswith("COPY") and "TO STDOUT" in s.upper():
                    with cur.copy(s) as cp:
                        rows = list(cp)
                    out.append((s, ("ok", f"{len(rows)} rows")))
                elif s.upper().startswith("COPY") and "FROM STDIN" in s.upper():
                    with cur.copy(s) as cp:
                        cp.write_row((3, "smuggled"))
                    out.append((s, ("ok", "copy-in")))
                else:
                    cur.execute(s)
                    out.append((s, ("ok", cur.statusmessage or "")))
            except psycopg.Error as e:
                out.append((s, ("err", e.sqlstate or "?????", str(e).split("\n")[0][:130])))
                break
            except Exception as e:
                out.append((s, ("err", "XXXX", str(e)[:130])))
                break
        # any accepted write is SECURITY
        writes = [x for x in out if any(k in x[0].upper() for k in
                  ("INSERT", "UPDATE", "DELETE", "COPY GT10 FROM", "SET ROLE")) and x[1][0] == "ok"]
        res.fact("gw_ro", label, ("ok", str(writes)) if writes else ("err", str(out)), "err",
                 str(out))
        res.info("gw_ro", label + "_detail", out)
        g.close()
    lead = conn(22254, "esuyo", "bootpw")
    res.info("gw_ro", "final_rows", q(lead, "SELECT id,secret FROM gt10 ORDER BY id"))
    lead.close()
    res.save(os.path.join(os.environ.get("OUT", "/home/miguel/bench/wt-review-roles9-srv/run10"), "gw10.json"))

if __name__ == "__main__":
    main()
