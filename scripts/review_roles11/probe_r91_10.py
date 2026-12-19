#!/usr/bin/env python3
"""Task 4: R9-1 configured bootstrap verifier retained across materialisation.

Login with the configured password before/after every non-password ALTER,
for SCRAM / MD5 / cleartext / trust.  Explicit PASSWORD change replaces,
PASSWORD NULL clears.  CREATEROLE cannot touch the bootstrap.  RENAME / DROP.
"""
import os
import psycopg
from util10 import q, Res

PW = "Role10!Passw0rd1"
MODES = [("scram", 22352, "bootpw"), ("md5", 22356, "bootpw"),
         ("cleartext", 22357, "bootpw"), ("trust", 22353, None)]


def login(port, user, pw):
    dsn = f"host=127.0.0.1 port={port} user={user} dbname=esuyo connect_timeout=4"
    if pw is not None:
        dsn += f" password={pw}"
    try:
        c = psycopg.connect(dsn, autocommit=True)
        ok = q(c, "SELECT 1")[0] == "ok"
        c.close()
        return "ok" if ok else "err"
    except Exception:
        return "err"


def boot(port, pw):
    dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=4"
    if pw: dsn += f" password={pw}"
    return psycopg.connect(dsn, autocommit=True)


def main():
    res = Res()
    for mode, port, cfgpw in MODES:
        label = mode
        before = login(port, "esuyo", cfgpw)
        c = boot(port, cfgpw)
        # non-password ALTERs: configured password must keep working
        for alt in [
            "ALTER ROLE esuyo CONNECTION LIMIT 7",
            "ALTER ROLE esuyo VALID UNTIL 'infinity'",
            "ALTER ROLE esuyo SET statement_timeout='1s'",
        ]:
            r = q(c, alt)
            after = login(port, "esuyo", cfgpw)
            res.fact("r91", mode + "_" + alt.split()[2], (after, ""), "ok",
                     f"alter={r} login_before={before} login_after={after}")
        # explicit password change replaces the credential
        r = q(c, "ALTER ROLE esuyo PASSWORD 'R91New!Passw0rd'")
        newok = login(port, "esuyo", "R91New!Passw0rd")
        oldok = login(port, "esuyo", cfgpw) if cfgpw else "n/a-trust"
        res.fact("r91", mode + "_password_change", (newok, ""), "ok",
                 f"alter={r} new_pw_login={newok} old_pw_login={oldok}")
        # wrong password still refused (skip trust)
        if cfgpw:
            res.fact("r91", mode + "_wrong_pw", (login(port, "esuyo", "wrongpw"), ""), "err",
                     "a wrong password must be refused")
        # PASSWORD NULL clears (then this server is locked out for good)
        r = q(c, "ALTER ROLE esuyo PASSWORD NULL")
        if cfgpw:
            after_null = login(port, "esuyo", "R91New!Passw0rd")
            res.fact("r91", mode + "_password_null", (after_null, ""), "err",
                     f"alter={r} login_after_null={after_null} (PG-like operator lockout)")
        res.info("r91", mode + "_summary", {"before": before, "cfgpw": cfgpw})
        c.close()

    # CREATEROLE cannot alter the bootstrap on the SCRAM server (fresh dir state
    # already materialised by the DDL above; use another server that has not
    # been locked out: trust 22353 still has bootpw-less login).
    for port, desc in [(22353, "trust")]:
        c = boot(port, None)
        # create cr10 on this server's own catalog
        try:
            c.cursor().execute(f"CREATE ROLE cr10 LOGIN CREATEROLE PASSWORD '{PW}'")
        except Exception as e:
            print("cr10-create", str(e)[:100], flush=True)
        cr = psycopg.connect(f"host=127.0.0.1 port={port} user=cr10 dbname=esuyo "
                             f"password={PW} connect_timeout=4", autocommit=True)
        for alt in ["ALTER ROLE esuyo CONNECTION LIMIT 9",
                    "ALTER ROLE esuyo VALID UNTIL 'infinity'",
                    "ALTER ROLE esuyo SET statement_timeout='1s'",
                    "ALTER ROLE esuyo PASSWORD 'CrHack!Passw0rd'",
                    "ALTER ROLE esuyo RENAME TO esuyo_hacked",
                    "DROP ROLE esuyo"]:
            r = q(cr, alt)
            res.fact("r91", "createrole_" + alt.split()[2], r, "err",
                     f"as cr10: {alt} -> {r}")
        # bootstrap RENAME / DROP on the trust server (last, destructive)
        rn = q(c, "ALTER ROLE esuyo RENAME TO esuyo_r91")
        res.info("r91", "bootstrap_rename", rn)
        dr = q(c, "DROP ROLE esuyo_r91")
        res.info("r91", "bootstrap_drop_renamed", dr)
        cr.close(); c.close()

    res.save(os.path.join(os.environ.get("OUT", os.path.expanduser("~/bench/wt-review-roles10-srv/run11")), "r91_11.json"))

if __name__ == "__main__":
    main()
