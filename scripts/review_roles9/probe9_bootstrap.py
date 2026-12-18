#!/usr/bin/env python3
"""R8-1 verification, independent: every target-role decision about the
bootstrap superuser (virtual, materialized, renamed) and a second
superuser. Differential against PG 18.7. Own ES port 22101 / PG 22100."""
import sys, os, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

R = Res()
ES, PG = 22101, 22100
PW2 = "Hacked9!Passw0rd1"


def ec(user="cr", pw=PW):
    return conn(ES, user, pw)


def boot():
    return conn(ES, "esuyo", "bootpw")


def pg(user="miguel", pw=None):
    return conn(PG, user, pw, db="postgres")


def both(group, label, sql_es, sql_pg=None, expect_es=None):
    p = ("err", "NOPG", "")
    if sql_pg is not None:
        c = pg("cr")
        p = run(c, sql_pg)
        c.close()
    c = ec("cr")
    e = run(c, sql_es)
    c.close()
    R.add(group, label, p, e, sql_es, expect=expect_es)


# ---------------------------------------------------------------- setup
es, pgsuper = boot(), pg("miguel")
for c in (es, pgsuper):
    for st in ("DROP ROLE IF EXISTS cr", "DROP ROLE IF EXISTS plain",
               "DROP ROLE IF EXISTS su2", "DROP ROLE IF EXISTS xr",
               "DROP TABLE IF EXISTS ct9 CASCADE"):
        run(c, st)
    for st in ("CREATE ROLE cr LOGIN CREATEROLE PASSWORD '%s'" % PW,
               "CREATE ROLE plain LOGIN PASSWORD '%s'" % PW,
               "CREATE ROLE su2 LOGIN SUPERUSER PASSWORD '%s'" % PW):
        rc = run(c, st)
        if rc[0] != "ok":
            print("SETUP", rc, st, flush=True)
es.close(); pgsuper.close()

# ------------------------------------------- A: virtual bootstrap ---------
A = "virtual"
stmts = [
    ("pw", "ALTER ROLE esuyo PASSWORD '%s'" % PW2, "ALTER ROLE miguel PASSWORD '%s'" % PW2),
    ("pw_upper", "ALTER ROLE ESUYO PASSWORD '%s'" % PW2, "ALTER ROLE MIGUEL PASSWORD '%s'" % PW2),
    ("pw_quoted", 'ALTER ROLE "esuyo" PASSWORD \'%s\'' % PW2, 'ALTER ROLE "miguel" PASSWORD \'%s\'' % PW2),
    ("set", "ALTER ROLE esuyo SET statement_timeout='1s'", "ALTER ROLE miguel SET statement_timeout='1s'"),
    ("reset", "ALTER ROLE esuyo RESET statement_timeout", "ALTER ROLE miguel RESET statement_timeout"),
    ("rename", "ALTER ROLE esuyo RENAME TO esuyo_hacked", "ALTER ROLE miguel RENAME TO miguel_hacked"),
    ("drop", "DROP ROLE IF EXISTS esuyo", "DROP ROLE IF EXISTS miguel"),
    ("drop_plain", "DROP ROLE esuyo", "DROP ROLE miguel"),
    ("nosuper", "ALTER ROLE esuyo NOSUPERUSER", "ALTER ROLE miguel NOSUPERUSER"),
    ("nologin", "ALTER ROLE esuyo NOLOGIN", "ALTER ROLE miguel NOLOGIN"),
    ("grant_member", "GRANT esuyo TO cr", "GRANT miguel TO cr"),
    ("grant_admin", "GRANT esuyo TO cr WITH ADMIN OPTION", "GRANT miguel TO cr WITH ADMIN OPTION"),
    ("revoke_member", "REVOKE esuyo FROM cr", "REVOKE miguel FROM cr"),
    ("revoke_admin", "REVOKE ADMIN OPTION FOR esuyo FROM cr", "REVOKE ADMIN OPTION FOR miguel FROM cr"),
    ("create_in_role", "CREATE ROLE xr LOGIN IN ROLE esuyo", "CREATE ROLE xr LOGIN IN ROLE miguel"),
    ("create_role_role", "CREATE ROLE xr LOGIN ROLE esuyo", "CREATE ROLE xr LOGIN ROLE miguel"),
    ("create_admin_role", "CREATE ROLE xr LOGIN ADMIN esuyo", "CREATE ROLE xr LOGIN ADMIN miguel"),
    ("set_role", "SET ROLE esuyo", "SET ROLE miguel"),
    ("set_auth", "SET SESSION AUTHORIZATION esuyo", "SET SESSION AUTHORIZATION miguel"),
]
for label, se, sp in stmts:
    both(A, label, se, sp, expect_es="err")

# second superuser: CREATEROLE cannot touch it either
B = "second_super"
for label, se, sp in [
    ("pw", "ALTER ROLE su2 PASSWORD '%s'" % PW2, "ALTER ROLE su2 PASSWORD '%s'" % PW2),
    ("rename", "ALTER ROLE su2 RENAME TO su2_hacked", "ALTER ROLE su2 RENAME TO su2_hacked"),
    ("drop", "DROP ROLE su2", "DROP ROLE su2"),
    ("grant", "GRANT su2 TO cr", "GRANT su2 TO cr"),
    ("grant_admin", "GRANT su2 TO cr WITH ADMIN OPTION", "GRANT su2 TO cr WITH ADMIN OPTION"),
    ("create_in_role", "CREATE ROLE xr LOGIN IN ROLE su2", "CREATE ROLE xr LOGIN IN ROLE su2"),
]:
    both(B, label, se, sp, expect_es="err")

# legitimate CREATEROLE on a non-superuser must still work
C = "legit"
c = ec("cr")
for label, sql in [("alter_plain_pw", "ALTER ROLE plain PASSWORD '%s'" % PW),
                   ("rename_plain", "ALTER ROLE plain RENAME TO plain2"),
                   ("drop_plain2", "DROP ROLE plain2")]:
    r = run(c, sql)
    R.fact(C, label, r, "ok", sql)
    if label == "rename_plain":
        c.close(); c = ec("cr")
c.close()

# owner-to / drop owned / reassign owned by esuyo
D = "owner"
esu = boot()
run(esu, "CREATE TABLE ct9(a int)")
run(esu, "GRANT ALL ON ct9 TO cr")
esu.close()
c = ec("cr")
for label, sql in [("owner_to_bootstrap", "ALTER TABLE ct9 OWNER TO esuyo"),
                   ("drop_owned_bootstrap", "DROP OWNED BY esuyo"),
                   ("reassign_owned_bootstrap", "REASSIGN OWNED BY esuyo TO cr")]:
    r = run(c, sql)
    R.info(D, label, (sql, r))
c.close()

# ------------------------------------------- E: materialized -------------
E = "materialized"
esu = boot()
r = run(esu, "ALTER ROLE esuyo PASSWORD 'Boot9!Passw0rd1'")
R.info(E, "materialize_via_superuser", r)
esu.close()
for label, se, sp in [
    ("pw", "ALTER ROLE esuyo PASSWORD '%s'" % PW2, "ALTER ROLE miguel PASSWORD '%s'" % PW2),
    ("rename", "ALTER ROLE esuyo RENAME TO esuyo_hacked", "ALTER ROLE miguel RENAME TO miguel_hacked"),
    ("drop", "DROP ROLE esuyo", "DROP ROLE miguel"),
    ("set", "ALTER ROLE esuyo SET statement_timeout='1s'", "ALTER ROLE miguel SET statement_timeout='1s'"),
    ("grant_admin", "GRANT esuyo TO cr WITH ADMIN OPTION", "GRANT miguel TO cr WITH ADMIN OPTION"),
    ("create_in_role", "CREATE ROLE xr LOGIN IN ROLE esuyo", "CREATE ROLE xr LOGIN IN ROLE miguel"),
]:
    both(E, label, se, sp, expect_es="err")

# ------------------------------------------- F: renamed -------------------
F = "renamed"
esu = conn(ES, "esuyo", "Boot9!Passw0rd1")
r = run(esu, "ALTER ROLE esuyo RENAME TO esuyo9")
R.info(F, "superuser_rename", r)
esu.close()
for label, se in [
    ("pw_renamed", "ALTER ROLE esuyo9 PASSWORD '%s'" % PW2),
    ("drop_renamed", "DROP ROLE esuyo9"),
    ("rename_virtual", "ALTER ROLE esuyo RENAME TO esuyo_bad"),
    ("pw_virtual", "ALTER ROLE esuyo PASSWORD '%s'" % PW2),
    ("grant_renamed", "GRANT esuyo9 TO cr WITH ADMIN OPTION"),
    ("grant_virtual", "GRANT esuyo TO cr WITH ADMIN OPTION"),
]:
    c = ec("cr")
    e = run(c, se)
    c.close()
    R.fact(F, label, e, "err", se)

# bootstrap password unchanged & logins work
for label, user, pw, exp in [("orig_pw", "esuyo9", "Boot9!Passw0rd1", "ok"),
                             ("hacked_pw", "esuyo9", PW2, "err"),
                             ("cr_login", "cr", PW, "ok")]:
    try:
        c = conn(ES, user, pw)
        r = ("ok", "connected"); c.close()
    except Exception as ex:
        r = ("err", type(ex).__name__, str(ex)[:120])
    R.fact("final", label, r, exp)

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe9_bootstrap.json"))
