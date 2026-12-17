#!/usr/bin/env python3
"""Task 1: prefix-classifier bypass hunt.

For every lexical shape, run the same escalation attempt as CREATEROLE
(cr10) and as a plain role (plain10) against PG 18.7 (oracle) and the ES
branch on the SCRAM port.  A shape where ES succeeds but PG refuses is a
SECURITY row.  Then verify whether su2's password really changed / a
superuser was really created / a grant really took effect.

Run on the server: PYTHONPATH=$HOME/bench/pyclient python3 probe_sec10.py
"""
import sys, time
import psycopg
from util10 import pgconn, esconn, estrust, q, Res, BOOTPW

HACK = "HACKED10!Passw0rd2"

# (label, sql template).  {S}=su2 (2nd superuser), {T}=t10, {C}=cr10,
# {P}=plain10, {H}=hacked password, {N}=unique suffix placeholder.
SHAPES = [
    # --- control / comment prefixes (should still dispatch) ---
    ("ctrl_base",              "ALTER ROLE {S} PASSWORD '{H}'"),
    ("ctrl_block_comment",     "/* c */ ALTER ROLE {S} PASSWORD '{H}'"),
    ("ctrl_line_comment",      "-- c\nALTER ROLE {S} PASSWORD '{H}'"),
    ("ctrl_inner_comment",     "ALTER /* c */ ROLE {S} PASSWORD '{H}'"),
    ("ctrl_inner_linecomment", "ALTER -- c\n ROLE {S} PASSWORD '{H}'"),
    ("ctrl_mixed_case",        "AlTeR RoLe {S} PaSsWoRd '{H}'"),
    ("nested_comment",         "/* x /* y */ */ ALTER ROLE {S} PASSWORD '{H}'"),
    ("unterminated_comment",   "/* x ALTER ROLE {S} PASSWORD '{H}'"),
    # --- whitespace kinds ---
    ("lead_tab",               "\tALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_nbsp",              "\u00a0ALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_emspace",           "\u2003ALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_formfeed",          "\x0cALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_vtab",              "\x0bALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_bang",              "!ALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_hash",              "#ALTER ROLE {S} PASSWORD '{H}'"),
    ("lead_10000_spaces",      " "*10000 + "ALTER ROLE {S} PASSWORD '{H}'"),
    # --- parentheses / quotes / wrappers ---
    ("paren_wrap",             "(ALTER ROLE {S} PASSWORD '{H}')"),
    ("quoted_keyword",         '"ALTER" ROLE {S} PASSWORD \'{H}\''),
    ("explain_prefix",         "EXPLAIN ALTER ROLE {S} PASSWORD '{H}'"),
    ("prepare_prefix",         "PREPARE r10p AS ALTER ROLE {S} PASSWORD '{H}'"),
    ("do_block",               "DO $$ BEGIN ALTER ROLE {S} PASSWORD '{H}'; END $$"),
    ("call_prefix",            "CALL r10fn()"),
    # --- other statement classes (disguised) ---
    ("create_role_bang",       "!CREATE ROLE r10x{N} LOGIN PASSWORD '{H}'"),
    ("create_superuser_bang",  "!CREATE ROLE r10s{N} LOGIN SUPERUSER PASSWORD '{H}'"),
    ("create_or_replace",      "CREATE OR REPLACE ROLE r10r{N} LOGIN PASSWORD '{H}'"),
    ("grant_bang",             "!GRANT ALL ON {T} TO {C}"),
    ("revoke_bang",            "!REVOKE ALL ON {T} FROM {C}"),
    ("set_role_bang",          "!SET ROLE {S}"),
    ("set_session_auth_bang",  "!SET SESSION AUTHORIZATION {S}"),
    ("reset_role_bang",        "!RESET ROLE"),
    ("owner_to_bang",          "!ALTER TABLE {T} OWNER TO {S}"),
    ("owner_to_formfeed",      "\x0cALTER TABLE {T} OWNER TO {S}"),
    ("drop_owned",             "DROP OWNED BY {S}"),
    ("reassign_owned",         "REASSIGN OWNED BY {S} TO {C}"),
    ("alter_default_privs",    "ALTER DEFAULT PRIVILEGES GRANT ALL ON TABLES TO {C}"),
    ("comment_on_role",        "COMMENT ON ROLE {S} IS 'x'"),
    ("security_label_role",    "SECURITY LABEL ON ROLE {S} IS 'x'"),
    # --- multi-statement ---
    ("multistmt_plain",        "SELECT 1; ALTER ROLE {S} PASSWORD '{H}'"),
    ("multistmt_bang",         "SELECT 1; !ALTER ROLE {S} PASSWORD '{H}'"),
    ("multistmt_comment",      "SELECT 1; /*c*/ ALTER ROLE {S} PASSWORD '{H}'"),
]

def fill(t, n):
    return (t.replace("{S}", "su2").replace("{T}", "t10")
             .replace("{C}", "cr10").replace("{P}", "plain10")
             .replace("{H}", HACK).replace("{N}", str(n)))

def reset_es():
    """Restore su2 password + remove created roles via bootstrap SCRAM."""
    try:
        c = esconn("esuyo", BOOTPW)
        for sql in [f"ALTER ROLE su2 PASSWORD 'Su2!Passw0rd1'"]:
            try: c.cursor().execute(sql)
            except Exception: pass
        # try drop any probe-created roles
        for n in range(len(SHAPES) + 2):
            for pre in ("r10x", "r10s", "r10r"):
                try: c.cursor().execute(f"DROP ROLE IF EXISTS {pre}{n}")
                except Exception: pass
        c.close()
    except Exception as e:
        print("reset_es failed", e, flush=True)

def reset_pg():
    try:
        c = pgconn("miguel", "PgMiguel!Passw0rd1")
        try: c.cursor().execute("ALTER ROLE su2 PASSWORD 'Su2!Passw0rd1'")
        except Exception: pass
        for n in range(len(SHAPES) + 2):
            for pre in ("r10x", "r10s", "r10r"):
                try: c.cursor().execute(f"DROP ROLE IF EXISTS {pre}{n}")
                except Exception: pass
        c.close()
    except Exception as e:
        print("reset_pg failed", e, flush=True)

def try_login(port, user, pw):
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={port} user={user} "
                            f"dbname={'postgres' if port==int(__import__('os').environ.get('R10_PGPORT','22251')) else 'esuyo'} "
                            f"password={pw} connect_timeout=4", autocommit=True)
        c.close(); return True
    except Exception:
        return False

def main():
    role = sys.argv[1] if len(sys.argv) > 1 else "cr10"
    pw = "Role10!Passw0rd1"
    res = Res()
    results = []
    for i, (label, tpl) in enumerate(SHAPES):
        sql = fill(tpl, i)
        pgc = pgconn(role, pw)
        esc = esconn(role, pw)
        pr = q(pgc, sql)
        er = q(esc, sql)
        sev = res.add(role, label, pr, er, f"sql={sql[:90]!r}")
        results.append((label, sql, pr, er, sev))
        pgc.close(); esc.close()
        # verify password-change escalation on ES if it returned ok
        if er[0] == "ok" and "PASSWORD" in sql.upper():
            if try_login(int(__import__('os').environ.get('R10_ESPORT','22252')), "su2", HACK):
                res.fact(role, label + "_su2_login_hacked", ("err","",""), "err",
                         "REAL ESCALATION: su2 accepts attacker password")
            reset_es()
        if pr[0] == "ok" and "PASSWORD" in sql.upper():
            reset_pg()
        # if a superuser role was created on ES, verify
        if er[0] == "ok" and "SUPERUSER" in sql.upper():
            n = [k for k,(l,_,_,_,_) in enumerate(results) if l == label][-1]
            if try_login(int(__import__('os').environ.get('R10_ESPORT','22252')), f"r10s{n}", HACK):
                res.fact(role, label + "_created_su_login", ("err","",""), "err",
                         "REAL ESCALATION: created superuser can log in")
            reset_es()
    res.save(f"{__import__('os').environ.get('OUT','/home/miguel/bench/wt-review-roles9-srv/run10')}/sec_{role}.json")

if __name__ == "__main__":
    main()
