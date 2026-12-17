#!/usr/bin/env python3
"""Round-11 F2: role/catalog DDL inside BEGIN..COMMIT, with staged rows.

Runs the same blocks against PG 18.7 (oracle) and ES (SCRAM PG port) and the
ES gateway.  For ES, the documented contract is publish-first + WARNING +
ROLLBACK recap (a divergence from PG is OK; SILENT loss/reordering is not).
Every case records: statement results, notices, and post-block state.
"""
import json, os, subprocess, sys
import psycopg

ES = 22352
PG = 22351
GW = 22355
PW = "Role10!Passw0rd1"
BOOT = "bootpw"
OUT = os.environ.get("OUT", os.path.expanduser("~/bench/wt-review-roles10-srv/run11"))
ROWS = []


def con(port, user="esuyo", pw=BOOT, db="esuyo"):
    dsn = f"host=127.0.0.1 port={port} user={user} dbname={db} connect_timeout=5"
    if pw:
        dsn += f" password={pw}"
    c = psycopg.connect(dsn, autocommit=True)
    c._r11_notices = []
    c.add_notice_handler(lambda diag: c._r11_notices.append(
        (diag.severity or "") + ": " + (diag.message_primary or "")))
    return c


def exec1(c, sql):
    """execute one statement; return (state, tag/err, notices-since-last)."""
    c._r11_notices.clear()
    try:
        cur = c.cursor()
        cur.execute(sql)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else None
        return ("ok", cur.statusmessage or "", list(c._r11_notices), rows)
    except psycopg.Error as e:
        return ("err", (e.sqlstate or "?????") + " " + str(e).splitlines()[0][:140],
                list(c._r11_notices), None)


def block(c, stmts):
    out = []
    for s in stmts:
        out.append((s,) + exec1(c, s))
    return out


def state(c, sql):
    r = exec1(c, sql)
    return r[3] if r[0] == "ok" else None


def add(group, label, engine, detail, severity="INFO"):
    ROWS.append(dict(group=group, label=label, engine=engine, severity=severity,
                     detail=str(detail)[:1500]))
    print(f"{severity:8} {group}/{label}/{engine} :: {str(detail)[:220]}", flush=True)


def notices_of(stmts, needle):
    return [n for s, st, tag, ns, rows in stmts for n in ns if needle in n]


def role_exists(c, name):
    return bool(state(c, f"SELECT 1 FROM pg_roles WHERE rolname='{name}'"))


def seq_exists(c, name):
    return bool(state(c, f"SELECT 1 FROM pg_class WHERE relname='{name}'"))


def table_owner(c, name):
    return state(c, f"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE relname='{name}'")


def run_engine(name, port, user, pw, db="esuyo"):
    c = con(port, user, pw, db)
    pre = []
    pre += [("DROP TABLE IF EXISTS f2t CASCADE",) + exec1(c, "DROP TABLE IF EXISTS f2t CASCADE")]
    pre += [("CREATE TABLE f2t(id int primary key, secret text)",) +
            exec1(c, "CREATE TABLE f2t(id int primary key, secret text)")]
    exec1(c, "INSERT INTO f2t VALUES (1,'alpha'),(2,'beta')")
    for r in ("f2role", "f2drop", "f2owner"):
        exec1(c, f"DROP ROLE IF EXISTS {r}")
    exec1(c, "ALTER TABLE f2t OWNER TO " + user)

    # ---- 1 create role in block, staged row BEFORE ddl, rollback ----
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (10,'before')",
                   "CREATE ROLE f2role LOGIN PASSWORD 'F2!Passw0rd1'", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    recap = notices_of(st, "remain applied")
    before_row = state(c, "SELECT secret FROM f2t WHERE id=10")
    add("create_role", "rollback", name,
        dict(warn=warns, recap=recap, role=role_exists(c, "f2role"), before_row=before_row),
        "OK" if ((name == "pg" and not before_row and not role_exists(c, "f2role")) or
                 (name != "pg" and before_row and warns and recap and role_exists(c, "f2role")))
        else "FAIL")

    # ---- 2 alter role in block, staged row AFTER ddl, rollback ----
    st = block(c, ["BEGIN", "ALTER ROLE f2role CONNECTION LIMIT 5",
                   "INSERT INTO f2t VALUES (11,'after')", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    recap = notices_of(st, "remain applied")
    after_row = state(c, "SELECT secret FROM f2t WHERE id=11")
    lim = state(c, "SELECT rolconnlimit FROM pg_roles WHERE rolname='f2role'")
    add("alter_role", "rollback", name,
        dict(warn=warns, recap=recap, connlimit=lim, after_row=after_row),
        "OK" if (not after_row and ((name == "pg") or (warns and recap))) else "FAIL")

    # ---- 3 drop role in block, rollback ----
    exec1(c, "CREATE ROLE f2drop LOGIN PASSWORD 'F2!Passw0rd1'")
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (12,'bd')",
                   "DROP ROLE f2drop", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    recap = notices_of(st, "remain applied")
    add("drop_role", "rollback", name,
        dict(warn=warns, recap=recap, role_gone=not role_exists(c, "f2drop")),
        "OK" if ((name == "pg") or (warns and recap)) else "FAIL")

    # ---- 4 grant in block, rollback ----
    exec1(c, "REVOKE SELECT(secret) ON f2t FROM ro10")
    ro = con(port, "ro10", PW, db)
    before = exec1(ro, "SELECT secret FROM f2t")
    ro.close()
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (13,'bg')",
                   "GRANT SELECT(secret) ON f2t TO ro10", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    recap = notices_of(st, "remain applied")
    ro = con(port, "ro10", PW, db)
    after = exec1(ro, "SELECT secret FROM f2t")
    ro.close()
    add("grant", "rollback", name,
        dict(warn=warns, recap=recap, before=before[0:2], after=after[0:2]),
        "OK" if ((name == "pg") or (warns and recap)) else "FAIL")

    # ---- 5 revoke in block, rollback ----
    exec1(c, "GRANT SELECT(secret) ON f2t TO ro10")
    st = block(c, ["BEGIN", "REVOKE SELECT(secret) ON f2t FROM ro10", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    ro = con(port, "ro10", PW, db)
    after = exec1(ro, "SELECT secret FROM f2t")
    ro.close()
    add("revoke", "rollback", name,
        dict(warn=warns, after=after[0:2]),
        "OK" if ((name == "pg") or warns) else "FAIL")

    # ---- 6 ALTER TABLE OWNER TO in block, rollback ----
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (14,'bo')",
                   "ALTER TABLE f2t OWNER TO f2role", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    recap = notices_of(st, "remain applied")
    add("owner_to", "rollback", name,
        dict(warn=warns, recap=recap, owner=table_owner(c, "f2t")),
        "OK" if ((name == "pg") or (warns and recap)) else "FAIL")
    exec1(c, "ALTER TABLE f2t OWNER TO " + user)

    # ---- 7 sequence in block, rollback ----
    exec1(c, "DROP SEQUENCE IF EXISTS f2seq")
    st = block(c, ["BEGIN", "CREATE SEQUENCE f2seq", "ROLLBACK"])
    warns = notices_of(st, "not covered")
    add("sequence", "rollback", name,
        dict(warn=warns, seq=seq_exists(c, "f2seq")),
        "OK" if ((name == "pg") or warns) else "FAIL")

    # ---- 8 ALTER DEFAULT PRIVILEGES in block, rollback ----
    st = block(c, ["BEGIN", "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO ro10",
                   "ROLLBACK"])
    warns = notices_of(st, "not covered")
    add("default_privs", "rollback", name, dict(warn=warns),
        "OK" if ((name == "pg") or warns) else "FAIL")

    # ---- 9 COMMIT case ----
    exec1(c, "DROP ROLE IF EXISTS f2commit")
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (15,'c')",
                   "CREATE ROLE f2commit LOGIN PASSWORD 'F2!Passw0rd1'", "COMMIT"])
    add("create_role", "commit", name,
        dict(warn=notices_of(st, "not covered"), role=role_exists(c, "f2commit"),
             row=state(c, "SELECT secret FROM f2t WHERE id=15")), "INFO")

    # ---- 10 failed statement in block, rollback ----
    exec1(c, "DROP ROLE IF EXISTS f2failed")
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (16,'f')",
                   "CREATE ROLE f2failed LOGIN PASSWORD 'F2!Passw0rd1'",
                   "SELECT * FROM no_such_table_xyz", "ROLLBACK"])
    recap = notices_of(st, "remain applied")
    add("failed_stmt", "rollback", name,
        dict(recap=recap, role=role_exists(c, "f2failed"),
             row=state(c, "SELECT secret FROM f2t WHERE id=16")),
        "OK" if ((name == "pg") or recap) else "FAIL")

    # ---- 11 savepoint in block ----
    exec1(c, "DROP ROLE IF EXISTS f2sp")
    st = block(c, ["BEGIN", "INSERT INTO f2t VALUES (17,'sp1')",
                   "SAVEPOINT s1",
                   "CREATE ROLE f2sp LOGIN PASSWORD 'F2!Passw0rd1'",
                   "ROLLBACK TO SAVEPOINT s1",
                   "INSERT INTO f2t VALUES (18,'sp2')", "COMMIT"])
    add("savepoint", "rollback_to", name,
        dict(warn=notices_of(st, "not covered"), recap=notices_of(st, "remain applied"),
             role=role_exists(c, "f2sp"),
             row17=state(c, "SELECT secret FROM f2t WHERE id=17"),
             row18=state(c, "SELECT secret FROM f2t WHERE id=18")), "INFO")
    c.close()


def run_gateway():
    # read-only gateway role must not smuggle role DDL through a block
    c = con(GW, "gwro", PW)
    st = block(c, ["BEGIN", "INSERT INTO t10 VALUES (1,'a')",
                   "CREATE ROLE gwsmuggle LOGIN PASSWORD 'F2!Passw0rd1'", "ROLLBACK"])
    res = [(s, stt, tag) for s, stt, tag, ns, r in st]
    create_ddl = [x for x in res if "CREATE ROLE" in x[0]]
    add("gateway_ro", "create_role_block", "gw", res,
        "OK" if create_ddl and all(x[1] == "err" for x in create_ddl) else "FAIL")
    c.close()
    # superuser through gateway: WARNING / recap must surface
    c = con(GW, "esuyo", BOOT)
    gwrole = "gwf2" + str(os.getpid())
    st = block(c, ["BEGIN", "INSERT INTO t10 VALUES (9002,'b')",
                   f"CREATE ROLE {gwrole} LOGIN PASSWORD 'F2!Passw0rd1'", "ROLLBACK"])
    add("gateway_super", "create_role_block", "gw",
        dict(warn=notices_of(st, "not covered"), recap=notices_of(st, "remain applied"),
             results=[(s, tag) for s, stt, tag, ns, r in st]),
        "OK" if notices_of(st, "not covered") and notices_of(st, "remain applied") else "FAIL")
    c.close()


def main():
    run_engine("pg", PG, "miguel", "PgMiguel!Passw0rd1", "postgres")
    run_engine("es", ES, "esuyo", BOOT, "esuyo")
    run_gateway()
    with open(os.path.join(OUT, "f2_11.json"), "w") as f:
        json.dump(ROWS, f, indent=1, default=str)
    from collections import Counter
    print("SUMMARY", dict(Counter(r["severity"] for r in ROWS)), "N=", len(ROWS), flush=True)


if __name__ == "__main__":
    main()
