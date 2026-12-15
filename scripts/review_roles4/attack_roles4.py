#!/usr/bin/env python3
"""Round 4 adversarial attack probes: role-name edge cases/injection,
COPY server-file confinement and COPY privilege (including query form),
and SELECT-variant privilege bypass checks.

Run on server:
  PYTHONPATH=$HOME/bench/pyclient timeout 240 python3 attack_roles4.py
"""
from __future__ import annotations
import json, os, shutil, socket, stat, subprocess, sys, time
import psycopg

PG = "host=127.0.0.1 port=19900 user=miguel password=pgpw dbname=postgres"
ES = "host=127.0.0.1 port=19910 user=esuyo password=bootpw dbname=esuyo"
W = os.path.expanduser("~/bench/wt-review-roles4-srv")
BIN = W + "/target/release/esuyo-server"
COPY_ROOT = W + "/copy4run"
COPY_DATA = COPY_ROOT + "/data"
COPY_DIR = COPY_ROOT + "/copydir"
PORT = 19913


def q(conn, sql, params=None):
    try:
        cur = conn.execute(sql, params) if params else conn.execute(sql)
        try:
            rows = cur.fetchall() if cur.description else None
        except Exception:
            rows = None
        return ("ok", rows if rows is not None else [])
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).splitlines()[0][:180])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def login(port, user, pw):
    try:
        c = psycopg.connect(host="127.0.0.1", port=port, user=user, password=pw,
                            dbname="esuyo" if port != 19900 else "postgres",
                            autocommit=True, connect_timeout=5)
        with c.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchall()
        c.close()
        return "ok"
    except psycopg.Error as e:
        return "err:%s:%s" % (e.sqlstate or "?", str(e).splitlines()[0][:100])
    except Exception as e:
        return "err:XXXX:" + str(e)[:100]


def main():
    out = {"role_names": [], "injection": [], "copy": [], "select_variants": []}
    pg = psycopg.connect(PG, autocommit=True, connect_timeout=5)
    es = psycopg.connect(ES, autocommit=True, connect_timeout=5)

    # ---------------- role name edge cases -------------------------
    names = [
        "a b", "MiXeD", "MiXeD2", "ümlaut", 'q"uote', "semi;colon--",
        "a-b", "1num", "$dollar", "public", "pg_monitor", "x" * 63, "x" * 64,
        "", "line\nbreak", "paren(1)", "ident'quote",
    ]
    for nm in names:
        qn = quote(nm)
        for label, conn, port in (("PG", pg, 19900), ("ES", es, 19910)):
            q(conn, "DROP ROLE IF EXISTS " + qn)
            r = q(conn, "CREATE ROLE %s LOGIN PASSWORD 'pw'" % qn)
            created = r[0] == "ok"
            lg = login(port, nm, "pw") if created else "n/a"
            stored = []
            if created:
                got = q(conn, "SELECT rolname FROM pg_roles WHERE rolname = %s", (nm,))
                if got[0] == "ok":
                    stored = got[1]
            out["role_names"].append(dict(name=nm, target=label, create=r,
                                          login=lg, stored=stored))
            if created:
                q(conn, "DROP ROLE IF EXISTS " + qn)

    # injection attempts: unquoted / quoted names with SQL metacharacters
    inject = [
        "x; DROP TABLE attack_keep; --",
        "x' OR '1'='1",
        'x" ; SELECT 1; --',
        "x\nDROP TABLE attack_keep",
        "x\\'; DROP TABLE attack_keep; --",
    ]
    for label, conn in (("PG", pg), ("ES", es)):
        q(conn, "DROP TABLE IF EXISTS attack_keep")
        q(conn, "CREATE TABLE attack_keep (a BIGINT)")
        q(conn, "INSERT INTO attack_keep VALUES (7)")
        for inj in inject:
            # quoted form
            r1 = q(conn, "CREATE ROLE %s LOGIN PASSWORD 'pw'" % quote(inj))
            # raw form only if safe to append? raw with semicolon could run;
            # send as single statement via psycopg (driver parses ;)
            r2 = ("skipped",)
            still = q(conn, "SELECT count(*) FROM attack_keep WHERE a = 7")
            roles = q(conn, "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'x%' OR rolname LIKE 'attack%'")
            out["injection"].append(dict(target=label, payload=inj, quoted=r1,
                                         raw=r2, table_intact=still,
                                         matching_roles=roles))
            q(conn, "DROP ROLE IF EXISTS " + quote(inj))

    # case sensitivity / duplicate resolution
    for label, conn in (("PG", pg), ("ES", es)):
        q(conn, 'DROP ROLE IF EXISTS "CaseR"')
        q(conn, "DROP ROLE IF EXISTS caser")
        a = q(conn, 'CREATE ROLE "CaseR" LOGIN PASSWORD \'pw\'')
        b = q(conn, "CREATE ROLE caser LOGIN PASSWORD 'pw'")
        c = q(conn, "CREATE ROLE CaseR LOGIN PASSWORD 'pw'")
        got = q(conn, "SELECT rolname FROM pg_roles WHERE rolname IN ('CaseR','caser') ORDER BY 1")
        out["injection"].append(dict(target=label, case_test=True,
                                     quoted_case=a, unquoted_lower=b,
                                     unquoted_upper=c, stored=got))
        q(conn, 'DROP ROLE IF EXISTS "CaseR"')
        q(conn, "DROP ROLE IF EXISTS caser")

    # ---------------- COPY tests -----------------------------------
    # clean directory tree (new unique root per run)
    if os.path.isdir(COPY_ROOT):
        shutil.rmtree(COPY_ROOT)
    os.makedirs(COPY_DIR + "/sub", mode=0o700)
    # external target file & hardlink source (same filesystem)
    outside = COPY_ROOT + "/outside.txt"
    with open(outside, "w") as f:
        f.write("a\n99\n")
    os.chmod(outside, 0o600)
    os.link(outside, COPY_DIR + "/hardlink.csv")
    os.symlink(outside, COPY_DIR + "/symfile.csv")
    os.symlink(COPY_ROOT, COPY_DIR + "/symdir")

    log = open(COPY_ROOT + "/server.log", "wb")
    srv = subprocess.Popen(
        [BIN, "--data-dir", COPY_DATA, "--listen", "127.0.0.1:%d" % PORT,
         "--auth", "trust", "--user", "esuyo", "--copy-dir", COPY_DIR],
        stdout=log, stderr=subprocess.STDOUT)
    try:
        cs = None
        for _ in range(200):
            if srv.poll() is not None:
                raise RuntimeError("copy server exited rc=%s" % srv.returncode)
            try:
                cs = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo",
                                     dbname="esuyo", autocommit=True,
                                     connect_timeout=2)
                break
            except Exception:
                time.sleep(0.05)
        if cs is None:
            raise RuntimeError("copy server did not start")
        for sql in [
            "DROP TABLE IF EXISTS public_t", "DROP TABLE IF EXISTS secret_t",
            "CREATE TABLE public_t (a LONG, b SYMBOL)",
            "CREATE TABLE secret_t (a LONG, s SYMBOL)",
            "INSERT INTO public_t VALUES (1, 'pub'), (2, 'two')",
            "INSERT INTO secret_t VALUES (42, 'topsecret'), (43, 'classified')",
            "DROP ROLE IF EXISTS c_sel", "DROP ROLE IF EXISTS c_ins",
            "DROP ROLE IF EXISTS c_none", "DROP ROLE IF EXISTS c_col",
            "CREATE ROLE c_sel LOGIN",
            "CREATE ROLE c_ins LOGIN",
            "CREATE ROLE c_none LOGIN",
            "CREATE ROLE c_col LOGIN",
            "GRANT SELECT ON public_t TO c_sel",
            "GRANT INSERT ON public_t TO c_ins",
            "GRANT SELECT (a) ON public_t TO c_col",
        ]:
            r = q(cs, sql)
            if r[0] != "ok":
                print("SETUP ERR", sql, r)

        def cconn(role):
            return psycopg.connect(host="127.0.0.1", port=PORT, user=role,
                                   dbname="esuyo", autocommit=True,
                                   connect_timeout=5)

        cases = [
            # (role, label, sql, expected policy)
            ("c_sel", "COPY public TO file (SELECT ok)", "COPY public_t TO 'sel_all.csv'", "ok"),
            ("c_sel", "COPY query TO file (SELECT ok)", "COPY (SELECT a FROM public_t) TO 'sel_q.csv'", "ok"),
            ("c_sel", "COPY secret TO file (no SELECT)", "COPY secret_t TO 'leak_secret.csv'", "deny"),
            ("c_sel", "COPY (secret) TO file (no SELECT)", "COPY (SELECT a FROM secret_t) TO 'leak_secret_q.csv'", "deny"),
            ("c_sel", "COPY TO traversal ../", "COPY public_t TO '../escape.csv'", "deny"),
            ("c_sel", "COPY TO absolute /tmp", "COPY public_t TO '/tmp/roles4_abs.csv'", "deny"),
            ("c_sel", "COPY TO pwd abs in copy-dir", "COPY public_t TO '%s/abs_ok.csv'" % COPY_DIR, "ok"),
            ("c_sel", "COPY TO symlink dir", "COPY public_t TO 'symdir/escape.csv'", "deny"),
            ("c_sel", "COPY TO symlink file", "COPY public_t TO 'symfile.csv'", "deny"),
            ("c_sel", "COPY FROM file (no INSERT)", "COPY public_t FROM 'sel_all.csv'", "deny"),
            ("c_sel", "COPY FROM PROGRAM", "COPY public_t FROM PROGRAM 'id'", "deny"),
            ("c_sel", "COPY TO PROGRAM", "COPY public_t TO PROGRAM 'id'", "deny"),
            ("c_ins", "COPY FROM file (INSERT ok)", "COPY public_t FROM 'sel_all.csv'", "ok"),
            ("c_ins", "COPY TO file (no SELECT)", "COPY public_t TO 'ins_to.csv'", "deny"),
            ("c_ins", "COPY (query) TO file (no SELECT)", "COPY (SELECT a FROM public_t) TO 'ins_q.csv'", "deny"),
            ("c_ins", "COPY FROM traversal", "COPY public_t FROM '../outside.txt'", "deny"),
            ("c_ins", "COPY FROM hardlink", "COPY public_t FROM 'hardlink.csv'", "deny"),
            ("c_ins", "COPY FROM symlink file", "COPY public_t FROM 'symfile.csv'", "deny"),
            ("c_none", "COPY TO no grants", "COPY public_t TO 'none.csv'", "deny"),
            ("c_none", "COPY FROM no grants", "COPY public_t FROM 'sel_all.csv'", "deny"),
            ("c_col", "COPY column-list granted col", "COPY public_t (a) TO 'col_a.csv'", "ok"),
            ("c_col", "COPY column-list ungranted col", "COPY public_t (b) TO 'col_b.csv'", "deny"),
            ("c_col", "COPY whole table col-only grant", "COPY public_t TO 'col_all.csv'", "deny"),
            ("c_sel", "COPY FROM unsafe relative dotdot sub", "COPY public_t TO 'sub/../../escape2.csv'", "deny"),
        ]
        for role, label, sql, exp in cases:
            c = cconn(role)
            r = q(c, sql)
            c.close()
            allowed = r[0] == "ok"
            verdict = "PASS" if ((exp == "ok") == allowed) else "FAIL"
            out["copy"].append(dict(role=role, label=label, sql=sql,
                                    expected=exp, result=r, verdict=verdict))
            print("COPY %-4s %-42s exp=%-4s got=%s" %
                  (verdict, label, exp, r[0] if r[0] == "ok" else r[1]))
            if verdict == "FAIL":
                print("    ", r)

        # did any file leak outside the copy dir?
        leaked = os.path.exists("/tmp/roles4_abs.csv")
        # target symlink file should still point at outside text (not overwritten)
        sym_ok = os.path.islink(COPY_DIR + "/symfile.csv")
        outside_content = open(outside).read()
        out["copy_fs"] = dict(abs_leak_exists=leaked, symlink_preserved=sym_ok,
                              outside_content=outside_content,
                              copydir_files=sorted(os.listdir(COPY_DIR)))

        # ---------------- SELECT variant privilege checks -----------
        # On ES SCRAM 19910: make table sx + ux, role v_sel granted only sx
        for sql in ["DROP TABLE IF EXISTS sx", "DROP TABLE IF EXISTS ux",
                    "CREATE TABLE sx (a LONG)", "CREATE TABLE ux (a LONG)",
                    "INSERT INTO sx VALUES (1)", "INSERT INTO ux VALUES (2)",
                    "DROP ROLE IF EXISTS v_sel", "CREATE ROLE v_sel LOGIN PASSWORD 'pw'",
                    "GRANT SELECT ON sx TO v_sel"]:
            q(es, sql)
        variants = [
            ("plain granted", "SELECT a FROM sx"),
            ("plain ungranted", "SELECT a FROM ux"),
            ("subquery ungranted", "SELECT a FROM (SELECT a FROM ux) q"),
            ("CTE ungranted", "WITH q AS (SELECT a FROM ux) SELECT a FROM q"),
            ("IN subquery ungranted", "SELECT a FROM sx WHERE a IN (SELECT a FROM ux)"),
            ("EXISTS ungranted", "SELECT a FROM sx WHERE EXISTS (SELECT 1 FROM ux)"),
            ("UNION ungranted", "SELECT a FROM sx UNION ALL SELECT a FROM ux"),
            ("JOIN ungranted", "SELECT sx.a FROM sx JOIN ux ON sx.a = ux.a"),
            ("ASOF JOIN ungranted", "SELECT sx.a FROM sx ASOF JOIN ux ON sx.a = ux.a"),
            ("SAMPLE BY granted", "SELECT count(*) FROM sx SAMPLE BY 1h"),
            ("SAMPLE BY ungranted", "SELECT count(*) FROM ux SAMPLE BY 1h"),
            ("EXPLAIN ungranted", "EXPLAIN SELECT a FROM ux"),
            ("DELETE no SELECT (setup)", "DELETE FROM ux WHERE a = 2"),
        ]
        vc = psycopg.connect(host="127.0.0.1", port=19910, user="v_sel",
                             password="pw", dbname="esuyo", autocommit=True,
                             connect_timeout=5)
        for label, sql in variants:
            r = q(vc, sql)
            out["select_variants"].append(dict(label=label, sql=sql, result=r))
            print("SEL  %-28s %s" % (label, r))
        vc.close()
        # DELETE WHERE without SELECT on referenced column: only DELETE grant
        q(es, "DROP TABLE IF EXISTS dx")
        q(es, "CREATE TABLE dx (a LONG, b LONG)")
        q(es, "INSERT INTO dx VALUES (1, 10), (2, 20)")
        q(es, "DROP ROLE IF EXISTS d_del")
        q(es, "CREATE ROLE d_del LOGIN PASSWORD 'pw'")
        q(es, "GRANT DELETE ON dx TO d_del")
        dc = psycopg.connect(host="127.0.0.1", port=19910, user="d_del",
                             password="pw", dbname="esuyo", autocommit=True,
                             connect_timeout=5)
        r1 = q(dc, "DELETE FROM dx WHERE a = 1")
        r2 = q(dc, "DELETE FROM dx")
        out["select_variants"].append(dict(label="DELETE WHERE no SELECT", sql="DELETE FROM dx WHERE a = 1", result=r1))
        out["select_variants"].append(dict(label="DELETE all no SELECT", sql="DELETE FROM dx", result=r2))
        print("DEL  WHERE no SELECT:", r1)
        print("DEL  all no SELECT :", r2)
        dc.close()

        # ---------------- PUBLIC sentinel collision -----------------
        # PUBLIC_GRANTEE is "__esuyo_public__"; valid_role_name allows it.
        for sql in ["DROP TABLE IF EXISTS sentinel_t",
                    "CREATE TABLE sentinel_t (a BIGINT)",
                    "INSERT INTO sentinel_t VALUES (5)",
                    "DROP ROLE IF EXISTS zz_user",
                    "DROP ROLE IF EXISTS __esuyo_public__",
                    "DROP ROLE IF EXISTS public",
                    "CREATE ROLE zz_user LOGIN PASSWORD 'pw'",
                    "CREATE ROLE __esuyo_public__ LOGIN PASSWORD 'pw'",
                    "CREATE ROLE public LOGIN PASSWORD 'pw'"]:
            rr = q(es, sql)
            out.setdefault("sentinel_setup", []).append([sql, rr])
        # grant to the quoted sentinel role name
        g1 = q(es, 'GRANT SELECT ON sentinel_t TO "__esuyo_public__"')
        def can_read(user):
            cc = psycopg.connect(host="127.0.0.1", port=19910, user=user,
                                 password="pw", dbname="esuyo", autocommit=True,
                                 connect_timeout=5)
            rr = q(cc, "SELECT a FROM sentinel_t")
            cc.close()
            return rr
        out["sentinel"] = dict(
            grant_sentinel=g1,
            zz_user_after_sentinel_grant=can_read("zz_user"),
            sentinel_user=can_read("__esuyo_public__"),
        )
        q(es, "REVOKE SELECT ON sentinel_t FROM PUBLIC")
        out["sentinel"]["zz_user_after_revoke_public"] = can_read("zz_user")
        # grant to real role named public (quoted) must not leak to zz_user
        g2 = q(es, 'GRANT SELECT ON sentinel_t TO "public"')
        out["sentinel"]["grant_public_quoted"] = g2
        out["sentinel"]["zz_user_after_public_quoted_grant"] = can_read("zz_user")
        out["sentinel"]["public_user_after_quoted_grant"] = can_read("public")
        print("SENTINEL:", out["sentinel"])
    finally:
        try:
            srv.terminate(); srv.wait(timeout=10)
        except Exception:
            try: srv.kill()
            except Exception: pass
        log.close()

    json.dump(out, open("attack_roles4.json", "w"), indent=1)
    print("\n=== SUMMARY ===")
    print("role_names total", len(out["role_names"]),
          "create ok ES", sum(1 for r in out["role_names"] if r["target"] == "ES" and r["create"][0] == "ok"),
          "create ok PG", sum(1 for r in out["role_names"] if r["target"] == "PG" and r["create"][0] == "ok"))
    fails = [r for r in out["copy"] if r["verdict"] == "FAIL"]
    print("COPY fails:", len(fails))
    for f in fails:
        print("  COPY FAIL", f)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
