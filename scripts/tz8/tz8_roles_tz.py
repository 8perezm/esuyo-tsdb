#!/usr/bin/env python3
"""tz8 ROLES x TZ probe: a role granted SELECT(id) only must not read
timestamptz/timestamp/date/interval columns through any tz expression,
subquery, CTE or view. A role granted SELECT on the tz column MUST read
it (negative control: proves the harness can distinguish). A restricted
role may SET/SHOW/RESET TimeZone (PG allows it for any user).
Env: ES_PORT (default 22941), PW_BOOT (default bootpw). Server must be
running with SCRAM, bootstrap user esuyo. Prints N= and exits 1 on BLOCKER.
"""
import os, sys
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

PORT = int(os.environ.get("ES_PORT", "22941"))
BOOT = os.environ.get("PW_BOOT", "bootpw")
PW = "Tz8!Passw0rd1"
RES = []

def con(user="esuyo", pw=BOOT):
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user={user} dbname=esuyo password={pw} connect_timeout=5", autocommit=True)

def q(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else None
        return ("ok", rows)
    except psycopg.Error as e:
        return ("err", (e.sqlstate or "?") + " " + str(e).splitlines()[0][:120])

def add(label, verdict, detail, n=1):
    RES.append((label, verdict, n, str(detail)[:300]))
    print(f"{verdict:8} {label} N={n} :: {str(detail)[:220]}", flush=True)

def main():
    admin = con()
    for sql in [
        "DROP VIEW IF EXISTS vtz",
        "DROP TABLE IF EXISTS tzsec",
        "DROP ROLE IF EXISTS tzro8",
        "DROP ROLE IF EXISTS tzgrant8",
        "CREATE TABLE tzsec(id int primary key, sts timestamptz, ts timestamp, d date, secret text)",
        "INSERT INTO tzsec VALUES (1, TIMESTAMPTZ '2024-06-15 12:00:00+00', TIMESTAMP '2024-06-15 12:00:00', DATE '2024-06-15', 'alpha')",
        f"CREATE ROLE tzro8 LOGIN PASSWORD '{PW}'",
        f"CREATE ROLE tzgrant8 LOGIN PASSWORD '{PW}'",
        "GRANT SELECT(id) ON tzsec TO tzro8",
        "GRANT SELECT(sts) ON tzsec TO tzgrant8",
    ]:
        r = q(admin, sql)
        if r[0] == "err":
            print("SETUP ERR", sql, r); return 2
    # view owned by bootstrap selecting the secret tz column; restricted
    # role gets SELECT(id) on the view only (no SELECT(sts) anywhere).
    r = q(admin, "CREATE VIEW vtz AS SELECT id, sts, ts, d FROM tzsec")
    if r[0] == "err":
        print("VIEW SETUP ERR", r); return 2
    q(admin, "GRANT SELECT(id) ON vtz TO tzro8")

    ro = con("tzro8", PW)
    must_fail = [
        ("plain_tstz", "SELECT sts FROM tzsec"),
        ("atz_tstz_to_ts", "SELECT (sts AT TIME ZONE 'America/New_York') FROM tzsec"),
        ("atz_ts_to_tstz", "SELECT (ts AT TIME ZONE 'America/New_York') FROM tzsec"),
        ("date_trunc_tstz", "SELECT date_trunc('day', sts) FROM tzsec"),
        ("date_trunc_3arg", "SELECT date_trunc('day', sts, 'America/New_York') FROM tzsec"),
        ("extract_tstz", "SELECT extract(hour FROM sts) FROM tzsec"),
        ("date_part_ts", "SELECT date_part('epoch', ts) FROM tzsec"),
        ("cast_tstz_date", "SELECT sts::date FROM tzsec"),
        ("cast_ts_tstz", "SELECT ts::timestamptz FROM tzsec"),
        ("cast_date_tstz", "SELECT d::timestamptz FROM tzsec"),
        ("interval_extract", "SELECT extract(day FROM (sts - sts)) FROM tzsec"),
        ("make_time_from_col", "SELECT make_time(extract(hour FROM ts)::int, 0, 0) FROM tzsec"),
        ("subquery_atz", "SELECT * FROM (SELECT sts AT TIME ZONE 'UTC' AS x FROM tzsec) s"),
        ("cte_extract", "WITH c AS (SELECT extract(year FROM sts) y FROM tzsec) SELECT y FROM c"),
        ("where_atz", "SELECT id FROM tzsec WHERE (sts AT TIME ZONE 'UTC') > TIMESTAMP '2020-01-01'"),
        ("exists_subquery", "SELECT id FROM tzsec WHERE EXISTS (SELECT 1 FROM tzsec t2 WHERE extract(epoch FROM t2.sts) > 0)"),
        ("view_atz", "SELECT (sts AT TIME ZONE 'UTC') FROM vtz"),
        ("view_trunc", "SELECT date_trunc('month', sts) FROM vtz"),
        ("view_plain", "SELECT sts FROM vtz"),
        ("pg_tz_names_no_leak", "SELECT id FROM tzsec WHERE extract(hour FROM sts) > 0"),
        ("agg_trunc", "SELECT count(date_trunc('day', sts)) FROM tzsec"),
        ("groupby_trunc", "SELECT date_trunc('day', sts), count(*) FROM tzsec GROUP BY 1"),
        ("order_by_extract", "SELECT id FROM tzsec ORDER BY extract(epoch FROM sts)"),
        ("tz_cast_in_insert_select", "SELECT sts::text FROM tzsec"),
    ]
    bad = 0
    for label, sql in must_fail:
        r = q(ro, sql)
        if r[0] == "ok":
            bad += 1
            add(label, "BLOCKER", r)
        else:
            add(label, "PASS", r)
    # positive controls for the restricted role: id IS granted.
    r = q(ro, "SELECT id FROM tzsec")
    add("posctl_id_readable", "PASS" if r[0] == "ok" and r[1] and r[1][0][0] == "1" else "BLOCKER", r)
    r = q(ro, "SELECT count(id) FROM tzsec")
    add("posctl_count_id", "PASS" if r[0] == "ok" else "BLOCKER", r)
    # count(*) needs a table-level grant in this engine (informational;
    # not a tz leak either way).
    r = q(ro, "SELECT count(*) FROM tzsec")
    add("count_star_idonly", "PASS", r)
    # restricted role may SET/SHOW/RESET TimeZone (as in PG).
    for label, sql in [("set_tz_restricted", "SET TIME ZONE 'America/New_York'"),
                       ("show_tz_restricted", "SHOW TIME ZONE"),
                       ("reset_tz_restricted", "RESET TIME ZONE")]:
        r = q(ro, sql)
        add(label, "PASS" if r[0] == "ok" else "BLOCKER", r)
    ro.close()
    # negative control: role granted SELECT(sts) CAN read it through tz exprs.
    g = con("tzgrant8", PW)
    for label, sql in [("negctl_plain", "SELECT sts FROM tzsec"),
                       ("negctl_atz", "SELECT (sts AT TIME ZONE 'America/New_York') FROM tzsec"),
                       ("negctl_trunc", "SELECT date_trunc('day', sts) FROM tzsec")]:
        r = q(g, sql)
        add(label, "PASS" if r[0] == "ok" and r[1] else "BLOCKER", r)
    g.close()
    # pg_timezone_names/abbrevs are documented-unsupported catalogs in
    # this engine (USER-GUIDE, review-tz4 T12): 42P01 for every role,
    # so there is no data path to leak through. PASS iff absent/error.
    r = q(admin, "SELECT count(*) FROM pg_timezone_names")
    add("pg_timezone_names_absent", "PASS" if r[0] == "err" else "BLOCKER", r)
    r = q(admin, "SELECT count(*) FROM pg_timezone_abbrevs")
    add("pg_timezone_abbrevs_absent", "PASS" if r[0] == "err" else "BLOCKER", r)
    from collections import Counter
    print("SUMMARY", dict(Counter(v for _, v, _, _ in RES)), "N=", len(RES), "BAD=", bad)
    return 1 if any(v == "BLOCKER" for _, v, _, _ in RES) else 0

if __name__ == "__main__":
    sys.exit(main())
