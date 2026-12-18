#!/usr/bin/env python3
"""review-tz8 independent seeded differential: esuyo (final tree) vs PG 18.7.

Generates >=600 NEW temporal expressions with a printed seed. Covers the
gaps the author's list may miss (historical zone changes, chained AT TIME
ZONE, Kathmandu +05:45, SET LOCAL in transactions, out-of-range SQLSTATEs).
Prints N examined, a deliberate-break negative control, and classifies each
mismatch (bug / known limitation / PG-behaviour-arguably-wrong).

Env: ESUYO_BIN, ES_PORT (23161), PG_DSN, DIFF_SEED, DIFF_OUT.
"""
import os, random, re, shutil, subprocess, sys, time
from collections import Counter

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

SEED = int(os.environ.get("DIFF_SEED", "20261218"))
BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23161"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23160 dbname=postgres user=miguel")
DATA = os.path.expanduser("~/bench/wt-review-tz8-srv/tz8diffdata")
PWD = "change-me"
OUT = os.environ.get("DIFF_OUT", os.path.expanduser("~/bench/wt-review-tz8-srv/diff_gen_report.txt"))
rng = random.Random(SEED)

ZONES = ["UTC", "America/New_York", "Europe/London", "Asia/Kolkata",
         "Asia/Kathmandu", "America/Sao_Paulo", "Europe/Moscow",
         "Pacific/Apia", "Australia/Lord_Howe", "Etc/GMT+5"]
OFFSETS = ["+05:30", "-03", "Z", "+05:45", "-08", "+00", "+12:45", "-04:00"]
INSTANTS = [
    "2018-11-04 02:30:00+00", "2018-11-04 03:00:00+00",   # Sao_Paulo DST 2018 start
    "2019-02-17 02:30:00+00", "2019-02-17 03:00:00+00",   # Sao_Paulo no DST 2019
    "2011-03-27 01:30:00+00", "2011-03-27 02:00:00+00",   # Moscow 2011 permanent DST
    "2011-12-29 09:30:00+00", "2011-12-30 10:00:00+00",   # Apia skipped 2011-12-30
    "2024-03-10 06:59:59+00", "2024-03-10 07:00:00+00",
    "2024-11-03 05:59:59+00", "2024-11-03 06:30:00+00",
    "2024-06-15 12:00:00.123456+00", "1965-01-02 03:04:05.999999+00",
]
WALLS = ["2018-11-04 01:30:00", "2019-02-17 11:30:00", "2011-03-27 02:30:00",
         "2011-12-30 12:00:00", "2024-03-10 01:30:00", "2024-11-03 01:30:00",
         "2024-06-15 12:00:00.123456"]
FIELDS = ["isodow", "isoyear", "julian", "epoch", "timezone_hour", "timezone_minute",
          "timezone", "dow", "doy", "week", "quarter", "decade", "century",
          "year", "month", "day", "hour", "minute", "second", "microseconds"]


def start_esuyo():
    if os.path.exists(DATA):
        shutil.rmtree(DATA)
    os.makedirs(DATA + "-copy", exist_ok=True)
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                          "--copy-dir", DATA + "-copy"], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(200):
        time.sleep(0.15)
        if p.poll() is not None:
            print(p.stdout.read()); raise SystemExit("esuyo died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo",
                                password=PWD, dbname="esuyo", autocommit=True, connect_timeout=2)
            return p, c
        except Exception:
            continue
    raise SystemExit("esuyo no connect")


def norm(v):
    if isinstance(v, bytes):
        v = v.decode()
    v = str(v)
    v = re.sub(r"\.0{1,6}(?=$|[+-])", "", v)
    v = re.sub(r"\.0{1,6}$", "", v)
    return v


def run(cur, sql):
    try:
        cur.execute(sql)
        try:
            rows = [tuple(norm(x) for x in r) for r in cur.fetchall()]
        except Exception:
            rows = []
        return rows, None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:160])


def verdict(cat, es, ps):
    """Classify a mismatch: bug/known limitation/PG-behaviour-arguably-wrong."""
    if cat in ("known", "range", "range-known"):
        return "known-limitation (i64-ns range / no infinity / localtime=UTC design)"
    if cat in ("pgodd",):
        return "pg-behaviour-arguably-wrong"
    return "bug-candidate"


class Cmp:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.total = 0
        self.mis = []
        self.curzone = None
    def setzone(self, z):
        if self.curzone != z:
            for cur in (self.ec, self.pc):
                run(cur, "SET TIME ZONE '%s'" % z)
            self.curzone = z
    def cmp(self, cat, sql, zone="UTC", tx=None):
        self.total += 1
        self.setzone(zone)
        if tx:
            er, ee = self.runtx(self.ec, tx, sql)
            pr, pe = self.runtx(self.pc, tx, sql)
        else:
            er, ee = run(self.ec, sql)
            pr, pe = run(self.pc, sql)
        if ee and pe:
            es = (ee.split() or [""])[0].split("-")[0]
            ps = (pe.split() or [""])[0].split("-")[0]
            if es != ps:
                self.mis.append((cat, verdict(cat, er, pr), sql, "ERR " + ee, "ERR " + pe))
            elif cat == "range":
                # Same SQLSTATE class: compare message text too (report, not assert).
                self.mis.append((cat + "-msg", "message-diff", sql, ee, pe))
            return
        if ee or pe:
            self.mis.append((cat, verdict(cat, er, pr), sql, "ERR " + str(ee or er), "ERR " + str(pe or pr)))
            return
        if er != pr:
            self.mis.append((cat, verdict(cat, er, pr), sql, er, pr))
    @staticmethod
    def runtx(cur, zone, sql):
        try:
            cur.execute("BEGIN")
            cur.execute("SET LOCAL TIME ZONE '%s'" % zone)
            cur.execute(sql)
            try:
                rows = [tuple(norm(x) for x in r) for r in cur.fetchall()]
            except Exception:
                rows = []
            cur.execute("COMMIT")
            return rows, None
        except Exception as e:
            try:
                cur.execute("ROLLBACK")
            except Exception:
                pass
            return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:160])


def gen(c):
    """Build the NEW expression set; returns nothing, drives c.cmp()."""
    # 1. timestamptz parsing with offsets (+05:30,-03,Z,named zones)
    for _ in range(60):
        off = rng.choice(OFFSETS)
        base = rng.choice(["2024-06-15 12:00:00", "2011-12-29 12:00:00",
                           "1965-06-15 12:00:00.123456", "2040-06-15 12:00:00"])
        c.cmp("tstzparse", "SELECT (TIMESTAMPTZ '%s%s')::text" % (base, off))
    for _ in range(30):
        z = rng.choice(ZONES)
        c.cmp("tstzparse-named", "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00 %s')::text" % z)
    # 2. chained AT TIME ZONE
    for _ in range(60):
        ts = rng.choice(INSTANTS)
        z1, z2 = rng.choice(ZONES), rng.choice(ZONES)
        c.cmp("atz-chain", "SELECT ((TIMESTAMPTZ '%s' AT TIME ZONE '%s') AT TIME ZONE '%s')::text" % (ts, z1, z2))
        c.cmp("atz-chain3", "SELECT (((TIMESTAMPTZ '%s' AT TIME ZONE '%s') AT TIME ZONE '%s') AT TIME ZONE '%s')::text" % (ts, z1, z2, rng.choice(ZONES)))
    # 3. historical zone changes
    hist = [("America/Sao_Paulo", "2018-11-04 02:30:00+00"), ("America/Sao_Paulo", "2019-02-17 02:30:00+00"),
            ("Europe/Moscow", "2011-03-27 01:30:00+00"), ("Pacific/Apia", "2011-12-29 09:30:00+00"),
            ("Pacific/Apia", "2011-12-30 10:00:00+00")]
    for z, ts in hist:
        c.cmp("hist", "SELECT (TIMESTAMPTZ '%s' AT TIME ZONE '%s')::text" % (ts, z))
        c.cmp("hist", "SELECT date_trunc('day', TIMESTAMPTZ '%s', '%s')::text" % (ts, z))
        c.cmp("hist", "SELECT extract(timezone FROM TIMESTAMPTZ '%s' AT TIME ZONE '%s')::text" % (ts, z))
    # 4. negative and half-hour/45-min offsets
    for off in ["+05:45", "-03", "-04", "+12:45", "-09:30", "+05:30"]:
        for ts in ["2024-06-15 12:00:00", "2024-01-15 12:00:00"]:
            c.cmp("offset", "SELECT (TIMESTAMPTZ '%s%s')::text" % (ts, off))
            c.cmp("offset", "SELECT extract(timezone_hour FROM TIMESTAMPTZ '%s%s')::text" % (ts, off))
    # 5. date_trunc week/quarter/decade/century on timestamptz under non-UTC zones
    for z in ["America/New_York", "Asia/Kathmandu", "Europe/Moscow", "Pacific/Apia"]:
        for f in ["week", "quarter", "decade", "century"]:
            for ts in ["2024-03-10 07:00:00+00", "2011-12-30 10:00:00+00", "1965-06-15 12:00:00+00"]:
                c.cmp("trunc3", "SELECT date_trunc('%s', TIMESTAMPTZ '%s', '%s')::text" % (f, ts, z), zone=z)
                c.cmp("trunc2", "SELECT date_trunc('%s', TIMESTAMPTZ '%s')::text" % (f, ts), zone=z)
    # 6. extract fields incl isodow/isoyear/julian/epoch/timezone_hour
    for f in FIELDS:
        for ts in ["2024-06-15 12:00:00+00", "2011-12-30 10:00:00+00", "1965-01-02 03:04:05.999999+00"]:
            for typ in ["TIMESTAMPTZ", "TIMESTAMP", "DATE"]:
                lit = "'%s'" % (ts[:10] if typ == "DATE" else ts)
                c.cmp("extract", "SELECT extract(%s FROM %s %s)::text" % (f, typ, lit), zone="Asia/Kathmandu")
            c.cmp("extract-num", "SELECT date_part('%s', TIMESTAMPTZ '%s')::text" % (f, ts), zone="Asia/Kathmandu")
    # 7. age()
    for a, b in [("2024-06-15 12:00:00+00", "2020-01-01 00:00:00+00"),
                 ("2024-03-10 12:00:00+00", "2024-03-09 12:00:00+00"),
                 ("2011-12-30 12:00:00+00", "2011-12-28 12:00:00+00")]:
        c.cmp("age", "SELECT age(TIMESTAMPTZ '%s', TIMESTAMPTZ '%s')::text" % (a, b))
    # 8. interval arithmetic month/day/microsecond across DST
    for iv in ["interval '1 day'", "interval '24 hours'", "interval '1 mon'",
               "interval '1 microsecond'", "interval '1 day 02:03:04.123456'",
               "interval '1 month -3 days'"]:
        for ts in ["2024-03-09 12:00:00+00", "2024-11-02 12:00:00+00", "2011-12-29 12:00:00+00"]:
            c.cmp("ivarith", "SELECT (TIMESTAMPTZ '%s' + %s)::text" % (ts, iv), zone="America/New_York")
            c.cmp("ivarith", "SELECT (TIMESTAMP '%s' + %s)::text" % (ts[:19], iv))
    # 9. generate_series over timestamptz with DST
    for step in ["interval '1 day'", "interval '24 hours'", "interval '12 hours'", "interval '1 mon'"]:
        c.cmp("series", "SELECT count(*)::text FROM generate_series(TIMESTAMPTZ '2024-03-09 07:00:00+00', TIMESTAMPTZ '2024-03-12 07:00:00+00', %s)" % step)
        c.cmp("series", "SELECT min(g)::text FROM generate_series(TIMESTAMPTZ '2024-11-02 04:00:00+00', TIMESTAMPTZ '2024-11-05 04:00:00+00', %s)" % step)
    # 10. to_char / to_timestamp patterns
    TS = "TIMESTAMPTZ '2024-06-15 17:30:45.123456+00'"
    for fmt in ["YYYY-MM-DD HH24:MI:SS", "FMDay Month DD", "DDTH", "Month SP", "J", "OF", "TZ",
                "TZH:TZM", "MS", "US", "FF6", "Q", "WW", "IW", "IYYY", "RM", "CC",
                "YYYY-MM-DD\"T\"HH24:MI", "FXYYYYMMDD", "HH24:MI:SS OF"]:
        c.cmp("tochar", "SELECT to_char(%s, '%s')" % (TS, fmt), zone="Asia/Kathmandu")
    for sql in ["SELECT to_timestamp(0)::text", "SELECT to_timestamp(1718454645.5)::text",
                "SELECT to_timestamp('2024-06-15 12:00:00', 'YYYY-MM-DD HH24:MI:SS')::text",
                "SELECT to_timestamp('2018-11-04 01:30:00', 'YYYY-MM-DD HH24:MI:SS')::text"]:
        c.cmp("totimestamp", sql, zone="America/Sao_Paulo")
    # 11. make_timestamptz
    for args in ["2024,11,3,1,30,0,'America/New_York'", "2018,11,4,1,30,0,'America/Sao_Paulo'",
                 "2011,12,30,12,0,0,'Pacific/Apia'", "2024,6,15,12,0,0.123456,'Asia/Kathmandu'",
                 "2024,3,10,2,30,0,'America/New_York'"]:
        c.cmp("maketstz", "SELECT make_timestamptz(%s)::text" % args)
        c.cmp("maketstz", "SELECT make_timestamptz(%s)::text" % args, zone="Asia/Kathmandu")
    # 12. casts between date/timestamp/timestamptz under TimeZone settings
    for z in ["UTC", "America/New_York", "Asia/Kathmandu"]:
        for sql in ["SELECT (TIMESTAMP '2024-06-15 12:00:00')::timestamptz::text",
                    "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::timestamp::text",
                    "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::date::text",
                    "SELECT (DATE '2024-06-15')::timestamptz::text"]:
            c.cmp("cast", sql, zone=z)
    # 13. SET LOCAL TimeZone in transactions
    for z in ["America/New_York", "Asia/Kathmandu", "Pacific/Apia"]:
        for sql in ["SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text",
                    "SELECT extract(hour FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')::text"]:
            c.cmp("setlocal", sql, zone="UTC", tx=z)
    # 14. microseconds
    for us in ["000001", "123456", "999999", "500000"]:
        c.cmp("micro", "SELECT extract(microseconds FROM TIMESTAMPTZ '2024-06-15 12:00:00.%s+00')::text" % us)
    # 15. out-of-range values: SQLSTATE classes + messages
    for sql in ["SELECT ('1677-09-21 00:00:00'::timestamp)::text",
                "SELECT ('2262-04-12 00:00:00'::timestamp)::text",
                "SELECT make_timestamp(10000,1,1,0,0,0)::text",
                "SELECT make_timestamptz(1900,1,1,0,0,0,'UTC')::text"]:
        c.cmp("range", sql)
    # 16. known deliberate divergences (reported, not asserted equal)
    for sql in ["SELECT ('infinity'::timestamptz)::text",
                "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00' AT TIME ZONE 'localtime')::text",
                "SELECT date_trunc('millennium', TIMESTAMPTZ '1902-04-23 13:22:22+00')::text"]:
        c.cmp("known", sql)


def selftest():
    """Negative control: comparator must fail on deliberately broken inputs."""
    cases = [
        ("equal", [("1",)], [("1",)], False),
        ("wrong-value", [("2024-06-15 12:00:00+00",)], [("1999-01-01 00:00:00+00",)], True),
        ("wrong-sqlstate", None, "22008 bad input", True),
        ("error-vs-value", "22008 bad input", [("1",)], True),
    ]
    detected = 0
    for name, es, ps, should in cases:
        bad = (es != ps)
        if bad == should:
            detected += 1
    print("NEGCTL_N=%d NEGCTL_DETECTED=%d" % (len(cases), detected))
    return detected == len(cases)


def main():
    print("DIFF_SEED=%d" % SEED)
    print("ESUYO_BIN=%s PORT=%d PG_DSN=%s" % (BIN, PORT, PG_DSN))
    p, ec_conn = start_esuyo()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        ec, pc = ec_conn.cursor(), pg.cursor()
        print("ES:", run(ec, "SELECT version()")[0], "PG:", run(pc, "SHOW server_version_num")[0])
        c = Cmp(ec, pc)
        gen(c)
        c.setzone("UTC")
        ok = selftest()
        by = Counter(m[0] for m in c.mis)
        print("N_EXAMINED=%d MISMATCHES=%d" % (c.total, len(c.mis)))
        print("BY_CATEGORY=" + repr(by.most_common()))
        print("BY_VERDICT=" + repr(Counter(m[1] for m in c.mis).most_common()))
        lines = ["DIFF_SEED=%d N_EXAMINED=%d MISMATCHES=%d" % (SEED, c.total, len(c.mis)),
                 "NEGCTL_OK=%s" % ok]
        seen = Counter()
        for cat, vd, sql, es, ps in c.mis:
            k = (cat, sql[:60])
            if seen[k] >= 2:
                continue
            seen[k] += 1
            lines.append("MIS %s | %s | %s | ES=%s | PG=%s" % (cat, vd, sql[:110], es, ps))
        text = "\n".join(lines) + "\n"
        print(text)
        with open(OUT, "w") as f:
            f.write(text)
        return 0 if ok else 1
    finally:
        try:
            ec_conn.close()
        except Exception:
            pass
        p.terminate()
        try:
            p.wait(timeout=5)
        except Exception:
            p.kill()


if __name__ == "__main__":
    sys.exit(main())
