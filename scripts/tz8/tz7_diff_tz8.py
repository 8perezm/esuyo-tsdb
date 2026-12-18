#!/usr/bin/env python3
"""tz7 differential: esuyo vs PostgreSQL 18.7 (scalar temporal expressions).

Env: ESUYO_BIN, ES_PORT (default 22761), PG_DSN (default port 22760).
Prints TOTAL/MISMATCHES and per-category counts. Exit 0 iff no mismatches
in the categories this harness asserts (all listed); known deliberate
divergences (infinity literals, years below i64-ns range) are reported
under their own category and counted separately as KNOWN.
"""
import os, re, subprocess, sys, time, shutil
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "22761"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=22760 dbname=postgres user=miguel")
DATA = os.path.join(os.path.expanduser("~/bench/wt-tz8-srv"), "tz8diffdata")
PWD = "change-me"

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

class Cmp:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.total = 0; self.mis = []
    def cmp(self, cat, sql):
        self.total += 1
        er, ee = run(self.ec, sql); pr, pe = run(self.pc, sql)
        if ee and pe:
            es = (ee.split() or [""])[0]; ps = (pe.split() or [""])[0]
            if es.split("-")[0] != ps.split("-")[0]:
                self.mis.append((cat, sql, "ERR " + ee, "ERR " + pe))
            return
        if ee or pe:
            self.mis.append((cat, sql, "ERR " + str(ee or er), "ERR " + str(pe or pr)))
            return
        if er != pr:
            self.mis.append((cat, sql, er, pr))
    def report(self, path):
        from collections import Counter
        lines = [f"TOTAL={self.total} MISMATCHES={len(self.mis)}",
                 "BY_CATEGORY=" + repr(Counter(m[0] for m in self.mis).most_common())]
        seen = Counter()
        for cat, sql, es, ps in self.mis:
            k = (cat, sql[:50])
            if seen[k] >= 3: continue
            seen[k] += 1
            lines.append(f"MIS {cat} | {sql[:120]} | ES={es} | PG={ps}")
        text = "\n".join(lines) + "\n"
        print(text)
        with open(path, "w") as f: f.write(text)

ZONES = ["America/New_York", "Europe/London", "Asia/Kolkata", "Australia/Lord_Howe", "UTC"]
# Instants: DST spring-forward/fall-back edges (UTC), Lord Howe 30-min shifts,
# pre-1970, post-2038, microsecond precision.
INSTANTS = [
    "2024-03-10 06:59:59+00", "2024-03-10 07:00:00+00", "2024-03-10 07:00:01+00",
    "2024-11-03 05:59:59+00", "2024-11-03 06:00:00+00", "2024-11-03 06:30:00+00",
    "2024-03-31 00:59:59+00", "2024-03-31 01:00:00+00",
    "2024-10-27 00:59:59+00", "2024-10-27 01:00:00+00", "2024-10-27 01:59:59+00", "2024-10-27 02:00:00+00",
    "2024-04-06 15:00:00+00", "2024-04-06 15:30:00+00", "2024-10-05 15:30:00+00", "2024-10-05 16:00:00+00",
    "2024-06-15 12:00:00.123456+00", "1969-12-31 23:59:59+00", "1960-01-15 08:30:00+00",
    "2040-06-15 12:00:00+00", "2100-01-01 00:00:00+00", "2024-01-01 00:00:00+05:30",
]
WALLS = ["2024-03-10 01:30:00", "2024-03-10 02:30:00", "2024-03-10 03:30:00",
         "2024-11-03 00:30:00", "2024-11-03 01:30:00", "2024-11-03 02:30:00",
         "2024-10-27 01:30:00", "2024-04-07 01:45:00", "2024-10-06 02:15:00",
         "1965-06-15 12:00:00", "2045-06-15 12:00:00.000001"]

def main():
    p, ec_conn = start_esuyo()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        ec, pc = ec_conn.cursor(), pg.cursor()
        c = Cmp(ec, pc)

        # sanity: versions
        r1,_ = run(ec, "SELECT version()"); r2,_ = run(pc, "SHOW server_version_num")
        print("ES:", r1, "PG num:", r2)

        # AT TIME ZONE both directions, all zones x instants/walls, under UTC session
        for cur in (ec, pc): run(cur, "SET TIME ZONE 'UTC'")
        for z in ZONES:
            for ts in INSTANTS:
                c.cmp("atz", f"SELECT (TIMESTAMPTZ '{ts}' AT TIME ZONE '{z}')::text")
                c.cmp("atzrev", f"SELECT (TIMESTAMP '2024-06-15 12:00:00' AT TIME ZONE '{z}')::text")
            for w in WALLS:
                c.cmp("atzwall", f"SELECT (TIMESTAMP '{w}' AT TIME ZONE '{z}')::text")
                c.cmp("atzwall2", f"SELECT ((TIMESTAMP '{w}' AT TIME ZONE '{z}') AT TIME ZONE '{z}')::text")
            for ts in INSTANTS[:6]:
                c.cmp("atzshift", f"SELECT ((TIMESTAMPTZ '{ts}' + interval '1 day') AT TIME ZONE '{z}')::text")
                c.cmp("atztrunc", f"SELECT date_trunc('day', TIMESTAMPTZ '{ts}', '{z}')::text")

        # date_trunc all fields x types x zones (subset)
        for f in ["millennium","century","decade","year","quarter","month","week","day","hour","minute","second","milliseconds","microseconds"]:
            for ts in ["2024-03-10 06:30:00+00", "2024-06-15 12:34:56.123456+00", "1960-05-05 05:05:05+00", "2019-12-31 23:59:59+00"]:
                c.cmp("trunc", f"SELECT date_trunc('{f}', TIMESTAMPTZ '{ts}')::text")
                c.cmp("trunc3", f"SELECT date_trunc('{f}', TIMESTAMPTZ '{ts}', 'America/New_York')::text")
                c.cmp("truncT", f"SELECT date_trunc('{f}', TIMESTAMP '2024-06-15 12:34:56.123456')::text")

        # extract/date_part matrix
        types = ["TIMESTAMP '2024-06-15 12:34:56'", "TIMESTAMPTZ '2024-06-15 12:34:56+00'",
                 "DATE '2024-06-15'", "TIME '12:34:56'", "interval '1 year 2 mons 3 days 04:05:06'",
                 "TIMESTAMPTZ '2024-11-03 06:30:00+00'", "TIMESTAMP '1965-01-02 03:04:05.999999'"]
        for f in ["year","month","day","hour","minute","second","quarter","week","doy","dow","isodow","isoyear",
                  "epoch","julian","century","millennium","decade","timezone","timezone_hour","timezone_minute","microseconds","milliseconds"]:
            for t in types:
                c.cmp("extract", f"SELECT extract({f} FROM {t})::text")
        for f in ["year","epoch","timezone","week"]:
            for t in types:
                c.cmp("datepart", f"SELECT date_part('{f}', {t})::text")

        # session-zone-dependent casts/display under non-UTC zone
        for z in ["America/New_York", "Asia/Kolkata", "Australia/Lord_Howe"]:
            for cur in (ec, pc): run(cur, f"SET TIME ZONE '{z}'")
            for sql in [
                "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::text",
                "SELECT (TIMESTAMP '2024-06-15 12:00:00')::timestamptz::text",
                "SELECT ((TIMESTAMP '2024-06-15 12:00:00')::date)::text",
                "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::date::text",
                "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::timestamp::text",
            ]:
                c.cmp("sesszone", sql)
        for cur in (ec, pc): run(cur, "SET TIME ZONE 'UTC'")

        # age / justify / interval arithmetic & parsing
        for iv in ["interval '1 year 2 mons 3 days 04:05:06'", "interval '1 year -6 mons -22 days 84:28:56'",
                   "interval '25:00:00'", "interval '-1.5 days'", "interval '14 mons'", "interval '1 day 02:03:04.123456'",
                   "interval '90 minutes'", "interval '-3 years 2 mons -1 day'"]:
            for fn in ["justify_days","justify_hours","justify_interval"]:
                c.cmp("justify", f"SELECT {fn}({iv})::text")
            c.cmp("ivepoch", f"SELECT extract(epoch FROM {iv})::text")
            c.cmp("ivarith", f"SELECT (TIMESTAMPTZ '2024-03-09 12:00:00+00' + {iv})::text")
            c.cmp("ivarith2", f"SELECT (TIMESTAMP '2024-03-09 12:00:00' + {iv})::text")
        for a,b in [("2024-06-15 12:00:00+00","2020-01-01 00:00:00+00"), ("2024-03-10 12:00:00+00","2024-03-09 12:00:00+00"),
                    ("1965-06-15 12:00:00+00","1960-01-01 00:00:00+00")]:
            c.cmp("age", f"SELECT age(TIMESTAMPTZ '{a}', TIMESTAMPTZ '{b}')::text")

        # to_char / to_timestamp formats
        TS = "TIMESTAMPTZ '2024-06-15 17:30:45.123456+00'"
        for fmt in ["YYYY-MM-DD HH24:MI:SS", "FMDay Month DD", "DDTH", "Month SP", "J", "EEEE", "OF", "TZ",
                    "TZH:TZM", "MS", "US", "FF6", "Q", "WW", "IW", "IYYY", "RM", "CC", "HH24:MI:SS OF",
                    "YYYY-MM-DD\"T\"HH24:MI", "FXYYYYMMDD"]:
            c.cmp("tochar", f"SELECT to_char({TS}, '{fmt}')")
        for sql in ["SELECT to_timestamp(0)::text", "SELECT to_timestamp(1718454645.5)::text",
                    "SELECT (make_timestamptz(2024,11,3,1,30,0,'America/New_York'))::text",
                    "SELECT make_time(13,45,30.5)::text", "SELECT make_timestamp(2024,2,29,13,45,30.5)::text"]:
            c.cmp("make", sql)

        # generate_series over timestamptz across DST (1 day vs 24 hours)
        for sql in [
            "SELECT count(*)::text FROM generate_series(TIMESTAMPTZ '2024-03-09 07:00:00+00', TIMESTAMPTZ '2024-03-12 07:00:00+00', interval '1 day')",
            "SELECT count(*)::text FROM generate_series(TIMESTAMPTZ '2024-03-09 07:00:00+00', TIMESTAMPTZ '2024-03-12 07:00:00+00', interval '24 hours')",
            "SELECT count(*)::text FROM generate_series(TIMESTAMP '2024-11-02 00:00:00', TIMESTAMP '2024-11-05 00:00:00', interval '12 hours')",
            "SELECT min(g)::text FROM generate_series(TIMESTAMPTZ '2024-11-02 04:00:00+00', TIMESTAMPTZ '2024-11-05 04:00:00+00', interval '1 day')",
        ]:
            c.cmp("series", sql)

        # known deliberate divergences: reported, not asserted equal
        known = []
        for sql in ["SELECT ('infinity'::timestamptz)::text", "SELECT ('-infinity'::timestamp)::text",
                    "SELECT date_trunc('millennium', TIMESTAMPTZ '1902-04-23 13:22:22+00')::text"]:
            er, ee = run(ec, sql); pr, pe = run(pc, sql)
            known.append((sql, er, ee, pr, pe))
        print("KNOWN_DIVERGENCES:")
        for k in known: print(" ", k)

        out = os.environ.get("TZ7_OUT", os.path.expanduser("~/bench/wt-tz8-srv/tz8_diff_report.txt"))
        c.report(out)
        return 1 if c.mis else 0
    finally:
        try: ec_conn.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()

if __name__ == "__main__":
    sys.exit(main())
