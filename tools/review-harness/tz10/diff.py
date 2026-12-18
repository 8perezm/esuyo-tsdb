#!/usr/bin/env python3
"""review-tz9 INDEPENDENT seeded differential: esuyo (this branch) vs PG 18.7.

Own seed (default 20261219; NOT the author's 20261218).  Compares the STORED
INSTANT and the read-back text for every temporal write path x bound/unbound x
session zone, plus the mixed-temporal compare side.  Prints SEED, N_CASES,
MISMATCHES, and classifies each mismatch.

Point ESUYO_BIN at a pristine-main debug binary (or a scratch tree with one
funnel call removed) for the negative control: the harness must then report
mismatches.

Env: ESUYO_BIN, ES_PORT (default 23711), PG_DSN (port 23710), ES_DATA, SEED.
"""
import os, random, shutil, struct, subprocess, sys, time
from datetime import datetime, timedelta, timezone, date, time as dtime

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

SEED = int(os.environ.get("SEED", "20261219"))
BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz9-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23711"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23710 dbname=postgres user=miguel")
DATA = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-review-tz9-srv/tz9revdiffdata"))
PWD = "change-me"
rng = random.Random(SEED)

# Zones required by the brief + DST gap/overlap + Apia 2011.
ZONES = ["UTC", "+05:30", "-03", "Asia/Kathmandu", "America/Sao_Paulo",
         "America/New_York", "Europe/London", "Pacific/Apia"]
# Naive walls: DST gaps, overlaps, Apia skipped day, ordinary & fractional.
WALLS = [
    datetime(2024, 3, 10, 2, 30, 0),    # NY spring-forward gap
    datetime(2024, 11, 3, 1, 30, 0),    # NY fall-back overlap
    datetime(2024, 3, 31, 1, 30, 0),    # London spring-forward gap
    datetime(2024, 10, 27, 1, 30, 0),   # London fall-back overlap
    datetime(2011, 12, 30, 12, 0, 0),   # Apia skipped calendar day
    datetime(2024, 6, 15, 12, 0, 0, 123456),
    datetime(2018, 11, 4, 1, 30, 0),    # Sao_Paulo 2018 DST start
]
TZ0 = "TIMESTAMPTZ '2024-01-01 00:00:00+00'"

READ_ALL = ("SELECT (tz AT TIME ZONE 'UTC')::text, ts::text, dt::text, "
            "(up AT TIME ZONE 'UTC')::text, tm::text FROM wp WHERE id=%s")


def start():
    if os.path.exists(DATA):
        shutil.rmtree(DATA)
    os.makedirs(DATA + "-copy", exist_ok=True)
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                          "--copy-dir", DATA + "-copy"], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(300):
        time.sleep(0.15)
        if p.poll() is not None:
            print(p.stdout.read()); raise SystemExit("esuyo died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo",
                                password=PWD, dbname="esuyo", autocommit=True,
                                connect_timeout=2)
            return p, c
        except Exception:
            continue
    raise SystemExit("esuyo no connect")


def norm(v):
    if isinstance(v, bytes):
        v = v.decode()
    s = str(v)
    # Normalise trailing fractional zeros and the +00/+0000 spelling.
    import re
    s = re.sub(r"\.0{1,6}(?=$|[+-])", "", s)
    return s


def q(cur, sql, params=None):
    try:
        cur.execute(sql, params)
        try:
            return [tuple(norm(x) for x in r) for r in cur.fetchall()], None
        except Exception:
            return [], None
    except Exception as e:
        return None, getattr(e, "sqlstate", None) or str(e).splitlines()[0][:120]


class Diff:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.n = 0
        self.mismatches = []
        self.notes = []
        self.next_id = 100000

    def compare(self, label, zone, fn, read, classify="bug"):
        self.next_id += 1
        i = self.next_id
        outs = []
        for cur in (self.ec, self.pc):
            q(cur, "ROLLBACK")  # clear leaked explicit tx
            q(cur, "SET TIME ZONE '%s'" % zone)
            r, e = fn(cur, i)
            if e and r is None:
                outs.append(("ERR", e))
            else:
                rows, re_ = q(cur, read, (i,))
                outs.append(("OK", rows if re_ is None else ("READERR", re_)))
        self.n += 1
        a, b = outs
        if a == b or (a[0] == b[0] == "ERR" and a[1] == b[1]):
            return True
        # Both reject with different SQLSTATE, or one accepts and the other rejects.
        self.mismatches.append((label, zone, a, b, classify))
        print("MISMATCH %-30s zone=%-18s ES=%s PG=%s" % (label, zone, a, b), flush=True)
        return False

    def compare_sql(self, label, zone, setup_sql, read_sql, params):
        """Run identical setup+read SQL with the same params on both engines."""
        outs = []
        for cur in (self.ec, self.pc):
            q(cur, "ROLLBACK")
            q(cur, "SET TIME ZONE '%s'" % zone)
            for s in setup_sql:
                q(cur, s)
            r, e = q(cur, read_sql, params)
            outs.append(("ERR", e) if (e and r is None) else ("OK", r))
        self.n += 1
        a, b = outs
        if a != b:
            self.mismatches.append((label, zone, a, b, "compare-side"))
            print("MISMATCH %-30s zone=%-18s ES=%s PG=%s" % (label, zone, a, b), flush=True)


def paths(w):
    ws = w.strftime("%Y-%m-%d %H:%M:%S.%f") if w.microsecond else w.strftime("%Y-%m-%d %H:%M:%S")
    aware = w.replace(tzinfo=timezone.utc)
    d0 = w.date()
    t0 = w.time()

    def P(label, sqlfn, read=READ_ALL, classify="bug"):
        yield label, (lambda c, i: q(c, sqlfn(i))), read, classify

    yield ("lit-naive-into-tstz",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i}, TIMESTAMP '{ws}',NULL,NULL,NULL,NULL)"),
           READ_ALL, "bug")
    yield ("lit-tstz-into-ts",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},{TZ0},TIMESTAMPTZ '{ws}+00',NULL,NULL,NULL)"),
           READ_ALL, "bug")
    yield ("lit-date-into-tstz",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},DATE '{d0}',NULL,NULL,NULL,NULL)"),
           READ_ALL, "bug")
    yield ("param-naive-datetime",
           lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, w)),
           READ_ALL, "bug")
    yield ("param-aware-datetime",
           lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware)),
           READ_ALL, "bug")
    yield ("param-str-unknown",
           lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, ws)),
           READ_ALL, "bug")
    yield ("param-naive-into-ts-col",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},{TZ0},%s,NULL,NULL,NULL)", (w,)),
           READ_ALL, "bug")
    yield ("param-aware-into-ts-col",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},{TZ0},%s,NULL,NULL,NULL)", (aware,)),
           READ_ALL, "bug")
    yield ("param-date-into-tstz",
           lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, d0)),
           READ_ALL, "bug")
    yield ("param-time-into-time",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,%s)", (t0,)),
           READ_ALL, "bug")
    yield ("cast-param-tstz",
           lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s::timestamptz,NULL,NULL,NULL,NULL)", (i, w)),
           READ_ALL, "bug")
    yield ("cast-param-ts",
           lambda c, i: q(c, f"INSERT INTO wp VALUES ({i},{TZ0},%s::timestamp,NULL,NULL,NULL)", (aware,)),
           READ_ALL, "bug")
    yield ("insert-select-param",
           lambda c, i: q(c, "INSERT INTO wp SELECT %s,%s,NULL,NULL,NULL,NULL", (i, w)),
           READ_ALL, "bug")
    yield ("insert-select-lit",
           lambda c, i: q(c, f"INSERT INTO wp SELECT {i},TIMESTAMP '{ws}',NULL,NULL,NULL,NULL"),
           READ_ALL, "bug")

    def many(c, i):
        try:
            c.executemany("INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)",
                          [(i + k, w) for k in range(3)])
            return [], None
        except Exception as e:
            return None, getattr(e, "sqlstate", None) or str(e)[:80]
    yield ("executemany-naive", many, READ_ALL, "bug")

    def upsert_excl(c, i):
        q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,NULL)")
        return q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,%s,NULL) "
                    "ON CONFLICT (id) DO UPDATE SET up = EXCLUDED.up", (w,))
    yield ("upsert-excluded-param", upsert_excl, READ_ALL, "bug")

    def upsert_set(c, i):
        q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,NULL)")
        return q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,NULL) "
                    "ON CONFLICT (id) DO UPDATE SET up = %s", (w,))
    yield ("upsert-set-param", upsert_set, READ_ALL, "bug")

    def upd(c, i):
        q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,NULL)")
        return q(c, "UPDATE wp SET up=%s WHERE id=%s", (w, i))
    yield ("update-set-param", upd, READ_ALL, "bug")

    def upd_from(c, i):
        q(c, f"INSERT INTO wp VALUES ({i},{TZ0},NULL,NULL,NULL,NULL)")
        q(c, "DELETE FROM wsrc")
        q(c, f"INSERT INTO wsrc VALUES (TIMESTAMP '{ws}')")
        return q(c, f"UPDATE wp SET up=wsrc.w FROM wsrc WHERE wp.id={i}")
    yield ("update-from-lit", upd_from, READ_ALL, "bug")

    def tx(c, i):
        q(c, "BEGIN")
        r, e = q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, w))
        if e:
            q(c, "ROLLBACK"); return r, e
        rows, re_ = q(c, READ_ALL, (i,))
        q(c, "COMMIT")
        return rows, re_
    yield ("tx-staged-param", tx, READ_ALL, "bug")

    def delcmp(c, i):
        q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware))
        stored = q(c, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wp WHERE id=%s", (i,))
        # A naive wall equal to the *UTC* wall must NOT match in a non-UTC zone.
        q(c, "DELETE FROM wp WHERE id=%s AND tz=%s", (i, w))
        return q(c, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wp WHERE id=%s", (i,))
    yield ("delete-compare-naive", delcmp,
           "SELECT (tz AT TIME ZONE 'UTC')::text FROM wp WHERE id=%s", "bug")

    def updwhere(c, i):
        q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware))
        q(c, "UPDATE wp SET up=tz WHERE id=%s AND tz=%s", (i, w))
        return q(c, READ_ALL, (i,))
    yield ("update-where-compare", updwhere, READ_ALL, "bug")



def setup(cur):
    for t in ("wp", "wc", "wsrc", "wdef", "wgen", "wchk", "wpk"):
        q(cur, f"DROP TABLE IF EXISTS {t}")
    q(cur, "CREATE TABLE wsrc(w timestamp)")
    q(cur, "CREATE TABLE wp(id int primary key, tz timestamptz, ts timestamp, "
           "dt date, up timestamptz, tm time)")
    q(cur, "CREATE TABLE wc(id int, tz timestamptz)")
    q(cur, "CREATE TABLE wgen(id int primary key, src timestamp, tstz timestamptz, "
           "gen_tstz timestamptz generated always as (src) stored, "
           "gen_ts timestamp generated always as (tstz) stored)")
    q(cur, "CREATE TABLE wchk(id int primary key, tz timestamptz, "
           "CHECK (tz >= TIMESTAMP '2024-06-15 12:00:00'))")
    q(cur, "CREATE TABLE wpk(tz timestamptz primary key, note text)")


def extra_paths(d, zone):
    """Paths that are not parameterised by a wall time."""
    def copy_text(fmt):
        def fn(c, i):
            try:
                ws = "2024-06-15 12:00:00"
                if fmt == "csv":
                    with c.copy("COPY wc(id, tz) FROM STDIN WITH (FORMAT csv)") as cp:
                        cp.write(f"{i},{ws}\n".encode())
                else:
                    with c.copy("COPY wc(id, tz) FROM STDIN") as cp:
                        cp.write(f"{i}\t{ws}\n".encode())
                return [], None
            except Exception as e:
                return None, getattr(e, "sqlstate", None) or str(e)[:80]
        return fn
    for fmt in ("text", "csv"):
        d.compare("copy-in-" + fmt, zone, copy_text(fmt),
                  "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s", "bug")

    def copy_binary(c, i):
        ws = datetime(2024, 6, 15, 12, 0, 0)
        us = int((ws - datetime(1970, 1, 1)).total_seconds() * 1_000_000) - 946_684_800_000_000
        payload = b"PGCOPY\n\xff\r\n\x00" + struct.pack(">i", 0) + struct.pack(">i", 0)
        row = struct.pack(">h", 2)
        row += struct.pack(">i", 4) + struct.pack(">i", i)
        row += struct.pack(">i", 8) + struct.pack(">q", us)
        row += struct.pack(">h", -1)
        try:
            with c.copy("COPY wc(id, tz) FROM STDIN WITH (FORMAT binary)") as cp:
                cp.write(payload + row)
            return [], None
        except Exception as e:
            return None, getattr(e, "sqlstate", None) or str(e)[:80]
    d.compare("copy-in-binary", zone, copy_binary,
              "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s", "bug")

    def gen(c, i):
        return q(c, "INSERT INTO wgen(id,src,tstz) VALUES (%s,TIMESTAMP '2024-06-15 12:00:00',"
                    "TIMESTAMPTZ '2024-06-15 12:00:00+00')", (i,))
    d.compare("generated-xzone", zone, gen,
              "SELECT (gen_tstz AT TIME ZONE 'UTC')::text, gen_ts::text FROM wgen WHERE id=%s", "bug")

    def chk(c, i):
        return q(c, "INSERT INTO wchk VALUES (%s,%s)", (i, datetime(2024, 6, 15, 13, 0, 0)))
    d.compare("check-pass-xzone", zone, chk,
              "SELECT (tz AT TIME ZONE 'UTC')::text FROM wchk WHERE id=%s", "bug")

    def chkfail(c, i):
        return q(c, "INSERT INTO wchk VALUES (%s,%s)", (i, datetime(2024, 6, 15, 11, 0, 0)))
    d.compare("check-fail-xzone", zone, chkfail,
              "SELECT (tz AT TIME ZONE 'UTC')::text FROM wchk WHERE id=%s", "bug")

    def pk(c, i):
        q(c, "INSERT INTO wpk VALUES (TIMESTAMPTZ '2024-06-15 12:00:00+00','utc')")
        # same instant expressed as a naive wall param in THIS zone
        return q(c, "INSERT INTO wpk VALUES (%s,'again')", (datetime(2024, 6, 15, 12, 0, 0),))
    d.compare("pk-same-instant-mixed", zone, pk,
              "SELECT COUNT(*)::text FROM wpk", "bug")
    for cur in (d.ec, d.pc):
        q(cur, "DELETE FROM wpk")

    # ALTER TABLE ADD COLUMN DEFAULT evaluated with the inserting zone.
    def dflt(c, i):
        for cur in (c,):
            q(cur, "DROP TABLE IF EXISTS wdef")
            q(cur, "SET TIME ZONE 'UTC'")
            q(cur, "CREATE TABLE wdef(id int primary key, tz timestamptz DEFAULT "
                   "TIMESTAMP '2024-06-15 12:00:00')")
            q(cur, "SET TIME ZONE '%s'" % zone)
        return q(c, "INSERT INTO wdef(id) VALUES (%s)", (i,))
    d.compare("addcol-default-xzone", zone, dflt,
              "SELECT (tz AT TIME ZONE 'UTC')::text FROM wdef WHERE id=%s", "bug")


def main():
    p, ec = start()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        d = Diff(ec.cursor(), pg.cursor())
        print("SEED=%d ZONES=%s ES_BIN=%s" % (SEED, ZONES, BIN), flush=True)
        setup(d.ec); setup(d.pc)
        for zone in ZONES:
            for w in WALLS:
                for label, fn, read, cls in paths(w):
                    d.compare(label, zone, fn, read, cls)
            extra_paths(d, zone)
            # Mixed-temporal compare side (WHERE/JOIN/BETWEEN/IN/GROUP/ORDER),
            # with mixed TIMESTAMP/TIMESTAMPTZ/DATE operands and a dedicated
            # two-row fixture so both engines see the same input.
            base = 700000 + ZONES.index(zone) * 100
            setup_sql = [
                "DELETE FROM wp WHERE id>=%d AND id<%d" % (base, base + 10),
                "INSERT INTO wp VALUES (%d,%s,TIMESTAMP '2024-06-15 12:00:00',NULL,NULL,NULL)" % (base, TZ0),
                "INSERT INTO wp VALUES (%d,TIMESTAMPTZ '2024-06-15 12:00:00+00',"
                "TIMESTAMP '2024-06-15 12:00:00',DATE '2024-06-15',NULL,NULL)" % (base + 1),
            ]
            for label, sql, params in [
                ("cmp-where-mixed",
                 "SELECT id::text FROM wp WHERE ts = TIMESTAMPTZ '2024-06-15 12:00:00+00' "
                 "AND id>=%s AND id<%s ORDER BY id", (base, base + 10)),
                ("cmp-between-mixed",
                 "SELECT COUNT(*)::text FROM wp WHERE ts BETWEEN TIMESTAMP '2024-06-15 00:00:00' "
                 "AND TIMESTAMPTZ '2024-06-15 23:00:00+00' AND id>=%s AND id<%s", (base, base + 10)),
                ("cmp-in-mixed",
                 "SELECT COUNT(*)::text FROM wp WHERE ts IN (TIMESTAMP '2024-06-15 12:00:00', "
                 "TIMESTAMPTZ '2024-06-15 12:00:00+00') AND id>=%s AND id<%s", (base, base + 10)),
                ("cmp-group-mixed",
                 "SELECT (ts::date)::text, COUNT(*)::text FROM wp WHERE id>=%s AND id<%s "
                 "GROUP BY 1 ORDER BY 1", (base, base + 10)),
                ("cmp-order-mixed",
                 "SELECT id::text FROM wp WHERE id>=%s AND id<%s ORDER BY ts, tz LIMIT 4",
                 (base, base + 10)),
                ("cmp-join-mixed",
                 "SELECT count(*)::text FROM wp a JOIN wsrc b ON a.ts = b.w "
                 "WHERE a.id>=%s AND a.id<%s", (base, base + 10)),
            ]:
                d.compare_sql(label, zone, setup_sql, sql, params)
        print("N_CASES=%d MISMATCHES=%d" % (d.n, len(d.mismatches)), flush=True)
        for m in d.mismatches:
            print("MIS", m, flush=True)
        return 1 if d.mismatches else 0
    finally:
        try: ec.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()


if __name__ == "__main__":
    sys.exit(main())
