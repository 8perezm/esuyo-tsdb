#!/usr/bin/env python3
"""tz9: seeded differential of EVERY temporal write path vs PG 18.7.

For each session zone x write path x wall time, the same DML runs on
esuyo and PG; the STORED value is read back (timestamptz as UTC wall
text, timestamp/date/time as text) and compared. Seed is printed.
N (cases examined) and MISMATCHES are printed; exit code is 1 iff
any mismatch. Run against the pre-fix binary to see it fail
(negative control).

Env: ESUYO_BIN, ES_PORT (default 23461), PG_DSN (default port 23460),
DATA dir, SEED (default 20261218).
"""
import os, random, shutil, struct, subprocess, sys, time
from datetime import datetime, timedelta, timezone, date, time as dtime

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

SEED = int(os.environ.get("SEED", "20261218"))
BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-tz9-fix/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23461"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=23460 dbname=postgres user=miguel")
DATA = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-tz9-srv/tz9diffdata"))
PWD = "change-me"
rng = random.Random(SEED)

ZONES = ["UTC", "+05:30", "Asia/Kathmandu", "America/Sao_Paulo",
         "America/New_York", "-03:00"]
SPECIALS = [datetime(2024, 3, 10, 2, 30, 0),   # NY spring-forward gap
            datetime(2024, 11, 3, 1, 30, 0)]   # NY fall-back overlap


def walls(n_random):
    out = list(SPECIALS)
    base = datetime(2024, 1, 1)
    for _ in range(n_random):
        out.append(base + timedelta(minutes=rng.randrange(0, 340 * 24 * 60),
                                    seconds=rng.randrange(0, 60)))
    return out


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
    raise SystemExit("no connect")


def q(cur, sql, params=None):
    """-> (rows|None, sqlstate|None). Rows as tuples of str."""
    try:
        cur.execute(sql, params)
        try:
            return [tuple(str(x) for x in r) for r in cur.fetchall()], None
        except Exception:
            return [], None
    except Exception as e:
        return None, getattr(e, "sqlstate", None) or str(e)[:60]


class Diff:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.n = 0
        self.mismatches = []
        self.next_id = 1

    def fresh_id(self):
        i = self.next_id; self.next_id += 1; return i

    def compare(self, label, zone, fn, read_sql, ddl_zone=None):
        """fn(cur, id) does the DML; read_sql(cur, id) -> rows.
        Runs identical fn on ES and PG (fresh id each side)."""
        outs = []
        for cur in (self.ec, self.pc):
            q(cur, "ROLLBACK")  # clear any leaked explicit tx (errors ignored)
            q(cur, "SET TIME ZONE '%s'" % (ddl_zone or zone))
            i = self.fresh_id()
            r, e = fn(cur, i)
            if e and r is None:
                outs.append(("ERR", e)); continue
            rows, re_ = q(cur, read_sql, (i,))
            outs.append(("OK", rows if re_ is None else ("READERR", re_)))
        self.n += 1
        a, b = outs
        ok = a == b or (a[0] == b[0] == "ERR")  # both reject: compare below
        if a[0] == b[0] == "ERR":
            ok = a[1] == b[1]
            verdict = "OK" if ok else "MISMATCH(err)"
        else:
            ok = a == b
            verdict = "OK" if ok else "MISMATCH"
        if not ok:
            self.mismatches.append((label, zone, a, b))
            print("MISMATCH %-28s zone=%s ES=%s PG=%s" % (label, zone, a, b), flush=True)
        return outs


# esuyo refuses NULL in the designated timestamp column (tz, the
# first temporal column) — a pre-existing engine limit PG does not
# share — so paths targeting other columns supply a fixed dummy tz
# (identical on both engines, compared as part of READ_ALL).
TZ0 = "TIMESTAMPTZ '2024-01-01 00:00:00+00'"

READ_TZ = "SELECT (tz AT TIME ZONE 'UTC')::text FROM wp WHERE id=%s"
READ_TS = "SELECT ts::text FROM wp WHERE id=%s"
READ_ALL = ("SELECT (tz AT TIME ZONE 'UTC')::text, ts::text, dt::text, "
            "(up AT TIME ZONE 'UTC')::text, tm::text FROM wp WHERE id=%s")


def paths_for_wall(w):
    """Yield (label, fn, read_sql) for one wall time w (naive datetime)."""
    ws = w.strftime("%Y-%m-%d %H:%M:%S")
    aware_utc = w.replace(tzinfo=timezone.utc)
    d0 = w.date()
    t0 = w.time()

    def P(label, sql_fn, read=READ_ALL):
        return (label, sql_fn, read)

    yield P("lit-ts-into-tstz",
            lambda c, i: q(c, f"INSERT INTO wp VALUES ({i}, TIMESTAMP '{ws}', NULL, NULL, NULL, NULL)"))
    yield P("lit-tstz-into-ts",
            lambda c, i: q(c, f"INSERT INTO wp VALUES ({i}, {TZ0}, TIMESTAMPTZ '{ws}+00', NULL, NULL, NULL)"))
    yield P("lit-date-into-tstz",
            lambda c, i: q(c, f"INSERT INTO wp VALUES ({i}, DATE '{d0}', NULL, NULL, NULL, NULL)"))
    yield P("param-naive-datetime",
            lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, w)))
    yield P("param-aware-datetime",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},%s,NULL,NULL,NULL)", (i, aware_utc)))
    yield P("param-aware-into-tstz",
            lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware_utc)))
    yield P("param-str-unknown",
            lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, ws)))
    yield P("param-date-into-tstz",
            lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, d0)))
    yield P("param-date-into-date",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,%s,NULL,NULL)", (i, d0)))
    yield P("param-time-into-time",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,%s)", (i, t0)))
    yield P("param-naive-into-date",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,%s,NULL,NULL)", (i, w)))
    yield P("param-naive-into-time",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,%s)", (i, w)))
    yield P("cast-param-tstz",
            lambda c, i: q(c, "INSERT INTO wp VALUES (%s,%s::timestamptz,NULL,NULL,NULL,NULL)", (i, w)))
    yield P("cast-param-ts",
            lambda c, i: q(c, f"INSERT INTO wp VALUES (%s,{TZ0},%s::timestamp,NULL,NULL,NULL)", (i, aware_utc)))
    yield P("insert-select-lit",
            lambda c, i: q(c, f"INSERT INTO wp SELECT {i}, TIMESTAMP '{ws}', NULL, NULL, NULL, NULL"))
    yield P("insert-select-param",
            lambda c, i: q(c, "INSERT INTO wp SELECT %s,%s,NULL,NULL,NULL,NULL", (i, w)))

    def many_naive(c, i):
        try:
            c.executemany("INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)",
                          [(i + k, w) for k in range(3)])
            return [], None
        except Exception as e:
            return None, getattr(e, "sqlstate", None) or str(e)[:60]
    yield P("executemany-naive", many_naive)

    def many_lit(c, i):
        try:
            c.executemany("INSERT INTO wp VALUES (%s,TIMESTAMP '%s',NULL,NULL,NULL,NULL)" % ("%s", ws),
                          [(i + k,) for k in range(3)])
            return [], None
        except Exception as e:
            return None, getattr(e, "sqlstate", None) or str(e)[:60]
    yield P("executemany-lit-ts", many_lit)

    def upsert(c, i):
        q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL)", (i,))
        return q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,%s,NULL) "
                    "ON CONFLICT (id) DO UPDATE SET up = EXCLUDED.up", (i, w))
    yield P("upsert-excluded-param", upsert, READ_ALL)

    def upsert_set(c, i):
        q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL)", (i,))
        return q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL) "
                    "ON CONFLICT (id) DO UPDATE SET up = %s", (i, w))
    yield P("upsert-do-update-param", upsert_set, READ_ALL)

    def upd(c, i):
        q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL)", (i,))
        return q(c, "UPDATE wp SET up = %s WHERE id = %s", (w, i))
    yield P("update-param", upd, READ_ALL)

    def upd_ts(c, i):
        q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL)", (i,))
        return q(c, "UPDATE wp SET ts = %s WHERE id = %s", (aware_utc, i))
    yield P("update-aware-into-ts", upd_ts, READ_ALL)

    def upd_from(c, i):
        q(c, f"INSERT INTO wp VALUES (%s,{TZ0},NULL,NULL,NULL,NULL)", (i,))
        # esuyo UPDATE ... FROM requires a plain table (pre-existing
        # limit; subquery FROM is rejected 0A000 on both-fixed/orig).
        q(c, "DELETE FROM wsrc")
        q(c, f"INSERT INTO wsrc VALUES (TIMESTAMP '{ws}')")
        return q(c, f"UPDATE wp SET up = wsrc.w FROM wsrc WHERE wp.id = {i}")
    yield P("update-from-lit", upd_from, READ_ALL)

    def upd_interval(c, i):
        q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware_utc))
        return q(c, "UPDATE wp SET up = tz + %s WHERE id = %s", (timedelta(hours=1), i))
    yield P("update-interval-param", upd_interval, READ_ALL)

    def tx_param(c, i):
        q(c, "BEGIN")
        r, e = q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, w))
        if e:
            q(c, "ROLLBACK"); return r, e
        rows, re_ = q(c, READ_ALL, (i,))
        q(c, "COMMIT")
        return rows, re_
    yield P("tx-staged-param", tx_param, READ_ALL)  # read inside fn; outer read repeats id

    def del_compare(c, i):
        ri, ei = q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware_utc))
        if ei:
            print("DELCMP insert err", ei, "id", i, "w", w, flush=True)
        if os.environ.get("TZ9_DEBUG"):
            print("DELCMP stored", q(c, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wp WHERE id=%s", (i,)), flush=True)
        rd, ed = q(c, "DELETE FROM wp WHERE id = %s AND tz = %s", (i, w))
        if ed:
            print("DELCMP delete err", ed, flush=True)
        return q(c, "SELECT COUNT(*)::text FROM wp WHERE id=%s", (i,))
    yield P("delete-compare-naive", del_compare,
            "SELECT COUNT(*)::text FROM wp WHERE id=%s")

    def upd_where(c, i):
        q(c, "INSERT INTO wp VALUES (%s,%s,NULL,NULL,NULL,NULL)", (i, aware_utc))
        q(c, "UPDATE wp SET note = 'hit' WHERE id = %s AND tz = %s", (i, w)) \
            if False else q(c, "UPDATE wp SET up = tz WHERE id = %s AND tz = %s", (i, w))
        return q(c, READ_ALL, (i,))
    yield P("update-where-compare", upd_where, READ_ALL)


def copy_paths(d, zone, w):
    ws = w.strftime("%Y-%m-%d %H:%M:%S")

    def read_wc(c, i):
        return q(c, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s", (i,))

    def copy_text(fmt):
        def fn(c, i):
            try:
                if fmt == "csv":
                    with c.copy(f"COPY wc(id, tz) FROM STDIN WITH (FORMAT csv)") as cp:
                        cp.write(f"{i},{ws}\n".encode())
                else:
                    with c.copy("COPY wc(id, tz) FROM STDIN") as cp:
                        cp.write(f"{i}\t{ws}\n".encode())
                return [], None
            except Exception as e:
                return None, getattr(e, "sqlstate", None) or str(e)[:60]
        return fn

    def copy_binary(c, i):
        # Hand-encoded PG binary COPY: header + 1 row, 2 fields (int4, int8 us).
        us = int((w - datetime(1970, 1, 1)).total_seconds() * 1_000_000) - 946_684_800_000_000
        # wall µs since PG epoch for a naive timestamp wire value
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
            return None, getattr(e, "sqlstate", None) or str(e)[:60]

    d.compare("copy-text", zone, copy_text("text"), "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s")
    d.compare("copy-csv", zone, copy_text("csv"), "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s")
    d.compare("copy-binary", zone, copy_binary, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wc WHERE id=%s")


def setup(cur):
    for t in ("wp", "wc", "wdef", "wgen", "wchk", "wpk", "wsrc"):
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


def main():
    p, ec = start()
    try:
        pg = psycopg.connect(PG_DSN, autocommit=True)
        d = Diff(ec.cursor(), pg.cursor())
        print("SEED=%d ZONES=%s ES_BIN=%s" % (SEED, ZONES, BIN), flush=True)
        setup(d.ec); setup(d.pc)
        rand_walls = walls(2)
        for zone in ZONES:
            for cur in (d.ec, d.pc):
                q(cur, "SET TIME ZONE '%s'" % zone)
            for w in rand_walls:
                for label, fn, read in paths_for_wall(w):
                    d.compare(label, zone, fn, read)
            # COPY paths (unkeyed table) once per zone with the base wall
            copy_paths(d, zone, rand_walls[2])
            # DEFAULT: DDL under a different zone than the INSERT.
            def def_fn(c, i, ws=None):
                return q(c, "INSERT INTO wdef(id) VALUES (%s)", (i,))
            for cur in (d.ec, d.pc):
                q(cur, "DROP TABLE IF EXISTS wdef")
                q(cur, "SET TIME ZONE 'UTC'")
                _, e = q(cur, "CREATE TABLE wdef(id int primary key, tz timestamptz "
                              "DEFAULT TIMESTAMP '2024-06-15 12:00:00', "
                              "dtd date DEFAULT CURRENT_DATE)")
                if e: print("DDL wdef err", e)
            # dtd (DEFAULT CURRENT_DATE) is written but not compared:
            # its value depends on the transaction-start clock, which
            # differs if a leaked BEGIN on either side is in flight.
            d.compare("default-lit-xzone", zone, def_fn,
                      "SELECT (tz AT TIME ZONE 'UTC')::text FROM wdef WHERE id=%s")
            for cur in (d.ec, d.pc):
                q(cur, "SET TIME ZONE '%s'" % zone)
            # GENERATED
            def gen_fn(c, i):
                return q(c, "INSERT INTO wgen(id, src, tstz) VALUES (%s, TIMESTAMP '2024-06-15 12:00:00', "
                            "TIMESTAMPTZ '2024-06-15 12:00:00+00')", (i,))
            d.compare("generated-xzone", zone, gen_fn,
                      "SELECT (gen_tstz AT TIME ZONE 'UTC')::text, gen_ts::text FROM wgen WHERE id=%s")
            # CHECK boundary: 13:00 wall passes, 11:00 wall fails under any zone.
            for lbl, hh in (("check-pass", 13), ("check-fail", 11)):
                def chk_fn(c, i, hh=hh):
                    return q(c, "INSERT INTO wchk VALUES (%s,%s)", (i, datetime(2024, 6, 15, hh, 0, 0)))
                d.compare(lbl, zone, chk_fn, "SELECT (tz AT TIME ZONE 'UTC')::text FROM wchk WHERE id=%s")
            # PK: same instant from UTC aware literal, then naive param in zone.
            def pk_fn(c, i):
                q(c, "INSERT INTO wpk VALUES (TIMESTAMPTZ '2024-06-15 12:00:00+00', 'utc')")
                # naive wall equal to the instant in this zone: use PG/ES to
                # render the same instant as local wall text via a param of
                # the aware instant shifted — simplest: insert aware param
                # of the same instant (must conflict everywhere).
                return q(c, "INSERT INTO wpk VALUES (%s,'again')",
                         (datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),))
            d.compare("pk-same-instant-aware", zone, pk_fn,
                      "SELECT COUNT(*)::text FROM wpk")
            for cur in (d.ec, d.pc):
                q(cur, "DELETE FROM wpk")
            # tx PK conflict inside explicit transaction (aware param twice)
            def pk_tx(c, i):
                q(c, "BEGIN")
                q(c, "INSERT INTO wpk VALUES (%s,'a')",
                  (datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),))
                r, e = q(c, "INSERT INTO wpk VALUES (%s,'b')",
                         (datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc),))
                q(c, "ROLLBACK")
                return r, e
            d.compare("pk-tx-aware", zone, pk_tx, "SELECT COUNT(*)::text FROM wpk")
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
