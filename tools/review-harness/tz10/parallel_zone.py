#!/usr/bin/env python3
"""review-tz9: zone correctness on rayon/pool parallel scan paths (dev-03).

Large multi-partition table so SELECT / UPDATE / DELETE take the parallel
kernels.  Under a non-UTC session zone, session-zone-dependent expressions
(date_trunc, ::date, AT TIME ZONE) must agree with explicit-zone references.
A pool thread that silently used UTC makes them disagree.
"""
import os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone, date

sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz9-d3/target/debug/esuyo-server"))
W = os.path.expanduser(os.environ.get("ES_DATA", "~/bench/wt-tz10-fix-srv/run_par"))
PORT = 23725
PWD = "change-me"
NROWS = int(os.environ.get("NROWS", "24000"))


def start():
    if os.path.exists(W):
        shutil.rmtree(W)
    os.makedirs(W + "-copy", exist_ok=True)
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", W, "--listen", "127.0.0.1:%d" % PORT,
                          "--copy-dir", W + "-copy"], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(200):
        time.sleep(0.15)
        if p.poll() is not None:
            print(p.stdout.read()); raise SystemExit("esuyo died")
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", password=PWD,
                                dbname="esuyo", autocommit=True, connect_timeout=2)
            return p, c
        except Exception:
            continue
    raise SystemExit("no connect")


def q(cur, sql, params=None):
    c = cur.cursor() if hasattr(cur, "cursor") else cur
    try:
        c.execute(sql, params)
        try:
            return [tuple(str(x) for x in r) for r in c.fetchall()], None
        except Exception:
            return [], None
    except Exception as e:
        return None, getattr(e, "sqlstate", None) or str(e).splitlines()[0][:120]


def check(c, label, got, expected):
    ok = (got[0] == expected[0]) and got[1] is None
    print("%-34s %s  got=%s expected=%s err=%s" %
          (label, "PASS" if ok else "FAIL", got[0], expected[0], got[1]), flush=True)
    return ok


def main():
    p, c = start()
    results = []
    try:
        q(c, "CREATE TABLE big(ts TIMESTAMPTZ, v INT)")
        # COPY in three calendar days of instants (multi-partition).
        lines = []
        base = datetime(2024, 6, 14, 0, 0, 0, tzinfo=timezone.utc)
        for k in range(NROWS):
            t = base + timedelta(minutes=k)
            lines.append("%s\t%d\n" % (t.strftime("%Y-%m-%d %H:%M:%S+00"), k % 7))
        cur = c.cursor()
        with cur.copy("COPY big(ts,v) FROM STDIN") as cp:
            cp.write("".join(lines).encode())
        print("INSERTED %d rows; COUNT=%s" % (NROWS, q(c, "SELECT COUNT(*)::text FROM big")), flush=True)

        for zone in ("Asia/Kathmandu", "America/New_York"):
            q(c, "SET TIME ZONE '%s'" % zone)
            # (a) session-zone date_trunc vs explicit-zone construction.
            got, e = q(c, "SELECT DISTINCT (date_trunc('day',ts) AT TIME ZONE '%s')::text "
                          "FROM big ORDER BY 1" % zone)
            # Correct result: local midnights 00:00:00 for EVERY distinct
            # local date in the data (derive from the explicit-zone dates,
            # so the expected value is data-dependent, not a guessed constant).
            dates, ed = q(c, "SELECT DISTINCT (ts AT TIME ZONE '%s')::date::text "
                             "FROM big ORDER BY 1" % zone)
            want = [(d[0] + " 00:00:00",) for d in dates]
            results.append(check(c, zone + " select-date_trunc", (got, e), (want, None)))

            # (b) GROUP BY session-zone ::date vs explicit zone text.
            g1, e1 = q(c, "SELECT (ts::date)::text, COUNT(*)::text FROM big GROUP BY 1 ORDER BY 1")
            g2, e2 = q(c, "SELECT (ts AT TIME ZONE '%s')::date::text, COUNT(*)::text "
                          "FROM big GROUP BY 1 ORDER BY 1" % zone)
            results.append(check(c, zone + " group-by-::date", (g1, e1), (g2, e2)))

            # (c) WHERE with session-zone date_trunc: expected count equals the
            # explicit-zone ::date bucket count.
            # pick the middle local date's instant at local midnight.
            mid = "2024-06-15 00:00:00" if zone == "Asia/Kathmandu" else "2024-06-15 00:00:00"
            # derive the UTC instant for local midnight via the engine itself
            off, eo = q(c, "SELECT (TIMESTAMP '%s' AT TIME ZONE '%s')::text" % (mid, zone))
            w1, ew = q(c, "SELECT COUNT(*)::text FROM big WHERE date_trunc('day',ts) = "
                          "(TIMESTAMP '%s' AT TIME ZONE '%s')" % (mid, zone))
            w2, ew2 = q(c, "SELECT COUNT(*)::text FROM big WHERE (ts AT TIME ZONE '%s')::date = DATE '%s'" %
                          (zone, mid[:10]))
            results.append(check(c, zone + " where-date_trunc", (w1, ew), (w2, ew2)))

            # (d) UPDATE ... WHERE session-zone expression.
            q(c, "UPDATE big SET v=99 WHERE date_trunc('day',ts) = "
                 "(TIMESTAMP '%s' AT TIME ZONE '%s')" % (mid, zone))
            u, eu = q(c, "SELECT COUNT(*)::text FROM big WHERE v=99")
            results.append(check(c, zone + " update-where", (u, eu), (w1, ew)))

            # (e) DELETE with zone function on the parallel DELETE path.
            d1, ed = q(c, "DELETE FROM big WHERE date_trunc('day',ts) = "
                          "(TIMESTAMP '%s' AT TIME ZONE '%s') RETURNING 1" % (mid, zone))
            left, el = q(c, "SELECT COUNT(*)::text FROM big")
            expected_left, _ = q(c, "SELECT COUNT(*)::text FROM big WHERE (ts AT TIME ZONE '%s')::date <> DATE '%s'" %
                                 (zone, mid[:10]))
            results.append(check(c, zone + " delete-where", (left, el), (expected_left, None)))
            q(c, "UPDATE big SET v=k%7")  # reset for next zone
            # reload deleted rows is not needed for the next zone's comparisons
        print("PARALLEL_ZONE_PASS=%d/%d" % (sum(results), len(results)), flush=True)
        return 0 if all(results) else 1
    finally:
        p.terminate()
        try: p.wait(timeout=8)
        except Exception: p.kill()


if __name__ == "__main__":
    sys.exit(main())
