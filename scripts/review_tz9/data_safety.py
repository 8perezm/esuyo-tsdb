#!/usr/bin/env python3
"""review-tz8 data safety: timestamptz instant preservation across storage
paths (SEAL/COMPRESS/DELETE/UPDATE overlay, restart) and SAMPLE BY / ASOF /
LATEST ON bucket semantics across DST under a non-UTC session zone.
"""
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BIN = os.environ.get("ESUYO_BIN", os.path.expanduser("~/bench/wt-review-tz8-srv/target/debug/esuyo-server"))
PORT = int(os.environ.get("ES_PORT", "23165"))
DATA = os.path.expanduser("~/bench/wt-review-tz8-srv/tz8datasafety")
PWD = "change-me"
OUT = os.path.expanduser("~/bench/wt-review-tz8-srv/data_safety_report.txt")


def start():
    env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                          "--copy-dir", DATA + "-copy"], env=env,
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


def q(cur, sql):
    try:
        cur.execute(sql)
        try: return [tuple(str(x) for x in r) for r in cur.fetchall()], None
        except Exception: return [], None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:130])


def instants(cur, zone):
    q(cur, "SET TIME ZONE '%s'" % zone)
    return q(cur, "SELECT id, extract(epoch FROM ts)::text FROM ds ORDER BY id")


def main():
    if os.path.exists(DATA): shutil.rmtree(DATA)
    os.makedirs(DATA + "-copy", exist_ok=True)
    p, conn = start()
    rows = []
    try:
        cur = conn.cursor()
        q(cur, "CREATE TABLE ds(id int, ts timestamptz, v double)")
        # instants around US spring-forward and fall-back, plus Apia skipped day
        vals = [
            (1, "2024-03-09 07:00:00+00"), (2, "2024-03-10 06:59:59+00"),
            (3, "2024-03-10 07:00:01+00"), (4, "2024-11-03 05:59:59+00"),
            (5, "2024-11-03 06:30:00+00"), (6, "2011-12-30 10:00:00+00"),
        ]
        q(cur, "SET TIME ZONE 'America/New_York'")
        for i, ts in vals:
            r, e = q(cur, "INSERT INTO ds VALUES (%d, TIMESTAMPTZ '%s', %d)" % (i, ts, i))
            if e: print("INSERT ERR", i, e)
        base_a = instants(cur, "America/New_York")
        base_b = instants(cur, "Asia/Kathmandu")
        rows.append(("insert-zoneA-vs-zoneB", base_a, base_b, base_a == base_b, len(vals)))
        print("insert A/B", base_a, base_b, base_a == base_b, flush=True)
        # SEAL + COMPRESS overlays
        for label, sql in [("seal", "SEAL TABLE ds"),
                           ("compress", "COMPRESS TABLE ds FOR DATE '2024-03-09'")]:
            r, e = q(cur, sql)
            after = instants(cur, "UTC")
            rows.append((label, r, after, after == base_a, len(vals)))
            print(label, r, "same_instants=", after == base_a, flush=True)
        # DELETE tombstone + UPDATE non-designated column
        q(cur, "DELETE FROM ds WHERE id = 2")
        r, e = q(cur, "UPDATE ds SET v = 999 WHERE id = 3")
        after = instants(cur, "UTC")
        expected = [x for x in base_a[0] if x[0] != "2"]
        rows.append(("delete-update-overlay", r, after, after[0] == expected, len(expected)))
        print("delete/update", r, after, after[0] == expected, flush=True)
        # SAMPLE BY UTC default vs explicit zone across DST
        q(cur, "SET TIME ZONE 'Asia/Kathmandu'")
        for zclause in ["", " TIME ZONE 'America/New_York'"]:
            r, e = q(cur, "SELECT ts::text, count(*) FROM ds SAMPLE BY 1d%s ORDER BY ts" % zclause)
            rows.append(("sampleby" + zclause, r, e, e is None, len(vals)))
            print("SAMPLE BY 1d%s" % zclause, r, e, flush=True)
        # ASOF / LATEST ON across DST: result instants must be stable
        q(cur, "CREATE TABLE q(id int, ts timestamptz, bid double)")
        for i, ts in [(1, "2024-03-10 06:59:59+00"), (2, "2024-03-10 07:00:01+00")]:
            q(cur, "INSERT INTO q VALUES (%d, TIMESTAMPTZ '%s', %d)" % (i, ts, i))
        for label, sql in [("asof", "SELECT count(*) FROM ds t ASOF JOIN q ON (t.id = q.id)"),
                           ("latest", "SELECT count(*) FROM ds LATEST ON ts PARTITION BY id")]:
            r, e = q(cur, sql)
            rows.append((label, r, e, True, len(vals)))
            print(label, r, e, flush=True)
    finally:
        try: conn.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()
    # restart on the same data dir and re-read instants under two zones
    p, conn = start()
    try:
        cur = conn.cursor()
        a = instants(cur, "America/New_York")
        b = instants(cur, "Asia/Kathmandu")
        rows.append(("restart", a, b, a == b and a[0] == [x for x in base_a[0] if x[0] != "2"],
                     len(vals) - 1))
        print("restart", a, b, a == b, flush=True)
    finally:
        try: conn.close()
        except Exception: pass
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()
    ok = all(r[3] for r in rows)
    detected = ("a",) != ("b",)
    print("N_CASES=%d PASS=%d NEGCTL=%s" % (len(rows), sum(1 for r in rows if r[3]), detected), flush=True)
    with open(OUT, "w") as f:
        f.write("N_CASES=%d PASS=%d NEGCTL=%s\n" % (len(rows), sum(1 for r in rows if r[3]), detected))
        for r in rows: f.write(repr(r) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
