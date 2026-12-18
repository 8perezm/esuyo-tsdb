#!/usr/bin/env python3
"""Fixed-count UPDATE throughput A/B: 60 full-table UPDATEs of a plain
TIMESTAMP into a timestamptz column under America/New_York.  One invocation
per binary; prints elapsed seconds excluding preload.  Laptop port 23741.
"""
import json, os, shutil, subprocess, sys, time
from datetime import datetime, timedelta, timezone
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg
BIN = sys.argv[1]; LABEL = sys.argv[2]; SEQ = int(sys.argv[3])
OUT = os.environ.get("TZ10_OUT", os.path.expanduser("~/bench/wt-tz10-lap/update_focus.jsonl"))
PORT = 23741
N = int(os.environ.get("N_UPD", "60"))
BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)


def load1(): return float(open("/proc/loadavg").read().split()[0])


def wait_load():
    t0 = time.time()
    while load1() >= 2.0 and time.time() - t0 < 600: time.sleep(10)
    return load1()


def main():
    l0 = wait_load()
    data = "/dev/shm/tz10-updfocus-%s%d" % (LABEL, SEQ)
    if os.path.exists(data): shutil.rmtree(data)
    p = subprocess.Popen([BIN, "--data-dir", data, "--listen", "127.0.0.1:%d" % PORT,
                          "--auth", "trust", "--user", "esuyo"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(240):
            time.sleep(0.1)
            if p.poll() is not None: raise RuntimeError("server died")
            try:
                c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo", dbname="esuyo",
                                    autocommit=True, connect_timeout=2); break
            except Exception: pass
        cur = c.cursor()
        cur.execute("DROP TABLE IF EXISTS upd")
        cur.execute("CREATE TABLE upd(id long, ts timestamptz, tz2 timestamptz)")
        for b0 in range(0, 200000, 5000):
            vals = ", ".join("(%d,TIMESTAMPTZ '%s',NULL)" %
                             (i, (BASE + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S+00"))
                             for i in range(b0, min(b0 + 5000, 200000)))
            cur.execute("INSERT INTO upd VALUES " + vals)
        cur.execute("SET TIME ZONE 'America/New_York'")
        t0 = time.time()
        for _ in range(N):
            cur.execute("UPDATE upd SET tz2 = TIMESTAMP '2024-06-15 12:00:00'")
        el = time.time() - t0
        rec = dict(label=LABEL, seq=SEQ, seconds=round(el, 3), n=N, load_start=round(l0, 2),
                   load_end=round(load1(), 2), bin=BIN)
        print(json.dumps(rec), flush=True)
        with open(OUT, "a") as f: f.write(json.dumps(rec) + "\n")
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        if os.path.exists(data): shutil.rmtree(data)


if __name__ == "__main__": main()
