#!/usr/bin/env python3
"""16 GiB-host simulation: big CREATE UNIQUE INDEX + 1M-row VALUES."""
import os, signal, subprocess, sys, time
import psycopg

BIN, LABEL = sys.argv[1], sys.argv[2]
PORT = 21304
DATA = os.path.expanduser("~/bench/lb-16g-data-" + LABEL)
LOG = open(os.path.expanduser("~/bench/lb-16g-" + LABEL + ".log"), "wb")
env = dict(os.environ)
env["ESUYO_QUERY_MEMORY_LIMIT_BYTES"] = "2147483648"
env["ESUYO_TOTAL_MEMORY_LIMIT_BYTES"] = "4294967296"
env["ESUYO_AUTH_THROTTLE"] = "off"
p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "trust", "--role", "standalone", "--repl-listen", "off"],
                     stdout=LOG, stderr=LOG, start_new_session=True, env=env)


def hwm():
    with open(f"/proc/{p.pid}/status") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    return -1


try:
    dsn = f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo connect_timeout=2"
    for _ in range(120):
        try:
            c = psycopg.connect(dsn, autocommit=True); break
        except Exception:
            time.sleep(0.25)
    else:
        raise RuntimeError("server did not start")
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS big")
    cur.execute("CREATE TABLE big (id LONG, sym SYMBOL)")
    t = time.time()
    with cur.copy("COPY big FROM STDIN") as cp:
        buf = []
        for i in range(20000000):
            buf.append(f"{i}\tS\n")
            if len(buf) == 20000:
                cp.write("".join(buf)); buf = []
        if buf:
            cp.write("".join(buf))
    print(f"{LABEL} copy_20m: {time.time()-t:.2f}s HWM={hwm()}kB")
    t = time.time()
    try:
        cur.execute("CREATE UNIQUE INDEX big_id ON big(id)")
        print(f"{LABEL} unique_index_20m: OK {time.time()-t:.2f}s HWM={hwm()}kB")
    except Exception as e:
        print(f"{LABEL} unique_index_20m: ERR {getattr(e,'sqlstate',None)} "
              f"{str(e).strip()[:160]} {time.time()-t:.2f}s HWM={hwm()}kB")
    t = time.time()
    try:
        cur.execute("WITH v(a) AS (VALUES " + ",".join(f"({i})" for i in range(1000000)) +
                    ") SELECT count(*) FROM v")
        cur.fetchall()
        print(f"{LABEL} values_1m: OK {time.time()-t:.2f}s HWM={hwm()}kB")
    except Exception as e:
        print(f"{LABEL} values_1m: ERR {getattr(e,'sqlstate',None)} "
              f"{str(e).strip()[:140]} {time.time()-t:.2f}s HWM={hwm()}kB")
    c.close()
finally:
    os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    try:
        p.wait(timeout=10)
    except Exception:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
    print("DONE", LABEL)
