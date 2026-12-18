import os, subprocess, sys, time, shutil, signal
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat9_instr.py <binary> <label> <mode: prepared|param> <n> <outpref>
BIN, LABEL, MODE, N, OUTPREF = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
PORT = 23371
DATA = f"/dev/shm/cat9-instr-{LABEL}"
shutil.rmtree(DATA, ignore_errors=True)
log = open(os.path.expanduser(f"~/bench/catalog9/instr-{LABEL}.log"), "wb")
srv = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                        "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
try:
    conn = None
    for _ in range(120):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, "server did not start"
    cur = conn.cursor()
    cur.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    with open("/dev/shm/catalog6-copy1m.csv", "rb") as f:
        with cur.copy("COPY trades FROM STDIN WITH (FORMAT csv)") as cp:
            while chunk := f.read(1 << 20):
                cp.write(chunk)
    conn.close()
    tids = ",".join(os.listdir(f"/proc/{srv.pid}/task"))
    print(f"{LABEL} pid={srv.pid} tids={tids}", flush=True)
    # instruction count over the client workload (server tids only)
    stat_txt = f"{OUTPREF}-stat.txt"
    t0 = time.time()
    r = subprocess.run(["perf", "stat", "-e", "instructions", "-p", tids, "-o", stat_txt,
                        "python3", os.path.expanduser("~/bench/catalog9/cat9_client.py"),
                        str(PORT), MODE, str(N)], capture_output=True, text=True, timeout=600)
    wall = time.time() - t0
    print(r.stdout.strip(), f"perf_rc={r.returncode} wall={wall:.2f}s", flush=True)
    if r.returncode != 0:
        print("PERF STDERR:", r.stderr[-500:], flush=True)
    # sampling profile over a second identical workload
    datafile = f"{OUTPREF}.data"
    rec = subprocess.Popen(["perf", "record", "-g", "-p", tids, "-o", datafile, "--", "sleep", "120"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.0)
    r2 = subprocess.run(["python3", os.path.expanduser("~/bench/catalog9/cat9_client.py"),
                         str(PORT), MODE, str(N)], capture_output=True, text=True, timeout=600)
    print(r2.stdout.strip(), flush=True)
    rec.send_signal(signal.SIGINT)
    try:
        rec.wait(timeout=30)
    except Exception:
        rec.kill()
    rep = subprocess.run(["perf", "report", "-i", datafile, "--stdio", "--percent-limit", "0.2"],
                         capture_output=True, text=True, timeout=300)
    with open(f"{OUTPREF}-profile.txt", "w") as f:
        f.write(rep.stdout)
    print(f"{LABEL} {MODE} N={N} INSTR DONE", flush=True)
finally:
    srv.terminate()
    try:
        srv.wait(timeout=10)
    except Exception:
        srv.kill()
    shutil.rmtree(DATA, ignore_errors=True)
