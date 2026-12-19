#!/usr/bin/env python3
"""Round-4 performance harness (laptop, under ~/bench/run/quiet).

Measures:
  * offline backup of a synthetic 5.00 GiB table (33 LONG cols x 20.33M rows)
  * online backup of the same 5.00 GiB table
  * INSERT / COPY throughput
for the branch binary vs the main binary in alternating order.

Run:
  ESUYO_NEW_BIN=.../new/esuyo-server ESUYO_MAIN_BIN=.../main/esuyo-server \
  RB_ROOT=/dev/shm/review-backup4-run/perf RB_PORT0=20649 \
  PYTHONPATH=$HOME/bench/pyclient python3 perf.py
"""
import os, sys, time, json, shutil, subprocess, statistics

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))

NEW = os.environ["ESUYO_NEW_BIN"]
MAIN = os.environ["ESUYO_MAIN_BIN"]
os.environ.setdefault("ESUYO_BIN", NEW)
import rb  # noqa: E402

ROOT = os.path.abspath(os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/perf"))
ROWS = 20_300_000
COLS = 33
COL_BYTES = ROWS * 8
TOTAL_BYTES = COL_BYTES * COLS
TB_PG = os.path.join(ROOT, "tmpl")
DATA = os.path.join(ROOT, "data")


def log_name(binpath):
    return "new" if binpath == NEW else "main"


def sh(args, **kw):
    return subprocess.run(args, capture_output=True, text=True, **kw)


def gen():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT, exist_ok=True)
    rb.ROOT = ROOT
    rb.BIN = NEW
    s = rb.Server("tmpl", data_dir=TB_PG).start()
    try:
        c = s.conn(); cur = c.cursor()
        coldefs = ", ".join(f"c{i} LONG" for i in range(32))
        cur.execute(f"CREATE TABLE big (id LONG, {coldefs})")
        vals = ", ".join("0" for _ in range(COLS))
        for _ in range(10):
            cur.execute(f"INSERT INTO big VALUES ({vals})")
        c.close()
    finally:
        s.stop()
    shutil.copytree(TB_PG, DATA)
    part = os.path.join(DATA, "1970.01.01", "big")
    for name in sorted(os.listdir(part)):
        p = os.path.join(part, name)
        if name.startswith(".") or not os.path.isfile(p):
            continue
        with open(p, "wb") as f:
            chunk = b"\x00" * (1024 * 1024)
            rem = COL_BYTES
            while rem > 0:
                n = min(len(chunk), rem)
                f.write(chunk if n == len(chunk) else chunk[:n])
                rem -= n
    for p in (os.path.join(part, ".checksums"),):
        try: os.remove(p)
        except FileNotFoundError: pass
    shutil.rmtree(os.path.join(DATA, "wal"), ignore_errors=True)
    try: os.remove(os.path.join(DATA, ".repl_state"))
    except FileNotFoundError: pass
    # Boot once so the server writes the real .checksums for the 5 GiB tree.
    t0 = time.time()
    s = rb.Server("gencheck", data_dir=DATA).start()
    try:
        c = s.conn(); cur = c.cursor()
        cnt = rb.sql1(cur, "SELECT count(*) FROM big")[0][0]
        c.close()
    finally:
        s.stop()
    sidecar = os.path.join(part, ".checksums")
    entries = len(open(sidecar, "rb").read().splitlines()) - 1 if os.path.isfile(sidecar) else 0
    print(f"GEN rows={ROWS} cols={COLS} bytes={TOTAL_BYTES} count={cnt} sidecar_entries={entries} "
          f"gen_secs={time.time()-t0:.1f}", flush=True)
    assert cnt == ROWS and entries == COLS, (cnt, entries)


def timed_backup_cli(binpath, args, dest):
    shutil.rmtree(dest, ignore_errors=True)
    t0 = time.time()
    p = sh([binpath, "admin"] + args)
    dt = time.time() - t0
    ok = p.returncode == 0 and os.path.isdir(dest)
    tail = ((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-1:] or [""]
    shutil.rmtree(dest, ignore_errors=True)
    return ok, dt, tail[0][:120]


def offline_phase():
    rb.ROOT = ROOT
    results = []
    order = [NEW, MAIN, MAIN, NEW]
    for i, b in enumerate(order):
        dest = os.path.join(ROOT, f"off-{i}")
        ok, dt, tail = timed_backup_cli(b, ["backup", DATA, dest], dest)
        res = {"binary": log_name(b), "ok": ok, "secs": round(dt, 2),
               "mbps": round(TOTAL_BYTES / 1e6 / dt, 1), "tail": tail}
        print("OFFLINE", json.dumps(res), flush=True)
        results.append(res)
    return results


def online_once(binpath, tag, dest):
    rb.ROOT = ROOT
    rb.BIN = binpath
    d = os.path.join(ROOT, f"online-{tag}")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, exist_ok=True)
    # Use the shared 5 GiB tree; disable WAL sync for speed as on other runs.
    s = rb.Server(f"on-{tag}", data_dir=DATA).start()
    try:
        port = s.port
        shutil.rmtree(dest, ignore_errors=True)
        t0 = time.time()
        p = sh([binpath, "admin", "backup", "--online", dest, "--addr",
                f"127.0.0.1:{port}", "--user", "esuyo"], timeout=300)
        dt = time.time() - t0
        ok = p.returncode == 0 and os.path.isdir(dest)
        tail = ((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-1:] or [""]
        mf = os.path.join(dest, ".esuyo-backup-manifest")
        nfiles = sum(len(fs) for _, _, fs in os.walk(dest))
        nbytes = sum(os.path.getsize(os.path.join(dp, f))
                     for dp, _, fs in os.walk(dest) for f in fs)
        shutil.rmtree(dest, ignore_errors=True)
    finally:
        try: s.stop()
        except Exception: pass
        shutil.rmtree(d, ignore_errors=True)
    return {"binary": log_name(binpath), "ok": ok, "secs": round(dt, 2),
            "mbps": round(TOTAL_BYTES / 1e6 / dt, 1), "files": nfiles, "bytes": nbytes,
            "tail": (tail[0][:140] if tail else "")}


def online_phase():
    results = []
    order = [NEW, MAIN, MAIN, NEW]
    for i, b in enumerate(order):
        res = online_once(b, f"{log_name(b)}-{i}", os.path.join(ROOT, f"on-bk-{i}"))
        print("ONLINE", json.dumps(res), flush=True)
        results.append(res)
    return results


def sql_once(binpath, tag):
    rb.ROOT = ROOT
    rb.BIN = binpath
    data = os.path.join(ROOT, f"sql-{tag}")
    shutil.rmtree(data, ignore_errors=True)
    s = rb.Server(f"sql-{tag}", data_dir=data).start()
    out = {}
    try:
        c = s.conn(); cur = c.cursor()
        # INSERT: single-row autocommit inserts, 40k rows.
        cur.execute("CREATE TABLE ti (id LONG, v LONG)")
        n_ins = 40000
        t0 = time.time()
        for i in range(n_ins):
            cur.execute("INSERT INTO ti VALUES (%s, %s)", (i, i * 7))
        out["insert_secs"] = round(time.time() - t0, 3)
        out["insert_rows"] = n_ins
        # COPY: 2M two-column rows in chunks through psycopg COPY.
        cur.execute("CREATE TABLE tc (id LONG, v LONG)")
        n_copy = 2_000_000
        chunk_rows = 20000
        line0 = "0\t0\n"
        block = "".join(f"{i}\t{i}\n" for i in range(chunk_rows))
        t0 = time.time()
        with cur.copy("COPY tc (id, v) FROM STDIN") as cp:
            for base in range(0, n_copy, chunk_rows):
                cp.write(block.encode())
        out["copy_secs"] = round(time.time() - t0, 3)
        out["copy_rows"] = n_copy
        cnt = rb.sql1(cur, "SELECT count(*) FROM tc")[0][0]
        out["copy_count"] = cnt
        c.close()
    finally:
        try: s.stop()
        except Exception: pass
        shutil.rmtree(data, ignore_errors=True)
    out["binary"] = log_name(binpath)
    return out


def sql_phase():
    results = []
    # 3 alternations: (A,B), (B,A), (A,B)
    seq = [(NEW, MAIN), (MAIN, NEW), (NEW, MAIN)]
    for i, pair in enumerate(seq):
        for j, b in enumerate(pair):
            r = sql_once(b, f"{log_name(b)}-{i}-{j}")
            print("SQL", json.dumps(r), flush=True)
            results.append(r)
    return results


def summarize():
    # Print paired ratios from collected lines instead? Keep simple in main.
    pass


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "all"
    if phase in ("all", "gen"):
        gen()
    if phase in ("all", "offline"):
        offline_phase()
    if phase in ("all", "online"):
        online_phase()
    if phase in ("all", "sql"):
        sql_phase()


if __name__ == "__main__":
    main()
