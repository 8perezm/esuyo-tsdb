#!/usr/bin/env python3
"""Round-5 performance harness (laptop, each phase under ~/bench/run/quiet).

Phases:
  gen      build the synthetic 5.36 GiB / 33-column tree + real .checksums
  off      N alternating offline backups (new vs old), delete dest each time
  ver      N alternating verifications (build one backup per binary once)
  on       online backup wall time with 1 and 8 concurrent writers
  sql      INSERT 100k / COPY 5M new vs old
  lat      p99 INSERT latency on a live server while an online backup runs

Env: ESUYO_NEW_BIN, ESUYO_OLD_BIN (pre-fix main-equivalent), RB_ROOT,
PAIRS (default 5), PORT_BASE (default 21120).
"""
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
NEW = os.environ["ESUYO_NEW_BIN"]
OLD = os.environ["ESUYO_OLD_BIN"]
os.environ.setdefault("ESUYO_BIN", NEW)
import rb  # noqa: E402

ROOT = os.path.abspath(os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/perf"))
ROWS = 20_300_001
COLS = 33
COL_BYTES = ROWS * 8
TOTAL_BYTES = COL_BYTES * COLS
PAIRS = int(os.environ.get("PAIRS", "5"))
PORT_BASE = int(os.environ.get("PORT_BASE", "21120"))
DATA = os.path.join(ROOT, "data")
TB_PG = os.path.join(ROOT, "tmpl")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT


def sh(args, **kw):
    return subprocess.run(args, capture_output=True, text=True, **kw)


def tag(binary):
    return "new" if binary == NEW else "old"


def free_check():
    out = sh(["df", "-h", "/dev/shm"]).stdout.strip().splitlines()[-1]
    print("SHM", out, flush=True)


def gen():
    free_check()
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT, exist_ok=True)
    rb.ROOT = ROOT
    rb.BIN = NEW
    rb.PORT0 = PORT_BASE
    s = rb.Server("tmpl", data_dir=TB_PG).start()
    try:
        c = s.conn(); cur = c.cursor()
        coldefs = ", ".join(f"c{i} LONG" for i in range(COLS - 1))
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
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
    shutil.rmtree(os.path.join(DATA, "wal"), ignore_errors=True)
    try:
        os.remove(os.path.join(DATA, ".repl_state"))
    except FileNotFoundError:
        pass
    t0 = time.time()
    s = rb.Server("gencheck", data_dir=DATA).start()
    sidecar = os.path.join(part, ".checksums")
    try:
        c = s.conn(); cur = c.cursor()
        cnt = rb.sql1(cur, "SELECT count(*) FROM big")[0][0]
        # The periodic checkpoint needs >=1024 applied WAL records and
        # a 2 s interval before it writes every partition's .checksums.
        # Drive it with a small throwaway table; `big` itself is static.
        cur.execute("CREATE TABLE cp (id LONG, v LONG)")
        for i in range(1500):
            cur.execute("INSERT INTO cp VALUES (%s, %s)", (i, i))
        for _ in range(60):
            if os.path.isfile(sidecar):
                break
            time.sleep(0.5)
        try:
            cur.execute("DROP TABLE cp")
        except Exception:
            pass
        c.close()
    finally:
        s.stop()
    entries = (sum(1 for ln in open(sidecar, "rb").read().splitlines()
                   if not ln.startswith(b"#")) if os.path.isfile(sidecar) else 0)
    print(f"GEN rows={cnt} cols={COLS} bytes={TOTAL_BYTES} sidecar_entries={entries} "
          f"gen_secs={time.time()-t0:.1f}", flush=True)
    assert cnt == ROWS and entries == COLS, (cnt, entries)
    free_check()


def timed_cli(binary, args, dest):
    shutil.rmtree(dest, ignore_errors=True)
    t0 = time.time()
    p = sh([binary, "admin"] + args, timeout=600)
    dt = time.time() - t0
    ok = p.returncode == 0
    tail = ((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-1:] or [""]
    return ok, dt, tail[0][:180], os.path.isdir(dest), dest


def back_and_remove(binary, dest):
    ok, dt, tail, exists, _ = timed_cli(binary, ["backup", DATA, dest], dest)
    size = sum(os.path.getsize(os.path.join(dp, f))
               for dp, _, fs in os.walk(dest) for f in fs) if exists else 0
    shutil.rmtree(dest, ignore_errors=True)
    return {"bin": tag(binary), "rc0": ok, "secs": round(dt, 2),
            "mbps": round(size / 1e6 / dt, 1), "bytes": size, "tail": tail}


def off():
    free_check()
    for i in range(PAIRS):
        for binary in ((NEW, OLD) if i % 2 == 0 else (OLD, NEW)):
            r = back_and_remove(binary, os.path.join(ROOT, f"off-{i}-{tag(binary)}"))
            print("OFF", json.dumps(r), flush=True)
    free_check()


def ver():
    free_check()
    # One backup per binary, then verify each PAIRS times alternating.
    bks = {}
    for binary in (NEW, OLD):
        d = os.path.join(ROOT, f"ver-src-{tag(binary)}")
        ok, dt, tail, exists, _ = timed_cli(binary, ["backup", DATA, d], d)
        bks[binary] = d
        print("VER-SRC", tag(binary), ok, dt, exists, tail, flush=True)
    for i in range(PAIRS):
        for binary in ((NEW, OLD) if i % 2 == 0 else (OLD, NEW)):
            dest = bks[binary]
            t0 = time.time()
            p = sh([binary, "admin", "verify", dest], timeout=600)
            dt = time.time() - t0
            print("VER", json.dumps({"bin": tag(binary), "rc": p.returncode,
                                     "secs": round(dt, 2),
                                     "tail": ((p.stdout or "") + (p.stderr or "")).strip()[-160:]}),
                  flush=True)
    for d in bks.values():
        shutil.rmtree(d, ignore_errors=True)
    free_check()


def online_once(binary, writers, tagname):
    rb.BIN = binary
    rb.PORT0 = PORT_BASE
    d = os.path.join(ROOT, f"on-{tagname}")
    shutil.rmtree(d, ignore_errors=True)
    s = rb.Server(f"on5-{tagname}", data_dir=DATA).start()
    threads = []
    stop = threading.Event()
    try:
        def writer(wid):
            try:
                c = s.conn(); cur = c.cursor()
                n = 50_000_000 + wid
                while not stop.is_set():
                    try:
                        cur.execute("INSERT INTO big (id) VALUES (%s)", (n,))
                        n += 1
                    except Exception:
                        time.sleep(0.05)
            except Exception:
                pass
        for i in range(writers):
            t = threading.Thread(target=writer, args=(i,), daemon=True)
            t.start(); threads.append(t)
        time.sleep(0.3)
        dest = os.path.join(ROOT, f"on-bk-{tagname}")
        shutil.rmtree(dest, ignore_errors=True)
        t0 = time.time()
        p = sh([binary, "admin", "backup", "--online", dest, "--addr",
                f"127.0.0.1:{s.port}", "--user", "esuyo"], timeout=600)
        dt = time.time() - t0
        nfiles = sum(len(fs) for _, _, fs in os.walk(dest)) if os.path.isdir(dest) else 0
        nbytes = sum(os.path.getsize(os.path.join(dp, f))
                     for dp, _, fs in os.walk(dest) for f in fs) if os.path.isdir(dest) else 0
        tail = ((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-1:] or [""]
        shutil.rmtree(dest, ignore_errors=True)
        return {"bin": tag(binary), "writers": writers, "rc": p.returncode,
                "secs": round(dt, 2), "mbps": round(nbytes / 1e6 / dt, 1),
                "files": nfiles, "bytes": nbytes, "tail": tail[0][:160]}
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=5)
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(d, ignore_errors=True)


def on():
    free_check()
    binaries = (NEW,) if os.environ.get("ONLY_NEW") == "1" else (NEW, OLD)
    for binary in binaries:
        for w in (1, 8):
            print("ON", json.dumps(online_once(binary, w, f"{tag(binary)}-w{w}")), flush=True)
    free_check()


def sql_once(binary, name):
    rb.BIN = binary
    rb.PORT0 = PORT_BASE
    data = os.path.join(ROOT, f"sql-{name}")
    shutil.rmtree(data, ignore_errors=True)
    s = rb.Server(f"sql5-{name}", data_dir=data).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE ti (id LONG, v LONG)")
        n_ins = 100_000
        t0 = time.time()
        for i in range(n_ins):
            cur.execute("INSERT INTO ti VALUES (%s, %s)", (i, i * 7))
        ins = time.time() - t0
        cur.execute("CREATE TABLE tc (id LONG, v LONG)")
        n_copy = 5_000_000
        chunk = 20_000
        block = "".join(f"{i}\t{i}\n" for i in range(chunk)).encode()
        t0 = time.time()
        with cur.copy("COPY tc (id, v) FROM STDIN") as cp:
            for base in range(0, n_copy, chunk):
                cp.write(block)
        cpy = time.time() - t0
        cnt = rb.sql1(cur, "SELECT count(*) FROM tc")[0][0]
        c.close()
        return {"bin": tag(binary), "insert_secs": round(ins, 3), "insert_rows": n_ins,
                "copy_secs": round(cpy, 3), "copy_rows": n_copy, "copy_count": cnt}
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(data, ignore_errors=True)


def sql():
    for i in range(3):
        for binary in ((NEW, OLD) if i % 2 == 0 else (OLD, NEW)):
            print("SQL", json.dumps(sql_once(binary, f"{tag(binary)}-{i}")), flush=True)


def lat_phase(binary, name, with_backup):
    """p99 of single-row INSERT latency, idle vs during online backup."""
    rb.BIN = binary
    rb.PORT0 = PORT_BASE
    data = os.path.join(ROOT, f"lat-{name}")
    shutil.rmtree(data, ignore_errors=True)
    s = rb.Server(f"lat5-{name}", data_dir=data).start()
    lat = []
    stop = threading.Event()
    bg = None
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE lat_t (id LONG, v LONG)")
        if with_backup:
            def run_backup():
                dest = os.path.join(ROOT, f"lat-bk-{name}")
                shutil.rmtree(dest, ignore_errors=True)
                p = sh([binary, "admin", "backup", "--online", dest, "--addr",
                        f"127.0.0.1:{s.port}", "--user", "esuyo"], timeout=300)
                shutil.rmtree(dest, ignore_errors=True)
            bg = threading.Thread(target=run_backup, daemon=True)
            bg.start()
            time.sleep(0.5)
        for i in range(2000):
            t0 = time.time()
            cur.execute("INSERT INTO lat_t VALUES (%s, %s)", (i, i))
            lat.append((time.time() - t0) * 1000)
        c.close()
    finally:
        stop.set()
        if bg:
            bg.join(timeout=300)
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(data, ignore_errors=True)
    lat.sort()
    return {"bin": tag(binary), "with_backup": with_backup, "n": len(lat),
            "p50_ms": round(lat[len(lat)//2], 3),
            "p99_ms": round(lat[int(len(lat)*0.99)], 3),
            "max_ms": round(lat[-1], 3)}


def lat():
    for binary in (NEW, OLD):
        print("LAT", json.dumps(lat_phase(binary, f"{tag(binary)}-idle", False)), flush=True)
        print("LAT", json.dumps(lat_phase(binary, f"{tag(binary)}-bk", True)), flush=True)


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "all"
    {"gen": gen, "off": off, "ver": ver, "on": on, "sql": sql, "lat": lat}[phase]()
    print(f"SPEED5-{phase.upper()}-DONE", flush=True)


if __name__ == "__main__":
    main()
