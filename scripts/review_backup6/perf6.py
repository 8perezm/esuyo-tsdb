#!/usr/bin/env python3
"""Review-backup5 F2 measurements (laptop, under ~/bench/run/quiet):

  gen   build a 10M-row x 16-col tree (1.28 GiB logical, sparse zeros)
        + real .checksums sidecar
  off   offline backup wall/MB-s at ESUYO_BACKUP_THREADS unset(=default
        min(8,cores/2)), 8 and 2, alternating reps, dest deleted each
  lat   p99 single-row INSERT latency idle vs during an online backup
        of the big tree; also reports the online backup wall time

Env: ESUYO_BIN, RB_ROOT (default /dev/shm/fix-backup5-perf).
"""
import json
import os
import shutil
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
BIN = os.environ["ESUYO_BIN"]
os.environ.setdefault("ESUYO_BIN", BIN)
import rb  # noqa: E402

ROOT = os.path.abspath(os.environ.get("RB_ROOT", "/dev/shm/fix-backup5-perf"))
ROWS = 10_000_000
COLS = 16
COL_BYTES = ROWS * 8
PORT = 21420
DATA = os.path.join(ROOT, "data")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT
rb.BIN = BIN
rb.PORT0 = PORT


def sh(args, env=None, timeout=600):
    e = dict(os.environ)
    if env:
        e.update(env)
    return subprocess.run(args, capture_output=True, text=True, env=e, timeout=timeout)


def gen():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    tmpl = os.path.join(ROOT, "tmpl")
    s = rb.Server("perf6-tmpl", data_dir=tmpl).start()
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
    shutil.copytree(tmpl, DATA)
    shutil.rmtree(tmpl)
    part = os.path.join(DATA, "1970.01.01", "big")
    for name in sorted(os.listdir(part)):
        p = os.path.join(part, name)
        if name.startswith(".") or not os.path.isfile(p):
            continue
        with open(p, "r+b") as f:
            f.seek(COL_BYTES - 1)
            f.write(b"\0")
    shutil.rmtree(os.path.join(DATA, "wal"), ignore_errors=True)
    try:
        os.remove(os.path.join(DATA, ".repl_state"))
    except FileNotFoundError:
        pass
    sidecar = os.path.join(part, ".checksums")
    s = rb.Server("perf6-gen", data_dir=DATA).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE cp (id LONG, v LONG)")
        for i in range(1500):
            cur.execute("INSERT INTO cp VALUES (%s, %s)", (i, i))
        for _ in range(60):
            if os.path.isfile(sidecar):
                break
            time.sleep(0.5)
        c.close()
    finally:
        s.stop()
    entries = 0
    if os.path.isfile(sidecar):
        entries = sum(1 for ln in open(sidecar, "rb").read().splitlines()
                      if not ln.startswith(b"#"))
    print(f"GEN rows={ROWS} cols={COLS} logical_bytes={COL_BYTES*COLS} "
          f"sidecar_entries={entries}", flush=True)
    assert entries == COLS, entries


def off_once(label, env):
    dest = os.path.join(ROOT, f"off-{label}")
    shutil.rmtree(dest, ignore_errors=True)
    t0 = time.time()
    p = sh([BIN, "admin", "backup", DATA, dest], env=env)
    dt = time.time() - t0
    size = sum(os.path.getsize(os.path.join(dp, f))
               for dp, _, fs in os.walk(dest) for f in fs) if os.path.isdir(dest) else 0
    tail = ((p.stdout or "") + (p.stderr or "")).strip().splitlines()[-1:] or [""]
    shutil.rmtree(dest, ignore_errors=True)
    print("OFF", json.dumps({"label": label, "rc": p.returncode,
                             "secs": round(dt, 2),
                             "mbps": round(size / 1e6 / dt, 1),
                             "bytes": size, "tail": tail[0][:160]}), flush=True)


def off():
    configs = [("default", {}), ("t8", {"ESUYO_BACKUP_THREADS": "8"}),
               ("t2", {"ESUYO_BACKUP_THREADS": "2"})]
    for rep in range(2):
        for label, env in (configs if rep == 0 else configs[::-1]):
            off_once(f"{label}-{rep}", env)


def lat_phase(with_backup):
    data = os.path.join(ROOT, "lat-data")
    shutil.rmtree(data, ignore_errors=True)
    shutil.copytree(DATA, data)
    s = rb.Server(f"perf6-lat-{with_backup}", data_dir=data).start()
    lat = []
    bg = None
    bk_secs = [None]
    bk_rc = [None]
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE lat_t (id LONG, v LONG)")
        if with_backup:
            def run_backup():
                dest = os.path.join(ROOT, "lat-bk")
                shutil.rmtree(dest, ignore_errors=True)
                t0 = time.time()
                p = sh([BIN, "admin", "backup", "--online", dest, "--addr",
                        f"127.0.0.1:{s.port}", "--user", "esuyo"], timeout=600)
                bk_secs[0] = round(time.time() - t0, 2)
                bk_rc[0] = p.returncode
                shutil.rmtree(dest, ignore_errors=True)
            bg = threading.Thread(target=run_backup, daemon=True)
            bg.start()
            time.sleep(0.5)
        i = 0
        while True:
            t0 = time.time()
            cur.execute("INSERT INTO lat_t VALUES (%s, %s)", (i, i))
            lat.append((time.time() - t0) * 1000)
            i += 1
            if with_backup:
                if bk_secs[0] is not None and len(lat) >= 2000:
                    break
                if len(lat) >= 60000:
                    break
            elif len(lat) >= 2000:
                break
        c.close()
    finally:
        if bg:
            bg.join(timeout=600)
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(data, ignore_errors=True)
    lat.sort()
    return {"with_backup": with_backup, "n": len(lat),
            "p50_ms": round(lat[len(lat) // 2], 3),
            "p99_ms": round(lat[int(len(lat) * 0.99)], 3),
            "max_ms": round(lat[-1], 3),
            "backup_secs": bk_secs[0], "backup_rc": bk_rc[0]}


def lat():
    print("LAT", json.dumps(lat_phase(False)), flush=True)
    print("LAT", json.dumps(lat_phase(True)), flush=True)


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "all"
    {"gen": gen, "off": off, "lat": lat}[phase]()
    print(f"PERF6-{phase.upper()}-DONE", flush=True)


if __name__ == "__main__":
    main()
