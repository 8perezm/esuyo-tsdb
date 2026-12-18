#!/usr/bin/env python3
"""Step-1 reproduction on pristine main (dev-03): >256MiB data set,
add-node failure + leader peak RSS. Usage: repro_pristine.py <server-bin> <base> <target_mib>"""
import os, subprocess, sys, time, signal, shutil

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN = sys.argv[1]
BASE = sys.argv[2]
TARGET_MIB = int(sys.argv[3]) if len(sys.argv) > 3 else 600
PG1, R1, PG2, R2 = 23210, 23211, 23212, 23213
COLS = 12  # double columns after ts


def start(args, log):
    f = open(log, "ab")
    p = subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
    return p


def wait_pg(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", connect_timeout=2) as c:
                c.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(0.5)
    return False


def rss_hwm_kb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except FileNotFoundError:
        return -1
    return -1


def dir_bytes(root):
    tot = 0
    for dp, dns, fns in os.walk(root):
        if "wal" in dns and os.path.samefile(dp, root):
            dns.remove("wal")
        for fn in fns:
            try:
                tot += os.path.getsize(os.path.join(dp, fn))
            except OSError:
                pass
    return tot


def main():
    if os.path.exists(BASE):
        shutil.rmtree(BASE)
    os.makedirs(BASE)
    secret = os.path.join(BASE, "secret")
    open(secret, "w").write("snap1-repro-secret\n")
    n1 = os.path.join(BASE, "n1")
    n2 = os.path.join(BASE, "n2")
    peer1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
    peer2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"
    common = ["--auth", "trust", "--cluster-secret-file", secret]
    # Leader bootstraps as a single-voter cluster (a 2-voter bootstrap
    # with node2 down can never reach quorum to commit the bootstrap).
    p1 = start([BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}",
                "--raft-id", "1", "--raft-peer", peer1,
                "--repl-listen", f"127.0.0.1:{R1}"] + common, os.path.join(BASE, "n1.log"))
    print(f"leader pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    # Build >target MiB of real column data: 3 daily partitions.
    row_bytes = 8 + COLS * 8  # ts + doubles (decode overhead aside)
    rows_per_day = (TARGET_MIB * 1024 * 1024 // 3) // row_bytes
    colnames = ", ".join(["ts"] + [f"c{i}" for i in range(COLS)])
    placeholders = ", ".join(["%s"] * (COLS + 1))
    with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo", autocommit=True) as conn:
        # Wait for leader election to settle (first statement can hit
        # "leader state machine lagging" while the bootstrap applies).
        ddl = f"CREATE TABLE wide (ts TIMESTAMP, " + ", ".join(f"c{i} DOUBLE" for i in range(COLS)) + ")"
        t_end = time.time() + 120
        while True:
            try:
                conn.execute(ddl)
                break
            except Exception as e:
                if time.time() > t_end:
                    raise
                print(f"create retry: {e}", flush=True)
                time.sleep(2)
        t0 = time.time()
        total = 0
        for day in (11, 12, 13):
            with conn.cursor() as cur:
                with cur.copy(f"COPY wide ({colnames}) FROM STDIN") as cp:
                    for chunk_start in range(0, rows_per_day, 100000):
                        lines = []
                        for i in range(chunk_start, min(chunk_start + 100000, rows_per_day)):
                            vals = "\t".join([f"2026-12-{day} 10:00:00"] + [f"{(i % 1000) + j}.5" for j in range(COLS)])
                            lines.append(vals)
                        cp.write("\n".join(lines) + "\n")
                        total += len(lines)
            print(f"day {day} copied, total rows={total} elapsed={time.time()-t0:.1f}s", flush=True)
        conn.execute("DELETE FROM wide WHERE c0 < 5.0")
        conn.execute("UPDATE wide SET c1 = c1 + 1.0 WHERE c0 < 3.0")
        cnt = conn.execute("SELECT COUNT(*) FROM wide").fetchone()[0]
        print(f"live rows={cnt}", flush=True)
    sz = dir_bytes(n1)
    print(f"DATA_BYTES_EXCL_WAL={sz} ({sz/1048576:.1f} MiB) target={TARGET_MIB} MiB", flush=True)
    # Scale check: snapshot package is the staged tree, roughly data size.
    # Start empty node2 and add-node it.
    p2 = start([BIN, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}",
                "--raft-id", "2", "--raft-peer", peer1, "--raft-peer", peer2,
                "--repl-listen", f"127.0.0.1:{R2}"] + common, os.path.join(BASE, "n2.log"))
    print(f"node2 pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    time.sleep(3)
    before = rss_hwm_kb(p1.pid)
    t0 = time.time()
    adm = subprocess.run([BIN, "admin", "--addr", f"127.0.0.1:{R1}", "--cluster-secret-file", secret,
                          "add-node", f"2=127.0.0.1:{R2}"], capture_output=True, text=True, timeout=120)
    print(f"ADDNODE_RC={adm.returncode} elapsed={time.time()-t0:.1f}s out={adm.stdout.strip()!r} err={adm.stderr.strip()!r}", flush=True)
    # Trigger snapshot build explicitly too (measures build RSS even if transfer fails early).
    adm2 = subprocess.run([BIN, "admin", "--addr", f"127.0.0.1:{R1}", "--cluster-secret-file", secret,
                           "snapshot"], capture_output=True, text=True, timeout=300)
    print(f"SNAPSHOT_RC={adm2.returncode} out={adm2.stdout.strip()!r} err={adm2.stderr.strip()!r}", flush=True)
    time.sleep(10)
    peak = rss_hwm_kb(p1.pid)
    print(f"LEADER_RSS_HWM_BEFORE_KB={before} AFTER_KB={peak} ({peak/1024:.0f} MiB)", flush=True)
    # Node2 state?
    try:
        with psycopg.connect(f"host=127.0.0.1 port={PG2} user=esuyo dbname=esuyo", connect_timeout=5) as c:
            try:
                got = c.execute("SELECT COUNT(*) FROM wide").fetchone()[0]
            except Exception as e:
                got = f"ERR {e}"
        print(f"NODE2_ROWS={got}", flush=True)
    except Exception as e:
        print(f"NODE2_CONNECT_ERR={e}", flush=True)
    for p in (p1, p2):
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            pass
    time.sleep(2)
    for name in ("n1.log", "n2.log"):
        path = os.path.join(BASE, name)
        if os.path.exists(path):
            lines = open(path, errors="replace").read().splitlines()
            hits = [l for l in lines if "snapshot" in l.lower() or "too large" in l.lower() or "frame" in l.lower() or "error" in l.lower()]
            print(f"--- {name} snapshot/error lines ({len(hits)}) ---", flush=True)
            for l in hits[-25:]:
                print(l, flush=True)


if __name__ == "__main__":
    main()
