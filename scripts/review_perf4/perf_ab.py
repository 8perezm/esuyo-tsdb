#!/usr/bin/env python3
"""A/B/A/B timing: COPY 5M+UNIQUE, 100k single-row INSERT+UNIQUE, Q15-style
SAMPLE BY 1s. Binaries passed as argv label=path pairs, run in argv order
(caller orders new,old,perf3,new,old,perf3 for interleaving)."""
import subprocess, sys, os, time, socket, io, shutil
import psycopg

PORT = 19970
WORKROOT = "/dev/shm/perf4-work/benchab"


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=15)


def run_one(label, binpath, seq, copy_txt, sample_txt):
    work = os.path.join(WORKROOT, f"{label}-{seq}")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work, exist_ok=True)
    log = open(os.path.join(work, "srv.log"), "wb")
    srv = subprocess.Popen([binpath, "--data-dir", os.path.join(work, "data"), "--auth", "trust",
                            "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=subprocess.STDOUT)
    try:
        t0 = time.time()
        while time.time() - t0 < 60:
            try:
                with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
            except OSError: time.sleep(0.1)
        time.sleep(0.5)
        c = conn(); cur = c.cursor()
        cur.execute("CREATE TABLE uq (a LONG, v LONG)")
        cur.execute("CREATE UNIQUE INDEX uq_uq ON uq (a)")
        # COPY 5M + UNIQUE
        t = time.perf_counter()
        bio = io.BytesIO(copy_txt)
        with cur.copy("COPY uq FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20): cp.write(ch)
        copy_s = time.perf_counter() - t
        cur.execute("SELECT count(*) FROM uq"); cnt = cur.fetchone()[0]
        # 100k single-row INSERTs (fresh keys)
        t = time.perf_counter()
        for i in range(100000):
            cur.execute("INSERT INTO uq VALUES (%s,%s)", (10_000_000 + i, i))
        ins_s = time.perf_counter() - t
        # Q15-style dense SAMPLE BY
        cur.execute("CREATE TABLE ms (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        bio = io.BytesIO(sample_txt)
        with cur.copy("COPY ms FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20): cp.write(ch)
        q15s = []
        for _ in range(2):
            t = time.perf_counter()
            cur.execute("SELECT ts, count(*), first(px), last(px), min(px), max(px), sum(qty) FROM ms SAMPLE BY 1s")
            rows = cur.fetchall()
            q15s.append(time.perf_counter() - t)
        print(f"RESULT label={label} seq={seq} copy5m_s={copy_s:.2f} copy_rows_s={5_000_000/copy_s:.0f} "
              f"count={cnt} insert100k_s={ins_s:.2f} insert_rows_s={100000/ins_s:.0f} "
              f"q15_s={min(q15s):.3f} q15_rows={len(rows)}", flush=True)
        c.close()
    finally:
        srv.terminate()
        try: srv.wait(timeout=10)
        except Exception: srv.kill()
        shutil.rmtree(work, ignore_errors=True)


def main():
    pairs = []
    for a in sys.argv[1:]:
        label, path = a.split("=", 1); pairs.append((label, path))
    print("generating datasets...", flush=True)
    copy_txt = "".join(f"{i},{i}\n" for i in range(5_000_000)).encode()
    sample_lines = []
    for i in range(1_500_000):
        d = 1 + (i % 2); sec = (i * 37) % 86400
        sample_lines.append(f"2024-03-0{d} {sec//3600:02d}:{(sec//60)%60:02d}:{sec%60:02d}.{i%1000000:06d},S{i%50:02d},{i%101}.5,{i%97}")
    sample_txt = ("\n".join(sample_lines) + "\n").encode()
    os.makedirs(WORKROOT, exist_ok=True)
    for seq, (label, path) in enumerate(pairs):
        run_one(label, path, seq, copy_txt, sample_txt)


if __name__ == "__main__":
    main()
