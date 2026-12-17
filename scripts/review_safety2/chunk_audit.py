#!/usr/bin/env python3
"""Large chunked DELETE / UPDATE kill -9 audit for review/safety2.

Creates a large table, snapshots the clean data dir, then for each kill
delay issues a DELETE (or UPDATE) that spans many chunks, SIGKILLs the
server, restarts TWICE and checks the exact row set against a model:
  * acked statement  -> all predicate rows changed, all others intact;
  * unknown statement -> all-or-nothing (no partial chunk effects).
Also records .repl_state and WAL frame counts at the crash so the phase
(begin / mid-chunks / marker / post-marker / checkpoint) can be described.
A manual-replica variant kills the follower mid-statement.
"""
import argparse, json, pathlib, random, shutil, subprocess, sys, threading, time
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "review_durability"))
import common

FAIL = []
def fail(m):
    FAIL.append(m); print(f"FAIL: {m}", flush=True)

NROWS = 1_000_000
CUT = NROWS // 2          # delete/update the first half
DATES = [f"2026-12-{d:02d}" for d in range(1, 11)]
EXTRA = ["--wal-segment-bytes", "1048576", "--wal-sync", "batch"]

def setup(work, nrows=NROWS):
    data = work / "data"; data.mkdir(parents=True, exist_ok=True)
    port = common.free_port()
    proc, log = common.start_server(data, port, EXTRA, work=work, logname="setup.log")
    try:
        common.wait_up(port, proc, timeout=30)
        import psycopg
        with common.conn(port) as c:
            c.execute("CREATE TABLE big (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            cur = c.cursor()
            with cur.copy("COPY big FROM STDIN WITH (FORMAT text)") as cp:
                # dates cycle so the delete spans many date partitions
                for base in range(0, nrows, 50000):
                    for i in range(base, min(base + 50000, nrows)):
                        cp.write_row([i, f"{DATES[i % len(DATES)]} 10:00:00", f"S{i%5}", i + 0.5])
    finally:
        common.stop_proc(proc)
    return data

def state_snapshot(data):
    p = data / ".repl_state"
    try:
        txt = p.read_text()
        return {k: v for k, v in (l.split("=", 1) for l in txt.splitlines() if "=" in l)}
    except Exception:
        return {}

def wal_frames(data):
    out = {}
    for seg in sorted((data / "wal").glob("*.seg"))[-3:]:
        b = seg.read_bytes(); off = 0; n = 0
        while off + 8 <= len(b):
            ln = int.from_bytes(b[off:off+4], "little")
            if ln < 21 or off + 4 + ln > len(b): break
            off += 4 + ln; n += 1
        out[seg.name] = n
    return out

def verify_exact(port, label, nrows=NROWS, cut=CUT, expect_deleted=None, expect_updated=None, dates=None):
    import psycopg
    dates = dates or DATES
    with common.conn(port) as c:
        ids = [r[0] for r in c.execute("SELECT id FROM big ORDER BY id").fetchall()]
        if len(ids) != len(set(ids)):
            fail(f"{label}: duplicate ids ({len(ids)}/{len(set(ids))})")
        idset = set(ids)
        if expect_deleted:
            want = set(range(cut, nrows))
            if idset != want:
                miss = sorted(want - idset)[:5]; extra = sorted(idset - want)[:5]
                fail(f"{label}: acked DELETE exact-set mismatch missing={miss} extra={extra}")
        else:
            want = set(range(nrows))
            if idset not in (want, set(range(cut, nrows))):
                fail(f"{label}: unknown DELETE partial: {len(idset)} rows")
        if expect_updated:
            rows = c.execute("SELECT id, px FROM big WHERE id < %d ORDER BY id" % cut).fetchall()
            bad = [r for r in rows if r[1] != -1.0][:5]
            if len(rows) != cut or bad:
                fail(f"{label}: acked UPDATE not exact: rows={len(rows)} bad={bad}")
        elif expect_updated is False:
            rows = c.execute("SELECT id, px FROM big WHERE id < %d ORDER BY id" % cut).fetchall()
            nneg = sum(1 for r in rows if r[1] == -1.0)
            if 0 < nneg < len(rows):
                fail(f"{label}: unknown UPDATE partially applied: {nneg}/{len(rows)}")
        # column lengths across all rows
        cnts = c.execute("SELECT count(id), count(ts), count(sym), count(px) FROM big").fetchone()
        if len(set(cnts)) != 1:
            fail(f"{label}: unequal column lengths {cnts}")

def run_kill(base, w, kind, delay, seed, nrows=NROWS):
    rng = random.Random(seed)
    data = w / "data"
    shutil.rmtree(data, ignore_errors=True)
    shutil.copytree(base, data)
    port = common.free_port()
    proc, srvlog = common.start_server(data, port, EXTRA, work=w, logname=f"{kind}-{delay}.log")
    acked = [False]
    def stmt():
        import psycopg
        try:
            with common.conn(port) as c:
                if kind == "delete":
                    c.execute(f"DELETE FROM big WHERE id < {CUT}")
                else:
                    c.execute(f"UPDATE big SET px = -1 WHERE id < {CUT}")
                acked[0] = True
        except Exception as e:
            pass
    th = threading.Thread(target=stmt, daemon=True)
    try:
        common.wait_up(port, proc, timeout=30)
        th.start()
        time.sleep(delay)
        st = state_snapshot(data); wf = wal_frames(data)
        proc.kill(); proc.wait(timeout=10)
        th.join(timeout=3)
    except Exception as e:
        fail(f"{kind}@{delay}: run error {e}"); common.kill_proc(proc); return
    # restart twice
    for r in (1, 2):
        p2, l2 = common.start_server(data, port, EXTRA, work=w, logname=f"{kind}-{delay}-r{r}.log")
        try:
            common.wait_up(port, p2, timeout=30)
            verify_exact(port, f"{kind}@{delay}/r{r}", nrows=nrows,
                         expect_deleted=(kind == "delete" and acked[0]),
                         expect_updated=(True if (kind == "update" and acked[0]) else
                                         (False if kind == "update" else None)))
        except Exception as e:
            fail(f"{kind}@{delay}/r{r}: boot/verify error {type(e).__name__}: {e}; "
                 f"state={st} wal={wf} log={common.tail(l2)!r}")
        finally:
            common.stop_proc(p2)
    print(f"  {kind}@{delay}: acked={acked[0]} state={st} wal={wf}", flush=True)

def replica_kill(base, w, delay, seed):
    sec = w / "secret.txt"; sec.write_text("chunk-replica-secret")
    ld, rd = w / "leader", w / "replica"
    shutil.rmtree(ld, ignore_errors=True); shutil.rmtree(rd, ignore_errors=True)
    shutil.copytree(base, ld); shutil.copytree(base, rd)
    lp, rp = common.free_port(), common.free_port()
    lr, rr = common.free_port(), common.free_port()
    lp_ = common.start_server(ld, lp, ["--role", "leader", "--repl-listen", f"127.0.0.1:{lr}",
        "--cluster-secret-file", str(sec), "--ack-mode", "replicas=1", "--ack-timeout-ms", "5000"] + EXTRA,
        work=w, logname="chunk-ldr.log")
    rp_ = common.start_server(rd, rp, ["--role", "replica", "--follow", f"127.0.0.1:{lr}",
        "--repl-listen", f"127.0.0.1:{rr}", "--cluster-secret-file", str(sec)] + EXTRA,
        work=w, logname="chunk-rep.log")
    acked = [False]
    def stmt():
        import psycopg
        try:
            with common.conn(lp) as c:
                c.execute(f"DELETE FROM big WHERE id < {CUT}"); acked[0] = True
        except Exception:
            pass
    try:
        common.wait_up(lp, lp_[0], timeout=30); common.wait_up(rp, rp_[0], timeout=30)
        time.sleep(0.5)
        th = threading.Thread(target=stmt, daemon=True); th.start()
        time.sleep(delay)
        st = state_snapshot(rd); wf = wal_frames(rd)
        rp_[0].kill(); rp_[0].wait(timeout=10)
        th.join(timeout=3)
        lp_[0].kill(); lp_[0].wait(timeout=10)
    except Exception as e:
        fail(f"rep@{delay}: run error {e}"); common.kill_proc(lp_[0]); common.kill_proc(rp_[0]); return
    lp2 = common.start_server(ld, lp, ["--role", "leader", "--repl-listen", f"127.0.0.1:{lr}",
        "--cluster-secret-file", str(sec)] + EXTRA, work=w, logname="chunk-ldr2.log")
    rp2 = common.start_server(rd, rp, ["--role", "replica", "--follow", f"127.0.0.1:{lr}",
        "--repl-listen", f"127.0.0.1:{rr}", "--cluster-secret-file", str(sec)] + EXTRA,
        work=w, logname="chunk-rep2.log")
    try:
        common.wait_up(lp, lp2[0], timeout=30); common.wait_up(rp, rp2[0], timeout=30)
        time.sleep(1.0)
        for port, who in ((lp, "leader"), (rp, "replica")):
            verify_exact(port, f"rep@{delay}/{who}", expect_deleted=acked[0])
    except Exception as e:
        fail(f"rep@{delay}: restart error {e}; state={st} wal={wf}")
    finally:
        common.stop_proc(lp2[0]); common.stop_proc(rp2[0])
    print(f"  rep@{delay}: acked={acked[0]} state={st} wal={wf}", flush=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", required=True)
    ap.add_argument("--nrows", type=int, default=NROWS)
    ap.add_argument("--kind", choices=["delete", "update", "replica", "all"], default="all")
    ap.add_argument("--delays", default="0.005,0.02,0.05,0.1,0.25,0.5,1.0,2.0")
    ap.add_argument("--seed", type=int, default=7777)
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    shutil.rmtree(work, ignore_errors=True); work.mkdir(parents=True, exist_ok=True)
    print(f"CHUNKAUDIT bin={common.bin_path()} nrows={a.nrows} $(date -u)", flush=True)
    base = work / "base"
    setup(work / "setup", a.nrows)
    shutil.copytree(work / "setup/data", base)
    delays = [float(x) for x in a.delays.split(",")]
    kinds = ["delete", "update", "replica"] if a.kind == "all" else [a.kind]
    n = 0
    for kind in kinds:
        for d in delays:
            w = work / f"{kind}-{str(d).replace('.','_')}"; w.mkdir(parents=True, exist_ok=True)
            if kind == "replica": replica_kill(base, w, d, a.seed + int(d*1000))
            else: run_kill(base, w, kind, d, a.seed + int(d*1000), a.nrows)
            n += 1
    print(f"\nCHUNKAUDIT cases={n} FAILURES={len(FAIL)}")
    for f in FAIL[:40]: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
