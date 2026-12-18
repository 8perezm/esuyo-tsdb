#!/usr/bin/env python3
"""Disk-fault probes via the shim (EIO on fsync/write after N ops).

(a) leader-fsyncgate: standalone --wal-sync batch, fsyncs start failing
    after N. Every statement after the first fsync error must ERROR
    (never ack); acked-before statements must survive kill+restart.
(b) leader-write-eio: same with write() failing.
(c) replica-fsyncgate (--replica): manual leader + replica with
    --ack-mode replicas=1; fsyncs fail on the REPLICA after N. If the
    leader keeps client-acking based on replica acks while the replica
    cannot fsync, then power-loss-reconstructing the replica (model in
    powerloss.py) and promoting it will lose client-acked rows => FAIL.

Usage: cc -O2 -shared -fPIC -o shim.so shim.c -ldl
       ESUYO_BIN=... python3 eio.py --shim ./shim.so [--replica]
"""
import argparse, pathlib, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common
import powerloss as pl

FAIL = []
def fail(m): FAIL.append(m); print(f"FAIL: {m}", flush=True)

def shim_env(work, data, name, extra):
    blobs = work / f"blobs-{name}"; blobs.mkdir(exist_ok=True)
    log = work / f"shim-{name}.tsv"; log.write_text("")
    env = {"SHIM_ROOT": str(pathlib.Path(data).resolve()), "SHIM_LOG": str(log.resolve()),
           "SHIM_BLOBS": str(blobs.resolve())}
    env.update(extra)
    return env, log, blobs

def ins(c, s):
    vals = ",".join(f"({s*10+i},'2026-12-11 10:00:{i:02d}','S{i%5}',{s*10+i}.5)" for i in range(10))
    c.execute(f"INSERT INTO t VALUES {vals}")

def test_leader(work, shim, mode):
    print(f"== leader {mode} ==")
    data = work / f"data-{mode}"; data.mkdir(parents=True, exist_ok=True)
    fail_after = "30" if mode == "fsync" else "150"
    extra = {"LD_PRELOAD": str(pathlib.Path(shim).resolve()),
             "SHIM_FAIL_FSYNC_AFTER" if mode == "fsync" else "SHIM_FAIL_WRITE_AFTER": fail_after}
    env, log, blobs = shim_env(work, data, mode, extra)
    port = common.free_port()
    proc, srvlog = common.start_server(data, port, ["--wal-segment-bytes", "1048576",
        "--wal-sync", "batch"], env_extra=env, work=work, logname=f"eio-{mode}.log")
    acked, errored, first_err_at = [], [], None
    try:
        common.wait_up(port, proc)
        with common.conn(port) as c:
            try:
                c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            except Exception as e:
                print(f"  NOTE: CREATE failed under {mode} fault (threshold too low?): {e}; skipping leader-{mode}")
                return
            for s in range(40):
                try:
                    ins(c, s); acked.append(s)
                    if first_err_at is not None:
                        fail(f"leader-{mode}: stmt {s} ACKED after first fsync/write error at stmt {first_err_at} (fsyncgate)")
                except Exception as e:
                    if first_err_at is None: first_err_at = s
                    errored.append((s, f"{type(e).__name__}: {str(e)[:160]}"))
                    # keep trying a few more to prove stickiness
        print(f"  acked={acked} first_err_at={first_err_at} errors={errored[:3]}")
        if first_err_at is None:
            print(f"  NOTE: fault never triggered (fsync/write count < {fail_after}?)")
    finally:
        common.kill_proc(proc)
    # restart clean (no shim): acked present exactly; errored stmts whole-or-absent
    proc, srvlog = common.start_server(data, port, ["--wal-segment-bytes", "1048576",
        "--wal-sync", "batch"], work=work, logname=f"eio-{mode}-r.log")
    try:
        common.wait_up(port, proc, timeout=20)
        with common.conn(port) as c:
            ids = set(r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall())
        for s in acked:
            have = set(range(s*10, s*10+10)) & ids
            if have != set(range(s*10, s*10+10)):
                fail(f"leader-{mode}: acked stmt {s} missing after restart: {sorted(set(range(s*10,s*10+10))-ids)[:5]}")
        for s, _ in errored:
            have = set(range(s*10, s*10+10)) & ids
            if have not in (set(), set(range(s*10, s*10+10))):
                fail(f"leader-{mode}: errored stmt {s} partial after restart: {sorted(have)}")
    except Exception as e:
        fail(f"leader-{mode}: restart failed: {e}; {common.tail(srvlog)!r}")
    finally:
        common.kill_proc(proc)

def test_replica(work, shim):
    print("== replica fsyncgate (manual, ack=replicas=1) ==")
    sec = work / "secret.txt"; sec.write_text("eio-secret")
    ldata = work / "rdata-leader"; rdata = work / "rdata-replica"
    ldata.mkdir(parents=True, exist_ok=True); rdata.mkdir(parents=True, exist_ok=True)
    lport, rport = common.free_port(), common.free_port()
    lrepl, rrepl = common.free_port(), common.free_port()
    lenv, llog, lblobs = shim_env(work, ldata, "leader", {"LD_PRELOAD": str(pathlib.Path(shim).resolve())})
    renv, rlog, rblobs = shim_env(work, rdata, "replica",
        {"LD_PRELOAD": str(pathlib.Path(shim).resolve()), "SHIM_FAIL_FSYNC_AFTER": "12"})
    lproc, _ = common.start_server(ldata, lport,
        ["--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
         "--cluster-secret-file", str(sec), "--ack-mode", "replicas=1", "--ack-timeout-ms", "3000",
         "--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
        env_extra=lenv, work=work, logname="eio-leader.log")
    rproc, _ = common.start_server(rdata, rport,
        ["--role", "replica", "--follow", f"127.0.0.1:{lrepl}", "--repl-listen", f"127.0.0.1:{rrepl}",
         "--cluster-secret-file", str(sec), "--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
        env_extra=renv, work=work, logname="eio-replica.log")
    acked = []
    try:
        common.wait_up(lport, lproc); common.wait_up(rport, rproc)
        time.sleep(1.0)
        with common.conn(lport) as c:
            c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            for s in range(30):
                try:
                    ins(c, s); acked.append(s)
                except Exception as e:
                    print(f"  stmt {s} error: {type(e).__name__}: {str(e)[:150]}"); break
        print(f"  client-acked stmts: {acked}")
        # count replica fsync failures in its shim log
        rlogtxt = rlog.read_text(errors="replace") if rlog.exists() else ""
        nfail = sum(1 for ln in rlogtxt.splitlines() if ("\tfsync\t" in ln or "\tfdatasync\t" in ln) and ln.rstrip().endswith("\t1"))
        print(f"  replica fsync failures recorded: {nfail}")
    finally:
        common.kill_proc(lproc); common.kill_proc(rproc)
    if not acked:
        print("  SKIP replica check: nothing acked"); return
    # power-loss reconstruct the REPLICA at end of its log, boot it, promote, check acked
    ops, blobfn = pl.load_ops(rlog, rblobs)
    m = pl.Model(rdata).replay(ops, len(ops), blobfn)
    m.monotonic = True  # realistic writeback-frontier tearing for recon
    import random
    recon = m.reconstruct(work / "recon-replica", random.Random(3))
    rport2 = common.free_port()
    rproc2, rlog2 = common.start_server(recon, rport2,
        ["--role", "replica", "--repl-listen", f"127.0.0.1:{common.free_port()}",
         "--cluster-secret-file", str(sec), "--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
        work=work, logname="eio-replica-recon.log")
    try:
        common.wait_up(rport2, rproc2, timeout=20)
        time.sleep(0.5)
        with common.conn(rport2) as c:
            try:
                ids = set(r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall())
            except Exception as e:
                ids = set(); print(f"  recon replica has no readable t: {e}")
        missing = [s for s in acked if not set(range(s*10, s*10+10)) <= ids]
        print(f"  recon replica rows={len(ids)} missing acked stmts={missing}")
        if missing:
            fail(f"replica-fsyncgate: {len(missing)} client-acked (replicas=1) stmts lost on "
                 f"power-loss of the acking replica: {missing[:10]} (leader acked on replica's "
                 f"OS-write ack, replica never fsynced)")
    except Exception as e:
        fail(f"replica-fsyncgate: recon replica failed: {e}; {common.tail(rlog2)!r}")
    finally:
        common.kill_proc(rproc2)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default="shim.so"); ap.add_argument("--work", default="work-eio")
    ap.add_argument("--replica", action="store_true")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    test_leader(work, a.shim, "fsync")
    test_leader(work, a.shim, "write")
    if a.replica: test_replica(work, a.shim)
    print(f"\nFAILURES: {len(FAIL)}")
    for f in FAIL: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
