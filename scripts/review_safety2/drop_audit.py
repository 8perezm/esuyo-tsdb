#!/usr/bin/env python3
"""Independent DROP-TABLE / name-reuse crash audit for review/safety2.

Workloads CREATE t, INSERT many dates, create tombstones/UPDATE overlays,
optionally ALTER ... DROP COLUMN, then DROP TABLE t and re-CREATE the same
name with a different schema, repeatedly.  Verification after a crash
(kill -9 or model-replayed power cut) checks:
  * server boots; acked rows of the live generation present exactly once;
  * no rows from any generation whose DROP was acked (no resurrection);
  * a generation whose DROP outcome was unknown is all-or-nothing (the
    crash-atomicity claim);
  * no orphan .drop-* markers; equal column lengths; verify-data rc 0.
Also exercises TRUNCATE, ALTER ... DROP COLUMN, explicit transactions,
a manual replica, and a 3-node Raft cluster.
"""
import argparse, json, os, pathlib, random, shutil, subprocess, sys, time
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "review_durability"))
import common
import powerloss_keep as pk

FAIL = []
def fail(m):
    FAIL.append(m); print(f"FAIL: {m}", flush=True)

NCYC = 6
DATES = [f"2026-12-{d:02d}" for d in range(1, 9)]
RPD = 20   # rows per date per generation

def gen_rows(c):
    base = c * 10000
    return [(base + d * 100 + i, DATES[d]) for d in range(len(DATES)) for i in range(RPD)]

def gen_ids(c):
    return set(r[0] for r in gen_rows(c))

def schema(c):
    return ("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)" if c % 2 == 0
            else "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, extra LONG)")

def extra_val(c):
    return ",7" if c % 2 else ""

class _Killed(Exception):
    pass

def run_workload(work, shim=None, ncyc=NCYC, txdrop=False, kill_after=None):
    data = work / "data"; data.mkdir(parents=True, exist_ok=True)
    blobs = work / "blobs"; blobs.mkdir(exist_ok=True)
    log = work / "shim.tsv"; log.write_text("")
    port = common.free_port()
    env = None
    if shim:
        env = {"SHIM_ROOT": str(data.resolve()), "SHIM_LOG": str(log.resolve()),
               "SHIM_BLOBS": str(blobs.resolve()), "LD_PRELOAD": str(pathlib.Path(shim).resolve())}
    proc, srvlog = common.start_server(data, port, ["--wal-segment-bytes", "1048576",
        "--wal-sync", "batch"], env_extra=env, work=work, logname="drop-srv.log")
    events = []
    t0 = [None]
    def rec(name, key, gen, kind, fn, c=None):
        r = fn(); events.append(dict(name=name, key=key, gen=gen, kind=kind,
                                     ts=time.time_ns(), c=c))
        if kill_after is not None and t0[0] is not None and time.time() - t0[0] >= kill_after:
            raise _Killed()
        return r
    try:
        common.wait_up(port, proc)
        t0[0] = time.time()
        import psycopg
        with common.conn(port) as c:
            if txdrop:
                for k in range(ncyc):
                    rec("create", k, k, "create", lambda kk=k: c.execute(schema(kk)), k)
                    vals = ",".join(f"({k*10000+i},'2026-12-01 10:00:00','S',{i}.5{extra_val(k)})"
                                    for i in range(50))
                    rec("insert", (k,0), k, "insert", lambda v=vals: c.execute(f"INSERT INTO t VALUES {v}"), k)
                    def do_tx():
                        c.execute("BEGIN")
                        c.execute("DROP TABLE t")
                        c.execute("COMMIT")
                    rec("tx", k, k, "drop", do_tx, k)
            else:
                for c_ in range(ncyc):
                    rec("create", c_, c_, "create", lambda cc=c_: c.execute(schema(cc)), c_)
                    for d, date in enumerate(DATES):
                        vals = ",".join(
                            f"({c_*10000+d*100+i},'{date} 10:00:{i%60:02d}','S{i%5}',{i}.5{extra_val(c_)})"
                            for i in range(RPD))
                        rec("insert", (c_, d), c_, "insert",
                            lambda v=vals: c.execute(f"INSERT INTO t VALUES {v}"), c_)
                    rec("delete", c_, c_, "delete",
                        lambda cc=c_: c.execute(f"DELETE FROM t WHERE id >= {cc*10000} AND id < {cc*10000+20}"), c_)
                    rec("update", c_, c_, "update",
                        lambda cc=c_: c.execute(f"UPDATE t SET px=-1 WHERE id >= {cc*10000+100} AND id < {cc*10000+120}"), c_)
                    if c_ % 2:
                        rec("dropcol", c_, c_, "alter",
                            lambda: c.execute("ALTER TABLE t DROP COLUMN extra"), c_)
                    rec("truncate_u", c_, None, "truncate", lambda: (
                        c.execute("CREATE TABLE IF NOT EXISTS u (id LONG)"),
                        c.execute("INSERT INTO u VALUES (1),(2)"),
                        c.execute("TRUNCATE TABLE u")), c_)
                    rec("drop", c_, c_, "drop", lambda: c.execute("DROP TABLE t"), c_)
                    rec("dropu", c_, None, "drop", lambda: c.execute("DROP TABLE u"), c_)
    except _Killed:
        pass
    finally:
        common.kill_proc(proc)
    (work / "events.json").write_text(json.dumps(events))
    return data, log, blobs, events

def acked(ev, crash_ts, grace=25_000_000):
    return ev["ts"] < crash_ts - grace

def verify_state(port, events, crash_ts, label, data, grace=25_000_000):
    import psycopg
    def ack(e): return acked(e, crash_ts, grace)
    with common.conn(port) as c:
        txevents = [e for e in events if e["name"] == "tx"]
        # table existence: latest acked create vs latest acked drop of t
        creates = [e for e in events if e["kind"] == "create" and e["c"] is not None and ack(e)]
        drops = [e for e in events if e["kind"] == "drop" and e["c"] is not None and ack(e)]
        last_create = max((e["c"] for e in creates), default=-1)
        last_drop = max((e["c"] for e in drops), default=-1)
        exists = last_create > last_drop
        if txevents:
            exists = any(not ack(e) for e in txevents)
        try:
            ids = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            readable = True
        except Exception as e:
            ids = []; readable = False
            if exists:
                fail(f"{label}: latest acked create {last_create} > drop {last_drop} but t unreadable: {e}")
        if exists and not readable:
            return
        idset = set(ids)
        if len(ids) != len(idset):
            fail(f"{label}: duplicate ids ({len(ids)} rows / {len(idset)} distinct)")
        for e in txevents:
            if e["ts"] > crash_ts:
                continue
            g = e["c"]; want = set(range(g*10000, g*10000+50)) - set(range(g*10000, g*10000+10))
            have = want & idset
            if ack(e):
                if have:
                    fail(f"{label}: acked tx gen {g} left {len(have)} rows")
            elif have and have != want:
                fail(f"{label}: unknown tx gen {g} partial: {len(have)}/{len(want)}")
        # acked drops remove their whole generation; unknown drops must be all-or-none
        for e in events:
            if e["kind"] != "drop" or e["c"] is None or e["ts"] > crash_ts:
                continue
            g = e["c"]; have = gen_ids(g) & idset
            if ack(e):
                if have:
                    fail(f"{label}: acked DROP of gen {g} resurrected {len(have)} rows: {sorted(have)[:5]}")
            else:
                # delete outcome may itself be in the ack grace window: accept
                # either pre-delete or post-delete full set, never a subset.
                allowed = (gen_ids(g), gen_ids(g) - set(range(g*10000, g*10000+20)))
                if have and have not in allowed:
                    fail(f"{label}: unknown-outcome DROP of gen {g} partial: {len(have)} rows")
        # acked inserts of live generation present; acked deletes applied
        if exists:
            g = last_create
            for e in events:
                if e["kind"] == "insert" and e["c"] == g and e["ts"] <= crash_ts and ack(e):
                    d = e["key"][1]; want = set(range(g*10000+d*100, g*10000+d*100+RPD))
                    dels = [x for x in events if x["kind"] == "delete" and x.get("c") == g]
                    if e["key"][1] == 0 and dels and ack(dels[-1]):
                        want -= set(range(g*10000, g*10000+20))
                    elif e["key"][1] == 0 and dels and not ack(dels[-1]):
                        continue  # delete outcome unknown at crash; skip date 0
                    if not want <= idset:
                        fail(f"{label}: acked insert gen {g} date {d} missing {sorted(want-idset)[:5]}")
            for e in events:
                if e["kind"] == "delete" and e["c"] == g and ack(e):
                    if set(range(g*10000, g*10000+20)) & idset:
                        fail(f"{label}: acked DELETE of gen {g} not applied")
            # equal column lengths
            try:
                cols = ["id", "ts", "sym", "px"]
                try:
                    c.execute("SELECT extra FROM t LIMIT 0").fetchall(); cols.append("extra")
                except Exception:
                    pass
                cnts = c.execute("SELECT " + ",".join(f"count({x})" for x in cols) + " FROM t").fetchone()
                if len(set(cnts)) != 1:
                    fail(f"{label}: unequal column lengths {dict(zip(cols,cnts))}")
            except Exception as ex:
                fail(f"{label}: column probe failed: {ex}")
        # no resurrected helper table u once its last operation was an acked DROP
        uev = [e for e in events if e["name"] in ("truncate_u", "dropu") and e["ts"] <= crash_ts]
        if uev and uev[-1]["name"] == "dropu" and ack(uev[-1]):
            try:
                c.execute("SELECT * FROM u LIMIT 1").fetchall()
                fail(f"{label}: acked DROP TABLE u lost (table readable)")
            except Exception:
                pass
    # orphan drop markers
    leftovers = [str(p.relative_to(data)) for p in data.rglob(".drop-*")]
    if leftovers:
        fail(f"{label}: orphan .drop-* markers after boot: {leftovers[:8]}")
    # verify-data
    try:
        v = subprocess.run([common.bin_path(), "admin", "verify-data", str(data)],
                           capture_output=True, text=True, timeout=30)
        if v.returncode != 0:
            fail(f"{label}: verify-data rc={v.returncode}: {(v.stdout+v.stderr).strip()[:300]}")
    except Exception as ex:
        fail(f"{label}: verify-data failed: {ex}")

def boot_and_verify(data, work, events, crash_ts, label, grace=25_000_000):
    port = common.free_port()
    proc, srvlog = common.start_server(data, port, ["--wal-segment-bytes", "1048576",
        "--wal-sync", "batch"], work=work, logname=f"{label}.log")
    try:
        common.wait_up(port, proc, timeout=20)
        verify_state(port, events, crash_ts, label, data, grace=grace)
    except Exception as e:
        fail(f"{label}: boot/verify error {type(e).__name__}: {e}; log={common.tail(srvlog)!r}")
    finally:
        common.stop_proc(proc)

def power_mode(work, shim, cuts, seed, monotonic):
    data, log, blobs, events = run_workload(work, shim)
    ops, blobfn = pk.load_ops(log, blobs)
    print(f"power ops={len(ops)} events={len(events)}")
    rng = random.Random(seed)
    points = sorted(set(int(i*(len(ops)-1)/max(1,cuts-1)) for i in range(cuts)) |
                    set(max(0, min(len(ops)-1,
                        next((j for j,o in enumerate(ops) if o["ts"]>e["ts"]), len(ops)-1) + d))
                        for e in events for d in (-2, 0, 2)))
    print(f"crash points={len(points)}")
    for idx, cp in enumerate(points):
        m = pk.Model(data).replay(ops, cp, blobfn)
        m.monotonic = monotonic
        out = m.reconstruct(work / f"recon{idx}", rng)
        nf = len(FAIL)
        boot_and_verify(out, work, events, ops[cp]["ts"], f"power-{idx}")
        if len(FAIL) == nf:
            shutil.rmtree(out, ignore_errors=True)
    return len(points)

def kill_mode(work, kills, seed, txdrop=False):
    rng = random.Random(seed)
    total = 0
    for k in range(kills):
        w = work / f"kill{k}"
        # kill after a random number of completed statements (0 = before first ack)
        kill_after = rng.uniform(0.0, 1.2)
        data, log, blobs, events = run_workload(w, None, txdrop=txdrop, kill_after=kill_after)
        crash_ts = events[-1]["ts"] if events else time.time_ns()
        boot_and_verify(data, w, events, crash_ts, f"kill{k}", grace=-1)
        total += 1
    return total

def replica_mode(work, kills, seed):
    sec = work / "secret.txt"; sec.write_text("drop-audit-secret")
    rng = random.Random(seed + 900)
    total = 0
    for k in range(kills):
        w = work / f"rep{k}"; w.mkdir(parents=True, exist_ok=True)
        ld, rd = w / "leader", w / "replica"; ld.mkdir(exist_ok=True); rd.mkdir(exist_ok=True)
        lp, rp = common.free_port(), common.free_port()
        lr, rr = common.free_port(), common.free_port()
        lp_ = common.start_server(ld, lp, ["--role", "leader", "--repl-listen", f"127.0.0.1:{lr}",
            "--cluster-secret-file", str(sec), "--ack-mode", "replicas=1", "--ack-timeout-ms", "4000",
            "--wal-segment-bytes", "1048576", "--wal-sync", "batch"], work=w, logname="ldr.log")
        rp_ = common.start_server(rd, rp, ["--role", "replica", "--follow", f"127.0.0.1:{lr}",
            "--repl-listen", f"127.0.0.1:{rr}", "--cluster-secret-file", str(sec),
            "--wal-segment-bytes", "1048576", "--wal-sync", "batch"], work=w, logname="rep.log")
        events = []
        try:
            common.wait_up(lp, lp_[0]); common.wait_up(rp, rp_[0]); time.sleep(0.6)
            import psycopg
            with common.conn(lp) as c:
                for cc in range(3):
                    events.append(dict(name="create", c=cc, gen=cc, kind="create", ts=time.time_ns()))
                    c.execute(schema(cc))
                    for d, date in enumerate(DATES[:3]):
                        vals = ",".join(f"({cc*10000+d*100+i},'{date} 10:00:00','S',{i}.5{extra_val(cc)})" for i in range(20))
                        events.append(dict(name="insert", key=(cc,d), c=cc, gen=cc, kind="insert", ts=time.time_ns()))
                        c.execute(f"INSERT INTO t VALUES {vals}")
                    events.append(dict(name="drop", c=cc, gen=cc, kind="drop", ts=time.time_ns()))
                    c.execute("DROP TABLE t")
                # leave a live generation
                events.append(dict(name="create", c=3, gen=3, kind="create", ts=time.time_ns()))
                c.execute(schema(3))
                vals = ",".join(f"({3*10000+i},'2026-12-01 10:00:00','S',{i}.5{extra_val(3)})" for i in range(50))
                events.append(dict(name="insert", key=(3,0), c=3, gen=3, kind="insert", ts=time.time_ns()))
                c.execute(f"INSERT INTO t VALUES {vals}")
            time.sleep(rng.uniform(0.05, 0.35))
            crash_ts = time.time_ns()
            rp_[0].kill(); rp_[0].wait(timeout=10)   # kill follower mid-replication/drop
            lp_[0].kill(); lp_[0].wait(timeout=10)
        except Exception as e:
            fail(f"rep{k}: run error {e}"); common.kill_proc(lp_[0]); common.kill_proc(rp_[0]); continue
        # restart leader then replica; both must agree with acked model
        lp2 = common.start_server(ld, lp, ["--role", "leader", "--repl-listen", f"127.0.0.1:{lr}",
            "--cluster-secret-file", str(sec), "--wal-segment-bytes", "1048576", "--wal-sync", "batch"],
            work=w, logname="ldr2.log")
        rp2 = common.start_server(rd, rp, ["--role", "replica", "--follow", f"127.0.0.1:{lr}",
            "--repl-listen", f"127.0.0.1:{rr}", "--cluster-secret-file", str(sec),
            "--wal-segment-bytes", "1048576", "--wal-sync", "batch"], work=w, logname="rep2.log")
        try:
            common.wait_up(lp, lp2[0], timeout=20); common.wait_up(rp, rp2[0], timeout=20)
            time.sleep(0.6)
            verify_state(lp, events, crash_ts, f"rep{k}-leader", ld, grace=-1)
            verify_state(rp, events, crash_ts, f"rep{k}-replica", rd, grace=-1)
        except Exception as e:
            fail(f"rep{k}: restart error {e}")
        finally:
            common.stop_proc(lp2[0]); common.stop_proc(rp2[0])
        total += 1
    return total

def raft_mode(work, cuts, seed):
    # reuse the standard raft harness's node setup by importing it
    sys.path.insert(0, str(pathlib.Path.home() / "bench/run/hr"))
    import raft_powerloss as rp
    rng = random.Random(seed + 1200)
    converged = 0
    for k in range(cuts):
        w = work / f"raft{k}"; w.mkdir(parents=True, exist_ok=True)
        (w / "secret.txt").write_text("drop-raft-secret")
        ports = {n: common.free_port() for n in (1,2,3)}
        raddr = {n: f"127.0.0.1:{common.free_port()}" for n in (1,2,3)}
        peers = [(n, ports[n], raddr[n]) for n in (1,2,3)]
        procs = {}
        for n in (1,2,3):
            procs[n] = rp.start_node(w, w, n, ports[n], raddr[n], peers)
        try:
            leader_port = rp.wait_leader(list(ports.values()), timeout=30)
            events = []
            import psycopg
            with common.conn(leader_port) as c:
                for cc in range(2):
                    events.append(dict(name="create", c=cc, gen=cc, kind="create", ts=time.time_ns()))
                    c.execute(schema(cc))
                    for d in range(3):
                        vals = ",".join(f"({cc*10000+d*100+i},'2026-12-{d+1:02d} 10:00:00','S',{i}.5{extra_val(cc)})" for i in range(20))
                        events.append(dict(name="insert", key=(cc,d), c=cc, gen=cc, kind="insert", ts=time.time_ns()))
                        c.execute(f"INSERT INTO t VALUES {vals}")
                    events.append(dict(name="drop", c=cc, gen=cc, kind="drop", ts=time.time_ns()))
                    c.execute("DROP TABLE t")
                events.append(dict(name="create", c=2, gen=2, kind="create", ts=time.time_ns()))
                c.execute(schema(2))
                vals = ",".join(f"({2*10000+i},'2026-12-01 10:00:00','S',{i}.5{extra_val(2)})" for i in range(50))
                events.append(dict(name="insert", key=(2,0), c=2, gen=2, kind="insert", ts=time.time_ns()))
                c.execute(f"INSERT INTO t VALUES {vals}")
            time.sleep(rng.uniform(0.05, 0.25))
            # kill a follower mid-drop replication
            victim = next(n for n in (1,2,3) if ports[n] != leader_port)
            procs[victim][0].kill(); procs[victim][0].wait(timeout=10)
            for n in (1,2,3):
                if n != victim: procs[n][0].kill(); procs[n][0].wait(timeout=10)
        except Exception as e:
            fail(f"raft{k}: run error {e}")
            for n in procs: common.kill_proc(procs[n][0])
            continue
        # restart all three, check convergence + dropped table state
        procs2 = {}
        for n in (1,2,3):
            procs2[n] = rp.start_node(w, w, n, ports[n], raddr[n], peers)
        try:
            rp.wait_leader(list(ports.values()), timeout=30)
            time.sleep(1.0)
            ok = True
            for n in (1,2,3):
                try:
                    with common.conn(ports[n]) as c:
                        ids = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
                    want = set(range(20000, 20050))
                    if set(ids) != want:
                        fail(f"raft{k}: node {n} ids {ids[:6]}... != {sorted(want)[:6]}...")
                        ok = False
                except Exception as e:
                    fail(f"raft{k}: node {n} read failed: {e}"); ok = False
                leftovers = [str(p.relative_to(w)) for p in (w / f"n{n}").rglob(".drop-*")]
                if leftovers:
                    fail(f"raft{k}: node {n} orphan .drop-* {leftovers[:5]}"); ok = False
            if ok: converged += 1
        except Exception as e:
            fail(f"raft{k}: restart error {e}")
        finally:
            for n in procs2: common.stop_proc(procs2[n][0])
    print(f"raft converged {converged}/{cuts}")
    return converged

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["power","kill","txdrop","replica","raft"], required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--shim", default=str(pathlib.Path.home()/"bench/run/hr/shim.so"))
    ap.add_argument("--cuts", type=int, default=60)
    ap.add_argument("--seed", type=int, default=4242)
    ap.add_argument("--monotonic", action="store_true")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    shutil.rmtree(work, ignore_errors=True); work.mkdir(parents=True, exist_ok=True)
    print(f"MODE={a.mode} seed={a.seed} cuts={a.cuts} bin={common.bin_path()} $(date -u)")
    if a.mode == "power": n = power_mode(work, a.shim, a.cuts, a.seed, a.monotonic)
    elif a.mode == "kill": n = kill_mode(work, a.cuts, a.seed)
    elif a.mode == "txdrop": n = kill_mode(work, a.cuts, a.seed, txdrop=True)
    elif a.mode == "replica": n = replica_mode(work, a.cuts, a.seed)
    else: n = raft_mode(work, a.cuts, a.seed)
    print(f"\nMODE={a.mode} cases={n} FAILURES={len(FAIL)}")
    for f in FAIL[:40]: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
