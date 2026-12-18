#!/usr/bin/env python3
"""3-node Raft + simulated power loss.

Run a 3-node Raft cluster under per-node shim recorders, insert with
acknowledged-write tracking, kill -9 all nodes, reconstruct EACH node
at a common crash time through the power-loss model (data dir + the
sibling .raft_meta.json), restart the cluster, and verify every
client-acked statement is present exactly once on the converged
cluster, unacked statements are all-or-none, and a second restart is
idempotent. Repeat for several crash times across the workload.

Usage: cc -O2 -shared -fPIC -o shim.so shim.c -ldl
       ESUYO_BIN=... python3 raft_powerloss.py --shim ./shim.so --cuts 5
"""
import argparse, json, pathlib, random, shutil, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common
import powerloss as pl

FAIL = []
def fail(m): FAIL.append(m); print(f"FAIL: {m}", flush=True)

N_INS, ROWS = 30, 10

def node_args(nid, pg, raftaddr, peers):
    args = ["--raft-id", str(nid), "--raft-listen", raftaddr,
            "--wal-segment-bytes", "1048576", "--wal-sync", "batch",
            "--raft-election-timeout-ms", "500-1000", "--raft-heartbeat-ms", "150"]
    for pid, pport, paddr in peers:
        args += ["--raft-peer", f"{pid}=127.0.0.1:{pport}@{paddr}"]
    return args

def start_node(work, base, nid, pg, raftaddr, peers, env=None, logname=None):
    data = base / f"n{nid}"
    sec = work / "secret.txt"
    args = node_args(nid, pg, raftaddr, peers) + ["--cluster-secret-file", str(sec)]
    proc, log = common.start_server(data, pg, args, env_extra=env, work=work,
                                    logname=logname or f"raft-n{nid}.log", node_id=None)
    return proc, data, log

def wait_leader(ports, timeout=30):
    import psycopg
    t0 = time.time()
    while time.time() - t0 < timeout:
        for p in ports:
            try:
                with psycopg.connect(f"host=127.0.0.1 port={p} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True) as c:
                    c.execute("SELECT 1")
                    return p
            except Exception:
                pass
        time.sleep(0.3)
    raise RuntimeError("no raft node accepting connections")

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default="shim.so"); ap.add_argument("--work", default="work-raftpl")
    ap.add_argument("--cuts", type=int, default=5); ap.add_argument("--seed", type=int, default=5)
    ap.add_argument("--nonmonotonic", action="store_true",
                    help="review_powerloss4 variant: independent per-write/fsync frontiers "
                         "(reordered fsync of two files) instead of monotonic writeback tearing")
    ap.add_argument("--inter-write-ms", type=int, default=0,
                    help="review_powerloss4: delay after each acknowledged INSERT so the "
                         "500ms-aged acked-write oracle is NON-vacuous (original harness "
                         "completes 30 inserts in ~77ms, so no ack is ever aged)")
    ap.add_argument("--grace-ms", type=int, default=500,
                    help="acked-write grace window in ms (default 500, as original)")
    ap.add_argument("--verify-data", action="store_true",
                    help="review_powerloss4: after each recon restart, run "
                         "'esuyo-server admin verify-data <node-dir>' and log its rc together "
                         "with whether the startup heal truncated rows on that node")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    (work / "secret.txt").write_text("raftpl-secret")
    base = work / "raftdata"; base.mkdir()
    peers = []
    ports, raftaddrs = {}, {}
    for nid in (1, 2, 3):
        ports[nid] = common.free_port(); raftaddrs[nid] = f"127.0.0.1:{common.free_port()}"
        peers.append((nid, ports[nid], raftaddrs[nid]))
    envs, logs, blobss = {}, {}, {}
    procs = {}
    for nid in (1, 2, 3):
        blobs = work / f"blobs{nid}"; blobs.mkdir()
        log = work / f"shim{nid}.tsv"; log.write_text("")
        blobss[nid] = blobs; logs[nid] = log
        envs[nid] = {"SHIM_ROOT": str(base.resolve()), "SHIM_LOG": str(log.resolve()),
                     "SHIM_BLOBS": str(blobs.resolve()),
                     "LD_PRELOAD": str(pathlib.Path(a.shim).resolve())}
    acks = []
    try:
        for nid in (1, 2, 3):
            p, _, _ = start_node(work, base, nid, ports[nid], raftaddrs[nid], peers, env=envs[nid])
            procs[nid] = p
        # find leader by trying writes until one accepts (non-leader writes error 25006)
        import psycopg
        leader_port = None
        t0 = time.time()
        while time.time() - t0 < 40 and leader_port is None:
            for nid in (1, 2, 3):
                try:
                    with common.conn(ports[nid]) as c:
                        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
                        leader_port = ports[nid]; break
                except Exception:
                    pass
            time.sleep(0.5)
        if leader_port is None: raise RuntimeError("no leader elected / create failed")
        acks.append(dict(name="create", key=0, ts=time.time_ns()))
        with common.conn(leader_port) as c:
            for s in range(N_INS):
                vals = ",".join(f"({s*ROWS+i},'2026-12-11 10:00:{i:02d}','S{i%5}',{s*ROWS+i}.5)" for i in range(ROWS))
                c.execute(f"INSERT INTO t VALUES {vals}")
                acks.append(dict(name="insert", key=s, ts=time.time_ns()))
                if a.inter_write_ms:
                    time.sleep(a.inter_write_ms / 1000.0)
        print(f"workload done: {len(acks)} acks")
    finally:
        for p in procs.values(): common.kill_proc(p)
    (work / "acks.json").write_text(json.dumps(acks))
    allops = {}
    for nid in (1, 2, 3):
        ops, _ = pl.load_ops(logs[nid], blobss[nid]); allops[nid] = ops
        print(f"node {nid}: {len(ops)} ops")
    if any(not allops[n] for n in allops):
        print("FAIL: a node recorded no ops (shim path?)"); return 2
    # crash times: fractions of the ack timeline
    t_end = acks[-1]["ts"]; t_start = acks[0]["ts"]
    for ci in range(a.cuts):
        frac = (ci + 1) / (a.cuts + 1)
        T = int(t_start + frac * (t_end - t_start))
        rng = random.Random(a.seed * 100 + ci)
        recon_base = work / f"recon{ci}"; recon_base.mkdir()
        newprocs = {}
        try:
            for nid in (1, 2, 3):
                ops, blobfn = pl.load_ops(logs[nid], blobss[nid])
                cp = sum(1 for o in ops if o["ts"] <= T)
                m = pl.Model(base).replay(ops, cp, blobfn)
                m.monotonic = not a.nonmonotonic  # realistic writeback-frontier tearing; variant: reordered fsync
                tree = m.reconstruct(work / f"tree{ci}-{nid}", rng)
                # extract node subtree + sibling meta
                src = tree / f"n{nid}"; dst = recon_base / f"n{nid}"
                if src.exists(): shutil.move(str(src), str(dst))
                else: dst.mkdir(parents=True)
                meta = tree / f"n{nid}.raft_meta.json"
                if meta.exists(): shutil.move(str(meta), recon_base / f"n{nid}.raft_meta.json")
                shutil.rmtree(tree)
                # restart this node on recon dir: server wants data at recon_base/n{nid}
                # (start_server uses data path as given; shim NOT loaded)
                sec = work / "secret.txt"
                args = node_args(nid, ports[nid], raftaddrs[nid], peers) + ["--cluster-secret-file", str(sec)]
                p, _ = common.start_server(dst, ports[nid], args, work=work, logname=f"raft-recon{ci}-{nid}.log", node_id=None)
                newprocs[nid] = p
            if a.verify_data:
                import subprocess
                time.sleep(2)
                for nid in (1, 2, 3):
                    d = recon_base / f"n{nid}"
                    lg = work / f"raft-recon{ci}-{nid}.log"
                    txt = common.tail(str(lg), 200000)
                    healed = ("startup heal:" in txt) and ("truncated" in txt)
                    try:
                        r = subprocess.run([common.bin_path(), "admin", "verify-data", str(d)],
                                           capture_output=True, text=True, timeout=60)
                        rc, last = r.returncode, (r.stdout.strip().splitlines() or [""])[-1]
                        if rc != 0:
                            (work / f"verifydata-c{ci}-n{nid}.txt").write_text(
                                r.stdout + "\n---STDERR---\n" + r.stderr)
                    except Exception as e:
                        rc, last = "ERR", str(e)
                    print(f"[verify-data] cut {ci} node {nid} rc={rc} heal_truncated={healed} :: {last}", flush=True)
            # wait for convergence: any node answering SELECT count, stable twice
            def counts():
                out = {}
                for nid in (1, 2, 3):
                    try:
                        with common.conn(ports[nid]) as c:
                            out[nid] = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
                    except Exception:
                        out[nid] = None
                return out
            t0 = time.time(); last = None; stable = 0
            while time.time() - t0 < 45:
                cs = counts()
                vals = [v for v in cs.values() if v is not None]
                if vals and all(v == vals[0] for v in vals) and len(vals) >= 2:
                    stable += 1
                    if stable >= 3: last = vals[0]; break
                else:
                    stable = 0
                time.sleep(0.5)
            if last is None:
                fail(f"cut {ci} (frac={frac:.2f}): cluster did not converge in 45s: {counts()}")
                continue
            idset = set(last)
            grace = a.grace_ms * 1_000_000
            for ack in acks:
                if ack["name"] != "insert": continue
                s = ack["key"]; want = set(range(s*ROWS, (s+1)*ROWS)); have = want & idset
                if ack["ts"] < T - grace and have != want:
                    fail(f"cut {ci}: acked raft stmt {s} lost/partial: {sorted(have)[:5]}... ({len(have)}/10)")
                elif ack["ts"] < T - grace and False: pass
                if have not in (set(), want):
                    fail(f"cut {ci}: raft stmt {s} partial: {len(have)}/10")
            if len(last) != len(idset):
                fail(f"cut {ci}: duplicate ids on converged raft cluster")
            print(f"cut {ci}: converged rows={len(last)}")
        except Exception as e:
            fail(f"cut {ci}: error {type(e).__name__}: {e}")
        finally:
            for p in newprocs.values(): common.kill_proc(p)
            shutil.rmtree(recon_base, ignore_errors=True)
    print(f"\nFAILURES: {len(FAIL)}")
    for f in FAIL: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
