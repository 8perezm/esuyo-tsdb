#!/usr/bin/env python3
"""Double-cut / cut-during-recovery extension of raft_powerloss.py.

For each crash fraction T1: reconstruct the 3 nodes at T1, restart, wait for
convergence and check the acked-write oracle (phase 1). Then SIGKILL the
reconverged nodes, reconstruct them a SECOND time from the same recorded
write workload at a later fraction T2 (modelling a second power cut whose
frontier is further along), restart again, and re-check convergence + oracle
(phase 2). This exercises the startup heal and vote-downgrade across two
consecutive reconstructions (idempotence / no lost acked rows).

Limitation: the second reconstruction is modelled from the original recorded
fsync op log, not from writes issued during phase 1 (the recon nodes do not
carry the LD_PRELOAD shim). It therefore approximates, rather than exactly
reproduces, "write more after reconvergence then cut again".

Usage:
  ESUYO_BIN=... PYTHONPATH=$HOME/bench/pyclient python3 double_cut.py \
      --shim ./shim.so --work /dev/shm/rpl4-double --cuts 10 --seed 1234
"""
import argparse, json, pathlib, random, shutil, sys, time
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import common, powerloss as pl
import raft_powerloss as rp

FAIL = []
def fail(m): FAIL.append(m); print(f"FAIL: {m}", flush=True)

def check_oracle(ports, acks, T, ci, phase, grace_ms=500):
    import psycopg
    def counts():
        out = {}
        for nid in (1, 2, 3):
            try:
                with common.conn(ports[nid]) as c:
                    out[nid] = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            except Exception:
                out[nid] = None
        return out
    t0 = time.time(); last = None
    while time.time() - t0 < 45:
        cs = counts()
        vals = [v for v in cs.values() if v is not None]
        if vals and all(v == vals[0] for v in vals) and len(vals) >= 2:
            last = vals[0]; break
        time.sleep(0.5)
    if last is None:
        fail(f"cut {ci} phase {phase}: no convergence in 45s: {counts()}")
        return
    idset = set(last); grace = grace_ms * 1_000_000
    for ack in acks:
        if ack["name"] != "insert": continue
        s = ack["key"]; want = set(range(s*rp.ROWS, (s+1)*rp.ROWS)); have = want & idset
        if ack["ts"] < T - grace and have != want:
            fail(f"cut {ci} phase {phase}: acked stmt {s} lost/partial ({len(have)}/{rp.ROWS})")
        if have not in (set(), want):
            fail(f"cut {ci} phase {phase}: stmt {s} partial ({len(have)}/{rp.ROWS})")
    if len(last) != len(idset):
        fail(f"cut {ci} phase {phase}: duplicate ids")
    print(f"cut {ci} phase {phase}: converged rows={len(last)}", flush=True)

def reconstruct_restart(work, recon_base, base, logs, blobs, T, rng, peers, ports, raftaddrs, procs):
    for nid in (1, 2, 3):
        ops, blobfn = pl.load_ops(logs[nid], blobs[nid])
        cp = sum(1 for o in ops if o["ts"] <= T)
        m = pl.Model(base).replay(ops, cp, blobfn)
        m.monotonic = True
        tree = m.reconstruct(work / f"tree-{recon_base.name}-{nid}", rng)
        src = tree / f"n{nid}"; dst = recon_base / f"n{nid}"
        if src.exists(): shutil.move(str(src), str(dst))
        else: dst.mkdir(parents=True)
        meta = tree / f"n{nid}.raft_meta.json"
        if meta.exists(): shutil.move(str(meta), recon_base / f"n{nid}.raft_meta.json")
        shutil.rmtree(tree, ignore_errors=True)
        sec = work / "secret.txt"
        args = rp.node_args(nid, ports[nid], raftaddrs[nid], peers) + ["--cluster-secret-file", str(sec)]
        p, _ = common.start_server(dst, ports[nid], args, work=work,
                                  logname=f"{recon_base.name}-n{nid}.log", node_id=None)
        procs[nid] = p

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default=str(HERE / "shim.so"))
    ap.add_argument("--work", required=True)
    ap.add_argument("--cuts", type=int, default=10)
    ap.add_argument("--seed", type=int, default=1234)
    ap.add_argument("--inter-write-ms", type=int, default=100,
                    help="delay after each INSERT so the aged acked-write oracle is non-vacuous")
    ap.add_argument("--grace-ms", type=int, default=500)
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    (work / "secret.txt").write_text("rpl4-double-secret")
    base = work / "raftdata"; base.mkdir()
    peers = []; ports = {}; raftaddrs = {}
    for nid in (1, 2, 3):
        ports[nid] = common.free_port(); raftaddrs[nid] = f"127.0.0.1:{common.free_port()}"
        peers.append((nid, ports[nid], raftaddrs[nid]))
    import psycopg
    envs, logs, blobs, procs = {}, {}, {}, {}
    for nid in (1, 2, 3):
        b = work / f"blobs{nid}"; b.mkdir()
        lg = work / f"shim{nid}.tsv"; lg.write_text("")
        blobs[nid] = b; logs[nid] = lg
        envs[nid] = {"SHIM_ROOT": str(base.resolve()), "SHIM_LOG": str(lg.resolve()),
                     "SHIM_BLOBS": str(b.resolve()), "LD_PRELOAD": str(pathlib.Path(a.shim).resolve())}
    acks = []
    try:
        for nid in (1, 2, 3):
            p, _, _ = rp.start_node(work, base, nid, ports[nid], raftaddrs[nid], peers, env=envs[nid])
            procs[nid] = p
        leader = None; t0 = time.time()
        while time.time() - t0 < 40 and leader is None:
            for nid in (1, 2, 3):
                try:
                    with common.conn(ports[nid]) as c:
                        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
                        leader = ports[nid]; break
                except Exception: pass
            time.sleep(0.5)
        if leader is None: raise RuntimeError("no leader elected")
        acks.append(dict(name="create", key=0, ts=time.time_ns()))
        with common.conn(leader) as c:
            for s in range(rp.N_INS):
                vals = ",".join(f"({s*rp.ROWS+i},'2026-12-11 10:00:{i:02d}','S{i%5}',{s*rp.ROWS+i}.5)"
                                for i in range(rp.ROWS))
                c.execute(f"INSERT INTO t VALUES {vals}")
                acks.append(dict(name="insert", key=s, ts=time.time_ns()))
                if a.inter_write_ms:
                    time.sleep(a.inter_write_ms / 1000.0)
        print(f"workload done: {len(acks)} acks", flush=True)
    finally:
        for p in procs.values(): common.kill_proc(p)
    (work / "acks.json").write_text(json.dumps(acks))
    allops = {n: pl.load_ops(logs[n], blobs[n])[0] for n in (1, 2, 3)}
    if any(not allops[n] for n in allops):
        print("FAIL: a node recorded no ops"); return 2
    t_start = acks[0]["ts"]; t_end = acks[-1]["ts"]
    for ci in range(a.cuts):
        frac1 = (ci + 1) / (a.cuts + 2)
        frac2 = (ci + 2) / (a.cuts + 2)
        T1 = int(t_start + frac1 * (t_end - t_start))
        T2 = int(t_start + frac2 * (t_end - t_start))
        try:
            # phase 1
            p1 = {}
            rb1 = work / f"recon{ci}-p1"; rb1.mkdir(parents=True)
            reconstruct_restart(work, rb1, base, logs, blobs, T1,
                                random.Random(a.seed*100+ci), peers, ports, raftaddrs, p1)
            check_oracle(ports, acks, T1, ci, 1, a.grace_ms)
            for p in p1.values(): common.kill_proc(p)
            shutil.rmtree(rb1, ignore_errors=True)
            # phase 2 (second cut, later frontier)
            p2 = {}
            rb2 = work / f"recon{ci}-p2"; rb2.mkdir(parents=True)
            reconstruct_restart(work, rb2, base, logs, blobs, T2,
                                random.Random(a.seed*100+ci+5000), peers, ports, raftaddrs, p2)
            check_oracle(ports, acks, T2, ci, 2, a.grace_ms)
            for p in p2.values(): common.kill_proc(p)
            shutil.rmtree(rb2, ignore_errors=True)
        except Exception as e:
            fail(f"cut {ci}: error {type(e).__name__}: {e}")
    print(f"\nFAILURES: {len(FAIL)}", flush=True)
    for f in FAIL: print(" -", f, flush=True)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
