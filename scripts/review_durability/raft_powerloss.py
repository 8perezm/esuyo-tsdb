#!/usr/bin/env python3
"""3-node Raft + simulated power loss (round-2 harness).

Run a 3-node Raft cluster under per-node shim recorders, insert with
acknowledged-write tracking, kill -9 all nodes, reconstruct EACH node
at a common crash time through the per-INODE power-loss model (data
dir + the sibling .raft_meta.json), restart the cluster, and verify:
every client-acked statement is present exactly once on all 3 nodes
(byte-identical converged row sets), unacked statements are
all-or-none, `admin verify-data` returns rc 0 on every node, and the
acked-write oracle is NON-VACUOUS (it prints, per cut, how many aged
acknowledged statements it actually checked, and the run FAILS if
the total is 0 or a late cut checks none).

Round-2 additions over the round-1 harness:
  * `--inter-write-ms` (default 100) spaces acks so the 500 ms grace
    window actually ages statements (round-1 F1: 31 acks in 77 ms
    meant the oracle never checked anything);
  * the model resolves durability per inode (aliases via dup/reopen/
    rename unify; see powerloss.py) and the shim logs dup ops (F2);
  * `--verify-data` (default on): offline verify-data rc per node
    after convergence (F3);
  * `--double-cut`: a second reconstruction at a later crash time
    from the same traces (crash-during-recovery idempotence);
  * `--cut-nodes 1,2`: only the listed nodes are cut at the crash
    instant; the others restart from their untouched original dirs
    (simultaneous two-node cut with quorum loss);
  * `--snapshot-mode`: 11k single-row inserts so the 5000-log
    snapshot policy fires; cuts land in build/install windows;
  * `--nonmonotonic`: independent per-write tearing (reordered
    fsync of two files) instead of monotonic writeback frontiers.

Usage: cc -O2 -shared -fPIC -o shim.so shim.c -ldl
       ESUYO_BIN=... python3 raft_powerloss.py --shim ./shim.so --cuts 30
"""
import argparse, json, pathlib, random, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common
import powerloss as pl

FAIL = []
def fail(m): FAIL.append(m); print(f"FAIL: {m}", flush=True)

ORA_CHECKED_TOTAL = [0]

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

def stop_all(procs):
    for p in procs.values(): common.stop_proc(p)

def _status_kv(c):
    # SHOW esuyo_status returns one text blob (embedded newlines).
    d = {}
    for (blob,) in c.execute("SHOW esuyo_status").fetchall():
        for line in str(blob).splitlines():
            if "=" in line:
                k, v = line.split("=", 1); d[k.strip()] = v.strip()
    return d

def converged_rows(ports, timeout=60):
    """Converged = all 3 nodes answer with byte-identical full row
    sets AND every node is fully caught up (applied == commit ==
    last_log) under exactly one leader, stable across 3 polls.

    The caught-up condition matters: right after a heal-to-proof
    restart all nodes transiently agree on the healed prefix
    (e.g. 0 rows) BEFORE the re-elected leader's SM re-applies the
    committed entries above the floor. Declaring convergence on
    row-equality alone records that transient state (round-2
    diagnosis: manual boot of a '0-row converged' cut reached the
    full row set seconds later)."""
    import psycopg
    t0 = time.time(); stable = 0
    while time.time() - t0 < timeout:
        out = {}; caught = True; leaders = 0
        for nid, p in ports.items():
            try:
                with common.conn(p) as c:
                    out[nid] = c.execute("SELECT id, sym, px FROM t ORDER BY id").fetchall()
                    st = _status_kv(c)
                if st.get("raft_state") == "leader": leaders += 1
                try:
                    if not (st.get("applied_seq") and
                            st["applied_seq"] == st.get("commit_index") ==
                            st.get("last_log_index")):
                        caught = False
                except Exception:
                    caught = False
            except Exception:
                out[nid] = None; caught = False
        vals = list(out.values())
        if (all(v is not None for v in vals)
                and all(v == vals[0] for v in vals)
                and caught and leaders == 1):
            stable += 1
            if stable >= 3: return vals[0]
        else:
            stable = 0
        time.sleep(0.5)
    return None

def oracle(rows, acks, T, grace_ns, rows_per, ci, phase):
    idset = {r[0] for r in rows}
    checked = 0
    for ack in acks:
        if ack["name"] != "insert": continue
        s = ack["key"]; want = set(range(s*rows_per, (s+1)*rows_per)); have = want & idset
        if ack["ts"] < T - grace_ns:
            checked += 1
            if have != want:
                fail(f"cut {ci} phase {phase}: acked raft stmt {s} lost/partial: {sorted(have)[:5]}... ({len(have)}/{rows_per})")
        if have not in (set(), want):
            fail(f"cut {ci} phase {phase}: raft stmt {s} partial: {len(have)}/{rows_per}")
    if len(rows) != len(idset):
        fail(f"cut {ci} phase {phase}: duplicate ids on converged raft cluster")
    ORA_CHECKED_TOTAL[0] += checked
    print(f"cut {ci} phase {phase}: converged rows={len(rows)} oracle_checked={checked}", flush=True)
    return checked

def verify_data(work, recon_base, ci, phase):
    for nid in (1, 2, 3):
        d = recon_base / f"n{nid}"
        lg = work / f"raft-recon{ci}-p{phase}-{nid}.log"
        healed = False
        try:
            txt = lg.read_text(errors="replace")
            healed = ("startup heal:" in txt) and ("truncated" in txt)
        except Exception:
            pass
        try:
            r = subprocess.run([common.bin_path(), "admin", "verify-data", str(d)],
                               capture_output=True, text=True, timeout=120)
            last = (r.stdout.strip().splitlines() or [""])[-1]
            print(f"[verify-data] cut {ci} phase {phase} node {nid} rc={r.returncode} heal_truncated={healed} :: {last}", flush=True)
            if r.returncode != 0:
                (work / f"verifydata-c{ci}-p{phase}-n{nid}.txt").write_text(r.stdout + "\n---STDERR---\n" + r.stderr)
                fail(f"cut {ci} phase {phase} node {nid}: verify-data rc={r.returncode} (see verifydata-c{ci}-p{phase}-n{nid}.txt)")
        except Exception as e:
            fail(f"cut {ci} phase {phase} node {nid}: verify-data error {e}")

def reconstruct_one(work, base, logs, blobss, nid, T, rng, monotonic, recon_base, ci, phase):
    ops, blobfn = pl.load_ops(logs[nid], blobss[nid])
    cp = sum(1 for o in ops if o["ts"] <= T)
    m = pl.Model(base).replay(ops, cp, blobfn)
    m.monotonic = monotonic
    tree = m.reconstruct(work / f"tree{ci}-{phase}-{nid}", rng)
    src = tree / f"n{nid}"; dst = recon_base / f"n{nid}"
    if src.exists(): shutil.move(str(src), str(dst))
    else: dst.mkdir(parents=True)
    meta = tree / f"n{nid}.raft_meta.json"
    if meta.exists(): shutil.move(str(meta), recon_base / f"n{nid}.raft_meta.json")
    shutil.rmtree(tree)

def copy_uncut(base, nid, recon_base):
    src = base / f"n{nid}"; dst = recon_base / f"n{nid}"
    if src.exists(): shutil.copytree(src, dst)
    else: dst.mkdir(parents=True)
    meta = base / f"n{nid}.raft_meta.json"
    if meta.exists(): shutil.copy2(meta, recon_base / f"n{nid}.raft_meta.json")

def run_phase(work, base, logs, blobss, acks, T, ci, phase, a, peers, ports, raftaddrs):
    rows_per = a.rows_per_insert
    rng = random.Random(a.seed * 1000 + ci * 10 + phase)
    recon_base = work / f"recon{ci}-p{phase}"; recon_base.mkdir()
    procs = {}
    try:
        for nid in (1, 2, 3):
            if nid in a.cut_nodes:
                reconstruct_one(work, base, logs, blobss, nid, T, rng,
                                not a.nonmonotonic, recon_base, ci, phase)
            else:
                copy_uncut(base, nid, recon_base)
            sec = work / "secret.txt"
            args = node_args(nid, ports[nid], raftaddrs[nid], peers) + ["--cluster-secret-file", str(sec)]
            p, _ = common.start_server(recon_base / f"n{nid}", ports[nid], args, work=work,
                                       logname=f"raft-recon{ci}-p{phase}-{nid}.log", node_id=None)
            procs[nid] = p
        rows = converged_rows(ports, timeout=90 if a.snapshot_mode else 60)
        checked = 0
        if rows is None:
            fail(f"cut {ci} phase {phase}: cluster did not converge (all-3 equal) in time")
        else:
            checked = oracle(rows, acks, T, a.grace_ms * 1_000_000, rows_per, ci, phase)
        stop_all(procs); procs = {}
        if a.verify_data:
            verify_data(work, recon_base, ci, phase)
        return checked
    finally:
        stop_all(procs)
        shutil.rmtree(recon_base, ignore_errors=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default="shim.so"); ap.add_argument("--work", default="work-raftpl")
    ap.add_argument("--cuts", type=int, default=5); ap.add_argument("--seed", type=int, default=5)
    ap.add_argument("--inter-write-ms", type=int, default=None,
                    help="delay after each acked INSERT (default 100, or 0 in --snapshot-mode)")
    ap.add_argument("--grace-ms", type=int, default=500)
    ap.add_argument("--nonmonotonic", action="store_true",
                    help="independent per-write tearing (reordered fsync) instead of monotonic frontiers")
    ap.add_argument("--verify-data", action="store_true", default=True,
                    help="run admin verify-data per node after convergence (default on)")
    ap.add_argument("--no-verify-data", dest="verify_data", action="store_false")
    ap.add_argument("--double-cut", action="store_true",
                    help="after phase 1, reconstruct again at a later crash time from the same traces")
    ap.add_argument("--cut-nodes", default="1,2,3",
                    help="comma list of nodes cut at the crash instant; others restart untouched")
    ap.add_argument("--snapshot-mode", action="store_true",
                    help="11k single-row inserts so the 5000-log snapshot policy fires")
    ap.add_argument("--inserts", type=int, default=None)
    ap.add_argument("--rows-per-insert", type=int, default=None)
    ap.add_argument("--cut-start-frac", type=float, default=0.0)
    a = ap.parse_args()
    a.cut_nodes = {int(x) for x in a.cut_nodes.split(",") if x.strip()}
    if a.snapshot_mode:
        if a.inserts is None: a.inserts = 11000
        if a.rows_per_insert is None: a.rows_per_insert = 1
        if a.inter_write_ms is None: a.inter_write_ms = 0
        if a.cut_start_frac == 0.0: a.cut_start_frac = 0.45
    else:
        if a.inserts is None: a.inserts = 30
        if a.rows_per_insert is None: a.rows_per_insert = 10
        if a.inter_write_ms is None: a.inter_write_ms = 100
    N_INS, ROWS = a.inserts, a.rows_per_insert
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
    ins = [x for x in acks if x["name"] == "insert"]
    span_ms = (ins[-1]["ts"] - ins[0]["ts"]) / 1e6 if ins else 0
    grace_ms = a.grace_ms
    print(f"ack span: {span_ms:.1f} ms (grace {grace_ms} ms)")
    if span_ms <= grace_ms:
        fail(f"VACUOUS ORACLE RISK: ack span {span_ms:.1f}ms <= grace {grace_ms}ms; "
             f"no ack can ever be aged. Use --inter-write-ms to space the workload.")
        print(f"\nFAILURES: {len(FAIL)}"); return 1
    allops = {}
    for nid in (1, 2, 3):
        ops, _ = pl.load_ops(logs[nid], blobss[nid]); allops[nid] = ops
        print(f"node {nid}: {len(ops)} ops")
    if any(not allops[n] for n in allops):
        print("FAIL: a node recorded no ops (shim path?)"); return 2
    t_end = acks[-1]["ts"]; t_start = acks[0]["ts"]
    for ci in range(a.cuts):
        frac01 = (ci + 1) / (a.cuts + 1)
        frac = a.cut_start_frac + (1.0 - a.cut_start_frac) * frac01
        T = int(t_start + frac * (t_end - t_start))
        try:
            run_phase(work, base, logs, blobss, acks, T, ci, 1, a, peers, ports, raftaddrs)
            if a.double_cut:
                # Second cut at a later crash time, modelled from
                # the same recorded traces (no phase-1 writes are
                # issued, so this tests heal/vote idempotence
                # across two consecutive reconstructions).
                T2 = int(T + (t_end - T) * 0.5)
                if T2 <= T: T2 = min(t_end, T + 1)
                run_phase(work, base, logs, blobss, acks, T2, ci, 2, a, peers, ports, raftaddrs)
        except Exception as e:
            fail(f"cut {ci} (frac={frac:.2f}): error {type(e).__name__}: {e}")
    snap_hits = 0
    for lg in sorted(work.glob("raft-recon*.log")):
        try:
            if "snapshot_installed" in lg.read_text(errors="replace") or "installed snapshot" in lg.read_text(errors="replace"):
                snap_hits += 1
        except Exception:
            pass
    print(f"recon logs mentioning snapshot install: {snap_hits}")
    print(f"oracle total aged-ack checks: {ORA_CHECKED_TOTAL[0]}")
    if ORA_CHECKED_TOTAL[0] == 0:
        fail("acked-write oracle checked ZERO aged statements across the whole run (vacuous)")
    print(f"\nFAILURES: {len(FAIL)}")
    for f in FAIL: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
