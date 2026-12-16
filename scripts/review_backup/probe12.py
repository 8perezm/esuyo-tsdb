#!/usr/bin/env python3
"""New Raft cluster from backup with SAME node ids (1,2,3), fresh ports/dirs."""
import os, sys, shutil, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, next_port, sql1, wait_raft_leader, wait_count, raft_status, cli_restore, ROOT  # noqa

base = os.path.join(ROOT, "probe12"); shutil.rmtree(base, ignore_errors=True)
os.makedirs(base)
secret = os.path.join(base, "secret.txt"); open(secret, "w").write("probe12-secret-" + "y" * 30 + "\n")
bk = os.path.join(ROOT, "cluster", "bk-raft-follower")
ids = [1, 2, 3]
ports = {n: (next_port(), next_port()) for n in ids}
peers = []
for n, (pg, rf) in ports.items(): peers += ["--raft-peer", f"{n}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
ndir1 = os.path.join(base, "node1")
ok, out = cli_restore(bk, ndir1)
print("restore ok", ok, out[:100])
nodes = []
for nid in ids:
    pg, rf = ports[nid]
    d = ndir1 if nid == 1 else os.path.join(base, f"node{nid}")
    extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{rf}"] + peers + \
            ["--cluster-secret-file", secret, "--raft-election-timeout-ms", "400-800",
             "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
    nodes.append((nid, Server(f"p12-{nid}", data_dir=d, extra=extra).start()))
lid, leader = wait_raft_leader(nodes, timeout=45)
print("leader", lid)
if leader:
    print("leader rt count has30:", wait_count(leader, "rt", 30, timeout=30))
    lc = leader.conn().cursor()
    try:
        lc.execute("INSERT INTO rt VALUES (9999, 42)"); print("write ok")
    except Exception as e: print("write err", e)
    for n, s in nodes:
        okc = wait_count(s, "rt", 31, timeout=30)
        try: cnt = sql1(s.conn().cursor(), "SELECT count(*) FROM rt")[0][0]
        except Exception as e: cnt = str(e)[:60]
        print(f"node{n}: converged31={okc} count={cnt} status={raft_status(s)[:110]!r}")
else:
    for n, s in nodes: print(n, raft_status(s)[:150])
for _, s in nodes: s.stop()
