"""Real-process Raft membership proof (the gap in docs/RAFT.md
§Membership, fixed after the admin-path hang).

Starts real esuyo-server processes (no gateway): a 3-node Raft
cluster with a writer thread acking sequential batches, then

  1. starts a pristine 4th server process and adds it with the
     real admin CLI (`esuyo-server admin add-node`) WHILE the
     writer keeps acking; the new node must catch up unaided;
  2. `admin snapshot` and `admin compact` on the leader must
     reply (they used to hang on the sync bridge);
  3. the sitting leader is removed with `admin remove-node`;
     the survivors elect a new leader and keep serving;
  4. every acknowledged row must still be present exactly once
     as the exact prefix 0..N on every survivor, and the
     survivors' column files must be byte-identical.

Usage:  ESUYO_TARGET=<cargo target dir> python scripts/raft_membership_proof.py
Expects the release `esuyo-server` binary under $ESUYO_TARGET/release
and psycopg importable (PYTHONPATH). All data lives under
scripts/work_membership_proof/ and every spawned process is
terminated by its recorded PID in a finally guard.
"""
import datetime
import hashlib
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import threading
import time

import psycopg

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", "target")) / "release"
EXE = str(BIN_DIR / ("esuyo-server.exe" if (BIN_DIR / "esuyo-server.exe").exists() else "esuyo-server"))

NODE_IDS = [1, 2, 3]
ALL_IDS = [1, 2, 3, 4]
PG = {1: 28432, 2: 28532, 3: 28632, 4: 28732}
RAFT = {1: 28433, 2: 28533, 3: 28633, 4: 28733}
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
BATCH = 10

ROOT = pathlib.Path(__file__).parent / "work_membership_proof"
SEC = ROOT / "secret.txt"


def batch_sql(lo, hi):
    vals = []
    for n in range(lo, hi):
        ts = (BASE + datetime.timedelta(seconds=n)).strftime("%Y-%m-%d %H:%M:%S")
        vals.append(f"('{ts}', {n})")
    return "INSERT INTO trades VALUES " + ", ".join(vals)


def files_digest(base):
    out = {}
    for p in sorted(pathlib.Path(base).rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        top = rel.split("/")[0]
        if (
            top == "wal"
            or rel.startswith(".")
            or rel == "snapshot.manifest"
            or rel.endswith((".attrs", ".gidx", ".closed"))
            or "/." in rel
        ):
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


class Proof:
    def __init__(self):
        self.procs = {}  # node id -> Popen
        self.dirs = {i: ROOT / f"node{i}" for i in ALL_IDS}

    # -- process management -------------------------------------------
    def start_node(self, nid, peers):
        args = [
            EXE,
            "--data-dir", str(self.dirs[nid]),
            "--listen", f"127.0.0.1:{PG[nid]}",
            "--auth", "trust",
            "--raft-id", str(nid),
            "--raft-listen", f"127.0.0.1:{RAFT[nid]}",
            "--raft-election-timeout-ms", "500-1000",
            "--raft-heartbeat-ms", "150",
            "--raft-read-mode", "readindex",
            "--cluster-secret-file", str(SEC),
        ]
        for pid in peers:
            args += ["--raft-peer", f"{pid}=127.0.0.1:{PG[pid]}@127.0.0.1:{RAFT[pid]}"]
        log = open(ROOT / f"node{nid}.log", "ab")
        p = subprocess.Popen(args, stdout=log, stderr=log)
        self.procs[nid] = p
        self.wait_pg(PG[nid], f"node{nid}", proc=p)
        print(f"  started node {nid} pid={p.pid}", flush=True)

    def wait_pg(self, port, name, proc=None):
        for _ in range(150):
            if proc is not None and proc.poll() is not None:
                tail = ""
                try:
                    tail = (ROOT / f"{name}.log").read_text(errors="replace")[-800:]
                except Exception:
                    pass
                raise SystemExit(f"{name} exited code={proc.returncode} before listening\n{tail}")
            try:
                psycopg.connect(
                    f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2",
                    autocommit=True,
                ).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"{name} did not come up on port {port}")

    def stop_all(self):
        for nid, p in list(self.procs.items()):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=10)
                print(f"  stopped node {nid} (pid {p.pid})", flush=True)

    # -- admin CLI / discovery ------------------------------------------
    def admin_cli(self, nid, op, arg=None, timeout=120):
        cmd = [EXE, "admin", "--addr", f"127.0.0.1:{RAFT[nid]}", op]
        if arg:
            cmd.append(arg)
        cmd += ["--cluster-secret-file", str(SEC)]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        reply = out.stdout.strip()
        if out.returncode != 0:
            raise SystemExit(
                f"admin {op} {arg or ''} on node {nid} failed rc={out.returncode}: "
                f"{reply} {out.stderr.strip()}"
            )
        return reply

    def admin_status(self, nid):
        cmd = [
            EXE, "admin",
            "--addr", f"127.0.0.1:{RAFT[nid]}",
            "status",
            "--cluster-secret-file", str(SEC),
        ]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        rows = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                rows[k.strip()] = v.strip()
        return rows

    def leader_id(self, among):
        for nid in among:
            if nid not in self.procs or self.procs[nid].poll() is not None:
                continue
            try:
                st = self.admin_status(nid)
            except Exception:
                continue
            if st.get("raft_state") == "leader" and st.get("leader_id"):
                return int(st["leader_id"])
        return None

    def wait_leader(self, among, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            lid = self.leader_id(among)
            if lid is not None:
                return lid
            time.sleep(0.25)
        raise SystemExit(f"no leader among {among} within {timeout}s")

    # -- SQL helpers ------------------------------------------------------
    def connect(self, nid):
        return psycopg.connect(
            f"host=127.0.0.1 port={PG[nid]} user=esuyo dbname=esuyo connect_timeout=5",
            autocommit=True,
        )

    def count_on(self, nid):
        with self.connect(nid) as c:
            cur = c.execute("SELECT COUNT(*) FROM trades")
            return cur.fetchone()[0]

    def wait_count(self, nid, want, timeout=60):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                last = self.count_on(nid)
                if last >= want:
                    return last
            except Exception:
                pass
            time.sleep(0.25)
        raise SystemExit(f"node {nid} count never reached {want} (last={last})")

    def insert_settled(self, lo, hi, among):
        """Insert batch [lo,hi) on the current leader; on any error
        settle against the leader's linearizable count, then retry
        or confirm. Returns the leader id that acked."""
        want = hi
        while True:
            lid = self.wait_leader(among)
            try:
                with self.connect(lid) as c:
                    c.execute(batch_sql(lo, hi))
                return lid
            except Exception as e:
                # Unknown outcome: settle on the (new) leader's count.
                lid2 = self.wait_leader(among)
                n = self.count_on(lid2)
                if n >= want:
                    print(f"  batch [{lo},{hi}) settled by count ({n}) after error: {e}", flush=True)
                    return lid2
                if n != lo:
                    raise SystemExit(f"settle after error: count {n} neither {lo} nor >={want}")
                time.sleep(0.3)


class Writer(threading.Thread):
    """Acks sequential batches on the current leader until halted."""

    def __init__(self, proof, among):
        super().__init__(daemon=True)
        self.proof = proof
        self.among = among
        self.next = 0
        self.acked = 0
        self.halt = False
        self.errors = 0

    def run(self):
        while not self.halt:
            lo, hi = self.next, self.next + BATCH
            try:
                self.proof.insert_settled(lo, hi, self.among)
                self.next = hi
                self.acked = hi
            except SystemExit:
                raise
            except Exception as e:
                self.errors += 1
                print(f"  writer error batch [{lo},{hi}): {e}", flush=True)
                time.sleep(0.3)


def check_ports_free():
    for port in list(PG.values()) + list(RAFT.values()):
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            raise SystemExit(f"port {port} already in use; refusing to start")
        finally:
            s.close()


def main():
    check_ports_free()
    if ROOT.exists():
        shutil.rmtree(ROOT)
    ROOT.mkdir(parents=True)
    SEC.write_text("membership-proof-secret\n")
    proof = Proof()
    try:
        print("== start 3-node cluster", flush=True)
        for nid in NODE_IDS:
            proof.start_node(nid, NODE_IDS)
        leader = proof.wait_leader(NODE_IDS)
        print(f"  leader = {leader}", flush=True)
        with proof.connect(leader) as c:
            c.execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")

        writer = Writer(proof, ALL_IDS)
        writer.start()
        # Sequential acked writes on the 3-node cluster first.
        deadline = time.time() + 60
        while writer.acked < 200 and time.time() < deadline:
            time.sleep(0.1)
        if writer.acked < 200:
            raise SystemExit(f"writer stalled before add-node: acked={writer.acked}")
        print(f"  writer acked={writer.acked} before add-node", flush=True)

        print("== start pristine node 4 and add it while writing", flush=True)
        proof.start_node(4, ALL_IDS)
        leader = proof.wait_leader(ALL_IDS)
        acked_at_add = writer.acked
        reply = proof.admin_cli(leader, "add-node", f"4=127.0.0.1:{RAFT[4]}")
        print(f"  add-node reply: {reply}", flush=True)
        assert reply.startswith("added node 4"), reply
        # Node 4 catches up unaided to at least the pre-add acked
        # prefix, and the writer kept acking throughout.
        proof.wait_count(4, acked_at_add, timeout=90)
        deadline = time.time() + 30
        while writer.acked <= acked_at_add and time.time() < deadline:
            time.sleep(0.1)
        assert writer.acked > acked_at_add, "writer made no progress during add-node"
        print(f"  node4 caught up to >= {acked_at_add}; writer acked={writer.acked}", flush=True)

        writer.halt = True
        writer.join(timeout=30)
        assert not writer.is_alive(), "writer did not stop"
        acked = writer.acked
        leader = proof.wait_leader(ALL_IDS)
        n = proof.count_on(leader)
        assert n >= acked, f"leader count {n} < writer acked {acked}"
        acked = n  # settle: trust the leader count as ground truth
        for nid in ALL_IDS:
            proof.wait_count(nid, acked, timeout=60)
        print(f"  settled acked={acked} on all 4 nodes", flush=True)

        print("== admin snapshot + compact on leader", flush=True)
        reply = proof.admin_cli(leader, "snapshot", timeout=120)
        print(f"  snapshot reply: {reply}", flush=True)
        assert reply.startswith("snapshot"), reply
        reply = proof.admin_cli(leader, "compact", timeout=120)
        print(f"  compact reply: {reply}", flush=True)
        assert reply.startswith("snapshot"), reply

        proof.insert_settled(acked, acked + 100, ALL_IDS)
        acked += 100
        for nid in ALL_IDS:
            proof.wait_count(nid, acked, timeout=60)
        print(f"  acked={acked} after post-snapshot writes", flush=True)

        print("== remove the sitting leader", flush=True)
        leader = proof.wait_leader(ALL_IDS)
        reply = proof.admin_cli(leader, "remove-node", str(leader), timeout=120)
        print(f"  remove-node reply: {reply}", flush=True)
        assert reply.startswith(f"removed node {leader}"), reply
        ex_leader = leader
        survivors = [i for i in ALL_IDS if i != ex_leader]
        new_leader = proof.wait_leader(survivors, timeout=90)
        print(f"  removed leader {ex_leader}; new leader {new_leader}", flush=True)

        proof.insert_settled(acked, acked + 100, survivors)
        acked += 100
        for nid in survivors:
            proof.wait_count(nid, acked, timeout=90)

        # No acknowledged row lost: exact prefix on every survivor.
        print("== verify exact prefix on survivors", flush=True)
        for nid in survivors:
            with proof.connect(nid) as c:
                cur = c.execute("SELECT n FROM trades")
                vals = sorted(r[0] for r in cur.fetchall())
            assert vals == list(range(acked)), f"node {nid} prefix mismatch (len={len(vals)})"
            print(f"  node {nid}: exact prefix 0..{acked}", flush=True)

        # The removed ex-leader (still running) must refuse writes.
        refused = False
        try:
            with proof.connect(ex_leader) as c:
                c.execute(batch_sql(acked, acked + BATCH))
        except Exception as e:
            refused = True
            print(f"  ex-leader refused write as required: {e}", flush=True)
        assert refused, "removed ex-leader still acked a write"

        # Byte-identical column files across survivors.
        time.sleep(2)
        digests = {nid: files_digest(proof.dirs[nid]) for nid in survivors}
        ref = digests[survivors[0]]
        for nid in survivors[1:]:
            assert digests[nid] == ref, f"node {nid} files differ from node {survivors[0]}"
        print("  survivors byte-identical", flush=True)

        print(f"PASS: membership proof ok, acked={acked} rows preserved", flush=True)
        return 0
    finally:
        proof.stop_all()


if __name__ == "__main__":
    sys.exit(main())
