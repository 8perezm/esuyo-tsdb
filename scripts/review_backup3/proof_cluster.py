#!/usr/bin/env python3
"""Round-3 proof harness (fix-backup3): the two cluster blockers, 10 rounds each.

Item 1: a NEW Raft cluster bootstrapped from an online backup converges.
  Per round: source Raft-3 (ids 1/2/3) takes a follower backup at a
  quiesced cut; the SAME backup is restored to all three new-cluster
  dirs (fresh ids 21/22/23); a leader must elect, replicated writes
  must land everywhere, and each node's dump must equal the backup
  state (+ probe write). One follower is then killed and restarted
  and must re-converge unaided.

Item 2: follower-backup restores converge (3 variants, rotated):
  (a) follower backup -> brand-new follower node,
  (b) follower backup -> restored onto the live follower's own slot,
  (c) leader backup -> brand-new follower node.
  In every variant the leader advances 15 more rows AFTER the backup
  cut, so convergence requires accepting the WAL tail at
  backup_seq+1 (the round-3 freeze). A standalone restore of the same
  backup must additionally report applied_seq == manifest wal_seq.

Reuses the reviewer harness helpers (../review_backup/rb.py Server,
dump/wait helpers). Run exactly like rb.py:
  PYTHONPATH=$HOME/bench/pyclient ESUYO_BIN=.../esuyo-server \
  RB_ROOT=.../run RB_PORT0=20300 python3 proof_cluster.py [rounds]
Exit code 0 iff every round of both items passes.
"""
import os
import re
import shutil
import sys
import time

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "review_backup")
)
import rb  # noqa: E402

PH = "proof3"
ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PROOF_ROUNDS", "10"))


def applied_of(srv):
    st = rb.raft_status(srv)
    m = re.search(r"applied_seq=(\d+)", st)
    return int(m.group(1)) if m else None


def start_raft_cluster(tag, ids, dirs, secret):
    """Start Raft nodes for `ids` with data dirs dirs[id].

    Ports are managed explicitly (Server pg port + one raft-transport
    port per node from rb's pool, released by stop_raft_cluster) so
    10 sequential rounds cannot exhaust the harness port pool.
    Returns [(nid, server, raft_port)].
    """
    servers = {}
    raft_ports = {}
    for nid in ids:
        servers[nid] = rb.Server(f"{tag}-{nid}", data_dir=dirs[nid])
        raft_ports[nid] = rb.next_port()
    peers = []
    for nid in ids:
        peers += [
            "--raft-peer",
            f"{nid}=127.0.0.1:{servers[nid].port}@127.0.0.1:{raft_ports[nid]}",
        ]
    nodes = []
    try:
        for nid in ids:
            srv = servers[nid]
            srv.extra = (
                ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{raft_ports[nid]}"]
                + peers
                + [
                    "--cluster-secret-file",
                    secret,
                    "--raft-election-timeout-ms",
                    "400-800",
                    "--raft-heartbeat-ms",
                    "150",
                    "--raft-read-mode",
                    "none",
                    "--wal-sync",
                    "always",
                ]
            )
            srv.start()
            nodes.append((nid, srv, raft_ports[nid]))
    except Exception:
        stop_raft_cluster(nodes)
        for nid, srv in servers.items():
            if nid not in [n for n, _s, _r in nodes]:
                try:
                    srv.stop()
                except Exception:
                    pass
                rb.release_port(raft_ports[nid])
        raise
    return nodes


def stop_raft_cluster(nodes):
    for _nid, srv, rf in nodes:
        try:
            srv.stop()
        finally:
            rb.release_port(rf)


def item1_round(rnd, base, secret):
    """New Raft cluster from backup (restore-to-all-three). Returns (bool, detail)."""
    tag = f"p3-{rnd}"
    src_dirs = {nid: os.path.join(base, f"src-node{nid}") for nid in (1, 2, 3)}
    src = start_raft_cluster(f"{tag}src", [1, 2, 3], src_dirs, secret)
    try:
        lid, leader = rb.wait_raft_leader([(n, s) for n, s, _r in src], timeout=60)
        if not leader:
            return False, "source: no leader"
        lc = leader.conn().cursor()
        lc.execute("CREATE TABLE rt (id LONG, v LONG)")
        for i in range(30):
            lc.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 3))
        for _n, s, _r in src:
            if not rb.wait_count(s, "rt", 30, timeout=30):
                return False, "source: writes did not converge"
        follower = next(s for n, s, _r in src if n != lid)
        dest = os.path.join(base, "bk-item1")
        st, res = rb.try_backup(follower.conn().cursor(), f"'{dest}'")
        if st != "OK":
            return False, f"source backup failed: {res}"
        backup_dump = rb.dump_table(lc, "rt")
        if len(backup_dump) != 30:
            return False, f"source dump rows={len(backup_dump)}"
    finally:
        stop_raft_cluster(src)

    # Restore the same backup to ALL THREE new dirs (fresh ids).
    new_dirs = {
        nid: os.path.join(base, f"new-node{nid}") for nid in (21, 22, 23)
    }
    for nid in (21, 22, 23):
        ok, out = rb.cli_restore(dest, new_dirs[nid])
        if not ok:
            return False, f"restore node{nid}: {out[:160]}"
    nodes = start_raft_cluster(f"{tag}new", [21, 22, 23], new_dirs, secret)
    try:
        lid2, leader2 = rb.wait_raft_leader([(n, s) for n, s, _r in nodes], timeout=60)
        if not leader2:
            detail = "; ".join(
                f"{n}:{rb.raft_status(s)[:80]}" for n, s, _r in nodes
            )
            return False, f"new cluster: no leader ({detail})"
        for _n, s, _r in nodes:
            if not rb.wait_count(s, "rt", 30, timeout=30):
                return False, "new cluster: restored rows not visible everywhere"
        lc2 = leader2.conn().cursor()
        lc2.execute("INSERT INTO rt VALUES (%s, %s)", (9999 + rnd, 42))
        # dump_table returns sorted tuples of text; build `want` alike.
        want = sorted(list(backup_dump) + [(str(9999 + rnd), "42")], key=repr)
        for _n, s, _r in nodes:
            if not rb.wait_dump_equal(s, "rt", want, timeout=60):
                return False, f"new cluster: dump diverged after probe write (node {_n})"
        # Kill + restart one follower; must re-converge unaided.
        victim_id, victim, victim_rf = next(
            (n, s, r) for n, s, r in nodes if n != lid2
        )
        extra = victim.extra
        vdir = victim.data
        victim.stop()
        time.sleep(1.0)
        revived = rb.Server(f"{tag}new-{victim_id}r", data_dir=vdir, extra=extra).start()
        nodes = [
            (n, revived if n == victim_id else s, r) for n, s, r in nodes
        ]
        # The revived server took a fresh pg port in rb's pool but
        # reuses the victim's raft port (still held in the list).
        if not rb.wait_dump_equal(revived, "rt", want, timeout=60):
            return False, f"new cluster: restarted node {victim_id} did not re-converge"
        return True, f"leader={lid2} rows=31 restart_ok node={victim_id}"
    finally:
        stop_raft_cluster(nodes)


def item2_round(rnd, base, secret, variant):
    """Follower/leader backup restore convergence. Returns (bool, detail)."""
    tag = f"p3m-{rnd}"
    lrepl = rb.next_port()
    frepl = rb.next_port()
    f2repl = rb.next_port()
    leader = rb.Server(
        f"{tag}L",
        data_dir=os.path.join(base, "leader"),
        extra=[
            "--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
            "--cluster-secret-file", secret, "--node-id", "L1",
        ],
    ).start()
    servers = [leader]
    try:
        lc = leader.conn().cursor()
        lc.execute(rb.CREATE_T)
        follower = rb.Server(
            f"{tag}F",
            data_dir=os.path.join(base, "follower"),
            extra=[
                "--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                "--repl-listen", f"127.0.0.1:{frepl}",
                "--cluster-secret-file", secret, "--node-id", "F1",
            ],
        ).start()
        servers.append(follower)
        for i in range(20):
            rb.ins_t(lc, 1000 + i)
        if not rb.wait_count(follower, "t", 20, timeout=30):
            return False, "setup: follower did not catch up to 20"
        src_srv = leader if variant == "c-leader-backup-new-follower" else follower
        dest = os.path.join(base, "bk-item2")
        st, res = rb.try_backup(src_srv.conn().cursor(), f"'{dest}'")
        if st != "OK":
            return False, f"backup failed: {res}"
        info = rb.manifest_of(dest)
        wal_seq = rb.manifest_field(info, "wal_seq")
        # Leader advances past the cut: convergence must ride the tail.
        for i in range(20, 35):
            rb.ins_t(lc, 1000 + i)
        final_dump = rb.dump_table(lc, "t")
        if len(final_dump) != 35:
            return False, f"leader dump rows={len(final_dump)}"

        # Standalone restore: applied_seq must equal manifest wal_seq,
        # rows must equal the 20-row cut state.
        solo_dir = os.path.join(base, "solo")
        ok, out = rb.cli_restore(dest, solo_dir)
        if not ok:
            return False, f"solo restore: {out[:150]}"
        solo = rb.start_restored(f"{tag}solo", solo_dir)
        servers.append(solo)
        try:
            n_solo = rb.sql1(solo.conn().cursor(), "SELECT count(*) FROM t")[0][0]
            a_solo = applied_of(solo)
        finally:
            solo.stop()
            servers.remove(solo)
        if n_solo != 20:
            return False, f"solo restore rows={n_solo} (want 20-row cut)"
        if wal_seq is None or a_solo != int(wal_seq):
            return False, f"solo applied_seq={a_solo} manifest wal_seq={wal_seq}"

        if variant == "b-follower-backup-live-slot":
            follower.stop()
            servers.remove(follower)
            fdir = follower.data
            shutil.rmtree(fdir, ignore_errors=True)
            ok, out = rb.cli_restore(dest, fdir)
            if not ok:
                return False, f"restore: {out[:150]}"
            f1b = rb.Server(
                f"{tag}F1b",
                data_dir=fdir,
                extra=[
                    "--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                    "--repl-listen", f"127.0.0.1:{frepl}",
                    "--cluster-secret-file", secret, "--node-id", "F1",
                ],
            ).start()
            servers.append(f1b)
            conv = rb.wait_dump_equal(f1b, "t", final_dump, timeout=60)
            return conv, f"converged={conv} solo_applied={a_solo} wal_seq={wal_seq}"
        # Variants a (follower backup) and c (leader backup): new follower.
        rdir = os.path.join(base, "follower2")
        ok, out = rb.cli_restore(dest, rdir)
        if not ok:
            return False, f"restore: {out[:150]}"
        f2 = rb.Server(
            f"{tag}F2",
            data_dir=rdir,
            extra=[
                "--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                "--repl-listen", f"127.0.0.1:{f2repl}",
                "--cluster-secret-file", secret, "--node-id", "F2",
            ],
        ).start()
        servers.append(f2)
        conv = rb.wait_dump_equal(f2, "t", final_dump, timeout=60)
        return conv, f"converged={conv} solo_applied={a_solo} wal_seq={wal_seq}"
    finally:
        for s in reversed(servers):
            try:
                s.stop()
            except Exception:
                pass
        for p in (lrepl, frepl, f2repl):
            rb.release_port(p)


def main():
    base_all = os.path.join(rb.ROOT, "proof3")
    shutil.rmtree(base_all, ignore_errors=True)
    os.makedirs(base_all, exist_ok=True)
    secret = os.path.join(base_all, "secret.txt")
    open(secret, "w").write("proof3-secret-" + "y" * 32 + "\n")
    variants = [
        "a-follower-backup-new-follower",
        "b-follower-backup-live-slot",
        "c-leader-backup-new-follower",
    ]
    item1_pass = item2_pass = 0
    t0 = time.time()
    for rnd in range(1, ROUNDS + 1):
        rb_base = os.path.join(base_all, f"r{rnd:02d}-item1")
        os.makedirs(rb_base, exist_ok=True)
        try:
            ok, detail = item1_round(rnd, rb_base, secret)
        except Exception as e:  # noqa: BLE001 - report, keep rounds going
            ok, detail = False, f"exception {e!r}"
        item1_pass += bool(ok)
        rb.report(PH, f"item1-new-cluster-r{rnd:02d}", "PASS" if ok else "FAIL", detail)
        shutil.rmtree(rb_base, ignore_errors=True)

        variant = variants[(rnd - 1) % len(variants)]
        mb_base = os.path.join(base_all, f"r{rnd:02d}-item2")
        os.makedirs(mb_base, exist_ok=True)
        try:
            ok, detail = item2_round(rnd, mb_base, secret, variant)
        except Exception as e:  # noqa: BLE001
            ok, detail = False, f"exception {e!r}"
        item2_pass += bool(ok)
        rb.report(PH, f"item2-{variant}-r{rnd:02d}", "PASS" if ok else "FAIL", detail)
        shutil.rmtree(mb_base, ignore_errors=True)

    dur = time.time() - t0
    print(
        f"PROOF-SUMMARY rounds={ROUNDS} item1_pass={item1_pass}/{ROUNDS} "
        f"item2_pass={item2_pass}/{ROUNDS} dur={dur:.0f}s",
        flush=True,
    )
    return 0 if (item1_pass == ROUNDS and item2_pass == ROUNDS) else 1


if __name__ == "__main__":
    sys.exit(main())
