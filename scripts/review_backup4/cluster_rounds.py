#!/usr/bin/env python3
"""30 adversarial rounds: 3-node Raft cluster under write load ->
online (or offline-from-stopped-follower) backup -> restore to a NEW
3-node Raft cluster -> leader elected, all 3 converge to identical
table dumps/checksums, post-restore writes replicate to all 3, kill -9
each node in turn and restart -> still consistent."""
import os, sys, time, json, shutil, signal, threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb4_util as U
from rb4_util import rb, Server, cli_restore, sql1, dump_table, wait_count, wait_dump_equal, raft_status, report

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/cluster")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT

TABLE_SQL = "CREATE TABLE rt (id LONG, v LONG)"


def manifest_table_rows(bk, tname="rt"):
    path = os.path.join(bk, ".esuyo-backup-manifest")
    for ln in open(path):
        f = ln.rstrip("\n").split("\t")
        if len(f) == 4 and f[0] == "table" and f[1] == tname:
            return int(f[2]), f[3]
    return None, None


def nrows(srv):
    c = srv.conn(); cur = c.cursor()
    n = sql1(cur, "SELECT count(*) FROM rt")[0][0]
    c.close()
    return n


def round_run(rnd, online):
    t0 = time.time()
    base = os.path.join(ROOT, f"r{rnd}")
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    rb.ROOT = base
    secret = os.path.join(base, "secret.txt")
    open(secret, "w").write(f"round{rnd}-secret-" + "z" * 32 + "\n")
    errs = []
    nodes = []
    newnodes = []
    stopw = threading.Event()
    wt = None
    try:
        nodes = U.start_raft(base, "c", [1, 2, 3], secret)
        lid, leader = U.find_leader(nodes, timeout=30)
        if not leader:
            return False, f"no leader in source cluster: {raft_status(nodes[0][1])[:120]}"
        c = leader.conn(); cur = c.cursor()
        cur.execute(TABLE_SQL)
        for i in range(40):
            cur.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 10))
        c.close()
        okall = all(wait_count(s, "rt", 40, timeout=20) for _, s in nodes)
        if not okall:
            errs.append("source cluster did not converge 40 rows")

        werr = []
        def writer():
            try:
                cc = leader.conn(); cu = cc.cursor(); i = 100
                while not stopw.is_set():
                    cu.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 10))
                    i += 1
                    time.sleep(0.004)
            except Exception as e:
                if not stopw.is_set():
                    werr.append(str(e)[:120])
        wt = threading.Thread(target=writer, daemon=True); wt.start()
        time.sleep(0.25)

        follower_id, follower = next((n, s) for n, s in nodes
                                     if not (s is leader or raft_status(s).find("raft_state=leader") >= 0))
        bk = os.path.join(base, "backup")
        if online:
            tb = time.time()
            ok, detail = U.backup_sql(follower, bk)
            if not ok:
                return False, f"online backup from follower {follower_id} failed: {detail}"
            bdur = time.time() - tb
            kind = "online"
        else:
            # Offline backup of a stopped follower while the rest of the
            # cluster keeps taking writes, then restore that backup into the
            # follower's own slot (documented offline use: node rewind).
            old_port = follower.port
            saved_xports = list(getattr(follower, "_extra_ports", []) or [])
            fname = follower.name
            fextra = list(follower.extra)
            fdata = follower.data
            follower.stop()
            for p in saved_xports:
                U.reserve_port(p)
            tb = time.time()
            rc, out, _ = rb.run_cli(["backup", fdata, bk], timeout=120)
            bdur = time.time() - tb
            if rc != 0:
                return False, f"offline backup failed rc={rc}: {out[:160]}"
            kind = "offline"
            # wipe + restore the same node from the offline backup
            stopw.set(); wt.join(timeout=10)
            if werr:
                errs.append(f"writer errors {werr[:2]}")
            # keep the leader writing a little longer through the restore
            stopw.clear()
            wt = threading.Thread(target=writer, daemon=True); wt.start()
            time.sleep(0.15)
            shutil.rmtree(fdata, ignore_errors=True)
            rok, rout = cli_restore(bk, fdata)
            if not rok:
                return False, f"offline restore failed {rout[:160]}"
            follower = Server(fname, data_dir=fdata, extra=fextra)
            tmp_p = follower.port; follower.port = old_port; rb.release_port(tmp_p)
            follower._extra_ports = saved_xports
            follower.start()
            nodes = [(n, follower if n == follower_id else s) for n, s in nodes]
            stopw.set(); wt.join(timeout=10)
            vok, vout = rb.cli_verify(bk, deep=True)
            if not vok:
                return False, f"offline backup deep verify failed: {vout[:160]}"
            final_dump = dump_table(leader.conn().cursor(), "rt")
            conv = wait_dump_equal(follower, "rt", final_dump, timeout=60)
            if not conv:
                return False, (f"offline backup restored into same cluster slot did not converge "
                               f"({raft_status(follower)[:120]})")
            return True, (f"kind=offline-replacement dur={time.time()-t0:.1f}s "
                          f"backup={bdur:.2f}s rows={len(final_dump)}")
        stopw.set(); wt.join(timeout=10)
        if werr:
            errs.append(f"writer errors {werr[:2]}")
        # backup must plain-verify
        vok, vout = rb.cli_verify(bk, deep=False)
        if not vok:
            return False, f"verify failed: {vout[:160]}"

        # restore into new 3-node raft cluster (fresh ids)
        rest = os.path.join(base, "restored-node")
        rok, rout = cli_restore(bk, rest)
        if not rok:
            return False, f"restore failed: {rout[:160]}"
        tnew = time.time()
        newnodes = U.start_raft(base, "n", [41, 42, 43], secret, restore_to_first=rest)
        nlid, nleader = U.find_leader(newnodes, timeout=20)
        elect_s = time.time() - tnew
        if not nleader:
            return False, (f"{kind} new cluster: no leader in 20s; "
                           + "; ".join(f"{n}:{raft_status(s)[:80]}" for n, s in newnodes))
        # restored state: count must equal manifest table rows and be the
        # same on all three nodes
        mrows, mcrc = manifest_table_rows(bk)
        if mrows is None:
            errs.append("manifest has no table line")
            mrows = -1
        if kind == "offline":
            # offline manifest is v3 kind offline without wal_seq; no
            # table stats are expected (parse returns None)
            pass
        conv = True
        dumps = {}
        for n, s in newnodes:
            want = mrows if mrows and mrows > 0 else 0
            if not wait_count(s, "rt", max(want, 1), timeout=30):
                conv = False
            try:
                dumps[n] = dump_table(s.conn().cursor(), "rt")
            except Exception as e:
                dumps[n] = f"<err {e}>"
        base_dump = dumps.get(41)
        if not conv or not isinstance(base_dump, list) or len(base_dump) < 40:
            errs.append(f"restored counts { {k: (len(v) if isinstance(v, list) else v) for k, v in dumps.items()} }")
        elif len({repr(v) for v in dumps.values()}) != 1:
            errs.append("restored dumps differ across nodes")
        if mrows and mrows > 0 and isinstance(base_dump, list) and len(base_dump) != mrows:
            errs.append(f"restored rows {len(base_dump)} != manifest rows {mrows}")
        # post-restore write replicates to all three
        try:
            c = nleader.conn(); cur = c.cursor()
            cur.execute("INSERT INTO rt VALUES (%s, %s)", (999999, 9999990))
            c.close()
            for n, s in newnodes:
                if not wait_count(s, "rt", len(base_dump) + 1, timeout=20):
                    errs.append(f"new write did not reach node {n}")
        except Exception as e:
            errs.append(f"post-restore write failed: {e}")

        # kill -9 each node in turn and restart; still consistent
        target_n = len(base_dump) + 1
        for nid in [41, 42, 43]:
            alive = [(n, s) for n, s in newnodes if n != nid]
            killed = next(s for n, s in newnodes if n == nid)
            killed2 = U.restart_same_port(killed, sig=signal.SIGKILL)
            newnodes = [(n, killed2 if n == nid else s) for n, s in newnodes]
            # wait killed node caught up after restart
            if not wait_count(killed2, "rt", target_n, timeout=25):
                errs.append(f"node {nid} did not catch up after kill -9 + restart "
                            f"(status={raft_status(killed2)[:90]})")
                # try to get a fresh leader if all lost
            # remaining nodes must agree too
            dl, ld = U.find_leader(newnodes, timeout=10)
            if not ld:
                errs.append(f"no leader after kill -9 node {nid}")
                break
        # final write after restarts
        if not errs:
            try:
                lid3, ld3 = U.find_leader(newnodes, timeout=10)
                c = ld3.conn(); cur = c.cursor()
                cur.execute("INSERT INTO rt VALUES (%s, %s)", (1000001, 10000010))
                c.close()
                target_n += 1
                for n, s in newnodes:
                    if not wait_count(s, "rt", target_n, timeout=20):
                        errs.append(f"final write missing on node {n}")
                final_dumps = [dump_table(s.conn().cursor(), "rt") for _, s in newnodes]
                if len({repr(d) for d in final_dumps}) != 1:
                    errs.append("final dumps differ after kill/restart")
            except Exception as e:
                errs.append(f"final write failed: {e}")
        ok = not errs
        detail = (f"kind={kind} elect={elect_s:.2f}s rows={target_n} backup={bdur:.2f}s "
                  f"dur={time.time()-t0:.1f}s errs={errs}")
        return ok, detail
    except Exception as e:
        import traceback; traceback.print_exc()
        return False, f"exception {e!r}"
    finally:
        stopw.set()
        for _, s in newnodes:
            try: s.stop()
            except Exception: pass
        for _, s in nodes:
            try: s.stop()
            except Exception: pass
        # keep only failing data dirs; delete passing round dirs to keep /dev/shm small
        try:
            if os.path.isdir(base) and size_of(base) < 50 * 1024 * 1024:
                pass
        except Exception:
            pass


def size_of(p):
    t = 0
    for r, d, f in os.walk(p):
        for x in f:
            try: t += os.path.getsize(os.path.join(r, x))
            except OSError: pass
    return t


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    start = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    fails = 0
    for k in range(rounds):
        rnd = start + k
        online = (rnd % 2 == 1) if os.environ.get("MODE", "alt") == "alt" else (os.environ["MODE"] == "online")
        ok, detail = round_run(rnd, online)
        if not ok:
            fails += 1
        report("rounds", f"round-{rnd}-{ 'online' if online else 'offline' }",
               "PASS" if ok else "FAIL", detail)
        # delete passing round dirs immediately
        base = os.path.join(ROOT, f"r{rnd}")
        if ok:
            shutil.rmtree(base, ignore_errors=True)
    print(f"ROUNDS-DONE rounds={rounds} start={start} fails={fails}", flush=True)


if __name__ == "__main__":
    main()
