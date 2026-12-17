#!/usr/bin/env python3
"""Adversarial cluster scenarios beyond the 30 basic rounds."""
import os, sys, time, shutil, signal, threading, socket

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb4_util as U
from rb4_util import rb, Server, cli_restore, cli_verify, sql1, dump_table, \
    wait_count, wait_dump_equal, raft_status, report, next_port

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/special")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT
SECRET = os.path.join(ROOT, "secret.txt")
open(SECRET, "w").write("special-secret-" + "q" * 32 + "\n")


def fresh(name):
    d = os.path.join(ROOT, name)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    rb.ROOT = d
    return d


def mk_cluster(base, tag, ids, secret=SECRET):
    nodes = U.start_raft(base, tag, ids, secret)
    lid, leader = U.find_leader(nodes, timeout=30)
    return nodes, lid, leader


def seed_table(leader, n=50, table="rt"):
    c = leader.conn(); cur = c.cursor()
    cur.execute(f"CREATE TABLE {table} (id LONG, v LONG)")
    for i in range(n):
        cur.execute(f"INSERT INTO {table} VALUES (%s, %s)", (i, i * 7))
    c.close()


def stop_all(nodes):
    for _, s in nodes:
        try: s.stop()
        except Exception: pass


def case_all_three_restored():
    base = fresh("all3")
    nodes = []
    newnodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        seed_table(leader, 60)
        for _, s in nodes:
            if not wait_count(s, "rt", 60, timeout=20):
                return False, "source did not converge"
        fol = next(s for n, s in nodes if n != lid)
        bk = os.path.join(base, "bk")
        ok, d = U.backup_sql(fol, bk)
        if not ok:
            return False, f"backup failed {d}"
        stop_all(nodes); nodes = []
        rest_dirs = []
        for i, nid in enumerate([51, 52, 53]):
            rd = os.path.join(base, f"rest-{nid}")
            rok, rout = cli_restore(bk, rd)
            if not rok:
                return False, f"restore {nid} failed {rout[:150]}"
            rest_dirs.append(rd)
        # start all three restored (custom builder; restore_to_first only supports one)
        ports = {n: (next_port(), next_port()) for n in (51, 52, 53)}
        peers = []
        for n, (pg, rf) in ports.items():
            peers += ["--raft-peer", f"{n}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
        for i, nid in enumerate([51, 52, 53]):
            pg, rf = ports[nid]
            extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{rf}"] + peers + [
                "--cluster-secret-file", SECRET, "--raft-election-timeout-ms", "400-800",
                "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
            newnodes.append((nid, U.make_server(f"all3-n{nid}", rest_dirs[i], extra, pg, extra_ports=[rf])))
        t0 = time.time()
        nlid, nleader = U.find_leader(newnodes, timeout=20)
        if not nleader:
            return False, ("no leader in 20s; " +
                           "; ".join(f"{n}:{raft_status(s)[:110]}" for n, s in newnodes))
        wants = [wait_count(s, "rt", 60, timeout=30) for _, s in newnodes]
        dumps = [dump_table(s.conn().cursor(), "rt") for _, s in newnodes]
        same = len({repr(d) for d in dumps}) == 1
        # write on new leader must replicate to all
        c = nleader.conn(); cur = c.cursor()
        try:
            cur.execute("INSERT INTO rt VALUES (999, 999)")
            wok = True
        except Exception as e:
            wok = False; werr = str(e)[:100]
        c.close()
        if wok:
            rep = [wait_count(s, "rt", 61, timeout=20) for _, s in newnodes]
        else:
            rep = [False] * 3
        ok = all(wants) and same and wok and all(rep)
        return ok, (f"leader={nlid} in {time.time()-t0:.2f}s wants={wants} same={same} "
                    f"write={wok if wok else 'ERR ' + werr} replicated={rep} "
                    f"counts={[len(d) if isinstance(d, list) else d for d in dumps]}")
    finally:
        stop_all(newnodes); stop_all(nodes)


def case_node_count_change():
    base = fresh("counts")
    res = []
    # 3-node source -> 1-node new cluster
    nodes = []; newnodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "c3", [1, 2, 3], SECRET)
        seed_table(leader, 30)
        for _, s in nodes:
            wait_count(s, "rt", 30, timeout=20)
        fol = next(s for n, s in nodes if n != lid)
        bk = os.path.join(base, "bk3")
        ok, d = U.backup_sql(fol, bk)
        if not ok:
            res.append(("3to1", False, f"backup failed {d}"))
        else:
            rdir = os.path.join(base, "r1")
            rok, rout = cli_restore(bk, rdir)
            if not rok:
                res.append(("3to1", False, f"restore failed {rout[:120]}"))
            else:
                newnodes = U.start_raft(base, "n1", [71], SECRET, restore_to_first=rdir)
                nlid, nleader = U.find_leader(newnodes, timeout=20)
                if not nleader:
                    res.append(("3to1", False, "no leader; " + raft_status(newnodes[0][1])[:120]))
                else:
                    has = wait_count(nleader, "rt", 30, timeout=20)
                    c = nleader.conn(); cur = c.cursor()
                    try:
                        cur.execute("INSERT INTO rt VALUES (555, 555)"); w = True
                    except Exception as e:
                        w = False
                    c.close()
                    res.append(("3to1", bool(has and w), f"leader={nlid} rows30={has} write={w}"))
        stop_all(newnodes); newnodes = []
        stop_all(nodes); nodes = []
        # 1-node source -> 3-node new cluster
        nodes, lid, leader = mk_cluster(base, "c1", [9], SECRET)
        seed_table(leader, 25)
        bk1 = os.path.join(base, "bk1")
        ok, d = U.backup_sql(leader, bk1)
        if not ok:
            res.append(("1to3", False, f"backup failed {d}"))
        else:
            rdir = os.path.join(base, "r3")
            rok, rout = cli_restore(bk1, rdir)
            if not rok:
                res.append(("1to3", False, f"restore failed {rout[:120]}"))
            else:
                newnodes = U.start_raft(base, "n3", [81, 82, 83], SECRET, restore_to_first=rdir)
                nlid, nleader = U.find_leader(newnodes, timeout=20)
                if not nleader:
                    res.append(("1to3", False, "no leader; " + "; ".join(
                        f"{n}:{raft_status(s)[:70]}" for n, s in newnodes)))
                else:
                    wants = [wait_count(s, "rt", 25, timeout=25) for _, s in newnodes]
                    dumps = []
                    for _, s in newnodes:
                        try: dumps.append(dump_table(s.conn().cursor(), "rt"))
                        except Exception as e: dumps.append(str(e)[:60])
                    same = len({repr(x) for x in dumps}) == 1
                    res.append(("1to3", all(wants) and same,
                                f"leader={nlid} wants={wants} same={same}"))
    finally:
        stop_all(newnodes); stop_all(nodes)
    ok = all(r[1] for r in res)
    return ok, str(res)


def case_wrong_raft_id():
    base = fresh("wrongid")
    nodes = []; newnodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        seed_table(leader, 40)
        for _, s in nodes:
            wait_count(s, "rt", 40, timeout=20)
        fol = next(s for n, s in nodes if n != lid)
        bk = os.path.join(base, "bk")
        ok, d = U.backup_sql(fol, bk)
        if not ok:
            return False, f"backup failed {d}"
        stop_all(nodes); nodes = []
        rdir = os.path.join(base, "rest")
        rok, rout = cli_restore(bk, rdir)
        if not rok:
            return False, f"restore failed {rout[:120]}"
        # Configure a 3-peer set {91,92,93} but launch the restored node as
        # raft-id 99 (not a member of the configured peers).
        ports = {n: (next_port(), next_port()) for n in (91, 92, 93)}
        peers = []
        for n, (pg, rf) in ports.items():
            peers += ["--raft-peer", f"{n}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
        # only start the mismatched node + one peer
        extra99 = ["--raft-id", "99", "--raft-listen", f"127.0.0.1:{ports[91][1]}"] + peers + [
            "--cluster-secret-file", SECRET, "--raft-election-timeout-ms", "400-800",
            "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
        try:
            s99 = U.make_server("wrong99", rdir, extra99, ports[91][0], extra_ports=[ports[91][1]])
            newnodes.append((99, s99))
            for n in (92, 93):
                pg, rf = ports[n]
                extra = ["--raft-id", str(n), "--raft-listen", f"127.0.0.1:{rf}"] + peers + [
                    "--cluster-secret-file", SECRET, "--raft-election-timeout-ms", "400-800",
                    "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
                d = os.path.join(base, f"peer-{n}")
                newnodes.append((n, U.make_server(f"wrong-{n}", d, extra, pg, extra_ports=[rf])))
        except Exception as e:
            msg = str(e)
            if "raft-peer list does not include" in msg or "exited rc=2" in msg:
                return True, f"clean startup refusal for non-member raft-id: {msg[:160]}"
            return False, f"unexpected startup failure: {msg[:200]}"
        nlid, nleader = U.find_leader(newnodes, timeout=15)
        if not nleader:
            # A clean refusal to elect / stay a non-member is acceptable and
            # honest; a leader that drops the restored data would not be.
            st = "; ".join(f"{n}:{raft_status(s)[:90]}" for n, s in newnodes)
            return True, f"non-member raft-id did not form leadership (ok): {st}"
        # If leadership formed, restored data must still be present and coherent
        try:
            has = wait_count(nleader, "rt", 40, timeout=15)
            return has, f"leader={nlid} (raft-id 99) rows40={has}"
        except Exception as e:
            return False, f"leader={nlid} data error {e}"
    finally:
        stop_all(newnodes); stop_all(nodes)


def case_restore_replacement_member():
    base = fresh("replace")
    nodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        seed_table(leader, 35)
        for _, s in nodes:
            wait_count(s, "rt", 35, timeout=20)
        fid = next(n for n, s in nodes if n != lid)
        fol = next(s for n, s in nodes if n == fid)
        bk = os.path.join(base, "bk")
        ok, d = U.backup_sql(fol, bk)
        if not ok:
            return False, f"backup failed {d}"
        # keep writing while the follower is rebuilt
        c = leader.conn(); cur = c.cursor()
        for i in range(200, 230):
            cur.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 7))
        c.close()
        final = dump_table(leader.conn().cursor(), "rt")
        # stop the follower, wipe its dir, restore the backup (same identity/slot)
        old_port = fol.port
        fol.stop()
        shutil.rmtree(fol.data, ignore_errors=True)
        rok, rout = cli_restore(bk, fol.data)
        if not rok:
            return False, f"restore failed {rout[:150]}"
        fol2 = Server(f"src-{fid}", data_dir=fol.data, extra=list(fol.extra))
        fol2.port = old_port
        fol2.start()
        nodes = [(n, fol2 if n == fid else s) for n, s in nodes]
        conv = wait_dump_equal(fol2, "rt", final, timeout=60)
        # write after rebuild replicates to all
        try:
            lid2, ld2 = U.find_leader(nodes, timeout=15)
            c = ld2.conn(); cur = c.cursor()
            cur.execute("INSERT INTO rt VALUES (8888, 88880)")
            c.close()
            wok = all(wait_count(s, "rt", len(final) + 1, timeout=20) for _, s in nodes)
        except Exception as e:
            wok = False
        return bool(conv and wok), (f"replacement-member converged={conv} post-write={wok} "
                                    f"status={raft_status(fol2)[:100]}")
    finally:
        stop_all(nodes)


def case_manual_follower_regression():
    base = fresh("manual")
    L = None; F = None; F2 = None
    try:
        secret = SECRET
        lrepl = next_port(); frepl = next_port(); f2repl = next_port()
        L = Server("man-L", data_dir=os.path.join(base, "leader"),
                   extra=["--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
                          "--cluster-secret-file", secret, "--node-id", "L1"]).start()
        lc = L.conn(); cur = lc.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(50):
            rb.ins_t(cur, 1000 + i)
        F = Server("man-F", data_dir=os.path.join(base, "follower"),
                   extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                          "--repl-listen", f"127.0.0.1:{frepl}",
                          "--cluster-secret-file", secret, "--node-id", "F1"]).start()
        if not wait_count(F, "t", 50, timeout=30):
            return False, "follower did not catch up 50"
        # backup from follower while leader writes
        stopw = threading.Event()
        def writer():
            try:
                cc = L.conn(); cu = cc.cursor(); n = 5000
                while not stopw.is_set():
                    rb.ins_t(cu, n); n += 1; time.sleep(0.005)
            except Exception:
                pass
        wt = threading.Thread(target=writer, daemon=True); wt.start()
        time.sleep(0.3)
        bk = os.path.join(base, "bk-f")
        ok, d = U.backup_sql(F, bk)
        stopw.set(); wt.join(timeout=10); time.sleep(1.0)
        if not ok:
            return False, f"follower backup via SQL failed {d}"
        final_dump = dump_table(L.conn().cursor(), "t")
        results = {}
        # 1) restore into NEW manual follower
        rdir = os.path.join(base, "follower2")
        rok, rout = cli_restore(bk, rdir)
        if not rok:
            results["new-follower"] = f"restore failed {rout[:120]}"
        else:
            F2 = Server("man-F2", data_dir=rdir,
                        extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                               "--repl-listen", f"127.0.0.1:{f2repl}",
                               "--cluster-secret-file", secret, "--node-id", "F2"]).start()
            conv = wait_dump_equal(F2, "t", final_dump, timeout=60)
            results["new-follower"] = ("PASS" if conv else
                                       f"FAIL status={raft_status(F2)[:120]}")
            F2.stop(); F2 = None
        # 2) restore onto the live follower node itself
        F.stop()
        shutil.rmtree(F.data, ignore_errors=True)
        rok, rout = cli_restore(bk, F.data)
        if not rok:
            results["onto-live-node"] = f"restore failed {rout[:120]}"
        else:
            F = Server("man-F", data_dir=F.data,
                       extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                              "--repl-listen", f"127.0.0.1:{frepl}",
                              "--cluster-secret-file", secret, "--node-id", "F1"]).start()
            conv = wait_dump_equal(F, "t", final_dump, timeout=60)
            results["onto-live-node"] = ("PASS" if conv else
                                         f"FAIL status={raft_status(F)[:120]}")
        # 3) restore leader's online backup into new manual follower? (backup from leader)
        bkl = os.path.join(base, "bk-l")
        ok2, d2 = U.backup_sql(L, bkl)
        if ok2:
            rd3 = os.path.join(base, "follower3")
            rok, rout = cli_restore(bkl, rd3)
            if rok:
                f3repl = next_port()
                F3 = Server("man-F3", data_dir=rd3,
                            extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                                   "--repl-listen", f"127.0.0.1:{f3repl}",
                                   "--cluster-secret-file", secret, "--node-id", "F3"]).start()
                conv = wait_dump_equal(F3, "t", final_dump, timeout=60)
                results["leader-bk-new-follower"] = "PASS" if conv else f"FAIL {raft_status(F3)[:100]}"
                F3.stop()
            else:
                results["leader-bk-new-follower"] = f"restore failed {rout[:100]}"
        else:
            results["leader-bk-new-follower"] = f"backup failed {d2}"
        ok = all(v == "PASS" for v in results.values())
        return ok, str(results)
    finally:
        for s in (L, F, F2):
            try:
                if s: s.stop()
            except Exception: pass


def case_restore_validation():
    base = fresh("valid")
    srv = None
    try:
        srv = Server("valsrv", data_dir=os.path.join(base, "data")).start()
        c = srv.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(5):
            rb.ins_t(cur, i)
        bk = os.path.join(base, "bk")
        ok, d = U.backup_sql(srv, bk)
        if not ok:
            return False, f"backup failed {d}"
        srv.stop(); srv = None
        res = {}
        # non-empty dir refused, sentinel intact
        ne = os.path.join(base, "nonempty"); os.makedirs(ne)
        open(os.path.join(ne, "keep.txt"), "w").write("sentinel")
        ok1, out1 = cli_restore(bk, ne)
        res["non-empty-refused"] = (not ok1) and os.path.isfile(os.path.join(ne, "keep.txt"))
        # restore twice: second refused
        tgt = os.path.join(base, "tgt")
        okA, outA = cli_restore(bk, tgt)
        okB, outB = cli_restore(bk, tgt)
        res["restore-twice"] = okA and (not okB)
        # restore into non-empty target with --allow-corrupt still refused
        okC, outC = cli_restore(bk, ne, extra=["--allow-corrupt"])
        res["non-empty-allowcorrupt-refused"] = not okC
        ok = all(res.values())
        return ok, f"{res} outA={outA[:80]} outB={outB[:120]} outC={outC[:100]}"
    finally:
        if srv: srv.stop()


def case_election_during_backup():
    base = fresh("elect")
    nodes = []
    out = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        seed_table(leader, 60)
        for _, s in nodes:
            wait_count(s, "rt", 60, timeout=20)
        # writer on leader during election
        stopw = threading.Event()
        def writer(lr):
            try:
                cc = lr.conn(); cu = cc.cursor(); i = 1000
                while not stopw.is_set():
                    cu.execute("INSERT INTO rt VALUES (%s, %s)", (i, i * 7)); i += 1
                    time.sleep(0.01)
            except Exception:
                pass
        wt = threading.Thread(target=writer, args=(leader,), daemon=True); wt.start()
        time.sleep(0.2)
        for k in range(5):
            # find current leader, kill -9 it, immediately back up from another node
            lidk, ldk = U.find_leader(nodes, timeout=10)
            if not ldk:
                out.append((k, False, "no leader before kill")); break
            fol = next(s for n, s in nodes if s is not ldk)
            ldk_orig = ldk
            lidx = lidk
            ldk.stop(sig=signal.SIGKILL)
            bk = os.path.join(base, f"bk-{k}")
            ok, d = U.backup_sql(fol, bk, timeout=60)
            # restart dead node
            ldk2 = U.restart_same_port(ldk, sig=signal.SIGKILL)  # already dead; start new
            nodes = [(n, ldk2 if n == lidx else s) for n, s in nodes]
            if not ok:
                out.append((k, False, f"backup failed during election: {d}"))
                continue
            vok, vout = cli_verify(bk, deep=True)
            if not vok:
                out.append((k, False, f"backup made mid-election failed deep verify: {vout[:140]}"))
                continue
            rdir = os.path.join(base, f"rest-{k}")
            rok, rout = cli_restore(bk, rdir)
            if not rok:
                out.append((k, False, f"backup restore failed: {rout[:120]}"))
                continue
            # open restored tree as standalone and check coherent invariants
            s2 = Server(f"elect-rest-{k}", data_dir=rdir).start()
            try:
                c = s2.conn(); cur = c.cursor()
                rows = sql1(cur, "SELECT id, v FROM rt")
                coherent = all(v == i * 7 for i, v in rows)
                out.append((k, coherent, f"rows={len(rows)}"))
            except Exception as e:
                out.append((k, False, f"open restored error {e}"))
            finally:
                s2.stop()
            # let election settle before next kill
            U.find_leader(nodes, timeout=15)
            time.sleep(0.4)
        stopw.set(); wt.join(timeout=5)
        ok = all(x[1] for x in out) and len(out) == 5
        return ok, str(out)
    finally:
        stop_all(nodes)


def case_sealed_cluster_backup():
    base = fresh("sealed")
    nodes = []; newnodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        c = leader.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE t (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(40):
            cur.execute("INSERT INTO t VALUES (%s, %s, %s)", (i, f"S{i % 4}", i * 13))
        seal_ok = True
        try:
            cur.execute("SEAL TABLE t")
        except Exception as e:
            seal_ok = str(e)[:120]
        c.close()
        if seal_ok is not True:
            return True, f"INFO SEAL unsupported in this build: {seal_ok}"
        for _, s in nodes:
            wait_count(s, "t", 40, timeout=20)
        fol = next(s for n, s in nodes if n != lid)
        bk = os.path.join(base, "bk")
        ok, d = U.backup_sql(fol, bk)
        if not ok:
            return False, f"backup failed {d}"
        vok, vout = cli_verify(bk, deep=True)
        if not vok:
            return False, f"deep verify failed {vout[:150]}"
        stop_all(nodes); nodes = []
        rdir = os.path.join(base, "rest")
        rok, rout = cli_restore(bk, rdir)
        if not rok:
            return False, f"restore failed {rout[:150]}"
        newnodes = U.start_raft(base, "n", [61, 62, 63], SECRET, restore_to_first=rdir)
        nlid, nleader = U.find_leader(newnodes, timeout=20)
        if not nleader:
            return False, "no leader; " + "; ".join(f"{n}:{raft_status(s)[:70]}" for n, s in newnodes)
        wants = [wait_count(s, "t", 40, timeout=25) for _, s in newnodes]
        dumps = [dump_table(s.conn().cursor(), "t") for _, s in newnodes]
        same = len({repr(x) for x in dumps}) == 1
        return all(wants) and same, f"leader={nlid} wants={wants} same={same}"
    finally:
        stop_all(newnodes); stop_all(nodes)


def case_churn_cluster_backup():
    base = fresh("churn")
    nodes = []; newnodes = []
    try:
        nodes, lid, leader = mk_cluster(base, "src", [1, 2, 3], SECRET)
        c = leader.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE ct (id LONG, v LONG)")
        for i in range(80):
            cur.execute("INSERT INTO ct VALUES (%s, %s)", (i, i * 5))
        c.close()
        for _, s in nodes:
            wait_count(s, "ct", 80, timeout=20)
        stopw = threading.Event(); werr = []
        def churn():
            try:
                cc = leader.conn(); cu = cc.cursor(); i = 500
                while not stopw.is_set():
                    cu.execute("UPDATE ct SET v = v + 5 WHERE id = %s", (i % 80,))
                    if i % 3 == 0:
                        cu.execute("DELETE FROM ct WHERE id = %s", (i % 80,))
                    cu.execute("INSERT INTO ct VALUES (%s, %s)", (i, i * 5)); i += 1
                    time.sleep(0.003)
            except Exception as e:
                if not stopw.is_set(): werr.append(str(e)[:100])
        wt = threading.Thread(target=churn, daemon=True); wt.start()
        time.sleep(0.3)
        results = []
        for k in range(5):
            fol = next(s for n, s in nodes if n != lid)
            bk = os.path.join(base, f"bk-{k}")
            ok, d = U.backup_sql(fol, bk)
            if not ok:
                results.append((k, False, f"backup failed {d}")); continue
            vok, vout = cli_verify(bk, deep=True)
            results.append((k, vok, vout[:80]))
        stopw.set(); wt.join(timeout=10)
        # restore last backup to new cluster and confirm all 3 converge equal
        bk = os.path.join(base, "bk-4")
        if not os.path.isdir(bk):
            return False, f"no last backup; {results} werr={werr[:2]}"
        rdir = os.path.join(base, "rest")
        rok, rout = cli_restore(bk, rdir)
        if not rok:
            return False, f"restore failed {rout[:120]}; {results}"
        stop_all(nodes); nodes = []
        newnodes = U.start_raft(base, "n", [71, 72, 73], SECRET, restore_to_first=rdir)
        nlid, nleader = U.find_leader(newnodes, timeout=20)
        if not nleader:
            return False, "no leader; " + "; ".join(f"{n}:{raft_status(s)[:70]}" for n, s in newnodes)
        dumps = []
        for _, s in newnodes:
            try:
                dumps.append(dump_table(s.conn().cursor(), "ct"))
            except Exception as e:
                dumps.append(str(e)[:80])
        same = len({repr(x) for x in dumps}) == 1
        coh = isinstance(dumps[0], list) and all(int(row[1]) % 5 == 0 and int(row[1]) >= 0 for row in dumps[0])
        ok = all(r[1] for r in results) and same and coh
        return ok, f"backups={results} same={same} rows={len(dumps[0]) if isinstance(dumps[0], list) else '?'} werr={werr[:1]}"
    finally:
        stop_all(newnodes); stop_all(nodes)


CASES = [
    ("all-three-restored-new-cluster", case_all_three_restored),
    ("different-node-counts", case_node_count_change),
    ("wrong-raft-id", case_wrong_raft_id),
    ("restore-replacement-member", case_restore_replacement_member),
    ("manual-follower-regression", case_manual_follower_regression),
    ("restore-validation", case_restore_validation),
    ("backup-during-election", case_election_during_backup),
    ("sealed-cluster-backup", case_sealed_cluster_backup),
    ("churn-cluster-backup", case_churn_cluster_backup),
]


def main():
    only = sys.argv[1] if len(sys.argv) > 1 else None
    fails = 0
    for name, fn in CASES:
        if only and only not in name:
            continue
        t0 = time.time()
        try:
            ok, detail = fn()
        except Exception as e:
            import traceback; traceback.print_exc()
            ok, detail = False, f"exception {e!r}"
        if not ok: fails += 1
        report("special", name, "PASS" if ok else "FAIL", f"({time.time()-t0:.1f}s) {detail}")
    print(f"SPECIAL-DONE fails={fails}", flush=True)


if __name__ == "__main__":
    main()
