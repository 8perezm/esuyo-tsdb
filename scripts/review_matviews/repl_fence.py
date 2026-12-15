#!/usr/bin/env python3
import sys, os, time, subprocess, pathlib, socket, threading, shutil, json
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted, WORK, free_port, BIN

OLD_BIN = pathlib.Path.home() / "bench" / "review-int14" / "esuyo-server"

def sh(cmd, timeout=30, env=None):
    e = dict(os.environ)
    if env: e.update(env)
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=e)
    return p.returncode, (p.stdout or "") + (p.stderr or "")

def wait_seq(leader, replica, deadline=20):
    # wait until SELECT COUNT matches or just sleep/poll
    end = time.time()+deadline
    while time.time() < end:
        time.sleep(0.1)
        return True
    return False

def wait_match(leader, replica, sql_mv, timeout=20, tag=""):
    end = time.time()+timeout
    last = None
    while time.time() < end:
        okl, rl = try_sql(leader, sql_mv)
        okr, rr = try_sql(replica, sql_mv)
        if okl and okr and sorted(rl, key=str) == sorted(rr, key=str):
            print(f"  match {tag}: OK rows={len(rl)}", flush=True)
            return True
        last = (rl if okl else str(rl)[:120], rr if okr else str(rr)[:120])
        time.sleep(0.15)
    print(f"  match {tag}: DIVERGED leader={last[0]} replica={last[1]}", flush=True)
    return False

def manual_repl():
    print("=== MANUAL REPLICATION ===", flush=True)
    sec = WORK / "repl.secret"
    sec.write_text("matview-review-secret")
    lp, rp = free_port(), free_port()
    lrepl = free_port(); rrepl = free_port()
    leader = Server("rlead", port=lp, extra_args=["--role","leader","--repl-listen",f"127.0.0.1:{lrepl}","--cluster-secret-file",str(sec),"--node-id","lead"])
    replica = Server("rrep", port=rp, extra_args=["--role","replica","--repl-listen",f"127.0.0.1:{rrepl}","--follow",f"127.0.0.1:{lrepl}","--cluster-secret-file",str(sec),"--node-id","rep"])
    try:
        c = leader.conn()
        rc = replica.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        data = "".join(f"2026-12-11 {10+(i%3):02d}:{(i//3)%60:02d}:{i%60:02d}\tS{i%5}\t{i}.0\t1\n" for i in range(5000))
        with c.cursor() as cur:
            with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp: cp.write(data)
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
        time.sleep(0.5)
        wait_match(c, rc, "SELECT * FROM mv ORDER BY 1,2", tag="create")
        # incremental append on leader
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:30:00','ZZ',9.0,5),('2026-12-11 12:10:00','YY',1.0,7)")
        print("  leader refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv")[0], flush=True)
        time.sleep(0.5)
        wait_match(c, rc, "SELECT * FROM mv ORDER BY 1,2", tag="incremental refresh")
        # follower local REFRESH / write attempt
        print("  replica REFRESH attempt:", try_sql(rc, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        print("  replica INSERT attempt:", try_sql(rc, "INSERT INTO t VALUES ('2026-12-11 13:00:00','XX',1.0,1)"), flush=True)

        # readers during leader full refresh: add lots of rows and non-incremental query shape
        q(c, "CREATE MATERIALIZED VIEW fullmv AS SELECT ts, sym, px, qty FROM t")
        time.sleep(0.6)
        wait_match(c, rc, "SELECT COUNT(*), SUM(px) FROM fullmv", tag="fullmv create")
        # bulk append 150k rows
        big = "".join(f"2026-12-12 {i%24:02d}:{(i//24)%60:02d}:{i%60:02d}\tB{i%4}\t{i}.0\t2\n" for i in range(150000))
        with c.cursor() as cur:
            with cur.copy("COPY t (ts, sym, px, qty) FROM STDIN") as cp: cp.write(big)
        errs = []; states = []; stop = threading.Event()
        def rdr():
            cc = replica.conn()
            while not stop.is_set():
                ok, r = try_sql(cc, "SELECT COUNT(*), COALESCE(SUM(qty),0) FROM fullmv")
                if not ok: errs.append((getattr(r,'sqlstate',None), str(r).splitlines()[:2]))
                else: states.append(tuple(int(x) for x in r[0]))
            cc.close()
        ths = [threading.Thread(target=rdr) for _ in range(2)]
        for th in ths: th.start()
        t0 = time.time(); print("  leader full refresh start", flush=True)
        print("  leader full refresh done", try_sql(c, "REFRESH MATERIALIZED VIEW fullmv")[0], f"{time.time()-t0:.2f}s", flush=True)
        time.sleep(0.8)
        stop.set()
        for th in ths: th.join()
        wait_match(c, rc, "SELECT COUNT(*), COALESCE(SUM(qty),0) FROM fullmv", tag="fullmv refresh")
        print(f"  replica reads during leader refresh: reads={len(states)} distinct={sorted(set(states))[:8]} errors={len(errs)} sample={errs[:4]}", flush=True)

        # auto-refresh on replica: create AUTO_REFRESH view on leader, let replica sync, then SELECT 1 on replica after interval and inspect log
        q(c, "CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS " + Q)
        time.sleep(0.8)
        wait_match(c, rc, "SELECT * FROM amv ORDER BY 1,2", tag="amv create")
        time.sleep(1.4)
        ok, r = try_sql(rc, "SELECT 1")
        time.sleep(0.3)
        logt = replica.tail_log(60)
        bullets = [l for l in logt.splitlines() if "AUTO_REFRESH" in l or "read" in l.lower() or "replica" in l.lower()]
        print("  replica after SELECT 1 log:", bullets[-4:], flush=True)
        # check whether leader data changed? no. Check amv still matches
        wait_match(c, rc, "SELECT * FROM amv ORDER BY 1,2", tag="amv after replica select")

        # replica restart & catch up after leader writes while down
        replica.stop()
        q(c, "INSERT INTO t VALUES ('2026-12-12 23:00:00','RST',42.0,100)")
        q(c, "REFRESH MATERIALIZED VIEW mv")
        q(c, "REFRESH MATERIALIZED VIEW fullmv")
        replica = Server("rrep", port=rp, data_dir=replica.dir, fresh=False, extra_args=["--role","replica","--repl-listen",f"127.0.0.1:{rrepl}","--follow",f"127.0.0.1:{lrepl}","--cluster-secret-file",str(sec),"--node-id","rep"])
        rc = replica.conn()
        time.sleep(1.5)
        wait_match(c, rc, "SELECT * FROM mv ORDER BY 1,2", tag="after replica downtime mv")
        wait_match(c, rc, "SELECT COUNT(*), COALESCE(SUM(qty),0) FROM fullmv", tag="after replica downtime fullmv")

        # quoted / renamed names replication
        q(c, 'CREATE MATERIALIZED VIEW "MyMV" AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h')
        time.sleep(0.5)
        print("  replica quoted select lowercase:", try_sql(rc, "SELECT COUNT(*) FROM mymv"), flush=True)
        print("  replica quoted select exact:", try_sql(rc, 'SELECT COUNT(*) FROM "MyMV"'), flush=True)
        print("  leader rename quoted:", try_sql(c, 'ALTER MATERIALIZED VIEW "MyMV" RENAME TO "MyMV2"'), flush=True)
        time.sleep(0.5)
        print("  replica renamed select exact:", try_sql(rc, 'SELECT COUNT(*) FROM "MyMV2"'), flush=True)
        q(c, "CREATE MATERIALIZED VIEW mvren AS " + Q)
        time.sleep(0.4)
        print("  leader rename lowercase:", try_sql(c, "ALTER MATERIALIZED VIEW mvren RENAME TO mvren2"), flush=True)
        time.sleep(0.4)
        print("  replica renamed lowercase:", try_sql(rc, "SELECT COUNT(*) FROM mvren2"), flush=True)
        print("  leader drop lowercase:", try_sql(c, "DROP MATERIALIZED VIEW mvren2"), flush=True)
        time.sleep(0.4)
        print("  replica after drop:", try_sql(rc, "SELECT COUNT(*) FROM mvren2"), flush=True)
        print("  leader drop quoted:", try_sql(c, 'DROP MATERIALIZED VIEW "MyMV"'), flush=True)
        time.sleep(0.3)
        print("  replica after drop:", try_sql(rc, 'SELECT COUNT(*) FROM "MyMV2"'), flush=True)
    finally:
        try: replica.stop()
        except Exception: pass
        try: leader.stop()
        except Exception: pass

def backup_restore():
    print("=== BACKUP/RESTORE CLI ===", flush=True)
    srv = Server("bksrc")
    c = srv.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5),('2026-12-11 10:45:00','BBB',7)")
    Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
    q(c, f"CREATE MATERIALIZED VIEW mv AS {Q}")
    q(c, "CREATE MATERIALIZED VIEW empty AS " + Q + " WITH NO DATA")
    bk = WORK / "bkdir"; dst = WORK / "bkdst"
    src = srv.dir
    srv.stop()
    if bk.exists(): shutil.rmtree(bk)
    if dst.exists(): shutil.rmtree(dst)
    rc, out = sh([str(BIN), "admin", "backup", str(src), str(bk)])
    print("  backup rc=", rc, out.strip()[:300], flush=True)
    print("  backup has .matviews:", (bk/".matviews").exists(), list((bk/".matviews").glob("*")) if (bk/".matviews").exists() else [], flush=True)
    print("  backup verify:", sh([str(BIN), "admin", "verify", str(bk)])[:2], flush=True)
    rc, out = sh([str(BIN), "admin", "restore", str(bk), str(dst)])
    print("  restore rc=", rc, out.strip()[:300], flush=True)
    # copy server class start on dst
    s2 = Server("bkdst_srv", data_dir=dst, fresh=False)
    try:
        c2 = s2.conn()
        print("  restored select:", try_sql(c2, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        print("  restored info schema:", try_sql(c2, "SELECT table_name FROM information_schema.tables WHERE table_name IN ('mv','empty') ORDER BY 1"), flush=True)
        print("  restored empty read:", try_sql(c2, "SELECT * FROM empty"), flush=True)
        print("  restored refresh empty:", try_sql(c2, "REFRESH MATERIALIZED VIEW empty"), flush=True)
        q(c2, "INSERT INTO t VALUES ('2026-12-11 11:15:00','CCC',3)")
        print("  restored incremental refresh:", try_sql(c2, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        live = rows_sorted(c2, "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        got = rows_sorted(c2, "SELECT * FROM mv")
        print("  restored refresh match:", live == got, flush=True)
        if live != got: print("   live", live, "got", got, flush=True)
        # backup after incremental; restore again and refresh incrementally after append
        s2.stop()
    finally:
        s2.stop()

def old_fence():
    print("=== OLD BINARY FENCE ===", flush=True)
    if not OLD_BIN.exists():
        print("  old binary missing", OLD_BIN, flush=True); return
    srv = Server("fencesrc")
    c = srv.conn()
    q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
    q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
    q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
    # find WAL files and sizes
    wald = srv.dir / "wal"
    print("  wal files:", [(p.name, p.stat().st_size) for p in wald.glob("*")] if wald.exists() else [], flush=True)
    srv.stop()
    # old binary attempts to open same data dir on a new port
    p = free_port()
    r = subprocess.Popen([str(OLD_BIN), "--data-dir", str(srv.dir), "--listen", f"127.0.0.1:{p}", "--auth", "trust", "--user", "esuyo", "--max-connections","20"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(2.0)
    alive = r.poll() is None
    if alive:
        # try query
        try:
            import psycopg
            cc = psycopg.connect(f"host=127.0.0.1 port={p} dbname=esuyo user=esuyo connect_timeout=2", autocommit=True)
            ok, res = try_sql(cc, "SELECT * FROM mv")
            print("  old binary alive, select mv =>", ok, res, flush=True)
            cc.close()
        except Exception as e:
            print("  old binary alive but connect failed:", e, flush=True)
        r.terminate()
        try: r.wait(timeout=5)
        except Exception: r.kill()
    out = r.stdout.read() if r.stdout else ""
    print("  old binary exit=", r.returncode, "alive=", alive, "output tail:", out[-500:].replace("\n"," | "), flush=True)

    # old replica following new leader: new leader creates matview while old follower follows
    sec = WORK / "repl.secret"
    lp, rp, lrepl, rrepl = free_port(), free_port(), free_port(), free_port()
    leader = Server("fencelead", port=lp, extra_args=["--role","leader","--repl-listen",f"127.0.0.1:{lrepl}","--cluster-secret-file",str(sec),"--node-id","lead"])
    olddir = WORK / "fence_rep"
    if olddir.exists(): shutil.rmtree(olddir)
    olddir.mkdir(parents=True)
    orp = subprocess.Popen([str(OLD_BIN), "--data-dir", str(olddir), "--listen", f"127.0.0.1:{rp}", "--auth", "trust", "--user", "esuyo", "--max-connections","20", "--role", "replica", "--repl-listen", f"127.0.0.1:{rrepl}", "--follow", f"127.0.0.1:{lrepl}", "--cluster-secret-file", str(sec), "--node-id", "rep"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        c = leader.conn()
        time.sleep(0.5)
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        q(c, "CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h")
        time.sleep(2.0)
        alive = orp.poll() is None
        print("  old replica alive after matview create:", alive, "exit=", orp.poll(), flush=True)
        try:
            import psycopg
            cc = psycopg.connect(f"host=127.0.0.1 port={rp} dbname=esuyo user=esuyo connect_timeout=2", autocommit=True)
            print("  old replica select:", try_sql(cc, "SELECT COUNT(*) FROM t"), flush=True)
            cc.close()
        except Exception as e:
            print("  old replica connect:", str(e)[:200], flush=True)
    finally:
        try:
            orp.terminate(); orp.wait(timeout=5)
        except Exception:
            try: orp.kill()
            except Exception: pass
        out = orp.stdout.read() if orp.stdout else ""
        print("  old replica output:", out[-600:].replace("\n", " | "), flush=True)
        leader.stop()

def raft_single():
    print("=== RAFT SINGLE NODE ===", flush=True)
    sec = WORK / "raft.secret"; sec.write_text("raft-review-secret")
    lp = free_port(); lp_repl = free_port()
    srv = Server("raft1", port=lp, extra_args=["--raft-id","1","--raft-listen",f"127.0.0.1:{lp_repl}","--cluster-secret-file",str(sec)])
    try:
        time.sleep(2.5)
        rc, out = sh([str(BIN), "admin", "--addr", f"127.0.0.1:{lp_repl}", "--cluster-secret-file", str(sec), "status"])
        print("  raft status rc=", rc, out.strip()[:300], flush=True)
        c = srv.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:15:00','AAA',5)")
        Q = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h"
        print("  raft create:", try_sql(c, f"CREATE MATERIALIZED VIEW mv AS {Q}"), flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 10:45:00','BBB',7)")
        print("  raft refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        print("  raft rows:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        rc, out = sh([str(BIN), "admin", "--addr", f"127.0.0.1:{lp_repl}", "--cluster-secret-file", str(sec), "snapshot"], timeout=30)
        print("  raft snapshot rc=", rc, out.strip()[:300], flush=True)
        # is there a snapshot dir? inspect data dir
        snapdirs = [str(p.relative_to(srv.dir)) for p in srv.dir.rglob("*") if "snap" in p.name.lower()]
        print("  data entries with snap:", snapdirs[:10], flush=True)
        print("  .matviews exists:", (srv.dir/".matviews").exists(), [p.name for p in (srv.dir/".matviews").glob("*")] if (srv.dir/".matviews").exists() else [], flush=True)
        # restart node and check contents/deviation
        c.close(); c = srv.restart()
        print("  after restart rows:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
        q(c, "INSERT INTO t VALUES ('2026-12-11 11:15:00','CCC',9)")
        print("  after restart refresh:", try_sql(c, "REFRESH MATERIALIZED VIEW mv"), flush=True)
        print("  after restart rows2:", try_sql(c, "SELECT * FROM mv ORDER BY 1,2"), flush=True)
    finally:
        srv.stop()

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv)>1 else "all"
    if which in ("all","manual"): manual_repl()
    if which in ("all","backup"): backup_restore()
    if which in ("all","fence"): old_fence()
    if which in ("all","raft"): raft_single()




