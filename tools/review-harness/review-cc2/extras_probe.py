#!/usr/bin/env python3
"""review-cc2 item 5 extras on the final tree (3-node Raft, dev-03):
 (a) kind-37 (SetTableConstraints) ALTER + COMPRESS replay/convergence,
 (b) BACKUP TO + admin restore of a compressed table with constraints,
 (c) ALTER TABLE ... SET COMPRESS / COMPRESS TABLE while another session has
     an open explicit transaction with staged rows,
 (d) constraints enforcement on the restored copy.
Ports PG 23836-38 / raft 23839-41; restored standalone PG 23842.
"""
import argparse, json, pathlib, shutil, subprocess, sys, time
import psycopg
import f3_probe as f

f.PB, f.RB = 23836, 23839


def log(*a): print(*a, flush=True)


def outcome(fn):
    try:
        fn(); return "OK"
    except psycopg.Error as e:
        return f"{e.sqlstate}: {str(e).splitlines()[0][:110]}"
    except Exception as e:
        return f"{type(e).__name__}: {str(e)[:110]}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    cl = f.Cluster(root / "cluster", a.binary)
    lid = cl.boot()
    c = cl.conn(lid)
    c.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, sym SYMBOL, qty LONG, "
              "CHECK (qty >= 0)) CLUSTER BY (sym)")
    for base in range(0, 3000, 100):
        vals = ",".join(["(%s,%s,%s,%s)"] * 100)
        params = [x for i in range(base, base + 100)
                  for x in ("2026-12-01 10:00:00", i, f"E{i%100}", i)]
        c.execute(f"INSERT INTO t VALUES {vals}", params)
    c.execute("INSERT INTO t VALUES ('2026-12-02 10:00:00', 50000, 'OPENKEEP', 1)")
    c.execute("SEAL TABLE t")
    c.execute("VACUUM TABLE t FOR DATE '2026-12-01'")
    c.execute("COMPRESS TABLE t FOR DATE '2026-12-01'")
    log("compressed 3000 rows")
    # (a) kind 37: ALTER adds a CHECK to a COMPRESSED table, replayed on all nodes
    r_kind37 = outcome(lambda: c.execute("ALTER TABLE t ADD CONSTRAINT ck_hi CHECK (qty < 100000)"))
    time.sleep(2)
    cons = {n: sorted(p.name for p in (cl.root / f"node{n}").glob("*.constraints")) for n in f.NODES}
    verify = {}
    for n in f.NODES:
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                   capture_output=True, text=True, timeout=300).returncode
    r_enforce = outcome(lambda: c.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00', 99999, 'BADQ', -5)"))
    log(f"kind37 alter={r_kind37} constraints_files={cons} verify={verify} enforce_negative={r_enforce}")
    # (c) concurrent explicit tx + COMPRESS on another session
    A = cl.conn(lid); A.execute("BEGIN")
    A.execute("INSERT INTO t VALUES ('2026-12-02 10:00:00', 40000, 'OPEN_SYM', 42)")
    B = cl.conn(lid)
    r_setcompress = outcome(lambda: B.execute("ALTER TABLE t SET COMPRESS"))
    r_compress = outcome(lambda: B.execute("COMPRESS TABLE t FOR DATE '2026-12-01'"))
    r_commit = outcome(lambda: A.execute("COMMIT"))
    log(f"open-tx SET COMPRESS={r_setcompress} COMPRESS={r_compress} A-COMMIT={r_commit}")
    for n in f.NODES:
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                   capture_output=True, text=True, timeout=300).returncode
    # (b) BACKUP TO + admin restore of compressed / constrained table
    bdir = str(root / "backup")
    r_backup = outcome(lambda: c.execute(f"BACKUP TO '{bdir}'"))
    rd = root / "restored-data"
    rb = subprocess.run([a.binary, "admin", "restore", bdir, str(rd)],
                        capture_output=True, text=True, timeout=300)
    log(f"BACKUP TO={r_backup} restore_rc={rb.returncode} restore_out={rb.stdout[:120]} err={rb.stderr[:120]}")
    pid = None
    counts = "n/a"
    if rb.returncode == 0:
        rf = open(root / "restored-server.log", "wb")
        pid = subprocess.Popen([a.binary, "--data-dir", str(rd), "--listen", "127.0.0.1:23842",
                                "--auth", "trust", "--user", "esuyo", "--max-connections", "20"],
                               stdout=rf, stderr=subprocess.STDOUT)
        try:
            rc_ = None
            end = time.time() + 60
            while time.time() < end:
                try:
                    rc_ = psycopg.connect("host=127.0.0.1 port=23842 user=esuyo dbname=esuyo "
                                         "connect_timeout=2", autocommit=True); break
                except Exception: time.sleep(0.2)
            if rc_:
                counts = rc_.execute("SELECT count(*), sum(qty) FROM t").fetchone()
                r_enforce2 = outcome(lambda: rc_.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00', 99998, 'BAD2', -1)"))
                r_read = rc_.execute("SELECT sym FROM t WHERE id = 40000").fetchone()
                log(f"RESTORED counts={counts} enforce_negative={r_enforce2} staged_row={r_read}")
                rc_.close()
        finally:
            pid.terminate()
            try: pid.wait(timeout=20)
            except Exception: pid.kill()
            rf.close()
    cl.stop()
    result = {"kind37": r_kind37, "constraints_files": cons, "verify_after_kind37": verify,
              "enforce_negative": r_enforce, "open_tx_set_compress": r_setcompress,
              "open_tx_compress": r_compress, "commit": r_commit,
              "backup": r_backup, "restore_rc": rb.returncode, "restored_counts": str(counts)}
    (root / "result.json").write_text(json.dumps(result, indent=1, default=str))
    log("RESULT " + json.dumps(result, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
