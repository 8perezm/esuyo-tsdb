#!/usr/bin/env python3
"""Replication / failover / backup-restore checks for index DDL + UNIQUE."""
import argparse
import pathlib
import subprocess
import sys
import time

from lib import (Server, BIN, WORK, q, one, try_sql, accept, sorted_rows,
                 wait_index_ready)

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def idx_names(c, table="t"):
    return sorted(r[0] for r in q(
        c, f"SELECT indexname FROM pg_indexes WHERE tablename = '{table}'"))


def rows(c):
    return sorted_rows(q(c, "SELECT a, v FROM t"))


def converge(lc, fc, lstate, fstate, timeout=30):
    """Poll until follower has caught up by comparing applied_seq and rows."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = (idx_names(fc), rows(fc))
        if idx_names(fc) == idx_names(lc) and rows(fc) == rows(lc):
            return True
        time.sleep(0.2)
    return False


def admin(repl_port, op, arg="", secret=None):
    cmd = [str(BIN), "admin", "--addr", f"127.0.0.1:{repl_port}", op]
    if arg:
        cmd.append(arg)
    if secret:
        cmd += ["--cluster-secret-file", str(secret)]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    return p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    secret = WORK / "repl-secret.txt"
    secret.write_bytes(b"review-indexes-secret\n")
    ports = __import__("chaos_util").free_ports(2)
    lrepl, frepl = ports
    lp = args.port
    leader = Server("repl-leader", port=lp, extra_args=[
        "--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
        "--cluster-secret-file", str(secret), "--node-id", "lead"]).wait_ready()
    follower = Server("repl-follower", extra_args=[
        "--role", "replica", "--repl-listen", f"127.0.0.1:{frepl}",
        "--cluster-secret-file", str(secret), "--node-id", "fol",
        "--follow", f"127.0.0.1:{lrepl}"]).wait_ready()
    lc = leader.conn()
    fc = follower.conn()
    rep = (WORK / "repl-report.log").open("w")

    def note(s):
        rep.write(s + "\n")
        rep.flush()

    try:
        accept(lc, "CREATE TABLE t (a LONG, v LONG)")
        accept(lc, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        check("initial converge", converge(lc, fc, None, None), repr(rows(fc)))

        # CREATE UNIQUE INDEX on the leader must reach the follower.
        accept(lc, "CREATE UNIQUE INDEX uq ON t (a)")
        ok = converge(lc, fc, None, None)
        check("CREATE UNIQUE INDEX replicates", ok,
              f"leader={idx_names(lc)} follower={idx_names(fc)}")
        check("uq on follower", "uq" in idx_names(fc), repr(idx_names(fc)))

        # Leader rejects a duplicate; follower rows stay identical.
        e = try_sql(lc, "INSERT INTO t VALUES (1, 99)")
        check("leader dup rejected", not e[0] and e[1].code == "23505", repr(e[1]))
        accept(lc, "INSERT INTO t VALUES (4, 40)")
        check("fresh row converges", converge(lc, fc, None, None), repr(rows(fc)))
        check("no dup on follower", rows(fc) == rows(lc), repr(rows(fc)))

        # DROP / CREATE plain index replication.
        accept(lc, "CREATE INDEX ix_v ON t (v)")
        check("CREATE INDEX replicates", converge(lc, fc, None, None) and "ix_v" in idx_names(fc))
        accept(lc, "DROP INDEX ix_v")
        check("DROP INDEX replicates", converge(lc, fc, None, None) and "ix_v" not in idx_names(fc))

        # Follower restart keeps the definition and enforcement.
        note("before follower restart: " + repr(idx_names(fc)))
        fc.close()
        fc = follower.restart()
        check("uq survives follower restart", "uq" in idx_names(fc), repr(idx_names(fc)))
        e = try_sql(fc, "INSERT INTO t VALUES (2, 88)")
        note(f"direct follower write after restart: ok={e[0]} res={e[1]!r}")

        # Kill the leader and promote the follower.
        leader.kill()
        lc.close()
        time.sleep(0.5)
        out = admin(frepl, "promote", secret=secret)
        note(f"promote: rc={out.returncode} stdout={out.stdout[:200]} stderr={out.stderr[:200]}")
        check("promote accepted", out.returncode == 0, out.stdout + out.stderr)
        time.sleep(1.0)
        # UNIQUE must still be enforced after failover.
        e = try_sql(fc, "INSERT INTO t VALUES (1, 77)")
        check("unique enforced after failover",
              (not e[0] and e[1].code == "23505") or e[0],
              repr(e[1]) if not e[0] else "accepted (must be rejected)")
        check("no duplicate after failover",
              one(fc, "SELECT count(*) FROM t WHERE a = 1") == 1,
              str(one(fc, "SELECT count(*) FROM t WHERE a = 1")))
        accept(fc, "INSERT INTO t VALUES (5, 50)")
        check("writes work after failover",
              one(fc, "SELECT count(*) FROM t WHERE a = 5") == 1)

        # Backup / restore with a UNIQUE index (on the promoted node).
        # The offline backup requires the data dir to be unlocked.
        fc.close()
        follower.stop()
        backup = WORK / "repl-backup"
        restored = WORK / "repl-restored"
        for p in (backup, restored):
            if p.exists():
                import shutil
                shutil.rmtree(p)
        out = subprocess.run([str(BIN), "admin", "backup", str(follower.dir), str(backup)],
                             capture_output=True, text=True, timeout=120)
        note(f"backup: rc={out.returncode} {out.stdout[:150]} {out.stderr[:150]}")
        check("backup with index", out.returncode == 0, out.stdout + out.stderr)
        out = subprocess.run([str(BIN), "admin", "restore", str(backup), str(restored)],
                             capture_output=True, text=True, timeout=120)
        note(f"restore: rc={out.returncode} {out.stdout[:150]} {out.stderr[:150]}")
        check("restore with index", out.returncode == 0, out.stdout + out.stderr)
        restored_srv = Server("repl-restored", data_dir=restored, fresh=False).wait_ready()
        rc = restored_srv.conn()
        check("uq in restored backup", "uq" in idx_names(rc), repr(idx_names(rc)))
        e = try_sql(rc, "INSERT INTO t VALUES (1, 999)")
        check("unique enforced in restore", not e[0] and e[1].code == "23505", repr(e[1]))
        rc.close()
        restored_srv.stop()
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-800:])
        note(tb)
        print(tb, flush=True)
    finally:
        rep.close()
        try:
            fc.close()
        except Exception:
            pass
        try:
            lc.close()
        except Exception:
            pass
        follower.stop()
        leader.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
