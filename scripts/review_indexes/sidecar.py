#!/usr/bin/env python3
"""Sidecar torn/corrupt/stale/old-generation detection and rebuild."""
import argparse
import pathlib
import shutil
import sys
import time

from lib import Server, q, one, accept, WORK, wait_index_ready, explain

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def sidecars(root, suffix=".sidx"):
    return sorted(str(p) for p in pathlib.Path(root).rglob("*" + suffix))


def restart(srv):
    srv.stop()
    srv.proc = None
    # Reuse the same data dir: kill/restart, not wipe.
    from lib import cu
    srv.proc = cu.spawn(srv.args, srv.log, env=srv.env)
    srv.wait_ready()
    return srv.conn()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("sidecar", port=args.port).wait_ready()
    c = srv.conn()
    rep = (WORK / "sidecar-report.log").open("w")

    def note(s):
        rep.write(s + "\n")
        rep.flush()

    try:
        accept(c, "CREATE TABLE t (a LONG, s SYMBOL, v LONG) CLUSTER BY (s)")
        accept(c, "INSERT INTO t VALUES " + ",".join(f"({i},'S',{i*10})" for i in range(2000)))
        accept(c, "CREATE UNIQUE INDEX uq ON t (a)")
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
        files = sidecars(srv.dir, "uq.sidx")
        note("sidecars after build: " + repr(files))
        check("sidecar written", bool(files), repr(files))
        if not files:
            return 1
        original = pathlib.Path(files[0])
        backup = WORK / "uq.sidx.good"
        shutil.copy2(original, backup)
        saved = backup.read_bytes()
        note(f"sidecar len={len(saved)}")

        cases = [
            ("flip byte", lambda p: p.write_bytes(
                saved[:60] + bytes([saved[60] ^ 0xFF]) + saved[61:])),
            ("truncate", lambda p: p.write_bytes(saved[:100])),
            ("garbage", lambda p: p.write_bytes(b"garbage-garbage")),
            ("delete", lambda p: p.unlink()),
            ("trailing junk", lambda p: p.write_bytes(saved + b"xyz")),
            ("header rows inflated", lambda p: p.write_bytes(
                saved[:16] + (5000).to_bytes(8, "little") + saved[24:])),
        ]
        for i, (name, mutate) in enumerate(cases):
            # Restore from the pristine copy, then apply this case.
            original.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(backup, original)
            mutate(original)
            c.close()
            c = restart(srv)
            note(f"case {name}: restarted")
            wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
            got = q(c, "SELECT a, v FROM t WHERE a IN (7, 1999) ORDER BY a")
            check(f"{name}: correct answers", got == [(7, 70), (1999, 19990)], repr(got))
            ok, res = __import__("lib").try_sql(c, "INSERT INTO t VALUES (7, 'S', 999)")
            check(f"{name}: unique enforced", (not ok and res.code == "23505"), repr(res))
            check(f"{name}: row count", one(c, "SELECT count(*) FROM t") == 2000,
                  str(one(c, "SELECT count(*) FROM t")))
            plan = explain(c, "SELECT v FROM t WHERE a = 7")
            check(f"{name}: plan ready", "(ready)" in plan or "building" in plan, repr(plan))

        # Old generation: mutate the generation bytes inside the sidecar
        # (checksum then mismatches) — must be detected, not trusted.
        shutil.copy2(backup, original)
        data = bytearray(original.read_bytes())
        glen = int.from_bytes(data[24:28], "little")
        data[44:44+glen] = b"X" * glen
        original.write_bytes(data)
        c.close()
        c = restart(srv)
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
        got = q(c, "SELECT v FROM t WHERE a = 7")
        check("bad generation: correct answers", got == [(70,)], repr(got))

        # Genuine stale sidecar: a fully valid sidecar from an OLD
        # generation (with a matching checksum) must not be trusted.
        accept(c, "INSERT INTO t VALUES " + ",".join(f"({2000+i},'S',{i})" for i in range(50)))
        accept(c, "SEAL TABLE t FOR DATE '1970-01-01'")
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
        files2 = sidecars(srv.dir, "uq.sidx")
        note("sidecars after seal: " + repr(files2))
        fresh_side = WORK / "uq.sidx.new"
        if files2:
            shutil.copy2(files2[0], fresh_side)
        # Restore the old-generation file (valid bytes, stale gen).
        shutil.copy2(backup, original)
        c.close()
        c = restart(srv)
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
        got = q(c, "SELECT a, v FROM t WHERE a IN (7, 2049) ORDER BY a")
        check("stale old-generation sidecar: correct answers",
              got == [(7, 70), (2049, 49)], repr(got))
        ok, res = __import__("lib").try_sql(c, "INSERT INTO t VALUES (7, 'S', 999)")
        check("stale old-generation sidecar: unique enforced",
              not ok and res.code == "23505", repr(res))
        cnt = one(c, "SELECT count(*) FROM t")
        check("stale old-generation sidecar: row count", cnt == 2050, str(cnt))
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-700:])
        note(tb)
        print(tb, flush=True)
    finally:
        rep.close()
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
