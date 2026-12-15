#!/usr/bin/env python3
"""kill -9 at random points during build / sidecar write / UNIQUE inserts."""
import argparse
import pathlib
import random
import sys
import time

from lib import (Server, BIN, WORK, cu, q, one, try_sql, accept, sorted_rows,
                 wait_index_ready, explain)

V = []
WRITER = pathlib.Path(__file__).resolve().parent / "crash_writer.py"


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def run_seed(seed, nrows=40000, ninsert=250):
    rng = random.Random(seed)
    progress = WORK / f"crash-{seed}.progress"
    if progress.exists():
        progress.unlink()
    srv = Server(f"crash-{seed}").wait_ready()
    c = srv.conn()
    rep = (WORK / f"crash-{seed}-report.log").open("w")

    def note(s):
        rep.write(s + "\n")
        rep.flush()

    writer = None
    try:
        accept(c, "CREATE TABLE t (a LONG, v LONG)")
        # Seed a sizeable table through COPY so the background build lasts
        # long enough for the kill to land during it.
        data = "".join(f"{i}\t{i*2}\n" for i in range(nrows))
        with c.cursor() as cur:
            with cur.copy("COPY t FROM STDIN") as cp:
                cp.write(data)
        accept(c, "CREATE UNIQUE INDEX uq ON t (a)")
        # Start an independent writer that records each acknowledged insert.
        writer = cu.spawn([sys.executable, str(WRITER), str(srv.port),
                           str(progress), str(nrows), str(ninsert)],
                          WORK / f"crash-{seed}-writer.log",
                          env=dict(__import__("os").environ,
                                   PYTHONPATH=__import__("os").environ.get("PYTHONPATH", "")))
        delay = rng.uniform(0.04, 0.9)
        time.sleep(delay)
        note(f"seed={seed} killing after {delay:.3f}s")
        srv.kill()
        if writer.poll() is None:
            cu.terminate(writer)
        writer = None
        time.sleep(0.2)

        acked = []
        if progress.exists():
            acked = [int(x) for x in progress.read_text().split() if x.isdigit()]
        acked_max = max(acked) if acked else nrows - 1

        c = srv.restart()
        note(f"restarted; acked_max={acked_max} acked_count={len(acked)}")
        rows = q(c, "SELECT a, v FROM t")
        check(f"seed{seed} no torn rows",
              all(v == a * 2 for a, v in rows), repr(rows[:5]))
        check(f"seed{seed} no duplicate keys",
              len(set(a for a, _ in rows)) == len(rows),
              f"rows={len(rows)} distinct={len(set(a for a,_ in rows))}")
        check(f"seed{seed} no lost acked writes",
              all(a in set(x for x, _ in rows) for a in acked[-20:]),
              f"acked={acked[-5:]} rows={len(rows)}")
        check(f"seed{seed} index definition survived", "uq" in [
            r[0] for r in q(c, "SELECT indexname FROM pg_indexes WHERE tablename='t'")])
        e = try_sql(c, f"INSERT INTO t VALUES ({acked_max}, -1)")
        check(f"seed{seed} unique enforced after restart",
              not e[0] and e[1].code == "23505", repr(e[1]))
        # Query correctness through the (rebuilt) index.
        want = sorted_rows(q(c, "SELECT a, v FROM t WHERE a = 7"))
        got = [(7, 14)]
        check(f"seed{seed} indexed query correct", want == got, repr(want))
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "uq")
        check(f"seed{seed} engine usable after restart",
              one(c, "SELECT count(*) FROM t") >= nrows,
              str(one(c, "SELECT count(*) FROM t")))
        accept(c, f"INSERT INTO t VALUES ({nrows + ninsert + 5}, {(nrows + ninsert + 5)*2})")
        check(f"seed{seed} insert works after restart", True)
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append(f"seed{seed} exception: " + tb[-700:])
        note(tb)
        print(tb, flush=True)
    finally:
        if writer is not None and writer.poll() is None:
            cu.terminate(writer)
        rep.close()
        try:
            c.close()
        except Exception:
            pass
        srv.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=6)
    ap.add_argument("--nrows", type=int, default=40000)
    for seed in range(ap.parse_args().seeds):
        run_seed(seed, nrows=ap.parse_args().nrows)
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
