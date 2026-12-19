#!/usr/bin/env python3
"""Proof 3b (feat/txdml2): kill -9 atomicity, 200 cycles per phase.

Phase A: SIGKILL with a staged explicit transaction (staged UPDATE /
DELETE / INSERT / DELETE+re-INSERT across two disk tables, one keyed),
before COMMIT is sent. After restart every table must show the OLD
generation (nothing landed).
Phase B: SIGKILL during COMMIT (thread sends COMMIT, kill at a random
delay in the commit window). After restart every table must show
either the old generation on ALL tables or the new generation on ALL
tables (all-or-nothing); if COMMIT returned success to the client the
new generation must be present.
Phase C: SIGKILL after COMMIT returns success, before any checkpoint
(no graceful shutdown happens). After restart the new generation must
be replayed on all tables.

Each restart also runs a verify pass (row counts, generation
consistency across tables, no leftover .tx txdml journals, server
answers queries). Standalone mode (fsynced .tx/txdml-<txid> journal)
is the mode exercised; Raft leader-kill-during-COMMIT is proof 3c.

Run: TXDML_ESUYO_BIN=.../target/debug/esuyo-server \
  python3 scripts/txdml_proof/kill9_proof.py --cycles 200 \
  --work-dir ~/bench/wt-feat-txdml2-srv/proof-runs/kill9 --port 21203
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import threading
import time
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import ESUYO_BIN, exec_sql, start_esuyo  # noqa: E402

TS = "'2026-12-11 10:00:00'::timestamp"


def raw(conn, sql):
    return exec_sql(conn, sql, 20.0)


def setup(es):
    c = es.connect(autocommit=True)
    for sql in (
        "CREATE TABLE ka (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)",
        "CREATE TABLE kb (id BIGINT, ts TIMESTAMP, v BIGINT)",
        f"INSERT INTO ka VALUES (1,{TS},0),(2,{TS},0),(3,{TS},0)",
        f"INSERT INTO kb VALUES (1,{TS},0),(2,{TS},0)",
    ):
        raw(c, sql)
    c.close()


def generation(es):
    """Return (gen, rows_a, rows_b) or raise. gen must be uniform."""
    c = es.connect(autocommit=True)
    try:
        ra, _ = raw(c, "SELECT id, v FROM ka ORDER BY id")
        rb, _ = raw(c, "SELECT v FROM kb ORDER BY id")
    finally:
        c.close()
    va = {v for _, v in ra}
    vb = {v for v, in rb}
    if len(va) != 1 or len(vb) != 1 or va != vb:
        raise AssertionError(f"torn generations: ka={ra} kb={rb}")
    if len(ra) != 3 or len(rb) != 2:
        raise AssertionError(f"row counts changed: ka={ra} kb={rb}")
    return va.pop(), ra, rb


def leftover_journals(data_dir: Path):
    tx = data_dir / ".tx"
    if not tx.exists():
        return []
    return [p.name for p in tx.iterdir() if p.name.startswith("txdml-")]


def stage(conn, target):
    raw(conn, "BEGIN")
    raw(conn, f"UPDATE ka SET v = {target}")
    raw(conn, f"UPDATE kb SET v = {target}")
    raw(conn, "DELETE FROM ka WHERE id = 2")
    raw(conn, f"INSERT INTO ka VALUES (2,{TS},{target})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cycles", type=int, default=200)
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-feat-txdml2-srv/proof-runs/kill9")
    ap.add_argument("--port", type=int, default=21203)
    ap.add_argument("--seed", type=int, default=2026121701)
    args = ap.parse_args()
    rng = random.Random(args.seed)
    run_dir = args.work_dir / f"run-{os.getpid()}"
    run_dir.mkdir(parents=True, exist_ok=True)
    data_dir = run_dir / "es" / "esuyo-data"
    report = {"binary": str(ESUYO_BIN), "cycles_per_phase": args.cycles,
              "phases": {}, "status": "running"}
    started = time.time()
    es = start_esuyo(run_dir / "es", port=args.port, data_dir=data_dir)
    try:
        setup(es)
        base = 0
        for phase in ("A_before_commit", "B_during_commit", "C_after_commit"):
            stats = {"cycles": 0, "advanced": 0, "rolled_back": 0}
            for cyc in range(args.cycles):
                target = base + 1
                conn = es.connect(autocommit=True)
                stage(conn, target)
                committed_ok = False
                if phase == "A_before_commit":
                    pass  # kill with staged tx, COMMIT never sent
                elif phase == "B_during_commit":
                    done = {}

                    def do_commit():
                        # conn.execute directly: exec_sql's SIGALRM deadline
                        # cannot be installed from a worker thread.
                        try:
                            conn.execute("COMMIT")
                            done["ok"] = True
                        except Exception as exc:  # noqa: BLE001
                            done["err"] = type(exc).__name__

                    t = threading.Thread(target=do_commit, daemon=True)
                    t.start()
                    t.join(timeout=rng.choice(
                        [0, 0.001, 0.005, 0.02, 0.05, 0.15, 0.3, 0.6, 1.0, 2.0]))
                    committed_ok = done.get("ok", False)
                else:  # C: commit fully, kill after success
                    raw(conn, "COMMIT")
                    committed_ok = True
                try:
                    conn.close()
                except Exception:
                    pass
                pid = es.proc.pid
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                es.proc.wait(timeout=10)
                es = start_esuyo(run_dir / "es", port=args.port, data_dir=data_dir)
                gen, _, _ = generation(es)
                if phase == "A_before_commit":
                    if gen != base:
                        raise AssertionError(f"A cycle {cyc}: staged tx leaked, gen={gen} want {base}")
                    stats["rolled_back"] += 1
                elif phase == "B_during_commit":
                    if gen == target:
                        stats["advanced"] += 1
                        base = target
                    elif gen == base:
                        if committed_ok:
                            raise AssertionError(f"B cycle {cyc}: COMMIT ok but rolled back")
                        stats["rolled_back"] += 1
                    else:
                        raise AssertionError(f"B cycle {cyc}: gen={gen} not in ({base},{target})")
                else:
                    if gen != target:
                        raise AssertionError(f"C cycle {cyc}: committed tx lost, gen={gen} want {target}")
                    stats["advanced"] += 1
                    base = target
                left = leftover_journals(data_dir)
                if left:
                    raise AssertionError(f"{phase} cycle {cyc}: leftover journals {left}")
                stats["cycles"] += 1
                if (cyc + 1) % 50 == 0:
                    print(f"kill9 {phase} {cyc+1}/{args.cycles} adv={stats['advanced']} "
                          f"rb={stats['rolled_back']} elapsed={time.time()-started:.0f}s", flush=True)
            report["phases"][phase] = stats
        report["status"] = "passed"
        report["final_generation"] = base
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    finally:
        report["elapsed_sec"] = round(time.time() - started, 1)
        try:
            es.stop()
        except Exception:
            pass
    out = args.work_dir / "kill9-report.json"
    out.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
