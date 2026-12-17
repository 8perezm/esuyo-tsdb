#!/usr/bin/env python3
"""Kill -9 during disk transactional commit, 200 rounds.

Each round opens an explicit transaction that updates every row in two disk
tables and DELETE+re-INSERTs a keyed row in a third table, then sends
COMMIT while a timer SIGKILLs the server at a random point in the commit
window.  After restart the harness asserts:
  * all rows of each table carry either the old generation or the new one
    (never a partial mix across statements/tables),
  * row counts and keys survived,
  * no pending txdml journal file remains after recovery,
  * the server accepts new queries and the next round can proceed.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    ESUYO_BIN,
    exec_sql,
    norm_rows,
    restart_esuyo,
    start_esuyo,
)

TS = "'2026-12-11 10:00:00'::timestamp"


def raw(conn, sql: str):
    return conn.execute(sql)


def setup_tables(es) -> None:
    conn = es.connect(autocommit=True)
    raw(conn, "DROP TABLE IF EXISTS kill_a")
    raw(conn, "DROP TABLE IF EXISTS kill_b")
    raw(conn, "DROP TABLE IF EXISTS kill_c")
    for name in ("kill_a", "kill_b", "kill_c"):
        raw(
            conn,
            f"CREATE TABLE {name} (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)",
        )
    for name in ("kill_a", "kill_b"):
        vals = ", ".join(f"({i}, {TS}, 0)" for i in range(1, 6))
        raw(conn, f"INSERT INTO {name} VALUES {vals}")
    raw(conn, f"INSERT INTO kill_c VALUES (1, {TS}, 0)")
    conn.close()


def inspect_state(es, base: int, target: int) -> int:
    conn = es.connect(autocommit=True)
    try:
        for name, expected_count in (("kill_a", 5), ("kill_b", 5), ("kill_c", 1)):
            rows = norm_rows(
                raw(conn, f"SELECT id, v FROM {name} ORDER BY id").fetchall()
            )
            if len(rows) != expected_count:
                raise AssertionError(
                    f"{name}: row count {len(rows)} != {expected_count}: {rows}"
                )
            vals = {v for _, v in rows}
            if vals != {base} and vals != {target}:
                raise AssertionError(
                    f"{name}: mixed/unexpected values {vals} (base={base}, target={target})"
                )
        # All three tables must agree on old vs new generation.
        seen = set()
        for name in ("kill_a", "kill_b", "kill_c"):
            val = raw(conn, f"SELECT DISTINCT v FROM {name}").fetchall()
            if len(val) != 1:
                raise AssertionError(f"{name}: distinct values {val}")
            seen.add(int(val[0][0]))
        if seen != {base} and seen != {target}:
            raise AssertionError(
                f"tables disagree across commit: {seen} base={base} target={target}"
            )
        return next(iter(seen))
    finally:
        conn.close()


def leftover_journals(data_dir: Path) -> list[str]:
    out = []
    for p in data_dir.rglob("*txdml*"):
        if p.is_file():
            out.append(str(p))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=200)
    ap.add_argument("--work-dir", type=Path, default=Path("/tmp/txdml-kill9"))
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--seed", type=int, default=4242)
    args = ap.parse_args()

    run_dir = args.work_dir / f"run-{os.getpid()}-{int(time.time())}"
    run_dir.mkdir(parents=True, exist_ok=True)
    data_dir = run_dir / "es" / "esuyo-data"
    es = start_esuyo(run_dir / "es", data_dir=data_dir)
    report_path = args.out or (args.work_dir / "kill9-report.json")
    rng = random.Random(args.seed)
    started = time.time()
    report: dict = {
        "esuyo_binary": str(ESUYO_BIN),
        "rounds_requested": args.rounds,
        "kills": 0,
        "committed_advanced": 0,
        "aborted_rolled_back": 0,
    }
    try:
        setup_tables(es)
        base = 0
        for r in range(args.rounds):
            target = base + 1
            conn = es.connect(autocommit=True)
            raw(conn, "BEGIN")
            for name in ("kill_a", "kill_b"):
                raw(conn, f"UPDATE {name} SET v = {target}")
            raw(conn, "DELETE FROM kill_c WHERE id = 1")
            raw(conn, f"INSERT INTO kill_c VALUES (1, {TS}, {target})")

            # Start COMMIT in a thread and kill the server while it is in
            # flight (random delay across the commit window).
            commit_started = threading.Event()
            commit_result: dict = {}

            def do_commit():
                try:
                    commit_started.set()
                    raw(conn, "COMMIT")
                    commit_result["ok"] = True
                except Exception as exc:  # noqa: BLE001
                    commit_result["error"] = type(exc).__name__

            t = threading.Thread(target=do_commit, daemon=True)
            t.start()
            commit_started.wait(timeout=2.0)
            delay_ms = rng.choice([0, 0, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 1.0, 1.5, 2.0, 3.0, 5.0])
            if delay_ms:
                time.sleep(delay_ms / 1000.0)
            pid = es.proc.pid
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            es.proc.wait(timeout=10)
            t.join(timeout=10.0)
            try:
                conn.close()
            except Exception:
                pass
            report["kills"] += 1

            # Restart on the same data directory and validate atomicity.
            es = start_esuyo(
                run_dir / "es",
                data_dir=data_dir,
                log_name="kill9-esuyo.log",
            )
            observed = inspect_state(es, base, target)
            if observed == target:
                base = target
                report["committed_advanced"] += 1
            else:
                if commit_result.get("ok"):
                    # A COMMIT that returned success before the kill must
                    # never be lost after reopen.
                    raise AssertionError(
                        f"round {r}: COMMIT returned success but state rolled back"
                    )
                report["aborted_rolled_back"] += 1
            left = leftover_journals(data_dir)
            if left:
                raise AssertionError(
                    f"round {r}: pending txdml journal after recovery: {left}"
                )
            if (r + 1) % 25 == 0:
                print(
                    f"kill9 progress {r + 1}/{args.rounds} "
                    f"advanced={report['committed_advanced']} "
                    f"rolledback={report['aborted_rolled_back']}",
                    flush=True,
                )
        report["status"] = "passed"
        report["final_generation"] = base
        report["elapsed_sec"] = round(time.time() - started, 2)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
        print(f"PASS: {args.rounds} kill -9 rounds -> {report_path}", flush=True)
        return 0
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
        report["elapsed_sec"] = round(time.time() - started, 2)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
        return 1
    finally:
        try:
            es.stop()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
