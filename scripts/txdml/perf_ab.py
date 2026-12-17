#!/usr/bin/env python3
"""Performance A/B gate for transactional disk DML.

Compares a pre-change esuyo-server binary (old) against the transactional
disk-DML binary (new) on two disk-table workloads that the overlay design
must not slow down by more than 2%:

  1. autocommit: single-row INSERT statements in autocommit mode.
  2. insert_tx:  INSERT-only explicit blocks (BEGIN; INSERT...; COMMIT).

Runs alternating old/new pairs on fresh standalone servers (disk, batch
WAL sync), reports per-pair throughput and the median ratio, and fails if
new/old < 1 - --max-regression (default 0.02) for either workload.

Intended to run on the quiet bench laptop (under ~/bench/run/quiet when that
wrapper is available); the script itself is host-agnostic::

  PYTHONPATH=$HOME/bench/pyclient \\
    $HOME/bench/tools/venv/bin/python3 scripts/txdml/perf_ab.py \\
    --old-bin ~/bench/review-int14/esuyo-server \\
    --new-bin ~/bench/wt-feat-txdml-srv/target/debug/esuyo-server \\
    --work-dir /tmp/txdml-perf --out /tmp/perf-ab.json
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import (  # noqa: E402
    ESUYO_BIN,
    OLD_BIN,
    start_esuyo,
)

SYMS = ("AAPL", "MSFT", "GOOG", "TSLA")
TABLE = "perf_ab"


def build_insert(base: int) -> str:
    ts = "2026-12-11 10:{:02d}:{:02d}".format(
        (base // 60) % 60, base % 60
    )
    return (
        f"INSERT INTO {TABLE} VALUES "
        f"('{ts}', '{SYMS[base % len(SYMS)]}', "
        f"{100.0 + (base % 1000) * 0.01:.2f}, {base % 100000})"
    )


def run_autocommit(port: int, clients: int, stmts: int) -> dict:
    import psycopg

    per_client = {}
    for c in range(clients):
        base0 = c * (stmts + 10) * 1000 + 500000
        sqls = [build_insert(base0 + i) for i in range(stmts)]
        warm = [build_insert(c * 999999 + 900000 + i) for i in range(5)]
        per_client[c] = (warm, sqls)

    barrier = threading.Barrier(clients + 1)
    errors: list[str] = []

    def worker(c: int) -> None:
        try:
            conn = psycopg.connect(
                host="127.0.0.1",
                port=port,
                user="esuyo",
                dbname="esuyo",
                autocommit=True,
                connect_timeout=5,
            )
            try:
                with conn.cursor() as cur:
                    for sql in per_client[c][0]:
                        cur.execute(sql)
                    barrier.wait(timeout=30)
                    for sql in per_client[c][1]:
                        cur.execute(sql)
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"client{c}: {exc!r}")
            try:
                barrier.wait(timeout=1)
            except Exception:
                pass

    threads = [threading.Thread(target=worker, args=(c,)) for c in range(clients)]
    for t in threads:
        t.start()
    barrier.wait(timeout=30)
    t0 = time.perf_counter()
    for t in threads:
        t.join(timeout=300)
    secs = time.perf_counter() - t0
    if errors:
        raise RuntimeError("; ".join(errors[:4]))
    total_rows = clients * stmts
    return {
        "rows": total_rows,
        "secs": secs,
        "rows_per_s": total_rows / secs,
        "stmts_per_s": total_rows / secs,
    }


def run_insert_tx(port: int, clients: int, tx_count: int, rows_per_tx: int) -> dict:
    import psycopg

    per_client = {}
    stmts = tx_count * rows_per_tx
    for c in range(clients):
        base0 = c * (stmts + 10) * 1000 + 500000
        sqls = [build_insert(base0 + i) for i in range(stmts)]
        warm = [build_insert(c * 888888 + 700000 + i) for i in range(rows_per_tx)]
        per_client[c] = (warm, sqls)

    barrier = threading.Barrier(clients + 1)
    errors: list[str] = []

    def worker(c: int) -> None:
        warm, sqls = per_client[c]
        try:
            conn = psycopg.connect(
                host="127.0.0.1",
                port=port,
                user="esuyo",
                dbname="esuyo",
                autocommit=True,
                connect_timeout=5,
            )
            try:
                with conn.cursor() as cur:
                    # Warmup in one insert-only block.
                    cur.execute("BEGIN")
                    for sql in warm:
                        cur.execute(sql)
                    cur.execute("COMMIT")
                    barrier.wait(timeout=30)
                    idx = 0
                    for _ in range(tx_count):
                        cur.execute("BEGIN")
                        for _ in range(rows_per_tx):
                            cur.execute(sqls[idx])
                            idx += 1
                        cur.execute("COMMIT")
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"client{c}: {exc!r}")
            try:
                barrier.wait(timeout=1)
            except Exception:
                pass

    threads = [threading.Thread(target=worker, args=(c,)) for c in range(clients)]
    for t in threads:
        t.start()
    barrier.wait(timeout=30)
    t0 = time.perf_counter()
    for t in threads:
        t.join(timeout=300)
    secs = time.perf_counter() - t0
    if errors:
        raise RuntimeError("; ".join(errors[:4]))
    total_rows = clients * stmts
    total_tx = clients * tx_count
    return {
        "rows": total_rows,
        "txs": total_tx,
        "secs": secs,
        "rows_per_s": total_rows / secs,
        "tx_per_s": total_tx / secs,
    }


def run_once(binary: Path, work_root: Path, tag: str, args) -> dict:
    run_dir = work_root / tag
    srv = start_esuyo(
        run_dir,
        binary=binary,
        extra=["--wal-sync", "batch"],
        ready_timeout=60.0,
    )
    try:
        conn = srv.connect(autocommit=True)
        try:
            conn.execute(
                f"CREATE TABLE {TABLE} "
                "(ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
            )
        finally:
            conn.close()
        res = {
            "autocommit": run_autocommit(
                srv.port, args.clients, args.autocommit_stmts
            ),
            "insert_tx": run_insert_tx(
                srv.port, args.clients, args.tx_count, args.rows_per_tx
            ),
        }
        # Confirm the insert-only block actually landed the rows.
        conn = srv.connect(autocommit=True)
        try:
            n = conn.execute(f"SELECT count(*) FROM {TABLE}").fetchone()[0]
        finally:
            conn.close()
        expected = (
            args.clients * args.autocommit_stmts
            + args.clients * args.tx_count * args.rows_per_tx
        )
        if n < expected:
            raise RuntimeError(f"{tag}: row count {n} < expected {expected}")
        return res
    finally:
        srv.stop()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--old-bin", type=Path, default=OLD_BIN)
    ap.add_argument("--new-bin", type=Path, default=ESUYO_BIN)
    ap.add_argument("--work-dir", type=Path, default=Path("/tmp/txdml-perf"))
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--clients", type=int, default=4)
    ap.add_argument("--autocommit-stmts", type=int, default=200)
    ap.add_argument("--tx-count", type=int, default=40)
    ap.add_argument("--rows-per-tx", type=int, default=4)
    ap.add_argument("--max-regression", type=float, default=0.02)
    args = ap.parse_args()

    args.work_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"run-{os.getpid()}-{int(time.time())}"
    run_root = args.work_dir / stamp
    started = time.time()
    report: dict = {
        "old_bin": str(args.old_bin),
        "new_bin": str(args.new_bin),
        "clients": args.clients,
        "autocommit_stmts": args.autocommit_stmts,
        "tx_count": args.tx_count,
        "rows_per_tx": args.rows_per_tx,
        "pairs": [],
        "status": "failed",
    }
    try:
        for p in range(args.pairs):
            order = [("old", args.old_bin), ("new", args.new_bin)]
            if p % 2 == 1:
                order.reverse()
            for tag, binary in order:
                label = f"p{p}-{tag}"
                print(f"PAIR {p} {tag}: {binary}", flush=True)
                res = run_once(binary, run_root, label, args)
                report["pairs"].append({"pair": p, "which": tag, **res})
                print(
                    "  autocommit={:.0f} rows/s  insert_tx={:.0f} rows/s "
                    "({:.0f} tx/s)".format(
                        res["autocommit"]["rows_per_s"],
                        res["insert_tx"]["rows_per_s"],
                        res["insert_tx"]["tx_per_s"],
                    ),
                    flush=True,
                )
        med = {"old": {}, "new": {}}
        for workload in ("autocommit", "insert_tx"):
            for which in ("old", "new"):
                vals = [
                    e[workload]["rows_per_s"]
                    for e in report["pairs"]
                    if e["which"] == which
                ]
                med[which][workload] = statistics.median(vals)
        report["medians"] = med
        ratios = {}
        failures = []
        for workload in ("autocommit", "insert_tx"):
            old_v = med["old"][workload]
            new_v = med["new"][workload]
            ratio = new_v / old_v if old_v else 0.0
            ratios[workload] = ratio
            if ratio < 1.0 - args.max_regression:
                failures.append(
                    f"{workload}: new/old={ratio:.4f} < "
                    f"{1.0 - args.max_regression:.4f} "
                    f"(old={old_v:.0f}, new={new_v:.0f} rows/s)"
                )
        report["ratios"] = ratios
        report["max_regression"] = args.max_regression
        report["elapsed_sec"] = round(time.time() - started, 2)
        report["status"] = "failed" if failures else "passed"
        if failures:
            report["failures"] = failures
        out = args.out or (args.work_dir / "perf-ab-report.json")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
        if failures:
            print("FAIL: perf A/B regression", flush=True)
            for f in failures:
                print("  - " + f, flush=True)
            return 1
        print(
            f"PASS: perf A/B within {args.max_regression * 100:.1f}% "
            f"(autocommit ratio={ratios['autocommit']:.4f}, "
            f"insert_tx ratio={ratios['insert_tx']:.4f}) -> {out}",
            flush=True,
        )
        return 0
    except Exception as exc:  # noqa: BLE001
        report["error"] = repr(exc)
        out = args.out or (args.work_dir / "perf-ab-report.json")
        try:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(report, indent=2))
        except Exception:
            pass
        print(f"FAIL: {exc!r}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
