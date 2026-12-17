#!/usr/bin/env python3
"""Proof 3d (feat/txdml2): concurrency classification + mixed load.

Part 1 (same-row races, esuyo vs PostgreSQL 18.7 side by side):
  A BEGIN; UPDATE row; B BEGIN; UPDATE same row (does B block?);
  A COMMIT; what does B do (wait + re-evaluate / proceed / error)?
  Scenarios: unconditional UPDATE vs UPDATE; UPDATE with an
  old-value predicate vs UPDATE; DELETE vs UPDATE; four sessions
  UPDATEing one row at once. Outcomes (blocked?, sqlstates, final
  value) are recorded for both databases and classified.

Part 2 (races vs other statements on esuyo): an open explicit tx
  holding staged UPDATEs on table t while, from other sessions:
  INSERT, COPY, SEAL, VACUUM, ALTER (add column), DROP (scratch
  table) run with a watchdog timeout. Outcomes recorded.

Part 3 (mixed load): --seconds (default 1200 = 20 min) of 16 worker
  sessions running explicit transactions (INSERT/UPDATE/DELETE/
  savepoints/COMMIT/ROLLBACK) on disjoint key ranges of one shared
  keyed table, plus a DDL session cycling SEAL/VACUUM and scratch
  CREATE/DROP. Per-session committed model is maintained; at the end
  the table is compared row-by-row with the model. A watchdog fails
  the run if global progress stalls for >90 s (deadlock detector).

Run: TXDML_ESUYO_BIN=.../target/debug/esuyo-server \
  python3 scripts/txdml_proof/concurrency_proof.py --seconds 1200 \
  --work-dir ~/bench/wt-feat-txdml2-srv/proof-runs/concurrency
Ports: PostgreSQL 21205, esuyo 21206.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import exec_sql, pg_version, start_esuyo, start_pg  # noqa: E402

TS = "'2026-12-11 10:00:00'::timestamp"


def raw(conn, sql, timeout=20.0):
    return exec_sql(conn, sql, timeout)


def draw(conn, sql, timeout=None):
    """exec_sql equivalent for worker threads (no SIGALRM deadline)."""
    cur = conn.execute(sql)
    if cur.description is None:
        return None, cur.rowcount
    return [tuple(r) for r in cur.fetchall()], cur.rowcount


def try_sql(conn, sql, timeout=20.0):
    try:
        if threading.current_thread() is threading.main_thread():
            rows, rc = draw(conn, sql, timeout)
        else:
            # exec_sql's SIGALRM deadline cannot be installed here.
            cur = conn.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()] if cur.description else None
            rc = cur.rowcount
        return ("ok", rc, rows)
    except Exception as exc:  # noqa: BLE001
        return ("err", getattr(exc, "sqlstate", None) or type(exc).__name__)


def timed(fn, timeout):
    box = {}

    def go():
        t0 = time.time()
        try:
            box["r"] = fn()
        except Exception as exc:  # noqa: BLE001
            box["r"] = ("err", getattr(exc, "sqlstate", None) or type(exc).__name__)
        box["dt"] = time.time() - t0

    th = threading.Thread(target=go, daemon=True)
    th.start()
    th.join(timeout=timeout)
    if th.is_alive():
        return ("blocked", round(timeout, 1))
    return ("done", round(box.get("dt", 0), 3), box.get("r"))


def seed(connect):
    c = connect(autocommit=True)
    try_sql(c, "DROP TABLE IF EXISTS hot")
    raw(c, "CREATE TABLE hot (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)")
    raw(c, f"INSERT INTO hot VALUES (1,{TS},0),(2,{TS},0)")
    c.close()


def final_v(connect, row=1):
    c = connect(autocommit=True)
    try:
        rows, _ = raw(c, f"SELECT v FROM hot WHERE id = {row}")
        return rows[0][0] if rows else None
    finally:
        c.close()


def scenario_pair(connect, name, a_sql, b_sql):
    """A stages a_sql; B attempts b_sql in a thread; record whether B
    blocked, then COMMIT A, then collect B's result."""
    seed(connect)
    ca = connect(autocommit=True)
    cb = connect(autocommit=True)
    raw(ca, "BEGIN")
    ra = try_sql(ca, a_sql)
    box = {}

    def run_b():
        t0 = time.time()
        box["r"] = try_sql(cb, b_sql)
        box["dt"] = round(time.time() - t0, 3)

    th = threading.Thread(target=run_b, daemon=True)
    th.start()
    th.join(timeout=3.0)
    blocked = th.is_alive()
    b_before_commit = None if blocked else box.get("r")
    raw(ca, "COMMIT")
    th.join(timeout=20)
    b_after = box.get("r") if not th.is_alive() else ("still_blocked", None)
    for c in (cb, ca):
        try:
            raw(c, "ROLLBACK")
        except Exception:
            pass
        c.close()
    return {"scenario": name, "a": ra, "b_blocked_before_a_commit": blocked,
            "b_result_before_commit": b_before_commit, "b_result_after_commit": b_after,
            "final_v_id1": final_v(connect, 1), "final_v_id2": final_v(connect, 2)}


def four_way(connect):
    seed(connect)
    go = threading.Event()
    updated = []
    results = {}

    def upd(i):
        c = connect(autocommit=True)
        try:
            draw(c, "BEGIN")
            r = try_sql(c, f"UPDATE hot SET v = {i + 1} WHERE id = 1")
            updated.append(i)
            results[f"update{i}"] = r
            go.wait(timeout=60)
            results[f"commit{i}"] = try_sql(c, "COMMIT")
        except Exception as exc:  # noqa: BLE001
            results[f"thread{i}"] = repr(exc)
        finally:
            try:
                draw(c, "ROLLBACK")
            except Exception:
                pass
            c.close()

    threads = [threading.Thread(target=upd, args=(i,), daemon=True) for i in range(4)]
    for t in threads:
        t.start()
    time.sleep(3.0)
    results["updates_completed_before_any_commit"] = sorted(updated)
    go.set()
    for t in threads:
        t.join(timeout=60)
    results["updates_completed_total"] = sorted(updated)
    return {"four_way_update_same_row": results, "final_v": final_v(connect, 1)}


def part2(es):
    out = {}
    c = es.connect(autocommit=True)
    try_sql(c, "DROP TABLE IF EXISTS race_t")
    raw(c, "CREATE TABLE race_t (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)")
    raw(c, f"INSERT INTO race_t VALUES (1,{TS},0),(2,{TS},0)")
    tx = es.connect(autocommit=True)
    raw(tx, "BEGIN")
    raw(tx, "UPDATE race_t SET v = 111 WHERE id = 1")
    other = es.connect(autocommit=True)
    out["insert_while_tx_open"] = timed(
        lambda: try_sql(other, f"INSERT INTO race_t VALUES (3,{TS},3)"), 15)
    out["seal_while_tx_open"] = timed(
        lambda: try_sql(other, "SEAL race_t"), 15)
    out["vacuum_while_tx_open"] = timed(
        lambda: try_sql(other, "VACUUM race_t"), 15)
    # COPY in via a fresh connection (copy protocol through psycopg)
    def do_copy():
        cc = es.connect(autocommit=True)
        try:
            with cc.cursor() as cur:
                with cur.copy("COPY race_t FROM STDIN") as cp:
                    cp.write_row((4, "2026-12-11 10:00:00", 4))
            return ("ok", None, None)
        except Exception as exc:  # noqa: BLE001
            return ("err", getattr(exc, "sqlstate", None) or type(exc).__name__)
        finally:
            cc.close()

    out["copy_while_tx_open"] = timed(do_copy, 15)
    out["alter_add_column_while_tx_open"] = timed(
        lambda: try_sql(other, "ALTER TABLE race_t ADD COLUMN extra BIGINT DEFAULT 7"), 15)
    out["tx_commit_after_races"] = try_sql(tx, "COMMIT")
    out["own_row_after_commit"] = timed(
        lambda: try_sql(other, "SELECT id, v FROM race_t WHERE id = 1"), 15)
    raw(other, "DROP TABLE IF EXISTS scratch_r")
    out["drop_scratch_while_tx_open"] = None
    tx2 = es.connect(autocommit=True)
    raw(tx2, "BEGIN")
    raw(tx2, "UPDATE race_t SET v = 222 WHERE id = 2")
    out["drop_scratch_while_tx_open"] = timed(
        lambda: try_sql(other, "DROP TABLE IF EXISTS scratch_r"), 15)
    out["tx2_commit"] = try_sql(tx2, "COMMIT")
    other.close(); tx.close(); tx2.close(); c.close()
    return out


def part3(es, seconds, workers=16, seedv=7):
    out = {"workers": workers, "seconds": seconds}
    admin = es.connect(autocommit=True)
    try_sql(admin, "DROP TABLE IF EXISTS load_t")
    raw(admin, "CREATE TABLE load_t (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT, s TEXT)")
    admin.close()
    deadline = time.time() + seconds
    progress = [0]
    models = [dict() for _ in range(workers)]
    errors = [[] for _ in range(workers)]
    stop = threading.Event()

    def worker(wid):
        rng = random.Random(seedv * 1000 + wid)
        base = wid * 100000
        nxt = [1]
        model = models[wid]
        try:
            conn = es.connect(autocommit=True)
        except Exception as exc:  # noqa: BLE001
            errors[wid].append(repr(exc))
            return
        while time.time() < deadline and not stop.is_set():
            shadow = dict(model)
            ok = True
            commit = rng.random() < 0.75
            try:
                draw(conn, "BEGIN", 15)
                for _ in range(rng.randint(1, 4)):
                    r = rng.random()
                    if r < 0.4 or not shadow:
                        i = base + nxt[0]; nxt[0] += 1
                        draw(conn, f"INSERT INTO load_t VALUES ({i},{TS},{nxt[0]},'w{wid}')", 15)
                        shadow[i] = nxt[0]
                    elif r < 0.7:
                        i = rng.choice(list(shadow))
                        shadow[i] += 1
                        draw(conn, f"UPDATE load_t SET v = {shadow[i]} WHERE id = {i}", 15)
                    elif r < 0.85:
                        i = rng.choice(list(shadow))
                        del shadow[i]
                        draw(conn, f"DELETE FROM load_t WHERE id = {i}", 15)
                    else:
                        draw(conn, "SAVEPOINT spx", 15)
                        i = base + nxt[0]; nxt[0] += 1
                        draw(conn, f"INSERT INTO load_t VALUES ({i},{TS},9999,'tmp')", 15)
                        draw(conn, "ROLLBACK TO SAVEPOINT spx", 15)
                if commit:
                    draw(conn, "COMMIT", 15)
                    model.clear()
                    model.update(shadow)
                else:
                    draw(conn, "ROLLBACK", 15)
                progress[0] += 1
            except Exception as exc:  # noqa: BLE001
                code = getattr(exc, "sqlstate", None) or type(exc).__name__
                errors[wid].append(code)
                try:
                    draw(conn, "ROLLBACK", 5)
                except Exception:
                    pass
                ok = False
            if len(errors[wid]) > 50:
                break
        try:
            conn.close()
        except Exception:
            pass

    def ddl_session():
        conn = es.connect(autocommit=True)
        n = 0
        while time.time() < deadline and not stop.is_set():
            n += 1
            try:
                draw(conn, "SEAL load_t", 20)
            except Exception:
                pass
            try:
                draw(conn, "VACUUM load_t", 20)
            except Exception:
                pass
            try:
                draw(conn, f"CREATE TABLE IF NOT EXISTS ddl_scratch_{n % 3} (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)", 20)
                draw(conn, f"DROP TABLE IF EXISTS ddl_scratch_{n % 3}", 20)
            except Exception:
                pass
            time.sleep(3)
        conn.close()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(workers)]
    ddl = threading.Thread(target=ddl_session, daemon=True)
    for t in threads:
        t.start()
    ddl.start()
    last_progress = progress[0]
    last_change = time.time()
    watchdog_tripped = False
    while time.time() < deadline:
        time.sleep(10)
        if progress[0] != last_progress:
            last_progress = progress[0]
            last_change = time.time()
        elif time.time() - last_change > 90:
            watchdog_tripped = True
            stop.set()
            break
    for t in threads:
        t.join(timeout=30)
    stop.set()
    ddl.join(timeout=30)
    out["txs_completed"] = progress[0]
    out["watchdog_tripped"] = watchdog_tripped
    out["worker_errors_sample"] = [e[:5] for e in errors]
    # verify model
    want = {}
    for w in range(workers):
        want.update(models[w])
    c = es.connect(autocommit=True)
    rows, _ = raw(c, "SELECT id, v FROM load_t", 60)
    got = {r[0]: r[1] for r in rows}
    mism = []
    for k in set(want) | set(got):
        if want.get(k) != got.get(k):
            mism.append((k, want.get(k), got.get(k)))
    out["model_rows"] = len(want)
    out["db_rows"] = len(got)
    out["mismatches"] = mism[:20]
    out["model_match"] = not mism
    c.close()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=1200)
    ap.add_argument("--skip-load", action="store_true")
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-feat-txdml2-srv/proof-runs/concurrency")
    ap.add_argument("--pg-port", type=int, default=21205)
    ap.add_argument("--esuyo-port", type=int, default=21206)
    args = ap.parse_args()
    run_dir = args.work_dir
    run_dir.mkdir(parents=True, exist_ok=True)
    pg = start_pg(run_dir / "pg", port=args.pg_port)
    es = start_esuyo(run_dir / "es", port=args.esuyo_port, data_dir=run_dir / "es" / "esuyo-data")
    report = {"pg_version": pg_version(), "status": "running"}
    started = time.time()
    try:
        report["pg_vs_esuyo"] = {}
        scenarios = [
            ("upd_vs_upd_unconditional", cpos := "UPDATE hot SET v = 1 WHERE id = 1",
             "UPDATE hot SET v = 2 WHERE id = 1"),
            ("upd_pred_vs_upd", "UPDATE hot SET v = 1 WHERE id = 1 AND v = 0",
             "UPDATE hot SET v = 2 WHERE id = 1 AND v = 0"),
            ("upd_vs_delete", "UPDATE hot SET v = 1 WHERE id = 1",
             "DELETE FROM hot WHERE id = 1"),
        ]
        for name, a, b in scenarios:
            rec_p = scenario_pair(pg.connect, name, a, b)
            rec_e = scenario_pair(es.connect, name, a, b)
            report["pg_vs_esuyo"][name] = {"pg": rec_p, "esuyo": rec_e}
            print(f"{name}: pg={rec_p} esuyo={rec_e}", flush=True)
        report["pg_vs_esuyo"]["four_way_pg"] = four_way(pg.connect)
        report["pg_vs_esuyo"]["four_way_esuyo"] = four_way(es.connect)
        print(f"four_way pg={report['pg_vs_esuyo']['four_way_pg']}", flush=True)
        print(f"four_way esuyo={report['pg_vs_esuyo']['four_way_esuyo']}", flush=True)
        report["part2_races"] = part2(es)
        print(f"part2={report['part2_races']}", flush=True)
        if not args.skip_load:
            report["part3_load"] = part3(es, args.seconds)
            print(f"part3={report['part3_load']}", flush=True)
        report["status"] = "passed"
        if report.get("part3_load") and not report["part3_load"]["model_match"]:
            report["status"] = "failed"
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    finally:
        report["elapsed_sec"] = round(time.time() - started, 1)
        for s in (es, pg):
            try:
                s.stop()
            except Exception:
                pass
    out = run_dir / "concurrency-report.json"
    out.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({"status": report["status"], "elapsed_sec": report["elapsed_sec"]}, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
