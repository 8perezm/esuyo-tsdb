#!/usr/bin/env python3
"""Crash safety: kill -9 at N random points of CREATE / REFRESH / DROP /
ALTER-RENAME matview DDL (including the staging rename).  After restart the
matview must be consistent or cleanly absent; no orphan dirs and no staging
names visible in pg_class / information_schema.
"""
import argparse, json, os, pathlib, random, shutil, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "review_matviews"))
from lib import Server, free_port  # noqa: E402

ROOT = pathlib.Path(os.environ.get("MV_ROOT", str(pathlib.Path(__file__).resolve().parent.parent.parent)))
WORK = ROOT / "work"
WORK.mkdir(parents=True, exist_ok=True)
BIN = os.environ.get("ESUYO_BIN", str(ROOT / "target" / "debug" / "esuyo-server"))


def try_sql(c, sql):
    try:
        with c.cursor() as cur:
            cur.execute(sql)
            r = cur.fetchall() if cur.description else None
        return True, r
    except Exception as e:
        try:
            c.rollback()
        except Exception:
            pass
        return False, e


def run_one(i, rnd):
    name = "cr_%03d" % i
    srv = Server(name, port=free_port(), data_dir=str(WORK / name), fresh=True, bin=BIN)
    findings = []
    try:
        c = srv.conn()
        try_sql(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        # Enough source data that CREATE/REFRESH takes measurable time.
        rows = ",".join("('2026-12-11 %02d:%02d:00','S%d',%d)" % (j % 24, j % 60, j % 7, j)
                        for j in range(400))
        try_sql(c, "INSERT INTO t (ts,sym,qty) VALUES " + rows)
        ddl_kind = rnd.choice(["create", "refresh", "drop", "rename"])
        if ddl_kind != "create":
            ok, e = try_sql(c, "CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
            if not ok:
                return dict(i=i, kind=ddl_kind, error="setup-create: " + str(e))
        ddl = {
            "create": "CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym",
            "refresh": "REFRESH MATERIALIZED VIEW mv",
            "drop": "DROP MATERIALIZED VIEW mv",
            "rename": "ALTER MATERIALIZED VIEW mv RENAME TO mv2",
        }[ddl_kind]
        th = threading.Thread(target=lambda: try_sql(srv.conn(), ddl), daemon=True)
        th.start()
        time.sleep(rnd.uniform(0.001, 0.06))
        srv.kill9()
        th.join(timeout=5)

        srv.start()
        c = srv.conn()
        # Staging names must be invisible in catalogs.
        for sql in ["SELECT relname FROM pg_class WHERE relname LIKE '%mvstage%'",
                    "SELECT table_name FROM information_schema.tables WHERE table_name LIKE '%mvstage%'"]:
            ok, r = try_sql(c, sql)
            if ok and r:
                findings.append("staging-visible: %s -> %s" % (sql, r))
        # A live matview's physical storage is itself named __mvstage_src_*.
        # Only dirs not referenced by any .matviews meta record are orphans.
        live_phys = set()
        meta_dir = srv.dir / ".matviews"
        if meta_dir.exists():
            for mp in meta_dir.glob("*.meta"):
                for line in mp.read_text(errors="replace").splitlines():
                    if line.startswith("physical="):
                        live_phys.add(line.split("=", 1)[1].strip())
        orphans = []
        for p in srv.dir.rglob("*__mvstage*"):
            if p.is_dir() and p.name not in live_phys:
                orphans.append(str(p.relative_to(srv.dir)))
        if orphans:
            findings.append("orphan-dirs: %s" % orphans[:6])
        # Matview must be either absent or consistent (content = defining query).
        ok, r = try_sql(c, "SELECT matviewname FROM pg_matviews WHERE matviewname IN ('mv','mv2')")
        names = [x[0] for x in (r or [])] if ok else []
        if names:
            name = names[0]
            for attempt in range(4):
                ok, rows = try_sql(c, "SELECT sym, s FROM %s" % name)
                if ok:
                    ok2, live = try_sql(c, "SELECT sym, SUM(qty) AS s FROM t GROUP BY sym")
                    if ok2 and sorted(map(str, rows or [])) != sorted(map(str, live or [])):
                        findings.append("inconsistent-content: mv=%s live=%s" % (str(rows)[:200], str(live)[:200]))
                    break
                if "stale handle" not in str(rows):
                    findings.append("read-error: " + str(rows)[:200]); break
                srv.kill9(); srv.start(); c = srv.conn()
        return dict(i=i, kind=ddl_kind, findings=findings)
    finally:
        srv.stop()
        shutil.rmtree(srv.dir, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=300)
    ap.add_argument("--seed", type=int, default=20261216)
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    out = ROOT / "crash.jsonl"
    counts = {}
    with out.open("a") as f:
        for i in range(a.n):
            rec = run_one(i, rnd)
            f.write(json.dumps(rec, default=str) + "\n"); f.flush()
            k = rec["kind"]
            counts.setdefault(k, dict(total=0, bad=0))
            counts[k]["total"] += 1
            if rec.get("findings") or rec.get("error"):
                counts[k]["bad"] += 1
            if (i + 1) % 50 == 0:
                print("progress", i + 1, counts, flush=True)
    print("FINAL", counts, flush=True)
    (ROOT / "crash.done").write_text(json.dumps(counts))


if __name__ == "__main__":
    main()
