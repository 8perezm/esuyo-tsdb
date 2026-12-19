#!/usr/bin/env python3
"""Focused online corrupt-source probes: exact wire error text, CLI output,
missing column file behaviour, sidecar creation on open partitions, depth
of detection for stale sidecars."""
import os, sys, time, shutil, json

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb4_util as U
from rb4_util import rb, Server, run_cli, cli_restore, cli_verify, sql1, report

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/probe")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = os.path.join(ROOT, "srv")
os.makedirs(rb.ROOT, exist_ok=True)


def build(tmp):
    data = os.path.join(tmp, "base-data")
    s = Server("probe-build", data_dir=data).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE t (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(20):
            cur.execute("INSERT INTO t VALUES (%s, %s, %s)", (i, f"S{i%4}", i * 3))
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")
        for i in range(10):
            cur.execute("INSERT INTO k VALUES (%s, %s)", (i, i * 7))
        cur.execute("CREATE TABLE o (id LONG, v LONG)")
        for i in range(10):
            cur.execute("INSERT INTO o VALUES (%s, %s)", (i, i))
        c.close()
    finally:
        s.stop()
    return data


def find_col(root, prefer_table, prefer_col):
    for dp, _, fs in os.walk(root):
        parts = dp.replace("\\", "/").split("/")
        if prefer_table in parts and ".checksums" in fs:
            if prefer_col in fs:
                p = os.path.join(dp, prefer_col)
                if os.path.getsize(p) > 0:
                    return dp, p
    return None, None


def run_sql_backup(srv, dest):
    try:
        c = srv.conn(); cur = c.cursor()
        rows = sql1(cur, f"BACKUP TO '{dest}'")
        c.close()
        return True, str(rows)
    except Exception as e:
        return False, f"sqlstate={getattr(e,'sqlstate',None)} msg={str(e)}"


def online_cli(srv, dest):
    rc, out, _ = run_cli(["backup", "--online", dest, "--addr", f"127.0.0.1:{srv.port}",
                          "--user", "esuyo"], timeout=120)
    return rc, out


def main():
    base = build(ROOT)
    # Show what the tree looks like after a server starts on a copy.
    work = os.path.join(ROOT, "layout"); shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data"); shutil.copytree(base, data)
    rb.ROOT = work
    s = Server("layout", data_dir=data).start()
    time.sleep(0.3)
    sidecars = []
    for dp, _, fs in os.walk(data):
        if ".checksums" in fs:
            sidecars.append(os.path.relpath(dp, data))
    report("probe", "layout-sidecars-after-start", "INFO", f"sidecars={sorted(sidecars)}")
    # delete-column on raw keyed table k
    kd, kp = find_col(data, "k", "id")
    if not kp:
        report("probe", "delete-column-no-file", "INFO", "no k/id")
    else:
        os.remove(kp)
        dest = os.path.join(work, "bk-del")
        ok, msg = run_sql_backup(s, dest)
        log = s.read_log()
        check = [ln for ln in log.splitlines() if "online backup source check" in ln][-1:]
        detail = {"sql_ok": ok, "msg": msg[:250], "dest": os.path.exists(dest), "log": check}
        if ok:
            vok, vout = cli_verify(dest, deep=False)
            dok, dout = cli_verify(dest, deep=True)
            detail.update({"verify": vok, "verify_out": vout[:120],
                           "deep": dok, "deep_out": dout[:140]})
            rd = os.path.join(work, "restored")
            rok, rout = cli_restore(dest, rd)
            detail["restore"] = rok
            if rok:
                vid_rc, vid_out, _ = run_cli(["verify-data", rd], timeout=120)
                detail["verifydata_rc"] = vid_rc
                detail["verifydata_out"] = vid_out[:200]
                try:
                    rs = Server("restored-open", data_dir=rd).start()
                    try:
                        c = rs.conn(); cur = c.cursor()
                        try:
                            rows = sql1(cur, "SELECT * FROM k ORDER BY id")
                            detail["k_rows"] = str(rows)[:120]
                        except Exception as e:
                            detail["k_query_err"] = str(e)[:160]
                        try:
                            r2 = sql1(cur, "SELECT count(*) FROM t")
                            detail["t_count"] = r2
                        except Exception as e:
                            detail["t_query_err"] = str(e)[:120]
                    finally:
                        rs.stop()
                except Exception as e:
                    detail["restored_open_err"] = str(e)[:180]
        report("probe", "delete-column-raw-keyed", "INFO", json.dumps(detail, default=str)[:1300])
    s.stop()

    # Fresh copy per corruption kind: exact error text via SQL vs CLI
    kinds = {}
    def mk(name, fn):
        w = os.path.join(ROOT, "k-" + name); shutil.rmtree(w, ignore_errors=True)
        os.makedirs(w)
        d = os.path.join(w, "data"); shutil.copytree(base, d)
        rb.ROOT = w
        sv = Server("k-" + name, data_dir=d).start()
        try:
            fn(d, sv, w)
        finally:
            try: sv.stop()
            except Exception: pass
    def flip(d, sv, w):
        sd, p = find_col(d, "t", "v") or find_col(d, "t", "qty")
        if not p:
            report("probe", "flip-nofile", "INFO", "no sealed t col"); return
        b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF; open(p, "wb").write(b)
        dest = os.path.join(w, "bk")
        ok, msg = run_sql_backup(sv, dest)
        detail = {"file": os.path.relpath(p, d), "sql_ok": ok, "msg": msg[:400]}
        if not ok:
            rc, out = online_cli(sv, os.path.join(w, "bk-cli"))
            detail["cli_rc"] = rc; detail["cli_out"] = out[:250]
        report("probe", "online-flip-wire-vs-cli", "INFO", json.dumps(detail)[:900])
    mk("flip", flip)
    # delete sealed t.v while live
    def delseal(d, sv, w):
        sd, p = find_col(d, "t", "v")
        if not p:
            report("probe", "delete-sealed-nofile", "INFO", "no sealed t v"); return
        os.remove(p)
        dest = os.path.join(w, "bk")
        ok, msg = run_sql_backup(sv, dest)
        log = sv.read_log()
        check = [ln for ln in log.splitlines() if "online backup source check" in ln][-1:]
        detail = {"file": os.path.relpath(p, d), "sql_ok": ok, "msg": msg[:250],
                  "dest_exists": os.path.exists(dest), "log": check}
        if ok:
            vok, vout = cli_verify(dest, deep=False)
            dok, dout = cli_verify(dest, deep=True)
            detail.update({"verify": vok, "deep": dok, "deep_out": dout[:150]})
            rd = os.path.join(w, "rest")
            rok, rout = cli_restore(dest, rd)
            detail["restore"] = rok
            if rok:
                vid_rc, vid_out, _ = run_cli(["verify-data", rd], timeout=120)
                detail["verifydata_rc"] = vid_rc
                detail["verifydata_out"] = vid_out[:200]
                try:
                    rs = Server("rest-t", data_dir=rd).start()
                    try:
                        rows = sql1(rs.conn().cursor(), "SELECT count(*) FROM t")
                        detail["t_count"] = rows
                    except Exception as e:
                        detail["t_err"] = str(e)[:150]
                    finally:
                        rs.stop()
                except Exception as e:
                    detail["open_err"] = str(e)[:150]
        report("probe", "delete-sealed-column-online", "INFO", json.dumps(detail, default=str)[:1300])
    mk("delseal", delseal)
    # stale-sidecar tail on raw keyed k: sidecar from startup exists; make it
    # record half prefix, corrupt rest, run online backup and inspect
    def stale(d, sv, w):
        sd, p = find_col(d, "k", "v")
        sc = os.path.join(sd, ".checksums")
        if not (p and os.path.isfile(sc)):
            report("probe", "stale-tail", "INFO", f"missing {p} {sc}"); return
        # rewrite sidecar to record half of id & v, then corrupt tails
        entries = []
        for nm in ("id", "v"):
            fp = os.path.join(sd, nm)
            if os.path.isfile(fp):
                b = open(fp, "rb").read(); half = len(b) // 2
                entries.append((nm, half, rb.crc32c(b[:half])))
        body = "# esuyo-checksums v1\n" + "".join(f"{n} {l} {c:08x}\n" for n, l, c in entries)
        body += f"#end {rb.crc32c(body.encode()):08x}\n"
        open(sc, "w").write(body)
        for nm in ("id", "v"):
            fp = os.path.join(sd, nm)
            b = bytearray(open(fp, "rb").read()); half = len(b) // 2
            for i in range(half, len(b)): b[i] ^= 0xAA
            open(fp, "wb").write(b)
        dest = os.path.join(w, "bk")
        ok, msg = run_sql_backup(sv, dest)
        log = sv.read_log()
        check = [ln for ln in log.splitlines() if "online backup source check" in ln][-1:]
        detail = {"sql_ok": ok, "msg": msg[:200], "dest": os.path.exists(dest), "log": check}
        if ok:
            vok, _ = cli_verify(dest, deep=False)
            dok, dout = cli_verify(dest, deep=True)
            detail.update({"verify": vok, "deep": dok, "deep_out": dout[:100]})
        report("probe", "stale-sidecar-tail-online", "INFO", json.dumps(detail)[:900])
    mk("stale", stale)
    shutil.rmtree(ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
