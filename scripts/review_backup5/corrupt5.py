#!/usr/bin/env python3
"""Round-5 HIGH A matrix: missing / zero / truncated column files in
sealed, keyed, open, var-width and empty partitions, online + offline.

Every refusal must name the file, leave no destination, and keep the
server alive. Healthy trees (including empty partitions and sidecar
siblings) must never be refused. Run with the branch release binary:
  ESUYO_BIN=... RB_PORT0=21100 RB_ROOT=/dev/shm/review-backup5-run/corrupt \
  PYTHONPATH=$HOME/bench/pyclient python3 corrupt5.py
"""
import json
import os
import shutil
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, cli_restore, cli_verify, run_cli, report, sql_backup  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/corrupt")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT

HEADER = "# esuyo-checksums v1"


def build_pristine():
    """Tree with sealed clustered, keyed, open, var-numeric and empty tables."""
    data = os.path.join(ROOT, "pristine")
    shutil.rmtree(data, ignore_errors=True)
    os.makedirs(data, exist_ok=True)
    s = Server("corrupt5-build", data_dir=data).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(30):
            rb.ins_t(cur, i)
        cur.execute("UPDATE t SET qty = qty + 1000 WHERE sym = 'S1'")  # deletion files
        cur.execute("DELETE FROM t WHERE qty = 5")
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE p (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(20):
            cur.execute("INSERT INTO p VALUES (%s, %s, %s)", (i, f"A{i % 3}", i * 3))
        cur.execute("SEAL TABLE p")
        try:
            cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")
            for i in range(20):
                cur.execute("INSERT INTO k VALUES (%s, %s)", (i, i * 11))
            try:
                cur.execute("SEAL TABLE k")
            except Exception:
                pass
        except Exception as e:
            print("KEYED_SETUP_INFO", str(e)[:120], flush=True)
        try:
            cur.execute("CREATE TABLE vn (id LONG, n NUMERIC)")
            for i in range(12):
                cur.execute("INSERT INTO vn VALUES (%s, %s)", (i, i))
            try:
                cur.execute("SEAL TABLE vn")
            except Exception:
                pass
        except Exception as e:
            print("VAR_SETUP_INFO", str(e)[:120], flush=True)
        # Open (today's) partition and a never-written empty table.
        cur.execute("CREATE TABLE o (id LONG, v LONG)")
        for i in range(10):
            cur.execute("INSERT INTO o VALUES (%s, %s)", (i, i))
        cur.execute("CREATE TABLE empty_t (id LONG, v LONG)")
        c.close()
    finally:
        s.stop()
    return data


def schema_dirs(data):
    out = []
    for dp, _, fs in os.walk(data):
        if ".schema" in fs:
            try:
                txt = open(os.path.join(dp, ".schema"), errors="replace").read()
            except Exception:
                txt = ""
            out.append((dp, txt))
    return out


def storage_of(dp):
    """Resolve CURRENT -> generation dir (sealed), else the partition dir."""
    cur = os.path.join(dp, "CURRENT")
    if os.path.isfile(cur):
        try:
            gen = open(cur).read().strip()
            cand = os.path.join(dp, gen)
            if os.path.isdir(cand):
                return cand
        except Exception:
            pass
    return dp


def find_col(data, col, table_hint=None):
    """Return the on-disk file for `col` of a data-bearing partition."""
    cands = []
    for dp, txt in schema_dirs(data):
        if col not in txt:
            continue
        st = storage_of(dp)
        p = os.path.join(st, col)
        if os.path.isfile(p) and os.path.getsize(p) > 0:
            cands.append((dp, p))
    if not cands:
        return None
    if table_hint:
        for dp, p in cands:
            if table_hint in dp.replace("\\", "/"):
                return p
    return cands[0][1]


def copy_tree(src, dst):
    shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)


def mutate_delete(p):
    os.remove(p)
    return f"deleted {p}"


def mutate_zero(p):
    open(p, "wb").close()
    return f"zeroed {p}"


def mutate_short(p):
    b = open(p, "rb").read()
    open(p, "wb").write(b[: min(16, max(1, len(b) // 4))])
    return f"truncated {p}"


def mutate_flip(p):
    b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF
    open(p, "wb").write(bytes(b))
    return f"flipped {p}"


def mutate_symlink(p):
    orig = p + ".orig"
    os.rename(p, orig)
    os.symlink(os.path.basename(orig), p)
    return f"symlinked {p}"


def check_refusal(tag, name, call_ok, rc, out, dest, alive, desc, expect_token):
    """`call_ok` is True when the backup operation itself succeeded;
    for an expected refusal it must be False."""
    named = expect_token in out
    good = (not call_ok) and rc != 0 and named and not os.path.exists(dest) and alive
    report(tag, name, "PASS" if good else "FAIL",
           json.dumps({"rc": rc, "dest_exists": os.path.exists(dest),
                       "alive": alive, "named": named, "desc": desc,
                       "out": out[-420:]}, default=str))
    return good


def online_case(pristine, name, col, table_hint, mutate, expect_refusal=True):
    work = os.path.join(ROOT, "on-" + name)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    rb.ROOT = work
    s = Server("on5-" + name, data_dir=data).start()
    try:
        p = find_col(data, col, table_hint)
        if p is None:
            report("online", name, "INFO", f"target file {col}/{table_hint} not found")
            return
        desc = mutate(p)
        dest = os.path.join(work, "bk")
        ok, rows = sql_backup(s, dest)
        if expect_refusal:
            check_refusal("online", name, ok, 0 if ok else 1,
                          "" if ok else str(rows), dest, s.alive(), desc,
                          os.path.basename(p))
            if ok:  # it shipped: check verify/restore honestly show it
                vok, vout = cli_verify(dest)
                dok, dout = cli_verify(dest, deep=True)
                rok, rout = cli_restore(dest, os.path.join(work, "r"))
                report("online", name, "FAIL-SHIPPED",
                       json.dumps({"desc": desc, "verify_rc0": vok, "deep_rc0": dok,
                                   "restore_rc0": rok, "verify": vout[-200:],
                                   "deep": dout[-200:]}, default=str))
        else:
            good = ok and os.path.exists(dest)
            report("online", name, "PASS" if good else "FAIL",
                   json.dumps({"desc": desc, "rc": 0 if ok else 1,
                               "rows": str(rows)[:200]}, default=str))
    except Exception as e:
        report("online", name, "FAIL", repr(e))
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


def offline_case(pristine, name, col, table_hint, mutate, expect_refusal=True):
    work = os.path.join(ROOT, "off-" + name)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    try:
        p = find_col(data, col, table_hint)
        if p is None:
            report("offline", name, "INFO", f"target file {col}/{table_hint} not found")
            return
        desc = mutate(p)
        dest = os.path.join(work, "bk")
        rc, out, dur = run_cli(["backup", data, dest], timeout=180)
        if expect_refusal:
            check_refusal("offline", name, rc == 0, rc, out, dest, True, desc,
                          os.path.basename(p))
        else:
            good = rc == 0 and os.path.exists(dest)
            vok, vout = cli_verify(dest) if good else (False, "")
            report("offline", name, "PASS" if good and vok else "FAIL",
                   json.dumps({"rc": rc, "verify": vok, "desc": desc,
                               "out": out[-300:]}, default=str))
    except Exception as e:
        report("offline", name, "FAIL", repr(e))
    finally:
        shutil.rmtree(work, ignore_errors=True)


def allow_case(pristine):
    """SQL ALLOW CORRUPT: 6th result column marker and honest restore."""
    work = os.path.join(ROOT, "allow")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    rb.ROOT = work
    s = Server("allow5", data_dir=data).start()
    try:
        p = find_col(data, "qty", "1970.01.01/t")
        mutate_flip(p)
        dest = os.path.join(work, "bk")
        ok, rows = sql_backup(s, dest, suffix=" ALLOW CORRUPT")
        detail = {"shipped": ok and os.path.exists(dest), "rows": str(rows)[:500]}
        man = open(os.path.join(dest, ".esuyo-backup-manifest")).read() if detail["shipped"] else ""
        detail["manifest_marked"] = "source_corrupt\t" in man
        detail["sql_marked"] = "source_corrupt:" in str(rows)
        detail["sql_has_file"] = os.path.basename(p) in str(rows)
        if detail["shipped"]:
            vok, vout = cli_verify(dest)
            dok, dout = cli_verify(dest, deep=True)
            rstrict, rstrictout = cli_restore(dest, os.path.join(work, "r-strict"))
            rall, rallout = cli_restore(dest, os.path.join(work, "r-allow"),
                                        extra=["--allow-corrupt"])
            d_rc, d_out, _ = run_cli(["verify-data", os.path.join(work, "r-allow")], timeout=180)
            detail.update(verify_rc0=vok, verify_marks="VERIFY-SOURCE-CORRUPT" in vout,
                          deep_rc0=dok, restore_strict_rc0=rstrict,
                          strict_untouched=not os.path.exists(os.path.join(work, "r-strict")),
                          restore_allow_rc0=rall, verifydata_rc=d_rc,
                          verifydata_names=os.path.basename(p) in d_out)
        good = (detail["shipped"] and detail["manifest_marked"] and detail["sql_marked"]
                and detail["sql_has_file"] and not detail.get("verify_rc0")
                and detail.get("verify_marks") and not detail.get("deep_rc0")
                and not detail.get("restore_strict_rc0") and detail.get("strict_untouched")
                and detail.get("restore_allow_rc0") and detail.get("verifydata_rc") != 0)
        report("allow", "sql-allow-corrupt", "PASS" if good else "FAIL",
               json.dumps(detail, default=str))
    except Exception as e:
        report("allow", "sql-allow-corrupt", "FAIL", repr(e))
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


def syntax_case(pristine):
    work = os.path.join(ROOT, "syntax")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    rb.ROOT = work
    s = Server("syntax5", data_dir=data).start()
    try:
        dest = os.path.join(work, "bk")
        for suffix, name, want_ok in [(" ALLOW", "allow-alone", False),
                                      (" ALLOW BLAH", "allow-blah", False),
                                      (" ALLOW CORRUPT", "allow-corrupt-healthy", True)]:
            ok, rows = sql_backup(s, dest, suffix=suffix)
            report("syntax", name, "PASS" if ok == want_ok else "FAIL",
                   f"ok={ok} rows={str(rows)[:180]} dest={os.path.exists(dest)}")
            shutil.rmtree(dest, ignore_errors=True)
    except Exception as e:
        report("syntax", "case", "FAIL", repr(e))
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


def healthy_case(pristine):
    """No false refusals on a healthy tree (incl. empty partitions)."""
    for mode in ("online", "offline"):
        work = os.path.join(ROOT, "healthy-" + mode)
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        data = os.path.join(work, "data")
        copy_tree(pristine, data)
        s = None
        try:
            dest = os.path.join(work, "bk")
            if mode == "online":
                rb.ROOT = work
                s = Server("healthy5", data_dir=data).start()
                ok, rows = sql_backup(s, dest)
            else:
                rc, out, _ = run_cli(["backup", data, dest], timeout=180)
                ok, rows = rc == 0, out
            good = bool(ok) and os.path.exists(dest)
            vok, vout = cli_verify(dest) if good else (False, "")
            dok, dout = cli_verify(dest, deep=True) if good else (False, "")
            report("healthy", mode, "PASS" if good and vok and dok else "FAIL",
                   json.dumps({"ok": ok, "verify": vok, "deep": dok,
                               "rows": str(rows)[:200], "vout": vout[-200:]}, default=str))
        except Exception as e:
            report("healthy", mode, "FAIL", repr(e))
        finally:
            if s:
                try:
                    s.stop()
                except Exception:
                    pass
            shutil.rmtree(work, ignore_errors=True)


def cli_error_case(pristine):
    """CLI must show sqlstate/message not just 'db error' (MED-1)."""
    work = os.path.join(ROOT, "cli-error")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    rb.ROOT = work
    s = Server("clierr5", data_dir=data).start()
    try:
        p = find_col(data, "qty", "1970.01.01/t")
        mutate_flip(p)
        dest = os.path.join(work, "bk")
        rc, out, _ = run_cli(["backup", "--online", dest, "--addr",
                              f"127.0.0.1:{s.port}", "--user", "esuyo"], timeout=180)
        good = rc != 0 and "sqlstate" in out and "db error" not in out
        report("cli", "error-detail", "PASS" if good else "FAIL",
               f"rc={rc} out={out[-600:]}")
    except Exception as e:
        report("cli", "error-detail", "FAIL", repr(e))
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


def main():
    t0 = time.time()
    pristine = build_pristine()
    n_schema = len(schema_dirs(pristine))
    report("setup", "pristine-tree", "INFO",
           f"schema_dirs={n_schema} time={time.time()-t0:.1f}s")
    specs = [
        ("sealed-delete", "qty", "1970.01.01/t", mutate_delete),
        ("sealed-zero", "qty", "1970.01.01/t", mutate_zero),
        ("sealed-short", "qty", "1970.01.01/t", mutate_short),
        ("keyed-delete", "v", "/k", mutate_delete),
        ("keyed-zero", "v", "/k", mutate_zero),
        ("open-delete", "v", "/1970.01.01/o/", mutate_delete),
        ("open-zero", "v", "/1970.01.01/o/", mutate_zero),
        ("varoffsets-delete", "n", "/vn", mutate_delete),
        ("varoffsets-zero", "n", "/vn", mutate_zero),
        ("delpart-delete", "sym", "1970.01.01/t", mutate_delete),
    ]
    for name, col, hint, mut in specs:
        online_case(pristine, name, col, hint, mut)
        offline_case(pristine, name, col, hint, mut)
    healthy_case(pristine)
    allow_case(pristine)
    syntax_case(pristine)
    cli_error_case(pristine)
    # symlink refusal online and offline
    online_case(pristine, "symlink", "qty", "1970.01.01/t", mutate_symlink)
    offline_case(pristine, "symlink", "qty", "1970.01.01/t", mutate_symlink)
    print(f"CORRUPT5-DONE dur={time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
