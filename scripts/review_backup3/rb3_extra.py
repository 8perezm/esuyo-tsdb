#!/usr/bin/env python3
"""Round-3 independent supplementary checks for online backup.

Run on the Linux laptop against the branch's release binary:
  PYTHONPATH=$HOME/bench/pyclient ESUYO_BIN=.../release/esuyo-server \
  RB_ROOT=$HOME/bench/wt-review-backup3/run RB_PORT0=20150 \
  python3 rb3_extra.py

Every case prints: RESULT rb3 <case> PASS|FAIL|INFO <detail>
"""
import os, sys, shutil, signal, subprocess, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "review_backup"))
from rb import (  # noqa: E402
    BIN, ROOT, Server, CREATE_T, sql1, dump_table, ins_t,
    cli_verify, cli_restore, run_cli, start_restored, crc_collide, crc32c,
)

BASE = os.path.join(ROOT, "rb3")
os.makedirs(BASE, exist_ok=True)
N = 0


def report(case, status, detail=""):
    print(f"RESULT rb3 {case} {status} {detail}".rstrip(), flush=True)


def fresh(name):
    d = os.path.join(BASE, name)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    return d


def copy_bk(src, name):
    d = os.path.join(BASE, name)
    shutil.rmtree(d, ignore_errors=True)
    shutil.copytree(src, d)
    return d


def manifest_lines(bk):
    return open(os.path.join(bk, ".esuyo-backup-manifest")).read().splitlines()


def write_manifest(bk, lines):
    with open(os.path.join(bk, ".esuyo-backup-manifest"), "w") as f:
        f.write("\n".join(lines) + "\n")


def check_restore(bk, tag, expect_refuse=True):
    tgt = os.path.join(BASE, "rest-" + tag)
    shutil.rmtree(tgt, ignore_errors=True)
    ok, out = cli_restore(bk, tgt)
    exists = os.path.isdir(tgt)
    good = (not ok and not exists) if expect_refuse else (ok and exists)
    report("restore-" + tag, "PASS" if good else "FAIL",
           f"ok={ok} target_exists={exists} out={out[:160]!r}")
    if exists and expect_refuse:
        shutil.rmtree(tgt, ignore_errors=True)
    return ok, out


def make_basic():
    d = fresh("basic")
    srv = Server("rb3-basic", data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    for s in [CREATE_T,
              "INSERT INTO t (ts,sym,px,qty) VALUES " +
              ", ".join(f"('2026-12-11 10:00:00','S{v%7}',{float(v)},{v})" for v in range(200)),
              "SEAL TABLE t"]:
        cur.execute(s)
    expected = sorted(r[0] for r in sql1(cur, "SELECT qty FROM t"))
    bk = os.path.join(d, "bk")
    rows = sql1(cur, f"BACKUP TO '{bk}'")
    srv.stop()
    return bk, expected, rows[0][1]


def test_sha256_collision(bk, expected):
    """MED-2: CRC32C-preserving tamper must be caught by plain verify (SHA-256)."""
    lines = manifest_lines(bk)
    victim = mtime_ms = None
    for ln in lines:
        f = ln.split("\t")
        if len(f) >= 6 and f[0] == "file" and f[5].endswith("/qty") and int(f[2]) >= 64:
            victim, mtime_ms = f[5], int(f[3])
            break
    if victim is None:
        report("sha256-collision", "INFO", "no qty file >=64 bytes; cannot build CRC collision")
        return
    # Work on a COPY: the caller's base backup must stay pristine for other cases.
    bk = copy_bk(bk, "sha-collision-src")
    vp = os.path.join(bk, "data", victim)
    orig = open(vp, "rb").read()
    patched = crc_collide(orig)
    if crc32c(patched) != crc32c(orig) or patched == orig:
        report("sha256-collision", "FAIL", "could not construct CRC collision")
        return
    open(vp, "wb").write(patched)
    os.utime(vp, ns=(mtime_ms * 1_000_000, mtime_ms * 1_000_000))
    okp, outp = cli_verify(bk, deep=False)
    okd, outd = cli_verify(bk, deep=True)
    okr, outr = cli_restore(bk, os.path.join(BASE, "rest-collision"))
    good = (not okp) and (not okd) and (not okr)
    report("sha256-collision", "PASS" if good else "FAIL",
           f"plain_ok={okp} deep_ok={okd} restore_ok={okr} "
           f"plain={outp[:100]!r} deep={outd[:100]!r}")
    shutil.rmtree(os.path.join(BASE, "rest-collision"), ignore_errors=True)


def test_tamper_variants(bk):
    """Truncated / bit-flipped / deleted / reordered / wrong-version / no-manifest."""
    lines = manifest_lines(bk)
    victim = None
    for ln in lines:
        f = ln.split("\t")
        if len(f) >= 6 and f[0] == "file" and int(f[2]) >= 64:
            victim = f[5]
            break
    if victim is None:
        report("tamper-variants", "INFO", "no suitable victim file")
        return
    # bit flip (size preserved)
    d = copy_bk(bk, "tam-flip")
    vp = os.path.join(d, "data", victim)
    b = bytearray(open(vp, "rb").read()); b[len(b) // 2] ^= 0xFF
    open(vp, "wb").write(bytes(b))
    ok, out = cli_verify(d, deep=False)
    report("tamper-bitflip", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
    check_restore(d, "bitflip")
    # truncate
    d = copy_bk(bk, "tam-trunc")
    vp = os.path.join(d, "data", victim)
    open(vp, "wb").write(open(vp, "rb").read()[:16])
    ok, out = cli_verify(d, deep=False)
    report("tamper-truncate", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
    check_restore(d, "trunc")
    # delete a listed file
    d = copy_bk(bk, "tam-delete")
    os.remove(os.path.join(d, "data", victim))
    ok, out = cli_verify(d, deep=False)
    report("tamper-delete", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
    check_restore(d, "delete")
    # reordered manifest lines (file entries swapped)
    d = copy_bk(bk, "tam-reorder")
    ls = manifest_lines(d)
    idx = [i for i, l in enumerate(ls) if l.startswith("file\t")]
    if len(idx) >= 2:
        ls[idx[0]], ls[idx[1]] = ls[idx[1]], ls[idx[0]]
        write_manifest(d, ls)
        ok, out = cli_verify(d, deep=False)
        report("tamper-reorder", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
        check_restore(d, "reorder")
    else:
        report("tamper-reorder", "INFO", "fewer than 2 file entries")
    # manifest version bump down/up
    for ver in ("2", "4"):
        d = copy_bk(bk, "tam-ver" + ver)
        ls = ["esuyo-backup\t" + ver if l.startswith("esuyo-backup\t") else l for l in manifest_lines(d)]
        write_manifest(d, ls)
        ok, out = cli_verify(d, deep=False)
        report("tamper-version" + ver, "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
        check_restore(d, "ver" + ver)
    # no manifest
    d = copy_bk(bk, "tam-noman")
    os.remove(os.path.join(d, ".esuyo-backup-manifest"))
    ok, out = cli_verify(d, deep=False)
    report("tamper-no-manifest", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:120]!r}")
    check_restore(d, "noman")


def test_restore_nonempty(bk):
    tgt = os.path.join(BASE, "nonempty")
    shutil.rmtree(tgt, ignore_errors=True)
    os.makedirs(tgt)
    sentinel = os.path.join(tgt, "keep.txt")
    open(sentinel, "w").write("keep")
    ok, out = cli_restore(bk, tgt)
    intact = os.path.isfile(sentinel) and open(sentinel).read() == "keep"
    report("restore-over-nonempty", "PASS" if (not ok and intact) else "FAIL",
           f"ok={ok} sentinel_intact={intact} out={out[:130]!r}")


def test_hostile_paths(bk):
    """A hostile backup with ../, absolute and symlink entries must be refused."""
    # absolute path entry in manifest
    d = copy_bk(bk, "hostile-abs")
    ls = manifest_lines(d)
    ls.append("file\t00000000\t1\t1\t" + "0" * 64 + "\t/etc/passwd-escape-marker")
    write_manifest(d, ls)
    ok, out = cli_verify(d, deep=False)
    report("hostile-abs-path", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:130]!r}")
    # ../ traversal entry
    d = copy_bk(bk, "hostile-dotdot")
    ls = manifest_lines(d)
    ls.append("file\t00000000\t1\t1\t" + "0" * 64 + "\t../../escaped-marker")
    write_manifest(d, ls)
    ok, out = cli_verify(d, deep=False)
    report("hostile-dotdot-path", "PASS" if not ok else "FAIL", f"verify_ok={ok} {out[:130]!r}")
    # symlink inside backup data pointing outside
    d = copy_bk(bk, "hostile-symlink")
    os.symlink("/etc", os.path.join(d, "data", "escape-link"))
    ok, out = cli_verify(d, deep=False)
    report("hostile-symlink", "INFO", f"verify_ok={ok} {out[:130]!r}")


def test_crash_recovery_backup():
    d = fresh("crash")
    srv = Server("rb3-crash", data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    cur.execute(CREATE_T)
    vals = ",".join(f"('2026-12-11 10:00:00','A',{float(v)},{v})" for v in range(500))
    cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES " + vals)
    srv.stop(sig=signal.SIGKILL)
    time.sleep(0.5)
    srv2 = Server("rb3-crash-r", data_dir=os.path.join(d, "data")).start()
    cur2 = srv2.conn().cursor()
    try:
        before = sorted(r[0] for r in sql1(cur2, "SELECT qty FROM t"))
    except Exception as e:
        report("crash-recovery-backup", "FAIL", f"restart query failed: {e}")
        srv2.stop(); return
    bk = os.path.join(d, "bk")
    sql1(cur2, f"BACKUP TO '{bk}'")
    srv2.stop()
    ok, out = cli_verify(bk, deep=True)
    tgt = os.path.join(d, "rest")
    okr, outr = cli_restore(bk, tgt)
    if okr:
        rs = start_restored("rb3-crash-rest", tgt)
        got = sorted(r[0] for r in sql1(rs.conn().cursor(), "SELECT qty FROM t"))
        rs.stop()
    else:
        got = None
    good = ok and okr and got == before
    report("crash-recovery-backup", "PASS" if good else "FAIL",
           f"deep_verify={ok} restore={okr} rows_before={len(before)} rows_restored={len(got) if got else None}")


def test_three_year_partitions():
    d = fresh("part3y")
    srv = Server("rb3-part3y", data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    cur.execute(CREATE_T)
    import datetime
    day = datetime.date(2023, 1, 1)
    rows = []
    q = 1
    while day <= datetime.date(2025, 12, 31):
        rows.append(f"('{day.isoformat()} 10:00:00','S{q%7}',{float(q)},{q})")
        q += 1
        day += datetime.timedelta(days=1)
    # insert in chunks
    for i in range(0, len(rows), 100):
        cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES " + ",".join(rows[i:i + 100]))
    before = sorted(r[0] for r in sql1(cur, "SELECT qty FROM t"))
    bk = os.path.join(d, "bk")
    t0 = time.time()
    sql1(cur, f"BACKUP TO '{bk}'")
    dur = time.time() - t0
    srv.stop()
    ok, out = cli_verify(bk, deep=True)
    tgt = os.path.join(d, "rest")
    okr, outr = cli_restore(bk, tgt)
    if okr:
        rs = start_restored("rb3-part-rest", tgt)
        got = sorted(r[0] for r in sql1(rs.conn().cursor(), "SELECT qty FROM t"))
        rs.stop()
    else:
        got = None
    good = ok and okr and got == before
    report("three-year-partitions", "PASS" if good else "FAIL",
           f"days={len(rows)} backup_s={dur:.2f} deep_verify={ok} restore={okr} "
           f"rows_before={len(before)} rows_restored={len(got) if got else None}")


def test_clustered_overlay_tombstone():
    d = fresh("clusterov")
    srv = Server("rb3-clusterov", data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    cur.execute("CREATE TABLE ct (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
    cur.execute("INSERT INTO ct (ts,sym,px,qty) VALUES " +
                ",".join(f"('2026-12-11 10:00:00','S{v%5}',{float(v)},{v})" for v in range(200)))
    cur.execute("UPDATE ct SET px = qty WHERE qty % 2 = 0")   # UPDATE overlay
    cur.execute("DELETE FROM ct WHERE qty % 7 = 0")          # tombstones
    cur.execute("ALTER TABLE ct ADD COLUMN extra LONG DEFAULT 77")
    cur.execute("SEAL TABLE ct")
    cur.execute("INSERT INTO ct (ts,sym,px,qty) VALUES ('2026-12-12 10:00:00','S1',999.0,999)")
    before = sorted((r[0], r[1]) for r in sql1(cur, "SELECT qty, px FROM ct"))
    bk = os.path.join(d, "bk")
    try:
        sql1(cur, f"BACKUP TO '{bk}'")
        bok = True
    except Exception as e:
        bok = False; report("clustered-overlay-tombstone", "FAIL", f"backup error: {e}"); srv.stop(); return
    srv.stop()
    ok, out = cli_verify(bk, deep=True)
    tgt = os.path.join(d, "rest")
    okr, outr = cli_restore(bk, tgt)
    if okr:
        rs = start_restored("rb3-clov-rest", tgt)
        got = sorted((r[0], r[1]) for r in sql1(rs.conn().cursor(), "SELECT qty, px FROM ct"))
        rs.stop()
    else:
        got = None
    good = bok and ok and okr and got == before
    report("clustered-overlay-tombstone", "PASS" if good else "FAIL",
           f"backup={bok} deep_verify={ok} restore={okr} rows={len(before)}->{len(got) if got else None}")


def test_docs_cli():
    """Follow OPERATIONS.md commands literally: offline backup, restore, verify-data."""
    d = fresh("docs")
    srv = Server("rb3-docs", data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    cur.execute(CREATE_T)
    cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES ('2026-12-11 10:00:00','A',1.0,10)")
    srv.stop()
    data = os.path.join(d, "data")
    bk = os.path.join(d, "offline-bk")
    rc, out, _ = run_cli(["backup", data, bk], timeout=180)
    report("docs-offline-backup", "PASS" if rc == 0 else "FAIL", f"rc={rc} {out[:150]!r}")
    rest = os.path.join(d, "offline-rest")
    rc2, out2, _ = run_cli(["restore", bk, rest], timeout=180)
    report("docs-offline-restore", "PASS" if rc2 == 0 else "FAIL", f"rc={rc2} {out2[:150]!r}")
    rc3, out3, _ = run_cli(["--help"], timeout=30)
    have_vd = "verify-data" in out3
    report("docs-verify-data-subcommand", "INFO" if have_vd else "INFO",
           f"present={have_vd} help={out3[:240]!r}")
    if have_vd:
        rc4, out4, _ = run_cli(["verify-data", rest], timeout=180)
        report("docs-verify-data", "PASS" if rc4 == 0 else "FAIL", f"rc={rc4} {out4[:150]!r}")


def test_backup_size():
    bk, _expected, _seq = make_basic()
    src = os.path.join(BASE, "basic", "data")

    def sz(p):
        t = 0
        for r, ds, fs in os.walk(p):
            for f in fs:
                t += os.path.getsize(os.path.join(r, f))
        return t
    sd, bd = sz(src), sz(bk)
    report("backup-size", "INFO", f"source_bytes={sd} backup_bytes={bd} ratio={bd/sd:.2f}")


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    bk = expected = seq = None
    if which in ("all", "basic"):
        bk, expected, seq = make_basic()
        report("baseline", "INFO", f"wal_seq={seq} rows={len(expected)} backup={bk}")
    if which in ("all", "sha"):
        test_sha256_collision(bk, expected)
    if which in ("all", "tamper"):
        test_tamper_variants(bk)
    if which in ("all", "nonempty"):
        test_restore_nonempty(bk)
    if which in ("all", "hostile"):
        test_hostile_paths(bk)
    if which in ("all", "crash"):
        test_crash_recovery_backup()
    if which in ("all", "part"):
        test_three_year_partitions()
    if which in ("all", "clustered"):
        test_clustered_overlay_tombstone()
    if which in ("all", "docs"):
        test_docs_cli()
    if which in ("all", "size"):
        test_backup_size()
