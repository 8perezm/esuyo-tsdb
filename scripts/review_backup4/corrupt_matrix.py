#!/usr/bin/env python3
"""Adversarial corrupt-source detection: offline and online backups."""
import os, sys, time, shutil, json, glob, re

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb4_util as U
from rb4_util import rb, Server, run_cli, cli_restore, cli_verify, sql1, report

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/corrupt")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = os.path.join(ROOT, "srvdir")
os.makedirs(rb.ROOT, exist_ok=True)

HEADER = "# esuyo-checksums v1"


def crc(b):
    return rb.crc32c(b)


def parse_sidecar(text):
    body, trailer = text.rsplit("#end ", 1)
    entries = []
    for ln in body.splitlines():
        if not ln or ln.startswith("#"):
            continue
        n, l, c = ln.split()
        entries.append((n, int(l), int(c, 16)))
    return entries


def make_sidecar_text(entries):
    body = HEADER + "\n"
    for n, l, c in entries:
        body += f"{n} {l} {c:08x}\n"
    return body + f"#end {crc(body.encode()):08x}\n"


def all_sidecars(root):
    out = []
    for dirpath, _, files in os.walk(root):
        if ".checksums" in files:
            out.append(os.path.join(dirpath, ".checksums"))
    return sorted(out)


def choose_col(sidecar_path):
    """Pick a sidecar entry with non-trivial length; returns (storage_dir,
    name, recorded_len, crc, file_path) or None."""
    try:
        text = open(sidecar_path).read()
        entries = parse_sidecar(text)
    except Exception:
        return None
    sd = os.path.dirname(sidecar_path)
    best = None
    for n, l, c in entries:
        p = os.path.join(sd, n)
        if l > 0 and os.path.isfile(p):
            best = (sd, n, l, c, p)
            break
    return best


def find_schema_dirs_without_sidecar(root):
    out = []
    for dirpath, _, files in os.walk(root):
        if ".schema" in files and ".checksums" not in files:
            # raw partition (no CURRENT pointing elsewhere) with column files
            if "CURRENT" not in files:
                out.append(dirpath)
    return sorted(out)


def build_tree(tmp):
    """One server run builds sealed clustered (with UPDATE/DELETE),
    sealed keyed, sealed plain, open plain, sealed 2-col tables, then stops."""
    data = os.path.join(tmp, "data")
    os.makedirs(data, exist_ok=True)
    s = Server("corrupt-build", data_dir=data).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(30):
            rb.ins_t(cur, i)
        cur.execute("UPDATE t SET qty = qty + 1000 WHERE sym = 'S1'")
        cur.execute("DELETE FROM t WHERE qty = 5")
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE p (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(20):
            cur.execute("INSERT INTO p VALUES (%s, %s, %s)", (i, f"A{i % 3}", i * 3))
        cur.execute("SEAL TABLE p")
        cur.execute("CREATE TABLE two (a LONG, sym SYMBOL, b LONG) CLUSTER BY (sym)")
        for i in range(15):
            cur.execute("INSERT INTO two VALUES (%s, %s, %s)", (i, f"B{i % 2}", i * 2))
        cur.execute("SEAL TABLE two")
        try:
            cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")
            for i in range(20):
                cur.execute("INSERT INTO k VALUES (%s, %s)", (i, i * 11))
            try:
                cur.execute("SEAL TABLE k")
            except Exception as e:
                pass
        except Exception as e:
            pass
        cur.execute("CREATE TABLE o (id LONG, v LONG)")
        for i in range(10):
            cur.execute("INSERT INTO o VALUES (%s, %s)", (i, i))
        c.close()
    finally:
        s.stop()
    return data


def copy_tree(src, dst):
    if os.path.exists(dst):
        shutil.rmtree(dst)
    shutil.copytree(src, dst)


def classify_refusal(out, token=None):
    if token is None:
        return True
    return token in out


def run_offline_case(ph, name, pristine, mutate, mode, token=None, allow=False):
    """mode: 'refuse' | 'unverified' | 'allow' | 'observe'"""
    work = os.path.join(ROOT, f"off-{name}")
    if os.path.exists(work):
        shutil.rmtree(work)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    desc = mutate(data) or ""
    dest = os.path.join(work, "bk")
    args = ["backup", data, dest] + (["--allow-corrupt"] if allow else [])
    rc, out, dur = run_cli(args, timeout=120)
    detail = {"rc": rc, "out": out[:400], "desc": desc, "dest_exists": os.path.exists(dest)}
    status = "FAIL"
    if mode == "refuse":
        ok = rc != 0 and not os.path.exists(dest) and classify_refusal(out, token)
        status = "PASS" if ok else "FAIL"
    elif mode == "unverified":
        ok = rc == 0 and ("source_unverified_partitions=" in out)
        if ok:
            m = re.search(r"source_unverified_partitions=(\d+)", out)
            ok = bool(m and int(m.group(1)) >= 1)
        ok = ok and os.path.exists(dest)
        status = "PASS" if ok else "FAIL"
        if ok:
            vok, vout = cli_verify(dest, deep=False)
            ddeep, dout = cli_verify(dest, deep=True)
            detail["verify"] = vok
            detail["deep"] = ddeep
    elif mode == "allow":
        ok = rc == 0 and os.path.exists(dest)
        if ok:
            m = re.search(r"source_corrupt_files=(\d+)", out)
            detail["cli_marks"] = bool(m and int(m.group(1)) > 0)
            # stderr source_corrupt lines are merged into out by run_cli
            detail["cli_corrupt_lines"] = out.count("source_corrupt")
            man = open(os.path.join(dest, ".esuyo-backup-manifest")).read()
            detail["manifest_marked"] = ("source_corrupt\t" in man)
            vok, vout = cli_verify(dest, deep=False)
            vdeep, vdeepout = cli_verify(dest, deep=True)
            detail["verify_plain_rc"] = vok
            detail["verify_plain_marks"] = "VERIFY-SOURCE-CORRUPT" in vout
            detail["verify_deep_rc"] = vdeep
            rstrict, rout = cli_restore(dest, os.path.join(work, "r-strict"))
            detail["restore_strict_rc"] = rstrict
            detail["restore_strict_untouched"] = not os.path.exists(os.path.join(work, "r-strict"))
            rall, rallout = cli_restore(dest, os.path.join(work, "r-allow"),
                                        extra=["--allow-corrupt"])
            detail["restore_allow_rc"] = rall
            vd_rc, vd_out, _ = run_cli(["verify-data", os.path.join(work, "r-allow")], timeout=120)
            detail["verifydata_restored_rc"] = vd_rc
            detail["verifydata_names"] = (token in vd_out) if token else (vd_rc != 0)
            # "marked everywhere": offline CLI summary, manifest, verify, restore, verify-data
            ok = (detail["cli_marks"] and detail["manifest_marked"]
                  and (not vok) and detail["verify_plain_marks"]
                  and (not vdeep) and (not rstrict) and detail["restore_strict_untouched"]
                  and rall)
            # verify-data should also detect the restored corrupt source
            if vd_rc == 0:
                ok = False
        status = "PASS" if ok else "FAIL"
    elif mode == "observe":
        status = "INFO"
        if os.path.exists(dest):
            vok, vout = cli_verify(dest, deep=False)
            vroot = "."
            detail["verify_plain"] = (vok, vout[:120])
            vdeep, vdeepout = cli_verify(dest, deep=True)
            detail["verify_deep"] = (vdeep, vdeepout[:120])
    report(ph, name, status, json.dumps(detail, default=str)[:900])
    if os.path.exists(work):
        shutil.rmtree(work, ignore_errors=True)
    return status


def find_sealed_col(data, prefer="qty"):
    for sc in all_sidecars(data):
        c = choose_col(sc)
        if not c:
            continue
        sd, n, l, crc_v, p = c
        if prefer and n == prefer:
            return c
    for sc in all_sidecars(data):
        c = choose_col(sc)
        if c:
            return c
    return None


def mutate_flip(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF
    open(p, "wb").write(b)
    return f"{n} flip at 0 in {sd}"


def mutate_truncate(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    open(p, "wb").write(b"\0" * 16)
    return f"{n} truncated to 16 (recorded {l}) in {sd}"


def mutate_zero(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    b = bytearray(open(p, "rb").read())
    for i in range(min(len(b), 64)):
        b[i] = 0
    open(p, "wb").write(b)
    return f"{n} first 64 zeroed in {sd}"


def mutate_delete(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    os.remove(p)
    return f"{n} deleted from {sd}"


def mutate_hole(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    b = bytearray(open(p, "rb").read())
    start = max(0, min(len(b) - 8, l // 2))
    for i in range(start, min(len(b), start + 64)):
        b[i] = 0
    open(p, "wb").write(b)
    return f"{n} hole at {start} in {sd}"


def mutate_extend(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    with open(p, "ab") as f:
        f.write(b"\xAB" * 16)
    return f"{n} extended by 16 (recorded {l}) in {sd}"


def mutate_sidecar_garbage(data):
    sc = all_sidecars(data)[0]
    open(sc, "a").write("garbage-not-a-valid-line\n")
    return f"corrupt sidecar {sc}"


def mutate_open_sidecar_garbage(data):
    dirs = find_schema_dirs_without_sidecar(data)
    # pick the open table 'o' if present
    target = None
    for d in dirs:
        if "/o" in d.replace("\\", "/").split("/")[-1:] or d.rstrip().endswith("/o"):
            target = d; break
    if target is None:
        for d in dirs:
            cols = [x for x in os.listdir(d) if x in ("id", "v")]
            if len(cols) >= 2:
                target = d; break
    if target is None:
        target = dirs[0]
    open(os.path.join(target, ".checksums"), "w").write("# esuyo-checksums v1\nbogus\n")
    return f"garbage sidecar in open part {target}"


def mutate_delete_sidecar(data):
    sc = all_sidecars(data)[0]
    os.remove(sc)
    return f"deleted sidecar {sc}"


def mutate_open_flip(data):
    dirs = find_schema_dirs_without_sidecar(data)
    target = None
    for d in dirs:
        if d.rstrip("/").endswith("/o"):
            target = d; break
    if target is None:
        target = dirs[0]
    # pick a column file
    for nm in ("v", "id", "qty"):
        p = os.path.join(target, nm)
        if os.path.isfile(p) and os.path.getsize(p) > 0:
            b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF; open(p, "wb").write(b)
            return f"flip {nm} in open part {target} (no sidecar)"
    return f"no suitable open column in {target}"


def mutate_stale_tail(data):
    """Create a valid sidecar over the first half of an open partition's
    column file, then corrupt the tail beyond the recorded prefix."""
    dirs = find_schema_dirs_without_sidecar(data)
    target = next((d for d in dirs if d.rstrip("/").endswith("/o")), dirs[0])
    entries = []
    target_file = None
    for nm in sorted(os.listdir(target)):
        p = os.path.join(target, nm)
        if os.path.isfile(p) and nm in ("id", "v"):
            b = open(p, "rb").read()
            half = len(b) // 2
            entries.append((nm, half, crc(b[:half])))
            if nm == "v" and half > 0:
                target_file = (p, half)
    open(os.path.join(target, ".checksums"), "w").write(make_sidecar_text(entries))
    if target_file:
        p, half = target_file
        b = bytearray(open(p, "rb").read())
        for i in range(half, len(b)):
            b[i] ^= 0xAA
        open(p, "wb").write(b)
    # also bump sidecar mtime? irrelevant
    return "stale prefix sidecar; tail beyond recorded len corrupted in open part"


def mutate_stale_missing_entry(data):
    """Rewrite a sealed sidecar dropping one column entry (stale sidecar
    missing a schema column), then corrupt that column file."""
    sc = None; chosen = None
    for s in all_sidecars(data):
        text = open(s).read()
        ents = parse_sidecar(text)
        names = [e[0] for e in ents if e[1] > 0]
        if len(ents) >= 2 and len(names) >= 1:
            # find a table with multiple nonzero columns
            nz = [e for e in ents if e[1] > 0]
            if len(nz) >= 2:
                sc = s; chosen = ents; break
    if sc is None:
        return "no multi-column sidecar found"
    nz = [e for e in chosen if e[1] > 0]
    drop = nz[-1]
    keep = [e for e in chosen if e != drop]
    open(sc, "w").write(make_sidecar_text(keep))
    p = os.path.join(os.path.dirname(sc), drop[0])
    b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF
    open(p, "wb").write(b)
    return f"sidecar {sc} missing entry {drop[0]}; corrupt {p}"


def mutate_symlink(data):
    c = find_sealed_col(data)
    sd, n, l, cv, p = c
    orig = p + ".orig"
    os.rename(p, orig)
    os.symlink(orig, p)
    return f"replaced {p} with symlink -> {orig} (same content)"


def mutate_keyed_flip(data):
    for sc in all_sidecars(data):
        sd = os.path.dirname(sc)
        # keyed table partition path might include 'k'
        if "/k" in sd.replace("\\", "/"):
            c = choose_col(sc)
            if c:
                _, n, l, cv, p = c
                b = bytearray(open(p, "rb").read()); b[0] ^= 0xFF
                open(p, "wb").write(b)
                return f"keyed table flip {n} in {sd}"
    return "no keyed sidecar found"


def run_online_case(ph, name, pristine, mutate, mode, token=None, sql_allow=False):
    work = os.path.join(ROOT, f"on-{name}")
    if os.path.exists(work):
        shutil.rmtree(work)
    os.makedirs(work)
    data = os.path.join(work, "data")
    copy_tree(pristine, data)
    rb.ROOT = work
    s = Server(f"onc-{name}", data_dir=data).start()
    detail = {"desc": "", "rc": -1}
    status = "FAIL"
    try:
        desc = mutate(data) or ""
        detail["desc"] = desc
        dest = os.path.join(work, "bk")
        rc, out, dur = run_cli(["backup", "--online", dest, "--addr", f"127.0.0.1:{s.port}",
                                "--user", "esuyo"] + (["--allow-corrupt"] if sql_allow else []),
                               timeout=120)
        detail["rc"] = rc
        detail["out"] = out[:400]
        detail["dest_exists"] = os.path.exists(dest)
        detail["server_alive"] = s.alive()
        if mode == "refuse":
            ok = rc != 0 and token and (token in out)
            # a refusal during snapshot before the source-check may name the
            # file in an Io error too; require token or clean checksum mention
            if not ok and rc != 0:
                ok = token in out or "checksums" in out or "source" in out
            if os.path.exists(dest):
                ok = False
            status = "PASS" if ok else "FAIL"
        elif mode == "unverified":
            ok = rc == 0 and os.path.exists(dest)
            if ok:
                log = s.read_log()
                detail["log_check"] = [ln for ln in log.splitlines()
                                       if "online backup source check" in ln][-1:]
            status = "PASS" if ok else "FAIL"
        elif mode == "allow":
            ok = rc == 0 and os.path.exists(dest)
            if ok:
                man = open(os.path.join(dest, ".esuyo-backup-manifest")).read()
                detail["manifest_marked"] = ("source_corrupt\t" in man)
                detail["cli_mentions_corrupt"] = ("corrupt" in out.lower())
                detail["out_has_marker"] = ("source_corrupt" in out)
                vok, vout = cli_verify(dest, deep=False)
                vdeep, vdout = cli_verify(dest, deep=True)
                rstrict, rout = cli_restore(dest, os.path.join(work, "r-strict"))
                detail["verify_plain_rc"] = vok
                detail["verify_plain_marks"] = "VERIFY-SOURCE-CORRUPT" in vout
                detail["verify_deep_rc"] = vdeep
                detail["restore_strict_rc"] = rstrict
                detail["restore_strict_untouched"] = not os.path.exists(os.path.join(work, "r-strict"))
                rall, rallout = cli_restore(dest, os.path.join(work, "r-allow"),
                                            extra=["--allow-corrupt"])
                detail["restore_allow_rc"] = rall
                vd_rc, vd_out, _ = run_cli(["verify-data", os.path.join(work, "r-allow")], timeout=120)
                detail["verifydata_restored_rc"] = vd_rc
                detail["verifydata_names"] = (token in vd_out) if token else True
                ok = (detail["manifest_marked"] and detail["verify_plain_marks"]
                      and not vok and not vdeep and not rstrict
                      and detail["restore_strict_untouched"] and rall and vd_rc != 0)
                if sql_allow:
                    detail["sql_output_marked"] = detail["out_has_marker"]
            status = "PASS" if ok else "FAIL"
        elif mode == "observe":
            status = "INFO"
            if os.path.exists(dest):
                vok, vout = cli_verify(dest, deep=False)
                detail["verify_plain"] = (vok, vout[:140])
                vdeep, vdout = cli_verify(dest, deep=True)
                detail["verify_deep"] = (vdeep, vdout[:140])
    except Exception as e:
        detail["exc"] = repr(e)
        status = "FAIL"
    finally:
        try: s.stop()
        except Exception: pass
    report(ph, name, status, json.dumps(detail, default=str)[:900])
    if os.path.exists(work):
        shutil.rmtree(work, ignore_errors=True)
    return status


def main():
    t0 = time.time()
    pristine = build_tree(ROOT)
    report("corrupt", "pristine-tree-info", "INFO",
           f"sidecars={len(all_sidecars(pristine))} open_dirs={len(find_schema_dirs_without_sidecar(pristine))} "
           f"build={time.time()-t0:.1f}s")
    ph = "offline"
    run_offline_case(ph, "flip-bit", pristine, mutate_flip, "refuse", token="qty")
    run_offline_case(ph, "truncate", pristine, mutate_truncate, "refuse", token="qty")
    run_offline_case(ph, "zero", pristine, mutate_zero, "refuse", token="qty")
    run_offline_case(ph, "delete-column", pristine, mutate_delete, "refuse", token="qty")
    run_offline_case(ph, "hole-middle", pristine, mutate_hole, "refuse", token="qty")
    run_offline_case(ph, "extend-column", pristine, mutate_extend, "observe")
    run_offline_case(ph, "corrupt-sidecar", pristine, mutate_sidecar_garbage, "refuse", token=".checksums")
    run_offline_case(ph, "corrupt-open-partition-sidecar", pristine,
                     mutate_open_sidecar_garbage, "refuse", token=".checksums")
    run_offline_case(ph, "missing-sidecar", pristine, mutate_delete_sidecar, "unverified")
    run_offline_case(ph, "open-partition-no-sidecar-flip", pristine, mutate_open_flip, "unverified")
    run_offline_case(ph, "stale-sidecar-tail", pristine, mutate_stale_tail, "observe")
    run_offline_case(ph, "stale-sidecar-missing-entry", pristine, mutate_stale_missing_entry, "observe")
    run_offline_case(ph, "symlink-column-file", pristine, mutate_symlink, "observe")
    run_offline_case(ph, "keyed-table-flip", pristine, mutate_keyed_flip, "observe")
    # allow-corrupt flows, offline
    ph = "offline-allow"
    run_offline_case(ph, "allow-corrupt-flip", pristine, mutate_flip, "allow",
                     token="qty", allow=True)
    run_offline_case(ph, "allow-corrupt-truncate", pristine, mutate_truncate, "allow",
                     token="qty", allow=True)

    # online cases
    ph = "online"
    run_online_case(ph, "flip-bit", pristine, mutate_flip, "refuse", token="qty")
    run_online_case(ph, "truncate", pristine, mutate_truncate, "refuse", token="qty")
    run_online_case(ph, "zero", pristine, mutate_zero, "refuse", token="qty")
    run_online_case(ph, "delete-column", pristine, mutate_delete, "refuse", token="qty")
    run_online_case(ph, "hole-middle", pristine, mutate_hole, "refuse", token="qty")
    run_online_case(ph, "extend-column", pristine, mutate_extend, "observe")
    run_online_case(ph, "corrupt-sidecar", pristine, mutate_sidecar_garbage, "refuse", token=".checksums")
    run_online_case(ph, "corrupt-open-partition-sidecar", pristine,
                    mutate_open_sidecar_garbage, "refuse", token=".checksums")
    run_online_case(ph, "missing-sidecar", pristine, mutate_delete_sidecar, "unverified")
    run_online_case(ph, "open-partition-no-sidecar-flip", pristine, mutate_open_flip, "unverified")
    run_online_case(ph, "stale-sidecar-tail", pristine, mutate_stale_tail, "observe")
    run_online_case(ph, "symlink-column-file", pristine, mutate_symlink, "observe")
    # online ALLOW CORRUPT via CLI and via SQL
    ph = "online-allow"
    run_online_case(ph, "allow-corrupt-cli", pristine, mutate_flip, "allow",
                    token="qty", sql_allow=True)
    # SQL ALLOW CORRUPT direct
    work = os.path.join(ROOT, "sql-allow")
    if os.path.exists(work): shutil.rmtree(work)
    os.makedirs(work)
    data = os.path.join(work, "data"); copy_tree(pristine, data)
    rb.ROOT = work
    s = Server("sql-allow", data_dir=data).start()
    try:
        mutate_flip(data)
        dest = os.path.join(work, "bk")
        c = s.conn(); cur = c.cursor()
        row = sql1(cur, f"BACKUP TO '{dest}' ALLOW CORRUPT")
        man = open(os.path.join(dest, ".esuyo-backup-manifest")).read()
        vok, vout = cli_verify(dest, deep=False)
        rstrict, rout = cli_restore(dest, os.path.join(work, "r-strict"))
        log = s.read_log()
        check = [ln for ln in log.splitlines() if "online backup source check" in ln][-1:]
        detail = {"sql_row": str(row)[:200], "manifest_marked": "source_corrupt\t" in man,
                  "verify_rc": vok, "verify_marks": "VERIFY-SOURCE-CORRUPT" in vout,
                  "restore_strict_rc": rstrict, "log": check}
        ok = detail["manifest_marked"] and not vok and detail["verify_marks"] and not rstrict
        # "output marked everywhere": SQL result has only 5 cols, check explicitly
        row_marked = "corrupt" in str(row).lower()
        detail["sql_row_marked"] = row_marked
        detail["cli_online_marked"] = detail.get("cli_online_marked")
        report(ph, "allow-corrupt-sql", "PASS" if ok else "FAIL",
               json.dumps(detail, default=str)[:900])
    finally:
        s.stop()
    if os.path.exists(work): shutil.rmtree(work, ignore_errors=True)
    print(f"CORRUPT-DONE dur={time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
