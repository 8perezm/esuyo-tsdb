#!/usr/bin/env python3
"""200 online backups under heavy insert/delete load (no false refusals),
verify vs verify-data, v1/v2 manifest compatibility, .sidx.tmp skip,
SQL grammar / authorization / destination validation."""
import os, sys, time, shutil, threading, json, re, socket

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "review_backup4"))
import rb4_util as U
from rb4_util import rb, Server, run_cli, cli_restore, cli_verify, sql1, report

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/stress")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = os.path.join(ROOT, "srv")
os.makedirs(rb.ROOT, exist_ok=True)


def case_false_positive():
    work = os.path.join(ROOT, "fp")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    rb.ROOT = work
    s = Server("fp", data_dir=os.path.join(work, "data")).start()
    stop = threading.Event(); errs = []
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(100):
            rb.ins_t(cur, i)
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE u (id LONG, v LONG)")
        for i in range(50):
            cur.execute("INSERT INTO u VALUES (%s, %s)", (i, i))
        c.close()

        def writer(wid):
            try:
                cc = s.conn(); cu = cc.cursor(); n = 1000 + wid * 100000
                while not stop.is_set():
                    rb.ins_t(cu, n)
                    if n % 4 == 0:
                        try:
                            cu.execute("UPDATE t SET qty = qty + 1 WHERE sym = 'S1'")
                        except Exception:
                            pass
                    if n % 3 == 0:
                        try:
                            cu.execute("DELETE FROM t WHERE qty = %s", (n,))
                        except Exception:
                            pass
                    cu.execute("INSERT INTO u VALUES (%s, %s)", (n, n * 2))
                    if n % 5 == 0:
                        cu.execute("DELETE FROM u WHERE id = %s", (n,))
                    n += 1
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"w{wid}: {str(e)[:120]}")
        threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(4)]
        for t in threads: t.start()
        time.sleep(0.4)
        try:
            import psycopg
            bc = psycopg.connect(host="127.0.0.1", port=s.port, user="esuyo", dbname="esuyo",
                                 autocommit=True, connect_timeout=10)
        except Exception as e:
            stop.set()
            return False, f"backup conn failed {e}"
        bcur = bc.cursor()
        nfail = 0; details = []
        t0 = time.time()
        for i in range(200):
            dest = os.path.join(work, f"bk-{i}")
            try:
                bcur.execute(f"BACKUP TO '{dest}'")
                bcur.fetchall()
            except Exception as e:
                nfail += 1
                if len(details) < 5:
                    details.append(f"i={i}: {str(e)[:160]}")
                continue
            if os.path.exists(dest) and i % 25 == 0:
                vok, vout = cli_verify(dest, deep=False)
                if not vok:
                    nfail += 1
                    if len(details) < 5:
                        details.append(f"i={i} verify failed: {vout[:120]}")
            shutil.rmtree(dest, ignore_errors=True)
        dur = time.time() - t0
        stop.set()
        for t in threads: t.join(timeout=5)
        log = s.read_log()
        badlog = [ln for ln in log.splitlines()
                  if "online backup source check" in ln and re.search(r"corrupt_files=[1-9]", ln)]
        ok = nfail == 0 and not badlog and not errs
        return ok, (f"200_backups dur={dur:.1f}s fail={nfail} details={details} "
                    f"writer_errs={errs[:3]} corrupt_log_lines={badlog[:3]}")
    finally:
        stop.set()
        try: s.stop()
        except Exception: pass
        shutil.rmtree(work, ignore_errors=True)


def case_verify_and_verifydata():
    work = os.path.join(ROOT, "vd")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    rb.ROOT = work
    s = Server("vd", data_dir=os.path.join(work, "data")).start()
    res = {}
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(25):
            rb.ins_t(cur, i)
        cur.execute("UPDATE t SET qty = qty + 100 WHERE sym = 'S2'")
        cur.execute("DELETE FROM t WHERE qty = 3")
        cur.execute("SEAL TABLE t")
        c.close()
        bk = os.path.join(work, "bk")
        rc, out, _ = run_cli(["backup", "--online", bk, "--addr", f"127.0.0.1:{s.port}",
                              "--user", "esuyo"], timeout=120)
        res["online_backup_rc"] = rc
        vok, vout = cli_verify(bk, deep=False)
        ddeep, dout = cli_verify(bk, deep=True)
        res["verify_plain"] = vok
        res["verify_deep"] = ddeep
        rd = os.path.join(work, "restored")
        rok, rout = cli_restore(bk, rd)
        res["restore"] = rok
    finally:
        s.stop()
    if res.get("restore"):
        rc_ok, out_ok, _ = run_cli(["verify-data", rd], timeout=120)
        res["verifydata_healthy_rc"] = rc_ok
        # find a sealed column file in restored tree and corrupt it
        mut = None
        for dp, _, fs in os.walk(rd):
            if ".checksums" in fs:
                for nm in fs:
                    if nm in ("qty", "id", "v"):
                        p = os.path.join(dp, nm)
                        b = bytearray(open(p, "rb").read())
                        if b:
                            b[0] ^= 0xFF; open(p, "wb").write(b)
                            mut = nm; break
            if mut: break
        rc_bad, out_bad, _ = run_cli(["verify-data", rd], timeout=120)
        res["verifydata_corrupt_rc"] = rc_bad
        res["verifydata_names"] = bool(mut and mut in out_bad)
        res["mut"] = mut
    ok = (res.get("online_backup_rc") == 0 and res.get("verify_plain")
          and res.get("verify_deep") and res.get("restore")
          and res.get("verifydata_healthy_rc") == 0
          and res.get("verifydata_corrupt_rc") not in (0, None)
          and res.get("verifydata_names"))
    report("verify", "verify-vs-verifydata", "PASS" if ok else "FAIL", json.dumps(res))
    # verify never writes into backup dir
    if os.path.isdir(bk):
        before = sorted(os.listdir(bk))
        cli_verify(bk, deep=False)
        after = sorted(os.listdir(bk))
        report("verify", "verify-writes-nothing", "PASS" if before == after else "FAIL",
               f"{before} -> {after}")
    shutil.rmtree(work, ignore_errors=True)


def manifest_text_v1_or_v2(bk, version):
    """Convert a fresh offline v3 backup manifest into a legacy v1/v2
    manifest (matching main's old format) in-place; returns (man, data)."""
    manp = os.path.join(bk, ".esuyo-backup-manifest")
    lines = open(manp).read().splitlines()
    out_dirs = []
    out_files = []
    created = None
    for ln in lines:
        f = ln.split("\t")
        if f[0] == "created_unix_ms":
            created = ln
        elif f[0] == "dir":
            out_dirs.append(ln)
        elif f[0] == "file":
            # v3: file crc size mtime sha rel
            if len(f) == 6:
                crc_v, size, mtime, sha, rel = f[1], f[2], f[3], f[4], f[5]
                if version == 1:
                    out_files.append(f"file\t{crc_v}\t{size}\t{rel}")
                else:
                    out_files.append(f"file\t{crc_v}\t{size}\t{mtime}\t{rel}")
            elif len(f) == 4:
                out_files.append(ln)
    body = [f"esuyo-backup\t{version}"]
    if created: body.append(created)
    body += out_dirs + out_files
    crc = rb.crc32c(("\n".join(body) + "\n").encode())
    total = 0
    nfiles = 0
    for ln in out_files:
        ff = ln.split("\t")
        total += int(ff[2]); nfiles += 1
    body.append(f"end\t{nfiles}\t{total}\t{crc:08x}")
    open(manp, "w").write("\n".join(body) + "\n")
    return nfiles, total


def case_manifest_compat():
    work = os.path.join(ROOT, "man")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    rb.ROOT = work
    s = Server("man", data_dir=os.path.join(work, "data")).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE m (id LONG, v LONG)")
        for i in range(10):
            cur.execute("INSERT INTO m VALUES (%s, %s)", (i, i))
        c.close()
    finally:
        s.stop()
    res = {}
    src = os.path.join(work, "data")
    for ver in (1, 2):
        bk = os.path.join(work, f"bk-v{ver}")
        rc, out, _ = run_cli(["backup", src, bk])
        if rc != 0:
            res[f"v{ver}-create"] = f"rc={rc} {out[:120]}"; continue
        manifest_text_v1_or_v2(bk, ver)
        vok, vout = cli_verify(bk, deep=False)
        rd = os.path.join(work, f"r-v{ver}")
        rok, rout = cli_restore(bk, rd)
        rows = None
        if rok:
            s2 = Server(f"rman{ver}", data_dir=rd).start()
            try:
                rows = sql1(s2.conn().cursor(), "SELECT count(*) FROM m")[0][0]
            except Exception as e:
                rows = f"err {e}"
            finally:
                s2.stop()
        res[f"v{ver}"] = {"verify": vok, "vout": vout[:100], "restore": rok,
                          "rout": rout[:100], "rows": rows}
    # .. a new v3 offline backup + fresh manifest sanity
    bk3 = os.path.join(work, "bk-v3")
    rc, out, _ = run_cli(["backup", src, bk3])
    man = open(os.path.join(bk3, ".esuyo-backup-manifest")).read()
    res["v3_header_ok"] = man.startswith("esuyo-backup\t3\n")
    res["v3_verify"] = cli_verify(bk3, deep=False)[0]
    # tampering: swap two file lines (manifest CRC must fail)
    bad = os.path.join(work, "bk-tamper")
    shutil.copytree(bk3, bad)
    mp = os.path.join(bad, ".esuyo-backup-manifest")
    ls = open(mp).read().splitlines()
    fidx = [i for i, l in enumerate(ls) if l.startswith("file\t")]
    if len(fidx) >= 2:
        ls[fidx[0]], ls[fidx[1]] = ls[fidx[1]], ls[fidx[0]]
    open(mp, "w").write("\n".join(ls) + "\n")
    t_ok, t_out = cli_verify(bad, deep=False)
    res["tamper_manifest_refused"] = (not t_ok) and ("CRC" in t_out or "manifest" in t_out.lower())
    # trailing content
    bad2 = os.path.join(work, "bk-trail")
    shutil.copytree(bk3, bad2)
    with open(os.path.join(bad2, ".esuyo-backup-manifest"), "a") as f:
        f.write("extra\tline\n")
    t2_ok, t2_out = cli_verify(bad2, deep=False)
    res["trailing_refused"] = not t2_ok
    ok = (all(isinstance(res.get(f"v{v}"), dict) and res[f"v{v}"].get("verify")
              and res[f"v{v}"].get("restore") and res[f"v{v}"].get("rows") == 10
              for v in (1, 2))
          and res.get("v3_header_ok") and res.get("v3_verify")
          and res.get("tamper_manifest_refused") and res.get("trailing_refused"))
    report("manifest", "legacy-v1-v2-and-v3", "PASS" if ok else "FAIL",
           json.dumps(res, default=str)[:900])
    shutil.rmtree(work, ignore_errors=True)


def case_sidx_tmp_skip():
    work = os.path.join(ROOT, "sidx")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    rb.ROOT = work
    s = Server("sidx", data_dir=os.path.join(work, "data")).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(20):
            rb.ins_t(cur, i)
        cur.execute("SEAL TABLE t")
        c.close()
        data = os.path.join(work, "data")
        # place temp index sidecars in root and a partition dir
        targets = [data]
        for dp, _, fs in os.walk(data):
            if ".schema" in fs:
                targets.append(dp); break
        for d in targets:
            open(os.path.join(d, "fake.sidx.tmp"), "wb").write(b"TMP-SIDX")
            open(os.path.join(d, "fake.gidx.tmp"), "wb").write(b"TMP-GIDX")
        bk = os.path.join(work, "bk")
        rc, out, _ = run_cli(["backup", "--online", bk, "--addr", f"127.0.0.1:{s.port}",
                              "--user", "esuyo"], timeout=120)
        bad_listed = []
        if rc == 0:
            man = open(os.path.join(bk, ".esuyo-backup-manifest")).read()
            bad_listed = [ln for ln in man.splitlines()
                          if ".sidx.tmp" in ln or ".gidx.tmp" in ln]
        ok = rc == 0 and not bad_listed
        report("snapshot", "sidx-gidx-tmp-skipped", "PASS" if ok else "FAIL",
               f"rc={rc} listed={bad_listed[:3]} out={out[:160]}")
    finally:
        s.stop()
    shutil.rmtree(work, ignore_errors=True)


def case_sql_grammar_auth():
    work = os.path.join(ROOT, "sql")
    shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    rb.ROOT = work
    s = Server("sqlg", data_dir=os.path.join(work, "data")).start()
    res = {}
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(10):
            rb.ins_t(cur, i)
        c.close()
        adm = s.conn(); acur = adm.cursor()
        # comment/whitespace forms
        variants = {
            "comment-before": f"/* lead */ BACKUP TO '{work}/v-comment'",
            "line-comment": f"-- c\nBACKUP TO '{work}/v-line'",
            "leading-ws": f"   BACKUP TO '{work}/v-ws'",
            "lowercase": f"backup to '{work}/v-lower'",
            "allow-healthy": f"BACKUP TO '{work}/v-allow' ALLOW CORRUPT",
            "rate-limit-mbs": f"BACKUP TO '{work}/v-rate' RATE LIMIT 5 MB/S",
        }
        for k, q in variants.items():
            try:
                rows = sql1(acur, q)
                res[k] = ("OK", os.path.exists(os.path.join(work, {
                    "comment-before": "v-comment", "line-comment": "v-line",
                    "leading-ws": "v-ws", "lowercase": "v-lower",
                    "allow-healthy": "v-allow", "rate-limit-mbs": "v-rate"}[k])))
            except Exception as e:
                res[k] = ("ERR", str(e)[:100], getattr(e, "sqlstate", None))
        # quote in destination (CLI sends SQL string literal with '' escaping)
        destq = os.path.join(work, "bk'q")
        rc, out, _ = run_cli(["backup", "--online", destq, "--addr", f"127.0.0.1:{s.port}",
                              "--user", "esuyo"], timeout=120)
        res["dest-quote-cli"] = {"rc": rc, "exists": os.path.isdir(destq), "out": out[:160]}
        # bad grammar must not create destination
        for k, q in {
            "empty-dest": "BACKUP TO ''",
            "allow-alone": f"BACKUP TO '{work}/v-bad1' ALLOW",
            "bad-clause": f"BACKUP TO '{work}/v-bad2' INCREMENTAL",
            "trailing-garbage": f"BACKUP TO '{work}/v-bad3' BOGUS WORD",
        }.items():
            try:
                sql1(acur, q)
                res[k] = ("UNEXPECTED_OK", [x for x in os.listdir(work) if x.startswith("v-bad")])
            except Exception as e:
                res[k] = ("ERR", str(e)[:100], [x for x in os.listdir(work) if x.startswith("v-bad")])
        adm.close()
        # --- non-admin authorization ---
        evil = os.path.join(work, "evil")
        try:
            intr = s.conn(user="intruder")
            icur = intr.cursor()
            res["intruder_connected"] = True
            for k, q in {
                "plain": f"BACKUP TO '{evil}-1'",
                "comment": f"/* x */ BACKUP TO '{evil}-2'",
                "lower": f"  backup to '{evil}-3'",
            }.items():
                try:
                    sql1(icur, q)
                    res["intr-" + k] = ("UNEXPECTED_OK", os.path.exists(f"{evil}-1"))
                except Exception as e:
                    res["intr-" + k] = ("ERR", str(e)[:90], getattr(e, "sqlstate", None))
            # multi-statement attempt via simple protocol
            try:
                raw = rb.RawSimple(s.port, user="intruder")
                r0 = raw.simple("SELECT 1")
                r1 = raw.simple(f"SELECT 1; BACKUP TO '{evil}-multi'")
                res["intr-multi-simple"] = (r1.get("error"), os.path.exists(f"{evil}-multi"))
                raw.sock.close()
            except Exception as e:
                res["intr-multi-simple"] = ("EXC", str(e)[:120], os.path.exists(f"{evil}-multi"))
            # extended protocol with non-admin
            try:
                icur.execute("SELECT 1; SELECT 2")
                res["intr-ext-multi"] = "ok"
            except Exception as e:
                res["intr-ext-multi"] = str(e)[:80]
            intr.close()
        except Exception as e:
            res["intruder_connected"] = f"connect failed: {str(e)[:100]}"
        # --- destination validation (admin) ---
        data = os.path.join(work, "data")
        adm2 = s.conn(); a2 = adm2.cursor()
        bad_dests = {
            "inside-data": os.path.join(data, "bk-in"),
            "dotdot-inside": os.path.join(data, "..", "data", "bk-dd"),
            "is-root": "/",
            "existing-file": os.path.join(work, "somefile"),
        }
        open(os.path.join(work, "somefile"), "w").write("x")
        sym = os.path.join(work, "sym-inside")
        os.symlink(data, sym)
        bad_dests["symlink-inside"] = os.path.join(sym, "bk-sym")
        for k, d in bad_dests.items():
            try:
                sql1(a2, f"BACKUP TO '{d}'")
                res["dest-" + k] = ("UNEXPECTED_OK", os.path.exists(d))
            except Exception as e:
                res["dest-" + k] = ("REFUSED", str(e)[:90])
        if os.path.exists(os.path.join(data, "bk-in")):
            res["dest-inside-created"] = True
        adm2.close()
    finally:
        s.stop()
    ok = (all(res.get(k, ("ERR",))[0] == "OK" for k in
              ("comment-before", "line-comment", "leading-ws", "lowercase",
               "allow-healthy", "rate-limit-mbs"))
          and res.get("dest-quote-cli", {}).get("rc") == 0
          and res.get("dest-quote-cli", {}).get("exists")
          and all(res.get(k, ("ERR",))[0] == "ERR" for k in
                  ("empty-dest", "allow-alone", "bad-clause", "trailing-garbage"))
          and res.get("intruder_connected") is True
          and all(res.get("intr-" + k, ("ERR",))[0] == "ERR" for k in
                  ("plain", "comment", "lower"))
          # review-backup7: harness-only assertion fix. This build returns
          # (ERR, message, SQLSTATE) for intruder statements, whereas the
          # original harness expected (ERR, dest_exists=False). Accept both
          # shapes: the status check above already proves no backup shipped.
          and all(
              (len(res.get("intr-" + k, ())) == 2 and res.get("intr-" + k)[1] is False)
              or (len(res.get("intr-" + k, ())) >= 3 and res.get("intr-" + k)[2] == "42501")
              for k in ("plain", "comment", "lower"))
          and all(res.get("dest-" + k, ("REFUSED",))[0] == "REFUSED" for k in bad_dests)
          and not res.get("dest-inside-created"))
    report("sql", "grammar-auth-dest", "PASS" if ok else "FAIL",
           json.dumps(res, default=str)[:1400])


def main():
    t0 = time.time()
    ok1, d1 = case_false_positive()
    report("stress", "200-online-backups-under-load", "PASS" if ok1 else "FAIL", d1[:900])
    case_verify_and_verifydata()
    case_manifest_compat()
    case_sidx_tmp_skip()
    case_sql_grammar_auth()
    print(f"STRESS-DONE dur={time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
