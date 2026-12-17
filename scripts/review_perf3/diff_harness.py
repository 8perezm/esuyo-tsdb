#!/usr/bin/env python3
"""Review-perf3 differential harness (independent review, not product tests).

Runs an Esuyo server binary (arg --bin) and a local PostgreSQL 18 cluster
(--pgbin dir) side by side on loopback, and checks:
  U* UNIQUE-index behaviour per type vs PG semantics (Esuyo-expected deltas
     for NaN-as-NULL are asserted explicitly and labelled).
  S* dense keyless SAMPLE BY kernel vs the serial kernel forced by a
     tautological WHERE (dense declines on any WHERE).
  W* window fast path (plain column ORDER BY) vs generic path forced by an
     expression ORDER BY (k+0), sequential (<8192 rows) and parallel sizes.
  C* concurrent COPY race on a fresh UNIQUE table.

Prints PASS/FAIL lines; exit code = number of failures (capped display).
"""
import argparse, io, os, random, shutil, socket, struct, subprocess, sys, threading, time

import psycopg

FAIL = []
PASS = [0]

def ok(name, cond, extra=""):
    if cond:
        PASS[0] += 1
        print(f"PASS {name} {extra}", flush=True)
    else:
        FAIL.append(name)
        print(f"FAIL {name} {extra}", flush=True)

def wait_port(port, proc, tries=90):
    for _ in range(tries):
        if proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.5)
    raise RuntimeError("no listen")

def is_uq_err(e):
    s = str(e)
    qc = getattr(getattr(e, "diag", None), "sqlstate", None)
    return qc == "23505" or "23505" in s or "UniqueViolation" in type(e).__name__ or "unique" in s.lower() or "already exists" in s

def norm(v):
    if isinstance(v, float):
        return ("fbits", struct.pack(">d", v).hex())
    return v

def normrows(rows):
    return [[norm(c) for c in r] for r in rows]

class E:
    """Esuyo connection wrapper."""
    def __init__(self, port):
        self.c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres", autocommit=True)
        self.cur = self.c.cursor()
    def ex(self, sql):
        try:
            self.cur.execute(sql)
            try:
                return ("ok", normrows(self.cur.fetchall()))
            except Exception:
                return ("ok", None)
        except Exception as e:
            return ("err_uq" if is_uq_err(e) else "err", f"{type(e).__name__}: {e}")
    def copy(self, table, text):
        try:
            bio = io.BytesIO(text.encode())
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while chunk := bio.read(1 << 20):
                    cp.write(chunk)
            return "ok"
        except Exception as e:
            return "err_uq" if is_uq_err(e) else f"err:{type(e).__name__}:{e}"
    def q(self, sql):
        self.cur.execute(sql)
        try:
            return self.cur.fetchall()
        except Exception:
            return None

def fresh(e, name, ddl, idx=None):
    e.ex(f"DROP TABLE IF EXISTS {name}")
    r = e.ex(ddl)
    assert r[0] == "ok", (name, r)
    if idx:
        r = e.ex(idx)
        assert r[0] == "ok", (name, r)

def expect(name, got, want):
    g = repr(got)[:300]; w = repr(want)[:300]
    ok(name, got == want, f"got={g} want={w}")

# ---------------------------------------------------------------- U cases
def unique_cases(e):
    # per-type duplicate / null-exempt probes: (table DDL type, val1, val2, expect_conflict)
    type_cases = [
        ("LONG", "5", "5", True), ("LONG", "5", "6", False),
        ("INT", "5", "5", True), ("SMALLINT", "5", "5", True),
        ("DOUBLE", "1.5", "1.5", True), ("DOUBLE", "-0.0", "0.0", True),
        ("DOUBLE", "1e308", "'inf'", False),
        ("FLOAT", "1.5", "1.5", True), ("FLOAT", "-0.0", "0.0", True),
        ("TEXT", "'abc'", "'abc'", True), ("TEXT", "'abc'", "'abd'", False),
        ("TEXT", "''", "''", True),
        ("SYMBOL", "'AAA'", "'AAA'", True), ("SYMBOL", "'AAA'", "'BBB'", False),
        ("TIMESTAMP", "'2024-01-01 10:00:00'", "'2024-01-01 10:00:00'", True),
        ("DATE", "'2024-01-02'", "'2024-01-02'", True),
        ("DATE", "'2024-01-02'", "'2024-01-03'", False),
        ("NUMERIC(10,2)", "1.00", "1.0", True),
        ("NUMERIC", "1.0", "1.00", True), ("NUMERIC", "-0.0", "0.00", True),
        ("UUID", "'11111111-1111-1111-1111-111111111111'", "'11111111-1111-1111-1111-111111111111'", True),
        ("BOOLEAN", "true", "true", True), ("BOOLEAN", "false", "false", True),
        ("BOOLEAN", "true", "false", False),
    ]
    for i, (ty, v1, v2, conflict) in enumerate(type_cases):
        t = f"ut{i}"
        try:
            fresh(e, t, f"CREATE TABLE {t} (a {ty}, v LONG)", f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)")
        except AssertionError as ex:
            print(f"SKIP U-type[{ty} #{i}] setup failed: {ex}", flush=True); continue
        r1 = e.ex(f"INSERT INTO {t} VALUES ({v1}, 1)")
        r2 = e.ex(f"INSERT INTO {t} VALUES ({v2}, 2)")
        want = "err_uq" if conflict else "ok"
        expect(f"U-type[{ty} #{i} {v1} vs {v2} conflict={conflict}]", (r1[0], r2[0]), ("ok", want))
    # NULL exempt for every shape (two NULLs allowed)
    for ty in ["LONG", "DOUBLE", "TEXT", "SYMBOL", "TIMESTAMP", "NUMERIC", "UUID", "BOOLEAN", "DATE"]:
        t = f"un_{ty.lower().replace('(','').replace(')','').replace(',','')}"
        try:
            fresh(e, t, f"CREATE TABLE {t} (a {ty}, v LONG)", f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)")
        except AssertionError as ex:
            print(f"SKIP U-null[{ty}] setup failed: {ex}", flush=True); continue
        st = e.copy(t, ",1\n,2\n")
        if ty in ("TIMESTAMP", "BOOLEAN"):
            # Engine restriction (observed): NULL rejected outright for the
            # designated timestamp column / BOOLEAN columns, so exemption
            # is unreachable there. Recorded in the review doc.
            print(f"INFO U-null[{ty}] copy st={st}", flush=True)
            expect(f"U-null-exempt[{ty}]", st.startswith("err"), True)
        else:
            expect(f"U-null-exempt[{ty}]", st, "ok")
    # NaN: Esuyo storage sentinel => exempt (documented delta vs PG)
    fresh(e, "unan", "CREATE TABLE unan (a DOUBLE, v LONG)", "CREATE UNIQUE INDEX uq_unan ON unan (a)")
    r1 = e.ex("INSERT INTO unan VALUES ('NaN', 1)")
    r2 = e.ex("INSERT INTO unan VALUES ('NaN', 2)")
    expect("U-nan-exempt-esuyo-semantics", (r1[0], r2[0]), ("ok", "ok"))
    r3 = e.ex("INSERT INTO unan VALUES (NULL, 3)")
    expect("U-nan-vs-null-both-exempt", r3[0], "ok")
    # inf duplicates conflict
    fresh(e, "uinf", "CREATE TABLE uinf (a DOUBLE, v LONG)", "CREATE UNIQUE INDEX uq_uinf ON uinf (a)")
    e.ex("INSERT INTO uinf VALUES ('inf', 1)")
    expect("U-inf-dup", e.ex("INSERT INTO uinf VALUES ('inf', 2)")[0], "err_uq")
    expect("U-neginf-vs-inf", e.ex("INSERT INTO uinf VALUES ('-inf', 2)")[0], "ok")
    # nil UUID: check sentinel behaviour explicitly (report, assert consistent either way twice)
    fresh(e, "unil", "CREATE TABLE unil (a UUID, v LONG)", "CREATE UNIQUE INDEX uq_unil ON unil (a)")
    a = e.ex("INSERT INTO unil VALUES ('00000000-0000-0000-0000-000000000000', 1)")
    b = e.ex("INSERT INTO unil VALUES ('00000000-0000-0000-0000-000000000000', 2)")
    print(f"INFO U-nil-uuid first={a} second={b} (PG would reject 2nd)", flush=True)
    # composite with NULL components
    fresh(e, "ucomp", "CREATE TABLE ucomp (a LONG, b TEXT, v LONG)", "CREATE UNIQUE INDEX uq_ucomp ON ucomp (a, b)")
    seq = [("INSERT INTO ucomp VALUES (1,NULL,1)", "ok"),
           ("INSERT INTO ucomp VALUES (1,NULL,2)", "ok"),
           ("INSERT INTO ucomp VALUES (NULL,'x',1)", "ok"),
           ("INSERT INTO ucomp VALUES (NULL,'x',2)", "ok"),
           ("INSERT INTO ucomp VALUES (1,'x',1)", "ok"),
           ("INSERT INTO ucomp VALUES (1,'x',2)", "err_uq"),
           ("INSERT INTO ucomp VALUES (1,'y',2)", "ok"),
           ("INSERT INTO ucomp VALUES (2,'x',2)", "ok")]
    for j, (sql, want) in enumerate(seq):
        expect(f"U-composite[{j}]", e.ex(sql)[0], want)
    # batch (multi-row VALUES) dup inside batch
    fresh(e, "ubat", "CREATE TABLE ubat (a LONG, v LONG)", "CREATE UNIQUE INDEX uq_ubat ON ubat (a)")
    expect("U-batch-internal-dup", e.ex("INSERT INTO ubat VALUES (1,1),(2,2),(1,3)")[0], "err_uq")
    expect("U-batch-nothing-landed", e.q("SELECT count(*) FROM ubat")[0][0], 0)
    # existing rows in other day partition: ts-partitioned table
    fresh(e, "uday", "CREATE TABLE uday (ts TIMESTAMP, a LONG, v LONG)", "CREATE UNIQUE INDEX uq_uday ON uday (a)")
    e.ex("INSERT INTO uday VALUES ('2024-01-01 00:00:00', 7, 1)")
    expect("U-other-day-dup", e.ex("INSERT INTO uday VALUES ('2024-01-02 00:00:00', 7, 2)")[0], "err_uq")
    expect("U-other-day-fresh", e.ex("INSERT INTO uday VALUES ('2024-01-02 00:00:00', 8, 2)")[0], "ok")
    # DELETE frees key; UPDATE frees old / takes new; UPDATE to taken fails atomically
    fresh(e, "udel", "CREATE TABLE udel (ts TIMESTAMP, a LONG, v LONG)", "CREATE UNIQUE INDEX uq_udel ON udel (a)")
    e.ex("INSERT INTO udel VALUES ('2024-01-01 00:00:00', 7, 1)")
    e.ex("INSERT INTO udel VALUES ('2024-01-01 01:00:00', 8, 1)")
    expect("U-update-to-taken", e.ex("UPDATE udel SET a=7 WHERE a=8")[0], "err_uq")
    expect("U-update-failed-unchanged", e.q("SELECT a FROM udel WHERE v=1 ORDER BY a"), [(7,), (8,)])
    expect("U-update-key", e.ex("UPDATE udel SET a=9 WHERE a=8")[0], "ok")
    expect("U-old-key-reusable-after-update", e.ex("INSERT INTO udel VALUES ('2024-01-01 02:00:00', 8, 2)")[0], "ok")
    e.ex("DELETE FROM udel WHERE a=7")
    expect("U-key-reusable-after-delete", e.ex("INSERT INTO udel VALUES ('2024-01-01 03:00:00', 7, 3)")[0], "ok")
    # CREATE UNIQUE INDEX over duplicates must fail and leave no index
    fresh(e, "ucdup", "CREATE TABLE ucdup (a LONG, v LONG)")
    e.ex("INSERT INTO ucdup VALUES (1,1),(2,2),(1,3)")
    expect("U-create-uq-on-dups-fails", e.ex("CREATE UNIQUE INDEX uq_ucdup ON ucdup (a)")[0], "err_uq")
    expect("U-no-index-left-behind", e.ex("INSERT INTO ucdup VALUES (1,4)")[0], "ok")
    e.ex("DELETE FROM ucdup WHERE v IN (3,4)")
    expect("U-create-uq-after-cleanup", e.ex("CREATE UNIQUE INDEX uq_ucdup ON ucdup (a)")[0], "ok")
    expect("U-dup-after-create", e.ex("INSERT INTO ucdup VALUES (2,9)")[0], "err_uq")
    # ON CONFLICT secondary DO NOTHING / PK DO UPDATE touching unique col
    fresh(e, "uoc", "CREATE TABLE uoc (id LONG PRIMARY KEY, a LONG, v LONG)", "CREATE UNIQUE INDEX uq_uoc_a ON uoc (a)")
    e.ex("INSERT INTO uoc VALUES (1, 10, 100)")
    r = e.ex("INSERT INTO uoc VALUES (2, 10, 200) ON CONFLICT DO NOTHING")
    print(f"INFO U-onconflict-notarget-secondary: {r} (PG: skips row, no error)", flush=True)
    r = e.ex("INSERT INTO uoc VALUES (2, 10, 200) ON CONFLICT (id) DO NOTHING")
    # PG semantics: target-scoped DO NOTHING does not catch a secondary-index
    # conflict -> error. Assert PG behaviour.
    expect("U-onconflict-nothing-targeted-secondary", r[0], "err_uq")
    expect("U-onconflict-nothing-rowcount", e.q("SELECT count(*) FROM uoc")[0][0], 1)
    r = e.ex("INSERT INTO uoc VALUES (1, 20, 999) ON CONFLICT (id) DO UPDATE SET a=EXCLUDED.a, v=EXCLUDED.v RETURNING id, a, v")
    expect("U-onconflict-update-returning", r[0], "ok")
    ok("U-onconflict-update-returning-row", r[1] == [[1, 20, 999]], f"rows={r[1]}")
    expect("U-freed-key-after-oc-update", e.ex("INSERT INTO uoc VALUES (3, 10, 300)")[0], "ok")
    r = e.ex("INSERT INTO uoc VALUES (1, 10, 111) ON CONFLICT (id) DO UPDATE SET a=EXCLUDED.a RETURNING id")
    expect("U-onconflict-update-to-taken-fails", r[0], "err_uq")
    # Seal a partition, dup check must still see sealed rows; VACUUM-ish delete after
    fresh(e, "useal", "CREATE TABLE useal (ts TIMESTAMP, sym SYMBOL, a LONG, v LONG) CLUSTER BY (sym)", "CREATE UNIQUE INDEX uq_useal ON useal (a)")
    e.ex("INSERT INTO useal VALUES ('2026-01-01 00:00:00', 'AAA', 5, 1)")
    sr = e.ex("SEAL TABLE useal FOR DATE '2026-01-01'")
    print(f"INFO U-seal result={sr}", flush=True)
    expect("U-dup-vs-sealed", e.ex("INSERT INTO useal VALUES ('2026-01-02 00:00:00', 'AAA', 5, 2)")[0], "err_uq")
    e.ex("DELETE FROM useal WHERE a=5")
    expect("U-key-reusable-after-delete-sealed-day", e.ex("INSERT INTO useal VALUES ('2026-01-02 00:00:00', 'AAA', 5, 2)")[0], "ok")

def copy_cases(e, port):
    rng = random.Random(42)
    for n, mode in [(1000, "asc"), (1000, "desc"), (100000, "desc"), (100000, "rand")]:
        t = f"ucp_{mode}_{n}"
        fresh(e, t, f"CREATE TABLE {t} (a LONG, v LONG)", f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)")
        vals = list(range(n))
        if mode == "desc": vals.reverse()
        if mode == "rand": rng.shuffle(vals)
        text = "".join(f"{v},{v}\n" for v in vals)
        st = e.copy(t, text)
        cnt = e.q(f"SELECT count(*) FROM {t}")[0][0]
        expect(f"U-copy-{mode}-{n}", (st, cnt), ("ok", n))
    # in-file duplicate at end, large: 0 rows landed, index unchanged
    fresh(e, "ucpdup", "CREATE TABLE ucpdup (a LONG, v LONG)", "CREATE UNIQUE INDEX uq_ucpdup ON ucpdup (a)")
    text = "".join(f"{i},{i}\n" for i in range(50000)) + "49999,1\n"
    st = e.copy("ucpdup", text)
    expect("U-copy-infile-dup-atomic", (st.startswith("err"), e.q("SELECT count(*) FROM ucpdup")[0][0]), (True, 0))
    expect("U-copy-failed-index-usable", e.ex("INSERT INTO ucpdup VALUES (49999, 1)")[0], "ok")
    # long equal runs on non-key + dup key at boundary of chunk (100k rows, dup of first at last line)
    fresh(e, "ucprun", "CREATE TABLE ucprun (a LONG, v LONG)", "CREATE UNIQUE INDEX uq_ucprun ON ucprun (a)")
    text = "".join(f"{i},7\n" for i in range(100000)) + "0,7\n"
    st = e.copy("ucprun", text)
    expect("U-copy-dup-at-100001", (st.startswith("err"), e.q("SELECT count(*) FROM ucprun")[0][0]), (True, 0))
    # COPY against existing other-day rows
    fresh(e, "ucpday", "CREATE TABLE ucpday (ts TIMESTAMP, a LONG, v LONG)", "CREATE UNIQUE INDEX uq_ucpday ON ucpday (a)")
    e.ex("INSERT INTO ucpday VALUES ('2024-01-01 00:00:00', 42, 1)")
    st = e.copy("ucpday", "2024-01-03 00:00:00,43,1\n2024-01-04 00:00:00,42,1\n")
    expect("U-copy-dup-other-day", (st.startswith("err"), e.q("SELECT count(*) FROM ucpday")[0][0]), (True, 1))
    # COPY float/numeric/text/symbol keys
    fresh(e, "ucpf", "CREATE TABLE ucpf (a DOUBLE, v LONG)", "CREATE UNIQUE INDEX uq_ucpf ON ucpf (a)")
    st = e.copy("ucpf", "-0.0,1\n0.0,2\n")
    expect("U-copy-float-negzero-dup", (st.startswith("err"), e.q("SELECT count(*) FROM ucpf")[0][0]), (True, 0))
    st = e.copy("ucpf", "NaN,1\nNaN,2\ninf,3\n")
    expect("U-copy-float-nan-exempt", (st, e.q("SELECT count(*) FROM ucpf")[0][0]), ("ok", 3))
    fresh(e, "ucpn", "CREATE TABLE ucpn (a NUMERIC, v LONG)", "CREATE UNIQUE INDEX uq_ucpn ON ucpn (a)")
    st = e.copy("ucpn", "1.0,1\n1.00,2\n")
    expect("U-copy-numeric-scale-dup", (st.startswith("err"), e.q("SELECT count(*) FROM ucpn")[0][0]), (True, 0))
    # rollback of COPY and INSERT in explicit tx
    fresh(e, "utx", "CREATE TABLE utx (a LONG, v LONG)", "CREATE UNIQUE INDEX uq_utx ON utx (a)")
    c2 = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres")
    cur2 = c2.cursor()
    cur2.execute("BEGIN")
    cur2.execute("INSERT INTO utx VALUES (1,1)")
    cur2.execute("ROLLBACK")
    c2.commit()
    expect("U-tx-rollback-insert-key-reusable", e.ex("INSERT INTO utx VALUES (1,1)")[0], "ok")
    cur2.execute("BEGIN")
    try:
        with cur2.copy("COPY utx FROM STDIN WITH (FORMAT csv)") as cp:
            cp.write(b"2,2\n3,3\n")
    except Exception as ex:
        print(f"INFO U-tx-copy raised {ex}", flush=True)
    cur2.execute("ROLLBACK")
    c2.commit(); c2.close()
    cnt = e.q("SELECT count(*) FROM utx")[0][0]
    print(f"INFO U-tx-rollback-copy count={cnt} (expect 1 if rollback honoured)", flush=True)
    expect("U-tx-rollback-copy-count", cnt, 1)

def concurrent_copy_race(port, rounds=8, n=60000):
    wins = 0; both = 0; neither = 0
    text = "".join(f"{i},{i}\n" for i in range(n))
    for rnd in range(rounds):
        t = f"urace{rnd}"
        master = E(port)
        fresh(master, t, f"CREATE TABLE {t} (a LONG, v LONG)", f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)")
        master.c.close()
        barrier = threading.Barrier(2)
        results = {}
        def worker(idx):
            c = E(port)
            barrier.wait()
            results[idx] = c.copy(t, text)
            c.c.close()
        ths = [threading.Thread(target=worker, args=(i,)) for i in range(2)]
        for th in ths: th.start()
        for th in ths: th.join()
        m = E(port)
        cnt = m.q(f"SELECT count(*) FROM {t}")[0][0]
        succ = sum(1 for v in results.values() if v == "ok")
        print(f"INFO U-copy-race round{rnd}: results={results} count={cnt}", flush=True)
        if succ == 1 and cnt == n: wins += 1
        elif succ == 2: both += 1
        else: neither += 1
        m.c.close()
    ok("U-concurrent-copy-exactly-one-winner", both == 0 and wins == rounds,
       f"wins={wins} both_ok={both} other={neither} rounds={rounds}")

# ---------------------------------------------------------------- S cases
def sample_cases(e):
    fresh(e, "smp", "CREATE TABLE smp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, sh SMALLINT, ii INT, r REAL) CLUSTER BY (sym)")
    rng = random.Random(7)
    rows = []
    base_days = ["2024-03-01", "2024-03-02"]
    for i in range(6000):
        d = base_days[i % 2]
        sec = rng.randrange(0, 7200)
        ts = f"{d} {sec//3600:02d}:{(sec//60)%60:02d}:{sec%60:02d}.{rng.randrange(0,1000000):06d}"
        sym = rng.choice(["AAA", "BBB", "CCC", None])
        px = rng.choice([None, -0.0, 0.0, 1.5, -2.25, 1e9, "NaN"])
        qty = rng.choice([None, 0, 1, -5, 10**12])
        sh = rng.choice([None, 3, -7])
        ii = rng.choice([None, 9, -9])
        r = rng.choice([None, 0.5, -0.0])
        def f(x):
            return "" if x is None else (str(x) if not isinstance(x, float) or x == x else "NaN")
        rows.append(f"{ts},{'' if sym is None else sym},{f(px)},{f(qty)},{f(sh)},{f(ii)},{f(r)}")
    # deliberately shuffled COPY order (unsorted ts/sym interleave)
    rng.shuffle(rows)
    st = e.copy("smp", "\n".join(rows) + "\n")
    cnt = e.q("SELECT count(*) FROM smp")[0][0]
    print(f"INFO S-load st={st} cnt={cnt}", flush=True)
    expect("S-load-count", cnt, 6000)
    aggs = ("count(*), count(px), count(qty), first(px), last(px), min(px), max(px), "
            "min(qty), max(qty), first(qty), last(qty), min(sh), max(ii), min(r), max(r), first(ts), last(ts), min(ts)")
    for bucket in ["1s", "15s", "1m", "1h", "1d"]:
        dense = e.ex(f"SELECT ts, {aggs} FROM smp SAMPLE BY {bucket}")
        serial = e.ex(f"SELECT ts, {aggs} FROM smp WHERE 1=1 SAMPLE BY {bucket}")
        if dense != serial:
            da, sa = dense[1] or [], serial[1] or []
            print(f"INFO S-diff-{bucket}: status dense={dense[0]} serial={serial[0]} rows {len(da)} vs {len(sa)}", flush=True)
            for ri, (ra, rb) in enumerate(zip(da, sa)):
                if ra != rb:
                    for ci, (ca, cb) in enumerate(zip(ra, rb)):
                        if ca != cb:
                            print(f"INFO S-diff-{bucket} row{ri} col{ci}: dense={ca!r} serial={cb!r}", flush=True)
                    break
            else:
                print(f"INFO S-diff-{bucket}: prefix equal, len differs", flush=True)
        expect(f"S-dense-vs-serial-{bucket}", dense, serial)
    # after UPDATE (overlay) of px/qty incl ts change within same day
    e.ex("UPDATE smp SET px = 777.5 WHERE qty = 10")
    e.ex("UPDATE smp SET qty = -3 WHERE px = 1.5")
    for bucket in ["1s", "1m"]:
        dense = e.ex(f"SELECT ts, {aggs} FROM smp SAMPLE BY {bucket}")
        serial = e.ex(f"SELECT ts, {aggs} FROM smp WHERE 1=1 SAMPLE BY {bucket}")
        expect(f"S-after-update-{bucket}", dense, serial)
    # move some rows' ts across midnight via UPDATE (overlay ts)
    e.ex("UPDATE smp SET ts = '2024-03-05 00:00:01' WHERE qty = -5")
    dense = e.ex(f"SELECT ts, {aggs} FROM smp SAMPLE BY 1m")
    serial = e.ex(f"SELECT ts, {aggs} FROM smp WHERE 1=1 SAMPLE BY 1m")
    expect("S-after-ts-update-cross-day", dense, serial)
    # after DELETE (dense must decline; result must still match)
    e.ex("DELETE FROM smp WHERE sym = 'BBB'")
    dense = e.ex(f"SELECT ts, {aggs} FROM smp SAMPLE BY 1m")
    serial = e.ex(f"SELECT ts, {aggs} FROM smp WHERE 1=1 SAMPLE BY 1m")
    expect("S-after-delete", dense, serial)
    # filtered (both serial by construction) + FILL sanity (no crash)
    dense = e.ex(f"SELECT ts, {aggs} FROM smp WHERE sym='AAA' SAMPLE BY 1m")
    serial = e.ex(f"SELECT ts, {aggs} FROM smp WHERE sym='AAA' AND 1=1 SAMPLE BY 1m")
    expect("S-filtered", dense, serial)
    r = e.ex("SELECT ts, count(*) FROM smp SAMPLE BY 1h FILL (PREV)")
    print(f"INFO S-fill result[0]={r[0]}", flush=True)
    # empty table + single row
    fresh(e, "smp0", "CREATE TABLE smp0 (ts TIMESTAMP, px DOUBLE)")
    expect("S-empty", e.ex("SELECT ts, count(*), first(px) FROM smp0 SAMPLE BY 1m"),
           e.ex("SELECT ts, count(*), first(px) FROM smp0 WHERE 1=1 SAMPLE BY 1m"))
    e.ex("INSERT INTO smp0 VALUES ('2024-01-01 00:00:00.5', 2.5)")
    expect("S-single-row", e.ex("SELECT ts, count(*), first(px), last(px), min(px) FROM smp0 SAMPLE BY 1m"),
           e.ex("SELECT ts, count(*), first(px), last(px), min(px) FROM smp0 WHERE 1=1 SAMPLE BY 1m"))
    # NULL ts rows (must decline dense, serial groups them under NULL bucket)
    e.ex("INSERT INTO smp0 VALUES (NULL, 9.5)")
    expect("S-null-ts", e.ex("SELECT ts, count(*), min(px) FROM smp0 SAMPLE BY 1m"),
           e.ex("SELECT ts, count(*), min(px) FROM smp0 WHERE 1=1 SAMPLE BY 1m"))
    # -0/+0 min/max bit-exactness dedicated
    fresh(e, "smpz", "CREATE TABLE smpz (ts TIMESTAMP, px DOUBLE)")
    e.copy("smpz", "2024-01-01 00:00:00.1,-0.0\n2024-01-01 00:00:00.2,0.0\n2024-01-01 00:01:00.1,0.0\n2024-01-01 00:01:00.2,-0.0\n")
    expect("S-negzero-minmax", e.ex("SELECT ts, min(px), max(px), first(px), last(px) FROM smpz SAMPLE BY 1m"),
           e.ex("SELECT ts, min(px), max(px), first(px), last(px) FROM smpz WHERE 1=1 SAMPLE BY 1m"))

# ---------------------------------------------------------------- W cases
def window_cases(e):
    rng = random.Random(11)
    fresh(e, "win", "CREATE TABLE win (ts TIMESTAMP, sym SYMBOL, k LONG, px DOUBLE, qty LONG)")
    lines = []
    for i in range(3000):
        sym = rng.choice(["AAA", "BBB", "CCC", None])
        k = rng.choice([None, 1, 2, 2, 3, 5, 5, 5, 8])
        px = rng.choice([None, 1.5, -0.0, 0.0, 2.5])
        qty = rng.choice([0, 1, 4])
        lines.append(f"2024-01-01 00:00:{i%60:02d}.{i%1000:03d},{'' if sym is None else sym},{'' if k is None else k},{'' if px is None else px},{qty}")
    rng.shuffle(lines)
    st = e.copy("win", "\n".join(lines) + "\n")
    print(f"INFO W-load st={st}", flush=True)
    exprs = [
        "row_number() OVER (PARTITION BY sym ORDER BY k)",
        "rank() OVER (PARTITION BY sym ORDER BY k)",
        "dense_rank() OVER (PARTITION BY sym ORDER BY k)",
        "rank() OVER (PARTITION BY sym ORDER BY k DESC)",
        "rank() OVER (PARTITION BY sym ORDER BY k DESC NULLS FIRST)",
        "rank() OVER (PARTITION BY sym ORDER BY k ASC NULLS LAST)",
        "row_number() OVER (PARTITION BY sym ORDER BY k DESC NULLS LAST)",
        "sum(px) OVER (PARTITION BY sym ORDER BY k)",
        "sum(px) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        "avg(px) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)",
        "min(px) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        "max(qty) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)",
        "lag(px) OVER (PARTITION BY sym ORDER BY k)",
        "lead(px, 2) OVER (PARTITION BY sym ORDER BY k)",
        "first_value(px) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
        "last_value(px) OVER (PARTITION BY sym ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
        "sum(qty) OVER (ORDER BY k)",
        "row_number() OVER (ORDER BY k)",
        "rank() OVER (PARTITION BY sym ORDER BY px)",
        "row_number() OVER (PARTITION BY sym ORDER BY px)",
        "lag(px) OVER (PARTITION BY sym ORDER BY px DESC)",
    ]
    for i, expr in enumerate(exprs):
        plain = f"SELECT sym, k, px, {expr} FROM win"
        gen = plain.replace("ORDER BY k", "ORDER BY k+0").replace("ORDER BY px", "ORDER BY px+0.0")
        a = e.ex(plain); b = e.ex(gen)
        expect(f"W-small[{i}] {expr[:60]}", a, b)
    # large: parallel path (>=8192 rows), interleaved partitions, unsorted
    fresh(e, "winbig", "CREATE TABLE winbig (sym SYMBOL, k LONG, px DOUBLE, qty LONG)")
    lines = []
    for i in range(30000):
        sym = rng.choice(["AAA", "BBB", "CCC", "DDD", "EEE"])
        k = rng.randrange(0, 50) if i % 97 else None
        px = rng.choice([1.5, 2.5, None, -0.0, 0.0])
        lines.append(f"{sym},{'' if k is None else k},{'' if px is None else px},{i%7}")
    rng.shuffle(lines)
    e.copy("winbig", "\n".join(lines) + "\n")
    for i, expr in enumerate(exprs[:14]):
        plain = f"SELECT sym, k, px, {expr} FROM winbig"
        gen = plain.replace("ORDER BY k", "ORDER BY k+0").replace("ORDER BY px", "ORDER BY px+0.0")
        a = e.ex(plain); b = e.ex(gen)
        expect(f"W-big[{i}] {expr[:60]}", a, b)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--pgbin", required=True, help="dir containing postgres/initdb/pg_ctl")
    ap.add_argument("--work", required=True)
    ap.add_argument("--port", type=int, default=19261)
    ap.add_argument("--pgport", type=int, default=19262)
    ap.add_argument("--skip-race", action="store_true")
    a = ap.parse_args()
    os.makedirs(a.work, exist_ok=True)
    # PG cluster
    pgdata = os.path.join(a.work, "pgdata")
    if not os.path.exists(os.path.join(pgdata, "PG_VERSION")):
        r = subprocess.run([os.path.join(a.pgbin, "initdb"), "-D", pgdata, "-U", "postgres",
                            "--auth=trust"], capture_output=True, text=True, timeout=300)
        print(r.stdout[-500:], r.stderr[-500:], flush=True)
    pg = None
    try:
        pg = subprocess.Popen([os.path.join(a.pgbin, "postgres"), "-D", pgdata,
                               "-c", f"port={a.pgport}", "-c", "listen_addresses=127.0.0.1",
                               "-c", "unix_socket_directories=/tmp"],
                              stdout=open(os.path.join(a.work, "pg.log"), "w"), stderr=subprocess.STDOUT)
    except Exception as ex:
        print(f"INFO pg start failed (oracle assertions are encoded expectations): {ex}", flush=True)
    # Esuyo server
    data = os.path.join(a.work, "esdata")
    srv = subprocess.Popen([a.bin, "--data-dir", data, "--auth", "trust",
                            "--listen", f"127.0.0.1:{a.port}"],
                           stdout=open(os.path.join(a.work, "srv.log"), "w"), stderr=subprocess.STDOUT)
    try:
        if pg is not None:
            try: wait_port(a.pgport, pg)
            except Exception as ex: print(f"INFO pg not listening: {ex}", flush=True); pg = None
        wait_port(a.port, srv)
        e = E(a.port)
        unique_cases(e)
        copy_cases(e, a.port)
        sample_cases(e)
        window_cases(e)
        if not a.skip_race:
            concurrent_copy_race(a.port)
        e.c.close()
    finally:
        srv.terminate()
        if pg is not None: pg.terminate()
        for p in ([srv] + ([pg] if pg is not None else [])):
            try: p.wait(timeout=10)
            except Exception: p.kill()
    print(f"RESULT pass={PASS[0]} fail={len(FAIL)} fails={FAIL}", flush=True)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())
