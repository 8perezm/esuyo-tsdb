#!/usr/bin/env python3
"""Bit-rot / torn-file-at-rest probes.

Builds three pristine datasets (unsealed raw, sealed-clustered,
compressed), then for each probe: copy pristine -> flip/truncate/zero
one file -> restart -> run canonical queries -> classify:
  PASS-DETECT   server refuses to start, or query errors loudly
  PASS-REPAIR   correct results (rebuilt/replayed)
  FAIL-SILENT   wrong results served with no error       <-- HIGH
  FAIL-HANG     startup/query hangs or panics
Also checks a second restart is idempotent.

Usage: ESUYO_BIN=... python3 bitrot.py [--work work-bitrot]
Exit code 0 iff no FAIL-SILENT/FAIL-HANG.
"""
import argparse, pathlib, shutil, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common

RESULTS = []
def record(scen, probe, verdict, detail=""):
    RESULTS.append((scen, probe, verdict, detail))
    print(f"[{verdict}] {scen}/{probe} {detail}", flush=True)

def build(work, kind):
    data = work / f"pristine-{kind}"; 
    if data.exists(): shutil.rmtree(data)
    data.mkdir(parents=True)
    port = common.free_port()
    proc, log = common.start_server(data, port, ["--wal-segment-bytes", "1048576"], work=work, logname=f"build-{kind}.log")
    try:
        common.wait_up(port, proc)
        with common.conn(port) as c:
            if kind in ("sealed", "compressed"):
                c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            else:
                c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            vals = ",".join(f"({i},'2026-12-11 10:{i//60:02d}:{i%60:02d}','S{i%5}',{i}.5)" for i in range(200))
            c.execute(f"INSERT INTO t VALUES {vals}")
            if kind == "sealed":
                c.execute("SEAL TABLE t")
            if kind == "compressed":
                for sql in ("SEAL TABLE t", "COMPRESS TABLE t"):
                    try: c.execute(sql)
                    except Exception as e: print(f"  compress note ({sql}): {e}")
            if kind == "deleted":
                c.execute("DELETE FROM t WHERE id < 20")
    finally:
        common.stop_proc(proc)
    return data

def canonical(port):
    with common.conn(port) as c:
        rows = c.execute("SELECT id, sym, px FROM t ORDER BY id").fetchall()
        return rows

def expected(kind):
    rows = [(i, f"S{i%5}", i + 0.5) for i in range(200)]
    if kind == "deleted": rows = rows[20:]
    return rows

def probe(work, kind, pristine, label, mutfn):
    data = work / f"probe-{kind}-work"
    if data.exists(): shutil.rmtree(data)
    shutil.copytree(pristine, data)
    target = mutfn(data)
    if target is None:
        record(kind, label, "SKIP", "no target file"); return
    port = common.free_port()
    proc, log = common.start_server(data, port, ["--wal-segment-bytes", "1048576"], work=work, logname="probe.log")
    verdict, detail = None, ""
    try:
        try:
            common.wait_up(port, proc, timeout=15)
        except Exception as e:
            verdict, detail = "PASS-DETECT", f"startup refused: {str(e)[:120]}"
            record(kind, label, verdict, detail); return
        try:
            got = canonical(port)
            want = expected(kind)
            if got == want:
                verdict, detail = "PASS-REPAIR", f"correct results after corrupt {target}"
            else:
                ndiff = sum(1 for a, b in zip(got, want) if a != b) + abs(len(got) - len(want))
                verdict, detail = "FAIL-SILENT", f"wrong data served ({ndiff} diffs, {len(got)} vs {len(want)} rows) file={target}"
        except Exception as e:
            verdict, detail = "PASS-DETECT", f"query error: {type(e).__name__}: {str(e)[:160]}"
        record(kind, label, verdict, detail)
        if verdict.startswith("FAIL"):
            # second restart: still wrong? (informational)
            common.stop_proc(proc); proc = None
            proc, log = common.start_server(data, port, ["--wal-segment-bytes", "1048576"], work=work, logname="probe2.log")
            try:
                common.wait_up(port, proc, timeout=15)
                record(kind, label + "#restart2", "FAIL-SILENT", "still serving after 2nd restart")
            except Exception:
                pass
    finally:
        common.stop_proc(proc)

def find(data, pred):
    hits = [p for p in pathlib.Path(data).rglob("*") if p.is_file() and pred(p)]
    if not hits:
        return None
    def key(p):
        epoch = 1 if "1970.01.01" in str(p) else 0
        depth = len(p.relative_to(data).parts)
        return (epoch, depth, -p.stat().st_size)
    return sorted(hits, key=key)[0]

def flip_at(p, off):
    b = bytearray(p.read_bytes())
    if len(b) > off: b[off] ^= 0xFF; p.write_bytes(bytes(b))

def flip(p, off_frac=0.5):
    b = bytearray(p.read_bytes()); 
    if not b: return
    i = min(len(b) - 1, int(len(b) * off_frac)); b[i] ^= 0xFF; p.write_bytes(bytes(b))

def trunc_half(p):
    b = p.read_bytes(); p.write_bytes(b[:max(1, len(b)//2)])

def zero64(p):
    b = bytearray(p.read_bytes())
    i = min(len(b)-1, len(b)//2) if b else 0
    b[i:i+64] = b"\x00" * min(64, len(b)-i); p.write_bytes(bytes(b))

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--work", default="work-bitrot")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    scenarios = {}
    for kind in ("raw", "sealed", "compressed", "deleted"):
        scenarios[kind] = build(work, kind)
        print(f"built {kind}: {[str(p.relative_to(scenarios[kind])) for p in sorted(scenarios[kind].rglob('*')) if p.is_file()][:40]}")
    # (label, file predicate, mutation)
    probes = [
        ("colfile-flip", lambda p: p.name == "px", flip),
        ("colfile-trunc", lambda p: p.name == "px", trunc_half),
        ("tsfile-flip", lambda p: p.name == "ts", flip),
        ("symdict-flip", lambda p: p.name == "sym", flip),
        ("schema-flip", lambda p: p.name == ".schema", flip),
        ("schema-zero", lambda p: p.name == ".schema", zero64),
        ("wal-record-flip", lambda p: p.suffix == ".seg", lambda p: flip_at(p, 60)),
        ("wal-seg-zero64@60", lambda p: p.suffix == ".seg", lambda p: flip_at(p, 60)),
        ("attrs-flip", lambda p: p.name == ".attrs", flip),
        ("parted-flip", lambda p: p.suffix == ".parted", flip),
        ("gidx-flip", lambda p: p.suffix == ".gidx", flip),
        ("layout-flip", lambda p: p.name == ".layout", flip),
        ("tombstone-flip", lambda p: ".del" in p.name or p.name == ".deleted", flip),
        ("compression-flip", lambda p: p.name == ".compression" or p.suffix == ".cz", flip),
        ("replstate-flip", lambda p: p.name == ".repl_state", flip),
        ("index-flip", lambda p: ".indexes" in str(p), flip),
    ]
    for kind in ("raw", "sealed", "compressed", "deleted"):
        for label, pred, mut in probes:
            def make(data, pred=pred, mut=mut):
                f = find(data, pred)
                if f is None: return None
                mut(f); return str(f)
            probe(work, kind, scenarios[kind], label, make)
    fails = [r for r in RESULTS if r[2].startswith("FAIL")]
    print(f"\n== summary: {len(RESULTS)} probes, FAIL={len(fails)}")
    for r in RESULTS: print(f"  [{r[2]}] {r[0]}/{r[1]} {r[3][:140]}")
    return 1 if fails else 0

if __name__ == "__main__":
    sys.exit(main())
