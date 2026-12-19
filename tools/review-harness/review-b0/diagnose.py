#!/usr/bin/env python3
"""Diagnose identity-round-trip proof failures and parser crashes."""
import sys, tempfile
from pathlib import Path
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "tools" / "restructure"))
import split_rs as S


def norm(p):
    return p.read_text(encoding="utf-8").replace("\r\n", "\n")


def show_proof(rel):
    text = norm(ROOT / rel)
    with tempfile.TemporaryDirectory(prefix="b0diag_") as td:
        sc = Path(td) / "p.rs"
        sc.write_text(text, encoding="utf-8", newline="\n")
        out = Path(td) / "out"
        try:
            m, rep = S.do_split(sc, {"modules": {"all": {}}, "rest": "all"},
                                "crate::p", out, keep_source=True)
        except Exception as e:
            print(rel, "SPLIT ERROR", type(e).__name__, e)
            return
        lp, ip = rep["line_multiset"], rep["item_set"]
        print("===", rel, "pass=", rep["pass"])
        print("  extra sample:", lp["extra_sample"][:6])
        print("  missing sample:", lp["missing_sample"][:6])
        print("  problems:", lp["problems"][:6])
        print("  item extra:", ip["extra_sample"][:4])
        print("  item missing:", ip["missing_sample"][:4])
        print("  unmapped:", m["unmapped"][:5], "count", m["unmapped_count"])


def show_crash(rel):
    text = norm(ROOT / rel)
    print("=== CRASH", rel)
    i = 0
    line = 1
    n = len(text)
    while i < n:
        nl = text.find("\n", i)
        le = n if nl < 0 else nl
        s = text[i:le].strip()
        if s == "" or s.startswith("//!") or s.startswith("#!["):
            i = le + 1 if nl >= 0 else n
            line += 1
            continue
        cs = i
        try:
            j = S.skip_trivia(text, i)
            end = S._item_end(text, j)
            chunk = text[cs:end]
            print(f"  item line~{line} ok len={end-j} head={chunk[:70]!r}")
            i = end
            line += chunk.count("\n")
        except Exception as e:
            print(f"  CRASH at line~{line}, offset {i}: {type(e).__name__}: {e}")
            print("  context:", repr(text[i:i+240]))
            return
    print("  no crash")


if __name__ == "__main__":
    for r in ["examples/bench_1b.rs", "examples/wj_bench.rs",
              "tests/ts_reference.rs", "tests/window_join.rs",
              "tests/hostile_fuzz.rs", "tests/ops.rs"]:
        show_proof(r)
    for r in ["src/sql/constraints.rs", "tests/catalog_meta.rs"]:
        show_crash(r)
