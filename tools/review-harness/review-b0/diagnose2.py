#!/usr/bin/env python3
import sys, tempfile
from pathlib import Path
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "tools" / "restructure"))
import split_rs as S

SYN = '''use std::cmp::max;
macro_rules! first { () => { 1 } }
macro_rules! second { () => { first!() + 1 } }
pub fn use_second() -> u32 { second!() }
pub fn use_max(a: u32, b: u32) -> u32 { max(a, b) }
struct A; struct B;
impl A { pub fn go(&self) -> u32 { 1 } }
impl B { pub fn go(&self) -> u32 { 2 } }
#[cfg(test)]
mod tests { #[test] fn t() {} }
'''

def run(src, mapdata):
    with tempfile.TemporaryDirectory(prefix="b0d2_") as td:
        sc = Path(td) / "s.rs"; sc.write_text(src, encoding="utf-8", newline="\n")
        out = Path(td) / "out"
        m, rep = S.do_split(sc, mapdata, "crate::s", out, keep_source=True)
        print("pass", rep["pass"])
        lp, ip = rep["line_multiset"], rep["item_set"]
        print("extra", lp["extra_sample"][:8])
        print("missing", lp["missing_sample"][:8])
        print("problems", lp["problems"][:5])
        print("item extra", ip["extra_sample"][:4], "item missing", ip["missing_sample"][:4])
        print("files", sorted(m["files"]))
        print("mod.rs:\n", (out / "mod.rs").read_text(encoding="utf-8")[:800])

print("=== D synthetic")
run(SYN, {"modules": {"core": {"items": ["fn:use_max", "macro_rules:first", "macro_rules:second"]}}, "rest": "impls"})
print("=== EDGE")
import proof_harness as P
run(P.EDGE_SRC, P.identity_map())
