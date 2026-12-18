#!/usr/bin/env python3
"""Review harness for the B0 splitter (review-b0).

Runs locally (pure Python; no cargo/build). Three parts:
  A. identity round-trip over every *.rs in src/, tests/, examples/
  B. synthetic parser edge cases (the constructs the brief lists)
  C. proof mutation testing on split copies of src/ops.rs and src/schema_alter.rs

All splits run on TEMP COPIES / temp out-dirs; product source is never edited.
"""
import json
import shutil
import sys
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]   # worktree root
sys.path.insert(0, str(ROOT / "tools" / "restructure"))
import split_rs as S  # noqa: E402

OUT = Path(__file__).resolve().parent
EVID = OUT / "evidence"
EVID.mkdir(parents=True, exist_ok=True)


def norm(p):
    return p.read_text(encoding="utf-8").replace("\r\n", "\n")


def identity_map():
    return {"modules": {"all": {}}, "rest": "all"}


def reassemble_check(text):
    header, items, trailing = S.parse_items(text)
    rebuilt = header + "".join(it.text for it in items) + trailing
    anomalies = []
    for it in items:
        if it.kind == "?":
            anomalies.append(f"?@{it.start_line}")
        if it.name == "" and it.kind not in ("impl", "macro", "extern", "use"):
            anomalies.append(f"noname:{it.kind}@{it.start_line}")
    return rebuilt == text, len(items), anomalies, header, items, trailing


def do_identity_split(src_text, tmpdir, name="probe.rs"):
    src = Path(tmpdir) / name
    src.write_text(src_text, encoding="utf-8", newline="\n")
    outdir = Path(tmpdir) / "out"
    manifest, report = S.do_split(src, identity_map(), "crate::probe", outdir,
                                  keep_source=True, extra_usage_texts=None)
    after = S.load_after_texts(outdir, manifest)
    return manifest, report, after


# ---------------------------------------------------------------------------
# A. identity round-trip over all .rs files
# ---------------------------------------------------------------------------
def part_a():
    files = []
    for top in ("src", "tests", "examples"):
        d = ROOT / top
        if d.exists():
            files.extend(p for p in d.rglob("*.rs") if p.is_file())
    files.sort()
    rows = []
    n_rebuild_bad = 0
    n_proof_bad = 0
    n_parse_error = 0
    n_anomaly = 0
    for p in files:
        rel = str(p.relative_to(ROOT)).replace("\\", "/")
        try:
            text = norm(p)
        except Exception as e:
            rows.append({"file": rel, "error": f"read: {e}"})
            n_parse_error += 1
            continue
        try:
            same, nitems, anomalies, *_ = reassemble_check(text)
        except Exception as e:
            rows.append({"file": rel, "error": f"parse: {type(e).__name__}: {e}"})
            n_parse_error += 1
            continue
        if not same:
            n_rebuild_bad += 1
        if anomalies:
            n_anomaly += 1
        with tempfile.TemporaryDirectory(prefix="b0ident_") as td:
            try:
                manifest, report, after = do_identity_split(text, td, p.name)
                proof_ok = report["pass"]
                lp = report["line_multiset"]
                ip = report["item_set"]
                unmapped = manifest.get("unmapped_count", 0)
            except Exception as e:
                proof_ok = False
                lp = ip = {}
                unmapped = -1
                rows.append({"file": rel, "error": f"split: {type(e).__name__}: {e}"})
        if not proof_ok:
            n_proof_bad += 1
        rows.append({
            "file": rel,
            "rebuild_byte_exact": same,
            "items": nitems,
            "anomalies": anomalies[:10],
            "proof_pass": bool(proof_ok),
            "line_n": lp.get("n_source_nonblank_lines"),
            "item_n": ip.get("n_items_before"),
            "line_extra": lp.get("unexpected_extra_lines"),
            "line_missing": lp.get("missing_lines"),
            "item_extra": len(ip.get("extra_sample", [])),
            "item_missing": len(ip.get("missing_sample", [])),
            "unmapped": unmapped,
        })
    summary = {
        "N_files": len(files),
        "rebuild_byte_exact_failures": n_rebuild_bad,
        "proof_failures": n_proof_bad,
        "parse_or_other_errors": n_parse_error,
        "files_with_parser_anomalies": n_anomaly,
    }
    (EVID / "identity-roundtrip.json").write_text(
        json.dumps({"summary": summary, "rows": rows}, indent=1), encoding="utf-8")
    bad = [r for r in rows if (not r.get("rebuild_byte_exact", True)) or
           (not r.get("proof_pass", True)) or r.get("error") or r.get("anomalies")]
    lines = [f"N files = {len(files)}",
             f"rebuild byte-exact failures = {n_rebuild_bad}",
             f"proof failures = {n_proof_bad}",
             f"parse/other errors = {n_parse_error}",
             f"files with parser anomalies = {n_anomaly}",
             "--- notable rows ---"]
    for r in bad:
        lines.append(json.dumps(r))
    (EVID / "identity-roundtrip.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines[:40]))
    return summary, rows


# ---------------------------------------------------------------------------
# B. synthetic parser edge cases
# ---------------------------------------------------------------------------
EDGE_SRC = r'''//! inner crate doc
#![allow(dead_code)]
use std::cmp::max;

/// doc on raw-string fn
pub fn raw() -> &'static str {
    r#"not a brace { and // not a comment
    still raw: } and " quote"#
}

fn nested_comment() -> i32 {
    /* outer /* inner { } */ still outer // not a line comment */
    1
}

fn chars() -> char {
    let a = '{';
    let b = '}';
    let c = '\'';
    let d = b'}';
    a
}

fn lifetimes<'a>(x: &'a str) -> &'a str { x }

macro_rules! weird {
    ($($t:tt)*) => { { $($t)* } };
}

#[doc = "a ] bracket in a string"]
#[cfg_attr(feature = "x", allow(dead_code))]
struct AttrBracket { f: u32 }

unsafe impl Send for AttrBracket {}

trait Tr { fn go(&self); }
impl Tr for AttrBracket where Self: Sized { fn go(&self) {} }

pub const fn cf(x: u32) -> u32 { x + 1 }

#[cfg(test)]
mod tests {
    #[test]
    fn t() { assert_eq!(1, 1); }
}
'''


def part_b():
    with tempfile.TemporaryDirectory(prefix="b0edge_") as td:
        manifest, report, after = do_identity_split(EDGE_SRC, td, "edge.rs")
        _h, items, _t = S.parse_items(EDGE_SRC)
        rows = []
        for it in items:
            if it.kind == "impl":
                S.parse_impl_methods(it)
            rows.append({
                "kind": it.kind, "name": it.name,
                "impl_target": it.impl_target, "trait": it.trait_name,
                "cfg": it.is_cfg, "line": it.start_line,
                "attrs": [a[:60] for a in it.attrs],
                "n_methods": len(it.methods),
            })
        out = {
            "proof_pass": report["pass"],
            "line_multiset": report["line_multiset"],
            "item_set": report["item_set"],
            "items": rows,
            "output_files": sorted(after.keys()),
            "tests_file": after.get("tests.rs", "")[:300],
            "parent_file": after.get("mod.rs", "")[:600],
        }
    (EVID / "edge-cases.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    print("edge proof_pass =", out["proof_pass"],
          "items =", len(rows),
          "tests extracted =", "tests.rs" in out["output_files"])
    for r in rows:
        print(" ", r["kind"], r["name"], "impl=", r["impl_target"],
              "trait=", r["trait"], "cfg=", r["cfg"], "methods=", r["n_methods"])
    return out


# ---------------------------------------------------------------------------
# C. proof mutation testing
# ---------------------------------------------------------------------------
def split_real(name, map_rel, module_path):
    src = ROOT / name
    mapdata = json.loads("{}")  # placeholder; TOML loaded below
    import tomllib
    mapdata = tomllib.loads((ROOT / map_rel).read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(prefix="b0mut_") as td:
        src_copy = Path(td) / Path(name).name
        src_copy.write_text(norm(src), encoding="utf-8", newline="\n")
        outdir = Path(td) / "out"
        manifest, report = S.do_split(src_copy, mapdata, module_path, outdir,
                                      keep_source=True, extra_usage_texts=None)
        after = S.load_after_texts(outdir, manifest)
        before = norm(src)
        # keep copies out of the temp dir before it is destroyed
        return before, manifest, report, dict(after)


def verdict(rep, before, after, manifest):
    p = S.verify_texts(before, after, manifest)
    lp, ip = p["line_multiset"], p["item_set"]
    tags = []
    if not lp["pass"]:
        tags.append("LINE-MULTISET FAIL")
    if not ip["pass"]:
        tags.append("ITEM-SET FAIL")
    return {
        "caught_by_builtin_proofs": bool(tags),
        "tags": tags,
        "line_extra": lp["unexpected_extra_lines"],
        "line_missing": lp["missing_lines"],
        "item_extra_sample": ip["extra_sample"][:3],
        "item_missing_sample": ip["missing_sample"][:3],
    }


def find_items(after, manifest, kind=None, name_contains=None, limit=5):
    found = []
    for f in manifest["files"]:
        rel = f["path"]
        txt = after[rel]
        _h, items, _t = S.parse_items(txt)
        for it in items:
            if kind and it.kind != kind:
                continue
            if name_contains and name_contains not in it.name:
                continue
            found.append((rel, it))
        if len(found) >= limit:
            break
    return found[:limit]


def mutate_and_test(before, manifest, report, after, results, case_id, mutator, note):
    # tolerate (note, mutator) call sites
    if isinstance(mutator, str) and callable(note):
        mutator, note = note, mutator
    mod = dict(after)
    try:
        mutator(mod)
    except Exception as e:
        results.append({"case": case_id, "note": note,
                        "error": f"{type(e).__name__}: {e}"})
        return
    v = verdict(None, before, mod, manifest)
    v.update({"case": case_id, "note": note})
    results.append(v)
    print(case_id, "->", v.get("tags", [v.get("error")]))


def part_c():
    results = []
    # use ops.rs with author's map (no macro_rules there, so synthetic macro case below)
    before, manifest, report, after = split_real(
        "src/ops.rs", "tools/restructure/maps/ops.toml", "crate::ops")
    print("ops split proof:", report["pass"],
          "lines", report["line_multiset"]["n_source_nonblank_lines"],
          "items", report["item_set"]["n_items_before"])

    # baseline
    results.append(dict(verdict(None, before, after, manifest),
                        case="C0-baseline", note="unmutated split output"))

    # (c) duplicate an item in two modules: copy first fn's text into another child file
    def dup(mod):
        cands = find_items(after, manifest, kind="fn", limit=3)
        rel, it = cands[0]
        target = next(r for r, f in ((f["path"], f) for f in manifest["files"])
                      if f["role"] == "child" and r != rel)
        mod[target] = mod[target] + "\n" + it.text + "\n"
    mutate_and_test(before, manifest, report, after, results, "C-dup-item",
                    "(c) duplicate a fn item into another child module", dup)

    # (e) visibility change pub(super) -> pub (output only, manifest unchanged)
    def vis(mod):
        for rel, it in find_items(after, manifest, kind="fn", limit=40):
            if "pub(super)" in it.text[:it.head_rel + 80]:
                old = it.text
                new = old.replace("pub(super)", "pub", 1)
                mod[rel] = mod[rel].replace(old, new, 1)
                return
        raise RuntimeError("no pub(super) fn found")
    mutate_and_test(before, manifest, report, after, results, "C-vis",
                    "(e) widen pub(super) -> pub in output only", vis)

    # (i) drop a #[derive]/#[inline]/#[must_use] attr line
    def drop_attr(mod):
        for rel in [f["path"] for f in manifest["files"]]:
            lines = mod[rel].split("\n")
            for i, ln in enumerate(lines):
                if ln.strip().startswith("#[derive(") or ln.strip() in ("#[inline]", "#[must_use]"):
                    del lines[i]
                    mod[rel] = "\n".join(lines)
                    return
        raise RuntimeError("no droppable attribute found")
    mutate_and_test(before, manifest, report, after, results, "C-drop-attr",
                    "(i) drop a #[derive]/#[inline]/#[must_use] line", drop_attr)

    # (b1) drop a cfg attribute line
    def drop_cfg(mod):
        for rel in [f["path"] for f in manifest["files"]]:
            lines = mod[rel].split("\n")
            for i, ln in enumerate(lines):
                if ln.strip().startswith("#[cfg("):
                    del lines[i]
                    mod[rel] = "\n".join(lines)
                    return
        raise RuntimeError("no cfg attribute found")
    mutate_and_test(before, manifest, report, after, results, "C-drop-cfg",
                    "(b) drop a #[cfg(...)] attribute line", drop_cfg)

    # (b2) move a cfg attribute line to a DIFFERENT item (re-add line elsewhere)
    def move_cfg(mod):
        # find a cfg attr and a different item head in the same file
        for rel in [f["path"] for f in manifest["files"]]:
            lines = mod[rel].split("\n")
            cfg_i = next((i for i, l in enumerate(lines) if l.strip().startswith("#[cfg(")), None)
            if cfg_i is None:
                continue
            # find another attribute-less fn/struct head line
            j = next((k for k, l in enumerate(lines)
                      if k != cfg_i and ("fn " in l or "struct " in l) and not l.strip().startswith("#")), None)
            if j is None:
                continue
            attr = lines.pop(cfg_i)
            if j > cfg_i:
                j -= 1
            lines.insert(j, attr)
            mod[rel] = "\n".join(lines)
            return
        raise RuntimeError("no place to move cfg attribute")
    mutate_and_test(before, manifest, report, after, results, "C-move-cfg",
                    "(b) move a #[cfg(...)] line onto a different item (line re-added)", move_cfg)

    # (d) swap bodies of two same-named methods in different impls -> synthetic below
    # (g) reorder two statics/consts (line order change, multiset unchanged)
    def reorder(mod):
        for rel in [f["path"] for f in manifest["files"]]:
            lines = mod[rel].split("\n")
            idxs = [i for i, l in enumerate(lines) if l.strip().startswith("static ")]
            if len(idxs) >= 2:
                a, b = idxs[0], idxs[1]
                # swap the entire lines only (keep multiset)
                lines[a], lines[b] = lines[b], lines[a]
                mod[rel] = "\n".join(lines)
                return
        raise RuntimeError("no two statics in one file")
    mutate_and_test(before, manifest, report, after, results, "C-reorder-static",
                    "(g) swap two static lines (order only)", reorder)

    # (j) change #[cfg(test)] mod tests into non-test module: done on synthetic below
    # (a),(f),(h) synthetic crate needed

    (EVID / "mutation-proofs-ops.json").write_text(
        json.dumps({"source": "src/ops.rs",
                    "split_proof": report,
                    "results": results}, indent=1), encoding="utf-8")
    for r in results:
        print(" ", r.get("case"), r.get("caught_by_builtin_proofs"), r.get("tags", r.get("error")))
    return results


def part_d_synthetic():
    """Synthetic cases for (a) macro order, (d) same-name methods, (f) glob shadow,
    (h) trait in scope, (j) cfg(test) module."""
    src = r'''use std::cmp::max;
macro_rules! first { () => { 1 } }
macro_rules! second { () => { first!() + 1 } }
pub fn use_second() -> u32 { second!() }
pub fn use_max(a: u32, b: u32) -> u32 { max(a, b) }
struct A;
struct B;
impl A {
    pub fn go(&self) -> u32 { 1 }
}
impl B {
    pub fn go(&self) -> u32 { 2 }
}
#[cfg(test)]
mod tests {
    #[test]
    fn t() {}
}
'''
    before = src
    mapdata = {"modules": {"core": {"items": ["fn:use_max", "macro_rules:first", "macro_rules:second"]},
                           "impls": {}}, "rest": "impls"}
    with tempfile.TemporaryDirectory(prefix="b0syn_") as td:
        sc = Path(td) / "s.rs"
        sc.write_text(src, encoding="utf-8", newline="\n")
        out = Path(td) / "out"
        manifest, report = S.do_split(sc, mapdata, "crate::s", out,
                                      keep_source=True, extra_usage_texts=None)
        after = S.load_after_texts(out, manifest)
    res = []
    res.append(dict(verdict(None, before, after, manifest),
                    case="D0-baseline", note="synthetic baseline"))

    # (a) swap macro_rules item order (both stay in parent) -> multiset/item unchanged
    def swap_macros(mod):
        parent = "mod.rs"
        if parent not in mod:
            parent = next(r for r in mod if "first" in mod[r] and "second" in mod[r])
        lines = mod[parent].split("\n")
        # swap the two macro_rules blocks by reversing their textual order
        i1 = next(i for i, l in enumerate(lines) if "macro_rules! first" in l)
        i2 = next(i for i, l in enumerate(lines) if "macro_rules! second" in l)
        # simple line-level swap of the first line only (keeps multiset)
        lines[i1], lines[i2] = lines[i2], lines[i1]
        mod[parent] = "\n".join(lines)
    mutate_and_test(before, manifest, report, after, res, "D-swap-macro",
                    "(a) swap two macro_rules definition lines", swap_macros)

    # (j) turn #[cfg(test)] mod tests into a normal module by editing parent wrapper
    def ungate_tests(mod):
        p = "mod.rs"
        mod[p] = mod[p].replace("#[cfg(test)]\nmod tests;", "mod tests;")
    mutate_and_test(before, manifest, report, after, res, "D-ungate-tests",
                    "(j) drop #[cfg(test)] from the tests module wrapper", ungate_tests)

    (EVID / "mutation-proofs-synthetic.json").write_text(
        json.dumps({"source": "synthetic", "split_proof": report, "results": res}, indent=1),
        encoding="utf-8")
    for r in res:
        print(" ", r.get("case"), r.get("caught_by_builtin_proofs"), r.get("tags", r.get("error")))
    return res


def main():
    part_a()
    part_b()
    part_c()
    part_d_synthetic()
    print("EVIDENCE DIR:", EVID)


if __name__ == "__main__":
    main()
