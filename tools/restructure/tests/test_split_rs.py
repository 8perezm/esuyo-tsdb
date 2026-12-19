#!/usr/bin/env python3
"""Unit tests for tools/restructure/split_rs.py on synthetic files.

Run: python -m unittest discover -s tools/restructure/tests -v
(These tests exercise the tool only; compiling the split output is
covered by the Linux round-trips in docs/restructure/B0-report.md.)
"""
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOL = Path(__file__).resolve().parent.parent / "split_rs.py"
_spec = importlib.util.spec_from_file_location("split_rs_under_test", TOOL)
split_rs_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(split_rs_mod)

SOURCE = '''\
//! demo module docs
#![allow(dead_code)]

use std::collections::HashMap;

/// A point.
pub struct Point {
    x: i64,
    y: i64,
}

pub const ORIGIN: i64 = 7;

macro_rules! twice {
    ($e:expr) => {
        $e + $e
    };
}

fn helper() -> i64 {
    1
}

fn local_only() -> i64 {
    9
}

pub fn uses_local() -> i64 {
    local_only()
}

impl Point {
    pub fn new(x: i64, y: i64) -> Self {
        Self { x, y }
    }

    fn sum(&self) -> i64 {
        self.x + self.y
    }

    fn doubled(&self) -> i64 {
        twice!(self.sum())
    }
}

pub trait Describe {
    fn describe(&self) -> String;
}

impl Describe for Point {
    fn describe(&self) -> String {
        format!("{}:{}", self.x, helper())
    }
}

#[cfg(feature = "x")]
pub fn cfg_only() -> i64 {
    3
}

pub(crate) fn crate_visible() -> i64 {
    4
}

pub(super) fn super_visible() -> i64 {
    5
}

mod inner {
    pub fn inner_fn() -> i64 {
        super::helper()
    }
}

pub fn unmapped_new() -> i64 {
    42
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_works() {
        let p = Point { x: 1, y: 2 };
        assert_eq!(p.x, 1);
        let _m: HashMap<i64, i64> = HashMap::new();
    }
}
'''

MAP = '''\
rest = "core"

[modules.alpha]
items = [
    "struct:Point",
    "const:ORIGIN",
    "fn:helper",
    "fn:local_only",
    "fn:uses_local",
    "impl:Point",
    "impl:Point.new",
]

[modules.beta]
items = [
    "impl:Point.sum",
    "impl:Point.doubled",
    "trait:Describe",
    "impl:Describe for Point",
    "fn:cfg_only",
    "fn:crate_visible",
    "fn:super_visible",
    "mod:inner",
]
'''

EDGE_SOURCE = '''\
//! edge cases
pub(in crate::demo) fn in_path_visible() -> i64 {
    1
}

#[cfg(any(unix, windows))]
fn cfg_any() -> i64 {
    2
}

pub struct Tup(pub i64, i64);

impl Tup {
    pub fn get(&self) -> i64 {
        self.1
    }
}

#[derive(Debug)]
pub enum Choice {
    A(i64),
    B,
}

impl Choice {
    fn val(&self) -> i64 {
        match self {
            Choice::A(v) => *v,
            Choice::B => 0,
        }
    }
}

pub fn use_choice() -> i64 {
    Choice::B.val()
}
'''

EDGE_MAP = '''\
rest = "core"

[modules.alpha]
items = ["fn:in_path_visible", "struct:Tup", "enum:Choice", "impl:Choice"]

[modules.beta]
items = ["fn:cfg_any", "fn:use_choice", "impl:Tup"]
'''


PATH_SOURCE = '''\
//! path demo
pub struct Thing {
    pub v: i64,
}

fn target() -> i64 {
    1
}

fn ext_only() -> i64 {
    2
}

impl Thing {
    fn secret(&self) -> i64 {
        self.v + target()
    }

    pub fn open(&self) -> i64 {
        self.secret()
    }
}

pub struct Widget {
    pub w: i64,
}

impl Widget {
    fn amethod(&self) -> i64 {
        super::external_value() + self.w
    }

    pub fn bmethod(&self) -> i64 {
        self::target()
    }
}

pub fn caller() -> i64 {
    let t = Thing { v: super::external_value() };
    t.secret() + self::target()
}

mod inner {
    pub fn deep() -> i64 {
        self::local() + super::target()
    }

    fn local() -> i64 {
        3
    }
}
'''

PATH_MAP = '''\
rest = "core"

[modules.alpha]
items = [
    "struct:Thing",
    "fn:target",
    "fn:ext_only",
    "impl:Thing",
    "struct:Widget",
    "impl:Widget.amethod",
]

[modules.beta]
items = [
    "fn:caller",
    "mod:inner",
    "impl:Widget.bmethod",
]
'''

EXT_USAGE = '''\
pub fn ext_caller() -> i64 {
    ext_only()
}
'''

CLOSURE_SOURCE = '''\
//! closure demo
struct Hidden {
    pub v: i64,
}

type HiddenVec = Vec<Hidden>;

fn make_hidden() -> HiddenVec {
    vec![Hidden { v: 1 }]
}

pub struct Holder {
    pub items: HiddenVec,
}

pub fn caller() -> i64 {
    let h = Holder { items: make_hidden() };
    h.items[0].v
}
'''

CLOSURE_MAP = '''\
rest = "core"

[modules.alpha]
items = ["struct:Hidden", "type:HiddenVec", "fn:make_hidden", "struct:Holder"]

[modules.beta]
items = ["fn:caller"]
'''


def run_tool(*args):
    return subprocess.run([sys.executable, str(TOOL), *args],
                          capture_output=True, text=True)


class SplitCase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="split_rs_test_"))
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))

    def write_case(self, source, map_text):
        (self.tmp / "demo.rs").write_text(source, encoding="utf-8")
        (self.tmp / "map.toml").write_text(map_text, encoding="utf-8")
        return self.tmp / "demo.rs", self.tmp / "map.toml"

    def split(self, src, map_path, **kw):
        args = ["split", "--source", str(src), "--map", str(map_path),
                "--module-path", kw.get("module_path", "crate::demo")]
        if kw.get("keep_source"):
            args.append("--keep-source")
        for uf in kw.get("usage_files", []):
            args += ["--usage-file", str(uf)]
        return run_tool(*args)


class TestDemoSplit(SplitCase):
    def test_proofs_pass_and_structure(self):
        src, mapp = self.write_case(SOURCE, MAP)
        pristine = self.tmp / "pristine.rs"
        pristine.write_text(SOURCE, encoding="utf-8")
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = self.tmp / "demo"
        for name in ("mod.rs", "alpha.rs", "beta.rs", "core.rs", "tests.rs"):
            self.assertTrue((out / name).is_file(), name)
        self.assertFalse((self.tmp / "demo.rs").exists(),
                         "demo.rs must be replaced by demo/mod.rs")
        mod_rs = (out / "mod.rs").read_text(encoding="utf-8")
        alpha = (out / "alpha.rs").read_text(encoding="utf-8")
        beta = (out / "beta.rs").read_text(encoding="utf-8")
        core = (out / "core.rs").read_text(encoding="utf-8")
        tests = (out / "tests.rs").read_text(encoding="utf-8")
        # parent keeps uses, macro_rules, declarations, re-exports
        self.assertIn("use std::collections::HashMap;", mod_rs)
        self.assertIn("macro_rules! twice", mod_rs)
        self.assertIn("mod alpha;", mod_rs)
        self.assertIn("mod beta;", mod_rs)
        self.assertIn("#[cfg(test)]", mod_rs)
        self.assertIn("mod tests;", mod_rs)
        self.assertIn("pub use self::alpha::Point;", mod_rs)
        self.assertIn("pub(crate) use self::beta::crate_visible;", mod_rs)
        self.assertIn("pub use self::beta::cfg_only;", mod_rs)
        # macro definition did not move into a child
        self.assertNotIn("macro_rules! twice", alpha)
        self.assertNotIn("macro_rules! twice", beta)
        # children start from use super::*
        self.assertTrue(alpha.startswith("use super::*;"), alpha[:80])
        self.assertTrue(beta.startswith("use super::*;"), beta[:80])
        # cfg attribute travels with the re-export in the parent
        parent_lines = mod_rs.split("\n")
        idx = parent_lines.index("pub use self::beta::cfg_only;")
        self.assertIn('cfg(feature = "x")', parent_lines[idx - 1])
        # inner attributes stay in the parent
        self.assertIn("#![allow(dead_code)]", mod_rs)
        # impl split by method
        self.assertIn("fn new", alpha)
        self.assertIn("fn sum", beta)
        self.assertIn("impl Point", alpha)
        self.assertIn("impl Point", beta)
        # trait impl stays whole in beta
        self.assertIn("impl Describe for Point", beta)
        # nested mod moved intact
        self.assertIn("mod inner", beta)
        # tests extracted without the wrapper, body verbatim (indented)
        self.assertIn("    fn it_works()", tests)
        self.assertNotIn("mod tests", tests)
        # unmapped item landed in rest (core)
        self.assertIn("unmapped_new", core)
        # proofs on disk
        proof = json.loads((self.tmp / "demo.proof.json").read_text(encoding="utf-8"))
        self.assertTrue(proof["pass"], proof)
        self.assertGreater(proof["line_multiset"]["n_source_nonblank_lines"], 30)
        self.assertGreater(proof["item_set"]["n_items_before"], 15)
        manifest = json.loads((out / ".split-manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["unmapped_count"], 1)
        self.assertTrue(any("unmapped_new" in u for u in manifest["unmapped"]))
        # verify subcommand against pristine copy
        r2 = run_tool("verify", "--before", str(pristine),
                      "--manifest", str(out / ".split-manifest.json"),
                      "--after-dir", str(out))
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        self.assertIn("LINE-MULTISET proof: PASS", r2.stdout)
        self.assertIn("ITEM-SET proof: PASS", r2.stdout)

    def test_visibility_edits(self):
        src, mapp = self.write_case(SOURCE, MAP)
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        edits = json.loads((self.tmp / "demo.edits.json").read_text(encoding="utf-8"))
        vis_items = [e["item"] for e in edits if e["kind"] == "visibility"]
        # helper is used from beta (mod inner via super::, trait impl) and
        # from the tests extraction: must be widened to pub(super).
        alpha = (self.tmp / "demo" / "alpha.rs").read_text(encoding="utf-8")
        self.assertIn("pub(super) fn helper()", alpha)
        # struct fields x/y widened because beta/tests use them cross-module
        self.assertIn("pub(super) x: i64,", alpha)
        self.assertIn("pub(super) y: i64,", alpha)
        # local_only used only inside alpha: stays private, no edit
        self.assertIn("\nfn local_only()", alpha)
        self.assertNotIn("fn:local_only", vis_items)
        # pub(super) is rewritten to pub(in crate) in beta
        beta = (self.tmp / "demo" / "beta.rs").read_text(encoding="utf-8")
        self.assertIn("pub(in crate) fn super_visible()", beta)
        # every edit is recorded with before/after
        for e in edits:
            if e["kind"] == "visibility":
                self.assertNotEqual(e["before"], e["after"])
                self.assertTrue(e["before"].strip())

    def test_negative_control_detects_corruption(self):
        src, mapp = self.write_case(SOURCE, MAP)
        pristine = self.tmp / "pristine.rs"
        pristine.write_text(SOURCE, encoding="utf-8")
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = self.tmp / "demo"
        r2 = run_tool("negative-control", "--before", str(pristine),
                      "--manifest", str(out / ".split-manifest.json"),
                      "--after-dir", str(out))
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        self.assertIn("NEGATIVE CONTROL OK", r2.stdout)
        self.assertIn("corrupt one moved line", r2.stdout)
        self.assertIn("drop item", r2.stdout)

    def test_duplicate_map_entry_rejected(self):
        bad = MAP + '\n[modules.gamma]\nitems = ["fn:helper"]\n\n[modules.gamma2]\n'
        # gamma not declared in modules order conflict: use a fresh map
        bad = MAP.replace('rest = "core"', 'rest = "core"\n')
        bad = bad + '\n[modules.beta2]\nitems = ["fn:helper"]\n'
        src, mapp = self.write_case(SOURCE, bad)
        r = self.split(src, mapp, keep_source=True)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("listed for both", r.stdout + r.stderr)


class TestEdgeSplit(SplitCase):
    def test_pub_in_path_cfg_and_tuple_struct(self):
        src, mapp = self.write_case(EDGE_SOURCE, EDGE_MAP)
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = self.tmp / "demo"
        alpha = (out / "alpha.rs").read_text(encoding="utf-8")
        beta = (out / "beta.rs").read_text(encoding="utf-8")
        mod_rs = (out / "mod.rs").read_text(encoding="utf-8")
        self.assertIn("pub(in crate::demo) fn in_path_visible()", alpha)
        self.assertIn("pub(in crate::demo) use self::alpha::in_path_visible;", mod_rs)
        self.assertIn("#[cfg(any(unix, windows))]", beta)
        # .1 is used from beta (impl Tup::get), so field 1 widens; field 0
        # was already pub and is left alone.
        self.assertIn("pub struct Tup(pub i64, pub(super) i64);", alpha)
        self.assertIn("impl Choice", alpha)

    def test_inventory_counts(self):
        src, _mapp = self.write_case(SOURCE, MAP)
        r = run_tool("inventory", "--source", str(src),
                     "--module-path", "crate::demo")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        rows = json.loads(r.stdout)
        names = {(row["kind"], row["name"]) for row in rows}
        self.assertIn(("struct", "Point"), names)
        self.assertIn(("fn", "helper"), names)
        self.assertIn(("implmethod", "sum"), names)
        self.assertIn(("mod", "tests"), names)


class TestPathRewriteOps(unittest.TestCase):
    def rewrite(self, text):
        new, _edits = split_rs_mod.apply_ops(text, split_rs_mod.path_rewrite_ops(text))
        return new

    def test_super_gains_one_level(self):
        self.assertEqual(self.rewrite("fn f() { super::ext::x(); super::super::y(); }"),
                         "fn f() { super::super::ext::x(); super::super::super::y(); }")

    def test_self_becomes_super_outside_nested_mod(self):
        self.assertEqual(self.rewrite("fn f() { self::target(); }"),
                         "fn f() { super::target(); }")

    def test_self_kept_inside_nested_mod_super_still_shifted(self):
        src = "mod inner { fn f() { self::local(); super::target(); } }"
        self.assertEqual(self.rewrite(src),
                         "mod inner { fn f() { self::local(); super::super::target(); } }")

    def test_impl_prefix_path_shifted(self):
        self.assertEqual(self.rewrite("impl<super::Bound> Foo {"),
                         "impl<super::super::Bound> Foo {")

    def test_strings_and_comments_untouched(self):
        src = 'fn f() { let s = "super::nope"; /* self::nope */ super::yes(); }'
        self.assertEqual(self.rewrite(src),
                         'fn f() { let s = "super::nope"; /* self::nope */ super::super::yes(); }')


class TestPathRewriteSplit(SplitCase):
    def _split_path_case(self, with_usage):
        src, mapp = self.write_case(PATH_SOURCE, PATH_MAP)
        kw = {}
        usage_path = None
        if with_usage:
            usage_path = self.tmp / "ext_caller.rs"
            usage_path.write_text(EXT_USAGE, encoding="utf-8")
            kw["usage_files"] = [usage_path]
        r = self.split(src, mapp, **kw)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = self.tmp / "demo"
        alpha = (out / "alpha.rs").read_text(encoding="utf-8")
        beta = (out / "beta.rs").read_text(encoding="utf-8")
        mod_rs = (out / "mod.rs").read_text(encoding="utf-8")
        manifest = json.loads((out / ".split-manifest.json").read_text(encoding="utf-8"))
        edits = json.loads((self.tmp / "demo.edits.json").read_text(encoding="utf-8"))
        return alpha, beta, mod_rs, manifest, edits

    def test_path_rewrites_and_whole_impl_widening(self):
        alpha, beta, _mod_rs, manifest, edits = self._split_path_case(with_usage=False)
        # super:: gains one level everywhere in moved items
        self.assertIn("super::super::external_value()", beta)   # caller
        self.assertIn("super::super::external_value()", alpha)  # Widget.amethod (split impl)
        # self:: -> super:: at top level of a moved item
        self.assertIn("super::target()", beta)
        self.assertNotIn("self::target()", beta)
        self.assertNotIn("self::target()", alpha)
        # inside nested mod inner: self::local kept, super::target shifted
        self.assertIn("self::local()", beta)
        self.assertIn("super::super::target()", beta)
        # split impl landed in both modules
        self.assertIn("fn amethod", alpha)
        self.assertIn("fn bmethod", beta)
        # whole inherent impl (Thing, not split): private method used from
        # beta is widened to pub(super)
        self.assertIn("pub(super) fn secret", alpha)
        # proof accounting: path rewrites are recorded edit records
        path_edits = [e for e in edits if e["kind"] == "path_rewrite"]
        self.assertTrue(path_edits, edits)
        self.assertTrue(any("super::external_value()" in e["before"] and
                            "super::super::external_value()" in e["after"]
                            for e in path_edits), path_edits)
        self.assertTrue(manifest["proof"]["pass"], manifest["proof"])
        self.assertGreater(manifest["proof"]["line_multiset"]["path_rewrites"], 0)

    def test_usage_file_drives_widening_and_plain_reexport(self):
        alpha, _beta, mod_rs, manifest, _edits = self._split_path_case(with_usage=True)
        # ext_only is referenced only by the external usage file: widened in
        # alpha and re-exported by a plain (private) use in the parent, so
        # the pre-existing sibling submodule can still see it via super::
        self.assertIn("pub(super) fn ext_only()", alpha)
        self.assertIn("use self::alpha::ext_only;", mod_rs)
        self.assertNotIn("pub use self::alpha::ext_only;", mod_rs)
        self.assertTrue(any("ext_caller.rs" in u for u in manifest["extra_usage_files"]),
                        manifest["extra_usage_files"])

    def test_without_usage_file_ext_only_stays_private(self):
        alpha, _beta, mod_rs, _manifest, _edits = self._split_path_case(with_usage=False)
        self.assertIn("\nfn ext_only()", alpha)
        self.assertNotIn("use self::alpha::ext_only;", mod_rs)


IMPL_ONLY_SOURCE = '''\
//! impl-only first child demo
pub struct S {
    pub v: i64,
}

impl S {
    pub fn get(&self) -> i64 {
        self.v
    }
}

pub fn top() -> i64 {
    S { v: 1 }.get()
}
'''

IMPL_ONLY_MAP = '''\
rest = "core"

[modules.alpha]
items = ["impl:S"]

[modules.beta]
items = ["struct:S", "fn:top"]
'''


class TestNegativeControlImplOnlyChild(SplitCase):
    def test_negative_control_scans_child_files_for_droppable_item(self):
        # alpha.rs contains only the impl block; the drop control must
        # look in beta.rs for a droppable top-level item instead of
        # giving up.
        src, mapp = self.write_case(IMPL_ONLY_SOURCE, IMPL_ONLY_MAP)
        pristine = self.tmp / "pristine.rs"
        pristine.write_text(IMPL_ONLY_SOURCE, encoding="utf-8")
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = self.tmp / "demo"
        alpha = (out / "alpha.rs").read_text(encoding="utf-8")
        self.assertNotIn("struct S", alpha)
        self.assertIn("impl S", alpha)
        r2 = run_tool("negative-control", "--before", str(pristine),
                      "--manifest", str(out / ".split-manifest.json"),
                      "--after-dir", str(out))
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        self.assertIn("NEGATIVE CONTROL OK", r2.stdout)
        self.assertIn("from beta.rs", r2.stdout)


class TestTypeClosure(SplitCase):
    def test_private_types_reached_via_signatures_are_widened(self):
        src, mapp = self.write_case(CLOSURE_SOURCE, CLOSURE_MAP)
        r = self.split(src, mapp)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        alpha = (self.tmp / "demo" / "alpha.rs").read_text(encoding="utf-8")
        # beta names neither HiddenVec nor Hidden: they are reached only via
        # make_hidden's return type and Holder.items' field type, so the
        # type-closure pass must widen both (alias RHS -> element type).
        self.assertIn("pub(super) struct Hidden", alpha)
        self.assertIn("pub(super) type HiddenVec", alpha)
        self.assertIn("pub(super) fn make_hidden()", alpha)
        self.assertIn("pub struct Holder", alpha)


if __name__ == "__main__":
    unittest.main()
