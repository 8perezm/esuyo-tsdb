# tools/restructure — the file splitter (step B0)

`split_rs.py` splits one big Rust file into a module folder by pure moves,
and proves it (line-multiset + item-set proofs, plan rule 6). Maps live in
`maps/*.toml`; `gen_*_map.py` scripts show how each map was derived from an
inventory (not needed to rerun). Dry-run evidence: `docs/restructure/`.

## What the tool does

Given `--source FILE.rs`, `--map MAP.toml`, `--module-path crate::...`:

- parses top-level items (with leading attributes/doc/inner comments),
  flags `#[cfg(...)]` items, macro_rules/macro invocations, `impl` blocks
  (inherent impls can be split by method when the map lists
  `impl:Type.method` entries landing in >1 module; trait impls never split);
- writes `<stem>/mod.rs` (or keeps `mod.rs` as parent) + one file per
  mapped module + `tests.rs` for an extracted `#[cfg(test)] mod tests`
  block (body verbatim, wrapper lines removed and listed), and deletes the
  original `<stem>.rs`;
- parent keeps all `use` items, `macro_rules!`, top-level macro
  invocations and pre-existing `mod x;` declarations, gains `mod x;`
  declarations and visibility-mirroring `pub use`/`pub(crate) use`/
  `pub(in …) use` re-exports so every existing path (`crate::sql::exec::foo`)
  stays valid;
- each child starts with `use super::*;` (never trimmed by the tool);
- items used from a sibling module are widened (`pub(super)`), `pub(super)`
  items are rewritten to `pub(in <parent path>)`, private struct fields and
  private inherent-impl methods used cross-module are widened, private
  types reachable only through the signatures of exposed items (field
  types, alias RHS chains, fn param/return types, inherent-impl method
  signatures — a fixpoint closure) are widened, and relative
  paths are shifted one level (`super::` gains a `super::`; `self::` becomes
  `super::` outside nested `mod` bodies, where `self::` still means the
  nested mod) — every such change is one line-pair in the edits file
  (`<stem>.edits.json`, kinds `visibility` / `path_rewrite`), the only
  non-move changes;
- references from pre-existing sibling submodule files that stay in place
  (e.g. `src/sql/exec/agg_expr.rs` when splitting `exec.rs`) are counted as
  cross-module usage automatically (sibling `*.rs` files are discovered),
  and extra files can be given with repeatable `--usage-file PATH`
  (`--no-auto-usage` turns discovery off); the files used are listed in the
  manifest as `extra_usage_files`;
- items with no map entry go to the `rest` module and are listed in the
  proof report (`unmapped`), never dropped.

Built-in proofs (run on every split; non-zero exit on failure): (1)
line-multiset: non-blank source lines == new files' lines, ignoring only
tool-added design lines, listed removed lines, and edit before/after
lines; (2) item-set: (module path mapped through split modules, kind,
name / impl target) identical before/after. Both print N.
`negative-control` subcommand corrupts one moved line and drops one item
in memory copies and requires both proofs to fail.

The tool also needs the cargo-side proofs (not run by the tool itself):
`cargo_proofs.sh` in this directory runs check + `cargo test -- --list`
under flock on a Linux host. Compare the sorted `--list` output before
and after (extract `: test$` lines, sort, diff must be empty).

## Leader rerun on the day (real split step)

Work on a Linux scratch copy first (never build on Windows; see
worker-rules/MACHINES.md for hosts, flock, environment line), then in the
repo worktree on the step branch.

1. Freeze the file: no other branch edits it during the step.
2. Refresh the inventory and check for new items:
   `python3 tools/restructure/split_rs.py inventory --source src/sql/exec.rs --module-path crate::sql::exec`
   Diff item names against the map's entries. New items are fine — they
   land in `rest` and are printed as unmapped — but read the list: move
   any that clearly belong to a family by adding their names to that
   module's `items` in the map (name-based, so this is the only map edit
   a rerun should need).
3. Capture the before-state on the scratch copy: pristine file copy +
   `cargo_proofs.sh <scratch> before`.
4. Run the split in the scratch copy:
   `python3 tools/restructure/split_rs.py split --source src/sql/exec.rs --map tools/restructure/maps/exec.toml --module-path crate::sql::exec`
   Require: LINE-MULTISET PASS, ITEM-SET PASS, exit 0. Read
   `unmapped` in `src/sql/exec.proof.json` and every entry in
   `src/sql/exec.edits.json` (visibility and path-rewrite edits only).
   Run this on a pristine tree: sibling-submodule auto-discovery reads
   any pre-existing `*.rs` files next to the target, so a tree already
   containing a previous split's generated files would over-widen.
5. `split_rs.py negative-control --before <pristine> --manifest src/sql/exec/.split-manifest.json --after-dir src/sql/exec` — require OK.
6. `cargo_proofs.sh <scratch> after`; diff sorted test lists (empty).
   Run the targeted test set for the file (see B0 report per file).
7. Repeat 3–6 in the real worktree for the step commit. Commits:
   (a) the move (`git mv`-equivalent: delete `exec.rs`, add `exec/*`),
   (b) separate commit with only the visibility/path-rewrite edits from
   the edits file.
8. Review checklist: proofs PASS with N printed; edits file contains only
   visibility/path_rewrite/unwrap/impl-split entries; `git diff --stat` shows no other
   src changes; `cargo fmt --check` clean (run `cargo fmt` on the new
   files only if the extracted `tests.rs` indentation trips it — that is
   a whitespace-only follow-up, re-run proofs after); clippy clean except
   possibly unused-import warnings on parent plain re-exports (delete
   those lines only, re-run proofs); full suite identical.

## Limitations

- Usage detection is textual (comment/string-stripped word search):
  inference-only references (private type used via fields without naming
  it) can be missed; the compiler will point at them and the fix is a
  listed `pub(super)` field/item widening, re-run from step 4.
- The first top-level `{` is taken as an item body; const-generic
  `{ expr }` in a head would misparse (proofs would fail loudly).
- Nested `mod inner { }` items move whole; `super::` references inside
  them gain one level (they now resolve through the new module to the
  parent), while `self::` inside them is left alone.
- Inference-only method calls on private inherent impls whose type name
  never appears in the calling module are still textually detectable by
  method name (whole-impl private methods used from a sibling module are
  widened); a method name that collides with an unrelated local item can
  cause one spurious, listed widening.
- Rust tool in `itemtool/` was not built: the Python tool covers the
  plan's rule-7 contract ("split_rs.py (or a small standalone Rust tool
  …)"), and the leader approved `syn` only if the Rust route were used.
