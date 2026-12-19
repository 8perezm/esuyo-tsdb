#!/usr/bin/env python3
"""Round-3 fault build: SCRATCH copy of the fix src with env-triggered
SIGKILL pauses at EVERY startup-heal phase. Never touches the product
worktree. Copies ~/bench/wt-fix-powerloss3-srv/src/src to
~/bench/wt-fix-powerloss3-srv/fault-src6 and patches that copy only.

Env ESUYO_HEAL_HOOK=<phase> + ESUYO_HEAL_HOOK_FILE=<path>: the process
writes the phase name to the file, prints a marker, sleeps 300 s so the
test can SIGKILL it exactly at that phase.

Phases: pre_marker, post_marker, pre_truncate (per partition),
between_columns_<i> (after column i is cut, i=1..3 for the 4-column
workload; fired at the top of the next column iteration),
pre_sidecar_entry (rewrite closure entry, always), pre_sidecar (the
actual write_partition_checksums call; needs a planted sidecar),
post_sidecar (after the post-cut rewrite), post_heal (in raft.rs
after heal_excess_rows_beyond_log returns, before the Raft core).
"""
import pathlib, shutil

HOME = pathlib.Path.home()
SRC = HOME / "bench/wt-fix-powerloss3-srv/src"
DST = HOME / "bench/wt-fix-powerloss3-srv/fault-src6"
if DST.exists():
    shutil.rmtree(DST)
shutil.copytree(SRC, DST)

HELPER = '''
fn heal_fault_hook(phase: &str) {
    let Ok(want) = std::env::var("ESUYO_HEAL_HOOK") else { return };
    if want != phase { return; }
    if let Ok(f) = std::env::var("ESUYO_HEAL_HOOK_FILE") {
        let _ = std::fs::write(&f, phase);
    }
    eprintln!("[PL6-HEAL-HOOK] reached {} - sleeping for SIGKILL", phase);
    std::thread::sleep(std::time::Duration::from_secs(300));
}
'''

ap = DST / "src/repl/apply.rs"
s = ap.read_text()
assert "fn fold_proven_rows(" in s
s = s.replace("fn fold_proven_rows(", HELPER + "\nfn fold_proven_rows(", 1)
patches = [
    ("        if !marker_entries.is_empty() {",
     '        heal_fault_hook("pre_marker");\n        if !marker_entries.is_empty() {'),
    ("        for (table, date, proven_rows, physical) in plan {",
     '        heal_fault_hook("post_marker");\n        for (table, date, proven_rows, physical) in plan {'),
    ("        let rewrite_sidecar = |table: &str, date: Date, handle: &TableHandle| {",
     '        let rewrite_sidecar = |table: &str, date: Date, handle: &TableHandle| {\n            heal_fault_hook("pre_sidecar_entry");'),
    ("            if let Err(e) = crate::partition::write_partition_checksums(&storage, handle.schema()) {",
     '            heal_fault_hook("pre_sidecar");\n            if let Err(e) = crate::partition::write_partition_checksums(&storage, handle.schema()) {'),
    ("            match handle.truncate_partition_date(date, proven_rows) {",
     '            heal_fault_hook("pre_truncate");\n            match handle.truncate_partition_date(date, proven_rows) {'),
    ("                    rewrite_sidecar(&table, date, &handle);\n                }\n                Err(e) => eprintln!(",
     '                    rewrite_sidecar(&table, date, &handle);\n                    heal_fault_hook("post_sidecar");\n                }\n                Err(e) => eprintln!('),
]
for anchor, repl in patches:
    assert anchor in s, anchor
    s = s.replace(anchor, repl, 1)
ap.write_text(s)

rp = DST / "src/repl/raft.rs"
r = rp.read_text()
assert "pub async fn start_raft_node(" in r
r = r.replace("pub async fn start_raft_node(", HELPER.replace("heal_fault_hook", "heal_post_hook") + "\npub async fn start_raft_node(", 1)
anchor = "        engine.heal_excess_rows_beyond_log(coverage_seq)?;"
assert anchor in r
r = r.replace(anchor, anchor + '\n        heal_post_hook("post_heal");', 1)
rp.write_text(r)

tb = DST / "src/table.rs"
t = tb.read_text()
anchor = "        for definition in &self.schema {\n            let file_path = storage.join(&definition.name);\n            let Ok(meta) = fs::metadata(&file_path) else {"
assert anchor in t, "truncate loop anchor"
repl = ("        let mut pl6_col_i = 0usize;\n"
        "        for definition in &self.schema {\n"
        "            if pl6_col_i > 0 { Self::heal_column_hook(&format!(\"between_columns_{pl6_col_i}\")); }\n"
        "            pl6_col_i += 1;\n"
        "            let file_path = storage.join(&definition.name);\n"
        "            let Ok(meta) = fs::metadata(&file_path) else {")
t = t.replace(anchor, repl, 1)
assert "pub(crate) fn truncate_partition_to(" in t
t = t.replace("pub(crate) fn truncate_partition_to(", HELPER.replace("heal_fault_hook", "heal_column_hook") + "\n    pub(crate) fn truncate_partition_to(", 1)
tb.write_text(t)
print("PATCHED", DST)
