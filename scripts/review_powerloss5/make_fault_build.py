#!/usr/bin/env python3
"""Create a SCRATCH source copy with env-triggered pauses in the startup heal.

Never touches the reviewed worktree: copies ~/bench/wt-review-powerloss4-srv/src
to ~/bench/wt-review-powerloss4-srv/fault-src and patches that copy only.
Env ESUYO_HEAL_HOOK=<phase> + ESUYO_HEAL_HOOK_FILE=<path> makes the process
write the phase name to the file, print a marker, then sleep 300 s so the
test can SIGKILL it exactly at that heal phase.
"""
import pathlib, shutil, sys
HOME = pathlib.Path.home()
SRC = HOME / "bench/wt-review-powerloss4-srv/src"
DST = HOME / "bench/wt-review-powerloss4-srv/fault-src"
if DST.exists(): shutil.rmtree(DST)
shutil.copytree(SRC, DST, ignore=shutil.ignore_patterns("target", ".git"))

HELPER = '''
fn heal_fault_hook(phase: &str) {{
    let Ok(want) = std::env::var("ESUYO_HEAL_HOOK") else {{ return }};
    if want != phase {{ return; }}
    if let Ok(f) = std::env::var("ESUYO_HEAL_HOOK_FILE") {{
        let _ = std::fs::write(&f, phase);
    }}
    eprintln!("[REVIEW-HEAL-HOOK] reached {} - sleeping for SIGKILL", phase);
    std::thread::sleep(std::time::Duration::from_secs(300));
}}
'''

ap = DST / "src/repl/apply.rs"
s = ap.read_text()
assert "fn fold_proven_rows(" in s
s = s.replace("fn fold_proven_rows(", HELPER + "\nfn fold_proven_rows(", 1)
for anchor, phase in [
    ("        if !marker_entries.is_empty() {", "pre_marker"),
    ("        for (table, date, proven_rows, physical) in plan {", "post_marker"),
    ("            if let Err(e) = crate::partition::write_partition_checksums(&storage, handle.schema()) {", "pre_sidecar"),
    ("            match handle.truncate_partition_date(date, proven_rows) {", "pre_truncate"),
]:
    assert anchor in s, anchor
    s = s.replace(anchor, f'        heal_fault_hook("{phase}");\n' + anchor, 1)
ap.write_text(s)

tb = DST / "src/table.rs"
t = tb.read_text()
assert "        for definition in &self.schema {" in t
t = t.replace("        for definition in &self.schema {",
              HELPER.replace("heal_fault_hook", "heal_column_hook").replace(
                  '"phase"', '"between_columns"') +
              "\n        let mut review_col_i = 0usize;\n"
              "        for definition in &self.schema {\n"
              "            review_col_i += 1;\n"
              "            if review_col_i == 1 { heal_column_hook(\"between_columns\"); }", 1)
tb.write_text(t)
print("PATCHED", DST)
