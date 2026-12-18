#!/usr/bin/env python3
"""Create a true pre-compress3 scratch source for the negative control.

Two hunks are reverted in a COPY (never in the reviewed worktree):
  1. statement-time validator call passes only the live snapshot;
  2. tx_dml_effective_disk_rows resolves every committed/patched cell through
     the live snapshot (no typed-arena overrides, no dual resolution).
That is the pre-fix behaviour which produced review-cc F1/F2.
"""
import pathlib, shutil, sys

src = pathlib.Path(sys.argv[1])
dst = pathlib.Path(sys.argv[2])
shutil.rmtree(dst, ignore_errors=True)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target", ".git"))
p = dst / "src/sql/explicit_tx.rs"
t = p.read_text()

old_call = """                    &live_symbols,
                    staged_symbols.as_deref(),
                    Some(&candidate),
                    ov_clone.as_ref(),
                )?;"""
new_call = """                    &live_symbols,
                    None,
                    Some(&candidate),
                    ov_clone.as_ref(),
                )?;"""
assert t.count(old_call) == 1, f"call sites found: {t.count(old_call)}"
t = t.replace(old_call, new_call)

start = t.index("        // Dual id-space resolution (compress3):")
end = t.index("    Ok(rows)", start)
pre_fix = """        let row_count = source.row_count();
        let mut slices = Vec::with_capacity(schema.len());
        for idx in 0..schema.len() {
            slices.push(source.column_slice(schema, idx)?);
        }
        for pos in 0..row_count {
            if deleted.as_ref().is_some_and(|d| d.is_deleted(pos)) {
                continue;
            }
            let mut row = Vec::with_capacity(schema.len());
            for (idx, def) in schema.iter().enumerate() {
                row.push(crate::sql::exec::slice_value_at(slices[idx], pos, live_symbols, def));
            }
            rows.push(row);
        }
    }
"""
t = t[:start] + pre_fix + t[end:]
p.write_text(t)
print("PREFIX_SCRATCH_READY", dst, "- reverted 2 hunks (statement call + disk-row resolution)")
