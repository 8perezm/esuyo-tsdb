#!/usr/bin/env python3
"""Resolve the one failed hunk of the scratch snap1+wedge3 trial merge.

The failed hunk is install_snapshot: wedge3 kept the old in-memory
receiver loop, snap1 replaces it with install_from_package_file.  Take
the snap1 body wholesale (as the author's hunk list prescribes).  This
only edits a SCRATCH copy under ~/bench, never the worktree.
"""
import pathlib
import sys

branch = pathlib.Path(sys.argv[1])
merged = pathlib.Path(sys.argv[2])

b = branch.read_text()
m = merged.read_text()
start = "        let engine = Arc::clone(&self.engine);\n"
end = "        install_res.map_err(|e| {\n"


def block(text, label):
    i = text.index("    async fn install_snapshot(")
    a = text.index(start, i)
    z = text.index(end, a)
    return a, z


ba, bz = block(b, "branch")
ma, mz = block(m, "merged")
m = m[:ma] + b[ba:bz] + m[mz:]
merged.write_text(m)
rej = merged.with_suffix(".rs.rej")
if rej.exists():
    rej.unlink()
print(f"RESOLVED install_snapshot: replaced {mz-ma} chars with {bz-ba}")
