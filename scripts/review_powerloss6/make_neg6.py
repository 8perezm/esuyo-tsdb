#!/usr/bin/env python3
"""Negative control (round-3 proof 5): scratch copy with the F1 bug
reintroduced — heal-marker skip in wal_append_behind_issues back to
UNBOUNDED (`seq > floor` only) and the heal-proven floor check
removed. The tamper test MUST fail against this binary (zeroed
healed partition verifies rc=0), proving the real test can fail.
Runs only on the laptop scratch copy; never touches the worktree."""
import pathlib, re, shutil
HOME = pathlib.Path.home()
SRC = HOME / "bench/wt-fix-powerloss3-lap/src"
DST = HOME / "bench/wt-fix-powerloss3-lap/neg-src6"
if DST.exists():
    shutil.rmtree(DST)
shutil.copytree(SRC, DST, ignore=shutil.ignore_patterns("target", ".git"))

p = DST / "src/partition.rs"
s = p.read_text()
pat = re.compile(
    r"if seq > \*floor\s*&& seq > state\.applied_seq\s*"
    r"&& \*start_row >= \*proven_end\s*&& meta\.rows == \*proven_end"
)
s2, n = pat.subn("if seq > *floor /* [neg6] unbounded skip reintroduced */", s)
assert n == 1, f"skip condition replacements={n}"
# Remove the heal-proven floor block: from its comment to just
# before the function's final `issues` return.
start = s2.index("    // Heal-proven floor (round 3):")
end = s2.index("\n    issues\n}", start)
s2 = s2[:start] + s2[end + 1:]
assert "heal-proven" not in s2.split("fn wal_append_behind_issues")[1].split("issues\n}")[0]
p.write_text(s2)
print("NEG6_READY", DST)
