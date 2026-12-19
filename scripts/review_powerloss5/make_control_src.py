#!/usr/bin/env python3
"""Scratch 'pre-fix-equivalent' source: disable the three perf-relevant fixes.

This is an independent control, NOT a byte-exact pristine main build: it
copies the reviewed src to ~/bench/wt-review-powerloss4-srv/control-src and
(1) removes the two startup fix hooks (vote downgrade, excess-row heal) and
(2) reverts the fully-overlapping publish target from start_row+n back to
the physical count. The verify-data marker code stays but is dormant when
no heal runs. Product worktree is untouched.
"""
import pathlib, shutil
HOME = pathlib.Path.home()
SRC = HOME / "bench/wt-review-powerloss4-srv/src"
DST = HOME / "bench/wt-review-powerloss4-srv/control-src"
if DST.exists(): shutil.rmtree(DST)
shutil.copytree(SRC, DST, ignore=shutil.ignore_patterns("target", ".git"))

rp = DST / "src/repl/raft.rs"
s = rp.read_text()
for old in [
    "        downgrade_resumed_leader_vote(&meta, cfg.raft_id).map_err(Error::Io)?;",
    "        engine.heal_excess_rows_beyond_log(coverage_seq)?;",
]:
    assert old in s, old
    s = s.replace(old, "        /* [review-control] fix disabled */", 1)
rp.write_text(s)

ap = DST / "src/repl/apply.rs"
a = ap.read_text()
old = "return Ok(Some((Arc::clone(&handle), date, (start_row + n) as usize)));"
assert old in a
a = a.replace(old, "return Ok(Some((Arc::clone(&handle), date, current as usize)));", 1)
ap.write_text(a)
print("CONTROL_SRC_READY", DST)
