#!/usr/bin/env python3
"""Scratch pre-fix-equivalent source on the laptop (same three reversions)."""
import pathlib, shutil, sys
src = pathlib.Path(sys.argv[1]); dst = pathlib.Path(sys.argv[2])
if dst.exists(): shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target", ".git"))
rp = dst / "src/repl/raft.rs"; s = rp.read_text()
for old in ["        downgrade_resumed_leader_vote(&meta, cfg.raft_id).map_err(Error::Io)?;",
            "        engine.heal_excess_rows_beyond_log(coverage_seq)?;"]:
    assert old in s, old
    s = s.replace(old, "        /* [review-control] fix disabled */", 1)
rp.write_text(s)
ap = dst / "src/repl/apply.rs"; a = ap.read_text()
old = "return Ok(Some((Arc::clone(&handle), date, (start_row + n) as usize)));"
assert old in a
ap.write_text(a.replace(old, "return Ok(Some((Arc::clone(&handle), date, current as usize)));", 1))
print("LAP_CONTROL_READY", dst)
