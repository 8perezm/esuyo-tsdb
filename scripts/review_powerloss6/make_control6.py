#!/usr/bin/env python3
"""Pre-fix-equivalent control source for speed A/B (reviewer F4 method):
copy the fixed tree and revert every statement-path-relevant fix:
vote downgrade, startup heal call, heal-marker advance/clear hooks,
and the fully-overlapping publish target. Not byte-exact main
(byte-exact main was not obtainable in this sandbox); marker/verify
code stays dormant. Runs only on the laptop scratch copy."""
import pathlib, shutil
HOME = pathlib.Path.home()
SRC = HOME / "bench/wt-fix-powerloss3-lap/src"
DST = HOME / "bench/wt-fix-powerloss3-lap/mainctrl-src"
if DST.exists(): shutil.rmtree(DST)
shutil.copytree(SRC, DST, ignore=shutil.ignore_patterns("target", ".git"))

rp = DST / "src/repl/raft.rs"
s = rp.read_text()
for old in [
    "        downgrade_resumed_leader_vote(&meta, cfg.raft_id).map_err(Error::Io)?;",
    "        engine.heal_excess_rows_beyond_log(coverage_seq)?;",
]:
    assert old in s, old
    s = s.replace(old, "        /* [pl6-control] fix disabled */", 1)
rp.write_text(s)

ap = DST / "src/repl/apply.rs"
a = ap.read_text()
for old in [
    "            self.advance_heal_proof(table, date, record_seq, start_row + n);\n",
    "        self.advance_heal_proof(table, date, record_seq, start_row + n);\n",
    "        self.clear_heal_proof_for_kind(&record.kind);\n",
]:
    assert old in a, old
    a = a.replace(old, "", 1)
old = "return Ok(Some((Arc::clone(&handle), date, (start_row + n) as usize)));"
assert old in a
a = a.replace(old, "return Ok(Some((Arc::clone(&handle), date, current as usize)));", 1)
ap.write_text(a)
print("CONTROL6_READY", DST)
