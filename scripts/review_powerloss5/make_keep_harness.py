#!/usr/bin/env python3
"""Make a scratch harness copy that PRESERVES reconstructed node dirs."""
import pathlib
here = pathlib.Path(__file__).resolve().parent
src = (here.parent / "review_durability" / "raft_powerloss.py").read_text()
old = "        shutil.rmtree(recon_base, ignore_errors=True)"
new = ("        shutil.copytree(recon_base, work / (\"KEEP-recon\" + str(ci) + \"-p\" + str(phase)),\n"
       "                       dirs_exist_ok=True)")
assert old in src, "rmtree line not found"
here.joinpath("raft_powerloss_keep.py").write_text(src.replace(old, new))
print("wrote", here / "raft_powerloss_keep.py")
