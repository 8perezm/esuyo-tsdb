#!/usr/bin/env python3
"""Make a scratch source copy with compress4's dual resolver reverted.

Two exact edits reproduce review-cc2 F4 (the bug the dual tag fixed):
  1. explicit_tx.rs::dict_snapshot uses the FROZEN BEGIN base watermark
     instead of the current live dictionary for untagged ids.
  2. catalog.rs::SymSnapshot::get_str lets an untagged id at/above the
     watermark fall through to the overlay (the aliasing the guard removed).
Used only as a negative control: the differential must FAIL on this tree.
"""
import pathlib
import shutil
import sys

src = pathlib.Path(sys.argv[1])
dst = pathlib.Path(sys.argv[2])
shutil.rmtree(dst, ignore_errors=True)
shutil.copytree(src, dst)

p = dst / "src/sql/explicit_tx.rs"
t = p.read_text()
old = """        Some(std::sync::Arc::new(SymSnapshot::dual_merged(
            std::sync::Arc::clone(live_shared),
            live_len,
            std::sync::Arc::clone(arena),
        )))"""
new = """        let (base_shared, base_len) = self.dict_base.as_ref().unwrap();
        Some(std::sync::Arc::new(SymSnapshot::dual_merged(
            std::sync::Arc::clone(base_shared),
            *base_len,
            std::sync::Arc::clone(arena),
        )))"""
assert t.count(old) == 1, "explicit_tx dict_snapshot pattern not unique/found"
p.write_text(t.replace(old, new))

p = dst / "src/sql/catalog.rs"
t = p.read_text()
old = """        if self.dual {
            // Untagged id at/above the live watermark: not resolvable
            // here (a later live snapshot may know it). Never fall
            // through to the overlay — that was the F4 aliasing bug.
            return None;
        }
        let overlay = self.overlay.as_ref()?;"""
new = """        // NEGATIVE CONTROL: F4 aliasing restored (fall through to overlay).
        let overlay = self.overlay.as_ref()?;"""
assert t.count(old) == 1, "catalog get_str guard pattern not unique/found"
p.write_text(t.replace(old, new))
print("NEGCO_PATCH_OK", dst)
