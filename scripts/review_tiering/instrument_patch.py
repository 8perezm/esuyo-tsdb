#!/usr/bin/env python3
"""Patch a SCRATCH copy of src/tiering.rs (never the product tree) to add
an env-controlled SIGKILL at every tier_fault_checkpoint for crash testing."""
import sys, pathlib

p = pathlib.Path(sys.argv[1])
s = p.read_text()
needle = "fn tier_fault_checkpoint(name: &'static str) -> Result<()> {\n"
inject = """fn tier_fault_checkpoint(name: &'static str) -> Result<()> {
    if let Ok(v) = std::env::var("ESUYO_TEST_KILL_AT") {
        if v == name {
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL); }
        }
    }
"""
if 'ESUYO_TEST_KILL_AT' not in s:
    assert needle in s, "needle not found"
    s = s.replace(needle, inject, 1)
    p.write_text(s)
print("patched", p)
