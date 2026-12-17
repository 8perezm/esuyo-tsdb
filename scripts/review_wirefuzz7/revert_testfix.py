#!/usr/bin/env python3
"""Reconstruct the pre-fix tests/pg_protocol.rs from the fixed one.

The round-7 test fix wrapped two exhausted CopyOutStreams in `let fields = { .. }`
blocks so the streams are dropped before the next command.  This script removes
those blocks (de-indents them and moves `let fields = ...;` after the loop),
restoring the pre-fix state where the exhausted streams stay pinned to the end
of the test.  Used only on a temporary COPY of the source tree for the
test-bug reproduction; product/test files in the review worktree are untouched.
"""
import sys

src, dst = sys.argv[1:3]
lines = open(src, encoding="utf-8").read().split("\n")
out = []
i = 0
nfix = 0
while i < len(lines):
    if lines[i] == "    let fields = {":
        j = i + 1
        block = []
        while j < len(lines) and lines[j] != "    };":
            block.append(lines[j][4:] if lines[j].startswith("    ") else lines[j])
            j += 1
        if j >= len(lines):
            raise SystemExit("no closing brace")
        assert block[-1].strip() == "binary_copy_fields(&data)", block[-1]
        out.extend(block[:-1])
        out.append("    let fields = " + block[-1].strip() + ";")
        i = j + 1
        nfix += 1
    else:
        out.append(lines[i])
        i += 1
if nfix != 2:
    raise SystemExit(f"expected 2 fixed blocks, found {nfix}")
open(dst, "w", encoding="utf-8").write("\n".join(out))
print(f"reverted {nfix} blocks -> {dst}")
