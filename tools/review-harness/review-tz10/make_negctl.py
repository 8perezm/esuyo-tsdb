#!/usr/bin/env python3
"""Build the negative-control scratch tree: make the one-entry assignment-cast
memo survive across statements (global Mutex instead of a function-local),
so memo_zones.py's setzone-between scenarios MUST fail.  Run on dev-02 with
the source tree root as argv[1]."""
import sys, os

root = sys.argv[1]
p = os.path.join(root, "src", "sql", "exec.rs")
s = open(p, encoding="utf-8").read()

anchor = "fn eval_update_assignments(\n"
assert anchor in s, "anchor missing"
static = ("// REVIEW-TZ10 NEGATIVE CONTROL: the memo survives across statements.\n"
          "static NEG_CONV_CACHE: std::sync::Mutex<Option<(u8, i64, Value)>> =\n"
          "    std::sync::Mutex::new(None);\n\n")
s = s.replace(anchor, static + anchor, 1)

old = "            let mut conv_cache: Option<(u8, i64, Value)> = None;\n"
new = ("            let mut conv_cache: Option<(u8, i64, Value)> =\n"
       "                NEG_CONV_CACHE.lock().expect(\"negctl lock\").clone();\n")
assert old in s, "cache init missing"
s = s.replace(old, new, 1)

old2 = ("                values.push(v);\n            }\n        }\n"
        "        out.push((*col_idx, values));\n")
new2 = ("                values.push(v);\n            }\n"
        "            *NEG_CONV_CACHE.lock().expect(\"negctl lock\") = conv_cache.clone();\n"
        "        }\n"
        "        out.push((*col_idx, values));\n")
assert old2 in s, "cache writeback point missing"
s = s.replace(old2, new2, 1)

open(p, "w", encoding="utf-8", newline="\n").write(s)
print("NEGCTL_PATCHED", p)
