#!/usr/bin/env python3
"""Generate maps/partition.toml from inventory JSON for src/partition.rs."""
import json
import sys
from collections import defaultdict

OVERRIDE = {
    "Partition": "partition_core", "LayoutDesc": "partition_core",
    "CompressionPlan": "partition_core", "CompressionState": "partition_core",
    "DecodedCache": "partition_core",
    "DeletedBitmap": "overlay", "DeletedPointer": "overlay",
    "DeletedState": "overlay", "DeletedPointerState": "overlay",
    "UpdatedColumnPatch": "overlay", "UpdatedPointer": "overlay",
    "UpdatedPointerState": "overlay", "UpdatedState": "overlay",
    "JournalReader": "journal", "CopyJournalRecord": "journal",
    "DeleteJournalPartition": "journal", "DeleteCommitRecord": "journal",
    "UpdateJournalPartition": "journal", "UpdateCommitRecord": "journal",
    "RecoveryReport": "recover", "ColumnChecksumStatus": "integrity",
    "ChecksumsSidecarState": "integrity", "PartitionChecksumReport": "integrity",
    "Crc32cStream": "integrity",
}

RULES = [
    ("recover", ["recover_", "gc_inert", "cleanup_partition", "verify_data_dir"]),
    ("journal", ["journal"]),
    ("overlay", ["deleted", "updated", "patch_cells", "load_word_window"]),
    ("integrity", ["crc", "checksum", "heal_proof", "body_crc",
                   "body_content", "verify_partition", "verify_sidecar",
                   "parse_checksums"]),
    ("segment", ["merge_segment", "merge_var", "publish_new_partition",
                 "truncate_partition", "seg_", "ts_sorted", "ts_value",
                 "read_var_offsets"]),
]

ORDER = ["partition_core", "overlay", "journal", "recover", "integrity",
         "segment"]


def classify(name):
    if name in OVERRIDE:
        return OVERRIDE[name]
    low = name.lower()
    for mod, subs in RULES:
        if any(s in low for s in subs):
            return mod
    return "partition_core"


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod", "macro"):
            continue
        if r["kind"] == "impl":
            mod = classify(r["impl_target"])
            entry = f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
        else:
            mod = classify(r["name"])
            entry = f"{r['kind']}:{r['name']}"
        mods[mod].append(entry)
        totals[mod] += r["lines"]
    for m in ORDER:
        print(f"{m:16s} {totals[m]:6d} lines {len(mods[m])} items", file=sys.stderr)
    out = ['rest = "partition_core"', ""]
    for m in ORDER:
        if m == "partition_core":
            continue
        out.append(f"[modules.{m}]")
        out.append("items = [")
        for e in mods[m]:
            out.append(f'    "{e}",')
        out.append("]")
        out.append("")
    sys.stdout.write("\n".join(out))


if __name__ == "__main__":
    main()
