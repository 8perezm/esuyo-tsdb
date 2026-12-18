#!/usr/bin/env python3
"""Generate maps/ops.toml from `split_rs.py inventory` JSON for src/ops.rs.
Rules are by item name (durable across small edits); anything unmatched
falls to the rest module (core) and is reported by the tool."""
import json
import sys

METRICS = {
    "StatementKind", "STATEMENT_KIND_COUNT", "strip_leading_comments",
    "LATENCY_BUCKETS_SECS", "MetricsRegistry", "ConnectionGuard",
    "RegistrySnapshot", "GatewayNodeSnapshot", "MetricsSnapshot",
    "sanitize_label", "render_gauge", "render_prometheus", "readiness",
    "gateway_readiness", "HEALTH_COUNTER", "data_dir_writable",
    "count_partitions", "wal_bytes_in", "engine_snapshot",
    "gateway_snapshot", "MAX_REQUEST_BYTES", "MAX_CONCURRENT_REQUESTS",
    "REQUEST_TIMEOUT", "RESPONSE_TIMEOUT", "validate_metrics_addr",
    "parse_request_head", "SnapshotProvider", "MetricsServerHandle",
    "start_metrics_server", "handle_metrics_connection", "write_response",
    "memmem",
}
CHECKSUM = {
    "Crc32c", "crc32c", "SHA256_K", "Sha256", "h_to_hex", "sha256_hex",
    "copy_file_crc", "copy_file_crc_prefix", "copy_file_crc_impl",
    "file_crc", "prefix_crc32c",
}
BACKUP_WORDS = (
    "backup", "manifest", "restore", "verify", "archive", "lineage",
    "sidecar", "wal_", "segment_", "collect_tree", "scan_tree",
    "resolve_chain", "source", "partition", "mode_0", "0700", "0600",
    "destlock", "DestLock", "lock_", "orphan", "tighten", "create_dir",
    "create_parent", "absolute_lexical", "resolved_lexical", "path_has",
    "overlap", "rel_slash", "rel_path", "escape_rel", "unescape_rel",
    "ensure_target", "is_root_lock", "pid_alive", "unique_tmp",
    "mtime_ms", "sealed_", "refuse_corrupt", "sync_tree", "table_stats",
    "cleanup_", "effective", "resolved", "both", "DATA_DIR_LOCK_NAME",
    "BACKUP_MANIFEST_NAME", "BACKUP_DATA_DIR", "WAL_LINEAGE_FILE",
    "BackupReport", "RestoreReport", "VerifyReport", "ArchiveReport",
    "TableStat", "ManifestEntry", "Manifest", "SourceCheck", "FileHash",
    "SidecarVerdict", "sidecar_verdict", "check_source_file",
    "live_generation", "SourceFileJob", "FileOutcome", "EffectiveEntry",
    "ResolvedBackup", "OnlineBackupOptions", "PartitionSourceMeta",
    "collect_partition_metas", "has_data_evidence", "schema_column",
    "find_partition_dirs", "slash_rel", "written", "read_manifest",
    "write_seeded", "write_manifest", "parse_manifest",
)
IMPL_MODULE = {
    "MetricsRegistry": "metrics", "StatementKind": "metrics",
    "ConnectionGuard": "metrics", "RegistrySnapshot": "metrics",
    "MetricsServerHandle": "metrics", "Crc32c": "checksum",
    "Sha256": "checksum", "ResolvedBackup": "backup",
}


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = {"metrics": [], "checksum": [], "backup": []}
    for r in rows:
        if r["kind"] in ("use", "implmethod"):
            continue
        if r["kind"] == "mod":
            continue
        if r["kind"] == "impl":
            mod = IMPL_MODULE.get(r["impl_target"])
            if mod is None:
                continue
            key = f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
            mods[mod].append(key)
            continue
        name = r["name"]
        entry = f"{r['kind']}:{name}"
        if name in METRICS:
            mods["metrics"].append(entry)
        elif name in CHECKSUM:
            mods["checksum"].append(entry)
        elif any(w in name for w in BACKUP_WORDS) or name.startswith(
                ("backup", "restore", "verify", "archive", "collect_",
                 "scan_", "check_", "copy_valid", "read_archive",
                 "lock_backup", "set_backup", "cleanup_", "ensure_")):
            mods["backup"].append(entry)
    out = ['rest = "core"', ""]
    for mod in ("metrics", "checksum", "backup"):
        out.append(f"[modules.{mod}]")
        out.append("items = [")
        for e in mods[mod]:
            out.append(f'    "{e}",')
        out.append("]")
        out.append("")
    sys.stdout.write("\n".join(out))


if __name__ == "__main__":
    main()
