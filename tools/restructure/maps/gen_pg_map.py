#!/usr/bin/env python3
"""Generate maps/pg.toml from inventory JSON for src/pg/mod.rs."""
import json
import sys
from collections import defaultdict

OVERRIDE = {
    "PgConfig": "auth", "AuthMode": "auth", "EsuyoAuthSource": "auth",
    "TrustStartupHandler": "auth", "EnumStartupHandler": "auth",
    "ServerInner": "server", "ServerHandle": "server",
    "SessionState": "session", "PgSessionRegistration": "session",
    "RoleConnReservation": "session", "DeferredExecutes": "session",
    "CancelShared": "cancel", "QueryCancel": "cancel",
    "Backend": "query", "StreamStatementRecorder": "query",
    "EsuyoCopyHandler": "copy_resp", "RowBatchStream": "encoding",
    "BytesMutWriter": "encoding", "PgStatement": "params",
    "PgQueryParser": "params", "EsuyoParamProvider": "session",
    "CancelHandle": "cancel",
}

RULES = [
    ("copy_resp", ["copy", "subscription_response"]),
    ("cancel", ["cancel"]),
    ("auth", ["auth", "scram", "startup_handler", "salt", "random_bytes",
              "hex_lower", "mock_scram", "stable_scram"]),
    ("server", ["frame", "accept_loop", "too_many_connections",
                "per_connection", "serve", "start"]),
    ("classify", ["classify", "parse_", "split_top_level", "strip_leading",
                  "first_word", "next_token", "dollar_tag", "sql_has",
                  "err_info", "map_engine_error"]),
    ("session", ["session", "wire_log", "lock_session", "end_tx",
                 "startup_param", "seed_params", "feed_reported",
                 "validate_set", "validate_style", "accepted_set",
                 "set_names", "resolve_session", "enter_session"]),
    ("params", ["decode", "infer_text", "param_error", "placeholder",
                "pg_type", "field_format", "statement_timeout",
                "memory_limit", "timestamp_precision", "pg_array",
                "array_binary"]),
    ("encoding", ["encode", "put_", "command_tag", "query_response",
                  "fields_from", "row_", "civil_from", "d7_field"]),
    ("query", ["handle_sql", "deferred", "sql_preview", "sql_is_backup",
               "store_parsed", "quote_ident"]),
]

ORDER = ["auth", "server", "session", "classify", "query", "copy_resp",
         "encoding", "params", "cancel"]


def classify(name):
    if name in OVERRIDE:
        return OVERRIDE[name]
    low = name.lower()
    for mod, subs in RULES:
        if any(s in low for s in subs):
            return mod
    return "core"


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod", "macro"):
            continue
        if r["kind"] == "impl":
            mod = OVERRIDE.get(r["impl_target"]) or classify(
                f"{r['trait']} for {r['impl_target']}")
            if mod == "core":
                mod = classify(r["impl_target"])
            entry = f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
        else:
            mod = classify(r["name"])
            entry = f"{r['kind']}:{r['name']}"
        mods[mod].append(entry)
        totals[mod] += r["lines"]
    print(f"core(rest) {totals['core']} lines {len(mods['core'])} items", file=sys.stderr)
    for m in ORDER:
        if m in mods:
            print(f"{m:12s} {totals[m]:6d} lines {len(mods[m])} items", file=sys.stderr)
    out = ['rest = "core"', ""]
    for m in ORDER:
        if m not in mods:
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
