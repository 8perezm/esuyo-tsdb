#!/usr/bin/env python3
"""Cross-check CLI/env/SQLSTATE claims in the end-user docs against the binaries.

What it examines (all deterministic, no server needed):

1. Every long flag (``--name``) used on an ``esuyo-server`` or
   ``esuyo-gateway`` command line in the docs (shell fences and prose
   lines naming the binary, backslash continuations joined) must
   appear in that binary's ``--help`` output.
2. Every ``ESUYO_*`` environment variable named in the docs must
   appear in the binaries' ``--help`` text or somewhere under ``src/``.
3. The flag tables of the Command line page and the flags in ``--help``
   must be the same.
4. Every SQLSTATE-shaped code the docs attribute to a failure must
   appear as a literal somewhere under ``src/`` (codes the engine
   never emits anywhere are stale documentation).

Usage:

  esuyo-server --help > /tmp/server-help.txt
  esuyo-gateway --help > /tmp/gateway-help.txt
  python3 scripts/doc_checks/check_cli_claims.py \\
      --server-help /tmp/server-help.txt --gateway-help /tmp/gateway-help.txt

Exit 0 iff no claim failed; 1 on failures; 2 on setup errors.
Prints how many cases it examined (flags, env vars, SQLSTATEs).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

FLAG_RE = re.compile(r"--[a-z][a-z0-9-]*")
ENV_RE = re.compile(r"ESUYO_[A-Z][A-Z0-9_]*")
# SQLSTATE-shaped, backticked, with at least one digit (excludes words like `CYCLE`).
SQLSTATE_RE = re.compile(r"`((?=[0-9A-Z]*[0-9])[0-9A-Z]{5})`")
BINARY_RE = re.compile(r"\b(esuyo-server|esuyo-gateway)\b")


def logical_lines(text: str) -> list[str]:
    """Join backslash-continued lines (shell invocations span lines)."""
    out: list[str] = []
    buf = ""
    for line in text.splitlines():
        if buf:
            buf += " " + line.strip()
        else:
            buf = line
        if buf.rstrip().endswith("\\"):
            buf = buf.rstrip()[:-1]
            continue
        out.append(buf)
        buf = ""
    if buf:
        out.append(buf)
    return out


def help_flags(help_text: str) -> set[str]:
    return set(FLAG_RE.findall(help_text))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--server-help", required=True)
    ap.add_argument("--gateway-help", required=True)
    ap.add_argument("--root", default=str(Path(__file__).resolve().parent.parent.parent),
                    help="repo root containing README.md, services/website/, src/")
    args = ap.parse_args(argv)
    root = Path(args.root)

    try:
        server_help = Path(args.server_help).read_text(encoding="utf-8")
        gateway_help = Path(args.gateway_help).read_text(encoding="utf-8")
    except OSError as e:
        print(f"error: cannot read help text: {e}", file=sys.stderr)
        return 2

    known = {
        "esuyo-server": help_flags(server_help),
        "esuyo-gateway": help_flags(gateway_help),
    }
    # `admin backup/restore/verify/...` subcommand flags are not in the
    # top-level --help text; take them from the flag literals parsed in
    # the corresponding binary's source.
    for binary, src_rel in (("esuyo-server", "src/bin/esuyo-server.rs"),
                            ("esuyo-gateway", "src/bin/esuyo-gateway.rs")):
        p = root / src_rel
        if p.is_file():
            known[binary].update(FLAG_RE.findall(p.read_text(encoding="utf-8", errors="ignore")))
    help_blob = server_help + gateway_help

    src_text_parts: list[str] = []
    src_dir = root / "src"
    if src_dir.is_dir():
        for p in src_dir.rglob("*.rs"):
            try:
                src_text_parts.append(p.read_text(encoding="utf-8", errors="ignore"))
            except OSError:
                pass
    src_blob = "\n".join(src_text_parts)

    pages = sorted((root / "services" / "website" / "src" / "content").rglob("*.mdx"))
    if not pages:
        print("error: no documentation pages found under services/website/src/content", file=sys.stderr)
        return 2
    md_files = [root / "README.md"] + pages
    failures: list[str] = []
    flag_cases = 0
    env_vars: set[str] = set()
    sqlstates: dict[str, list[str]] = {}

    for path in md_files:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as e:
            print(f"error: cannot read {path}: {e}", file=sys.stderr)
            return 2
        for line in logical_lines(text):
            m = BINARY_RE.search(line)
            if not m:
                continue
            binary = m.group(1)
            if "cargo" in line[:m.start()]:
                continue  # `cargo build --bin esuyo-server`: flags are cargo's
            if "systemctl" in line[:m.start()]:
                continue  # `systemctl enable --now esuyo-server`: flags are systemctl's
            for flag in FLAG_RE.findall(line):
                if flag == "--flag":
                    continue  # generic placeholder in prose (`--flag value`)
                flag_cases += 1
                if flag not in known[binary]:
                    failures.append(f"{path.name}: {flag} not in `{binary} --help` :: {line.strip()[:100]}")
        env_vars.update(ENV_RE.findall(text))
        if path.name == "command-line.mdx":
            # The flag tables do not name the binary on each line.
            both = known["esuyo-server"] | known["esuyo-gateway"]
            on_page = {f for line in text.splitlines() if line.startswith("|") for f in FLAG_RE.findall(line)}
            flag_cases += len(on_page)
            for flag in sorted(on_page - both):
                failures.append(f"{path.name}: {flag} is in neither binary")
            for flag in sorted((help_flags(server_help) | help_flags(gateway_help)) - set(FLAG_RE.findall(text))):
                failures.append(f"{path.name}: {flag} is in --help but not on the page")
        if path.name == "functions.mdx":
            continue  # its tables show five-digit results, not SQLSTATEs
        for code in SQLSTATE_RE.findall(text):
            sqlstates.setdefault(code, []).append(path.name)

    # The example programs read variables of their own (ESUYO_HOST).
    examples = root / "services" / "website" / "examples"
    example_blob = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in examples.rglob("*")
                             if p.is_file() and "node_modules" not in p.parts) if examples.is_dir() else ""
    env_failures = [v for v in sorted(env_vars) if v not in help_blob and v not in src_blob and v not in example_blob]
    for v in env_failures:
        failures.append(f"env var {v} named in docs but absent from --help and src/")

    missing_states = [c for c in sorted(sqlstates) if c not in src_blob]
    for c in missing_states:
        failures.append(f"SQLSTATE {c} documented ({', '.join(sorted(set(sqlstates[c])))} ) but nowhere in src/")

    print(f"{flag_cases} binary flag uses examined; {len(env_vars)} env vars; "
          f"{len(sqlstates)} distinct documented SQLSTATEs")
    for f in failures:
        print(f"FAIL: {f}")
    print(f"{len(failures)} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
