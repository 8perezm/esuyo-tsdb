#!/usr/bin/env python3
"""Run the SQL examples from README.md and docs/USER-GUIDE.md against a
live esuyo-server and fail on any error the docs do not announce.

Extracts every ```sql fenced block from both files (in order), splits
each block into statements, and executes them over psycopg 3
(autocommit, like the guides assume).

Conventions / limitations:
- psql meta-command lines (starting with ``\\``) are skipped: they are
  not SQL and need psql, which this script does not drive.
- A statement whose preceding comment in the same block says
  ``expect-error`` (e.g. ``-- expect-error`` on the line above, or a
  trailing ``-- expect-error``) is allowed to fail; any other error
  fails the run. None of the current blocks use this.
- Tables created by an earlier file are dropped (by name) before the
  next file runs, so README's and the guide's own ``trades`` examples
  do not collide. Run against a throwaway server/data directory.

Usage:
  python3 scripts/check_doc_examples.py --host 127.0.0.1 --port 5432 \
      --user esuyo --password change-me [--dbname esuyo] \
      [--readme README.md] [--guide docs/USER-GUIDE.md]

Exit code 0 iff every extracted statement ran (or was skipped /
announced as expect-error); 1 if any unannounced error occurred;
2 on setup errors (connect/parse).
"""

from __future__ import annotations

import argparse
import re
import sys


def extract_sql_blocks(text: str) -> list[str]:
    blocks: list[str] = []
    in_block = False
    cur: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not in_block and stripped == "```sql":
            in_block = True
            cur = []
        elif in_block and stripped == "```":
            blocks.append("\n".join(cur))
            in_block = False
        elif in_block:
            cur.append(line)
    return blocks


def split_statements(block: str) -> list[tuple[str, bool]]:
    """Split a block on top-level ';'. Returns (statement, expect_error)."""
    stmts: list[tuple[str, bool]] = []
    buf: list[str] = []
    i = 0
    n = len(block)
    expect_error = False
    in_str = False
    in_dq = False
    in_line_comment = False
    in_block_comment = False

    def flush() -> None:
        nonlocal expect_error, buf
        text = "".join(buf).strip()
        # Drop pure comment/empty fragments; keep code with comments stripped
        # only for the emptiness check (execution sends the original text).
        code = re.sub(r"--[^\n]*", "", re.sub(r"/\*.*?\*/", "", text, flags=re.S)).strip()
        if code and not code.startswith("\\"):
            stmts.append((text, expect_error))
        buf = []
        expect_error = False

    while i < n:
        ch = block[i]
        nxt = block[i + 1] if i + 1 < n else ""
        if in_line_comment:
            buf.append(ch)
            if "expect-error" in block[max(0, i - 14):i + 1]:
                expect_error = True
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue
        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                i += 2
                in_block_comment = False
            else:
                i += 1
            continue
        if in_str:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append(nxt)
                    i += 2
                    continue
                in_str = False
            i += 1
            continue
        if in_dq:
            buf.append(ch)
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "'":
            in_str = True
        elif ch == '"':
            in_dq = True
        elif ch == ";":
            buf.append(ch)
            flush()
            i += 1
            continue
        buf.append(ch)
        i += 1
    flush()
    return stmts


def created_tables(sql_texts: list[str]) -> list[str]:
    names: list[str] = []
    for sql in sql_texts:
        for m in re.finditer(r"CREATE(?:\s+OR\s+REPLACE)?\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?\"?([A-Za-z_][\w]*)\"?", sql, re.I):
            if m.group(1).lower() not in names:
                names.append(m.group(1).lower())
    return names


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="esuyo")
    ap.add_argument("--password", default="")
    ap.add_argument("--dbname", default="esuyo")
    ap.add_argument("--readme", default="README.md")
    ap.add_argument("--guide", default="docs/USER-GUIDE.md")
    args = ap.parse_args(argv)

    try:
        import psycopg
    except ImportError:
        print("error: psycopg not importable (pip install 'psycopg[binary]')", file=sys.stderr)
        return 2

    docs = []
    for path in (args.readme, args.guide):
        try:
            with open(path, encoding="utf-8") as fh:
                docs.append((path, extract_sql_blocks(fh.read())))
        except OSError as e:
            print(f"error: cannot read {path}: {e}", file=sys.stderr)
            return 2

    dsn = (
        f"host={args.host} port={args.port} dbname={args.dbname} "
        f"user={args.user} password={args.password}"
    )
    try:
        conn = psycopg.connect(dsn, autocommit=True)
    except Exception as e:
        print(f"error: cannot connect: {e}", file=sys.stderr)
        return 2

    failures = 0
    total = 0
    with conn.cursor() as cur:
        for idx, (path, blocks) in enumerate(docs):
            if idx > 0:
                # Drop tables from the previous file so each doc's own
                # examples replay cleanly (see module docstring).
                prev_sql = [s for b in docs[idx - 1][1] for s, _ in split_statements(b)]
                for name in created_tables(prev_sql):
                    try:
                        cur.execute(f'DROP TABLE IF EXISTS "{name}"')
                    except Exception:
                        pass
            for bno, block in enumerate(blocks, 1):
                for stmt, expect_error in split_statements(block):
                    total += 1
                    label = f"{path} block {bno}: {stmt.strip().splitlines()[0][:80]}"
                    try:
                        cur.execute(stmt)
                        if expect_error:
                            print(f"UNEXPECTED-OK (announced as expect-error): {label}")
                            failures += 1
                        else:
                            print(f"ok: {label}")
                    except Exception as e:
                        state = getattr(e, "sqlstate", "?")
                        if expect_error:
                            print(f"ok (expected error {state}): {label}")
                        else:
                            failures += 1
                            print(f"FAIL [{state}]: {label}\n  {e}")
    conn.close()
    print(f"\n{total} statements, {failures} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
