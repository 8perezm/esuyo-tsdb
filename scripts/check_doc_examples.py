#!/usr/bin/env python3
"""Run the SQL examples from README.md (or --file) against a live
esuyo-server and fail on any error the docs do not announce.

Extracts every ```sql fenced block from the checked files (in
order), splits each block into statements, and executes them over
psycopg 3 (autocommit, one session, like the guides assume: each
example may build on tables created by earlier examples in the same
file). Between files the tables (and roles) created by the previous
file are dropped, so each file's own examples replay cleanly. Run
against a throwaway server/data directory on a fresh server: several
examples create tables and roles with fixed names.

How to run it (the repeatable gate):

  # 1. Build the server (debug is enough):
  #    cargo build --bin esuyo-server
  # 2. Prepare the server-side COPY directory the USER-GUIDE examples use:
  mkdir -p /tmp/esuyo-copy/export
  printf 'ts,sym,px,qty\\n2026-12-11 09:30:00,AAPL,100.0,10\\n2026-12-11 09:31:00,AAPL,101.0,20\\n2026-12-11 09:32:00,MSFT,200.0,5\\n' > /tmp/esuyo-copy/ticks.csv
  printf '2026-12-11 09:30:00,AAPL,100.0,10\\n' > /tmp/esuyo-copy/export/ticks.csv
  # 3. Start a throwaway server (loopback, trust auth, port of your choice):
  #    ./target/debug/esuyo-server --data-dir /tmp/esuyo-doccheck-data \\
  #      --listen 127.0.0.1:5432 --auth trust --copy-dir /tmp/esuyo-copy
  # 4. From a directory with no leftover backup dirs (the BACKUP examples
  #    use relative paths):
  rm -rf esuyo-backup-*
  python3 scripts/check_doc_examples.py --host 127.0.0.1 --port 5432 \\
      --user esuyo --password '' [--dbname esuyo]

Conventions / markers for doc authors (all markers are SQL comments,
so a reader copying an example sees them too):

- ``-- expect-error`` on the line above a statement (or trailing it):
  the statement must fail. ``-- expect-error: 23502`` also requires
  that SQLSTATE; ``-- expect-error: 23502 some text`` requires the
  SQLSTATE and (case-insensitively) that text in the error message;
  ``-- expect-error: some text`` requires that text. A statement that
  unexpectedly succeeds, or fails differently, fails the run.
- A hidden ``<!-- setup-sql`` comment, closed by ``-->`` on its own line,
  holds SQL to run at that point without showing it to the reader.
- ``-- setup: <sql>;`` lines before a statement: prerequisite SQL the
  checker runs first (not counted as example statements), for tables
  or roles the example assumes but does not itself create. Each
  ``-- setup:`` line is one setup statement (or part of one ending
  with ``;`` on a later setup line).
- ``COPY ... TO STDOUT`` runs through psycopg's ``copy()`` with the
  output drained but not decoded (9-digit timestamps are not valid
  psycopg timestamps). ``COPY ... FROM STDIN`` runs through
  ``copy()`` with a header-only payload (or an empty one).
- psql meta-command lines (starting with ``\\``) are skipped: they are
  not SQL and need psql, which this script does not drive.
- Statements are executed but never fetched, so result values (for
  example 9-digit timestamps) are not decoded by the client.

The checker also verifies relative links between the checked markdown
files (``[text](path)`` and ``[text](path#anchor)``) and that every
``docs/*.md`` file is linked from ``docs/README.md``.

Usage:
  python3 scripts/check_doc_examples.py [--host H] [--port P]
      [--user U] [--password PW] [--dbname DB]
      [--file PATH ...]   (repeatable; default README.md)
      [--readme PATH --guide PATH]  (legacy: check just those two files)

Exit code 0 iff every extracted statement ran (or was skipped /
verified as an announced expect-error), every setup statement ran,
and every relative link resolved; 1 otherwise; 2 on setup errors
(connect/parse).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from urllib.parse import unquote


def extract_sql_blocks(text: str) -> list[tuple[str, int]]:
    """Return (block_text, first_line_number_1based) for each ```sql block."""
    blocks: list[tuple[str, int]] = []
    in_block = False
    cur: list[str] = []
    start = 0
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if not in_block and stripped == "```sql":
            in_block = True
            cur = []
            start = lineno
        elif in_block and stripped == "```":
            blocks.append(("\n".join(cur), start))
            in_block = False
        elif in_block:
            cur.append(line)
    return blocks


def _strip_comments(text: str) -> str:
    return re.sub(r"--[^\n]*", "", re.sub(r"/\*.*?\*/", "", text, flags=re.S))


def _split_simple(sql: str) -> list[str]:
    """Split setup SQL on ';' outside single-quoted strings."""
    out: list[str] = []
    buf: list[str] = []
    in_str = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if in_str:
            buf.append(ch)
            if ch == "'":
                if i + 1 < len(sql) and sql[i + 1] == "'":
                    buf.append(sql[i + 1])
                    i += 1
                else:
                    in_str = False
        elif ch == "'":
            in_str = True
            buf.append(ch)
        elif ch == ";":
            buf.append(ch)
            piece = "".join(buf).strip()
            if piece.strip(";").strip():
                out.append(piece)
            buf = []
        else:
            buf.append(ch)
        i += 1
    piece = "".join(buf).strip()
    if piece:
        out.append(piece)
    return out


# A parsed statement: (sql_text, expect_error_spec|None, is_setup, first_code_line)
Statement = tuple[str, "str | None", bool, str]


def split_statements(block: str) -> list[Statement]:
    """Split a block on top-level ';', honouring strings and comments.

    ``-- setup:`` comment lines become setup statements attached to the
    next real statement; ``-- expect-error[: spec]`` comments attach a
    verified-error expectation to the statement being accumulated.
    """
    stmts: list[Statement] = []
    buf: list[str] = []
    buf_has_code = False
    expect: str | None = None
    setups: list[str] = []
    in_str = False
    in_dq = False
    in_line_comment = False
    in_block_comment = False
    comment_buf: list[str] = []
    block_comment_buf: list[str] = []

    def process_comment(text: str) -> None:
        nonlocal expect
        s = text.strip().lstrip("-").strip()
        if s.startswith("setup:"):
            setups.append(s[len("setup:"):].strip())
        elif "expect-error" in s:
            idx = s.index("expect-error") + len("expect-error")
            rest = s[idx:].strip()
            if rest.startswith(":"):
                rest = rest[1:].strip()
            expect = rest

    def emit_setups() -> None:
        nonlocal setups
        if setups:
            for piece in _split_simple("\n".join(setups)):
                first = piece.splitlines()[0].strip() if piece.splitlines() else ""
                stmts.append((piece, None, True, first))
            setups = []

    def flush() -> None:
        nonlocal expect, buf, buf_has_code
        text = "".join(buf).strip()
        code = _strip_comments(text).strip()
        if code and not code.startswith("\\"):
            emit_setups()
            first = ""
            for line in text.splitlines():
                ls = line.strip()
                if ls and not ls.startswith("--"):
                    first = ls
                    break
            stmts.append((text, expect, False, first or text.splitlines()[0][:80]))
        buf = []
        buf_has_code = False
        expect = None

    i = 0
    n = len(block)
    at_line_start = True
    while i < n:
        ch = block[i]
        nxt = block[i + 1] if i + 1 < n else ""
        if in_line_comment:
            if ch == "\n":
                process_comment("".join(comment_buf))
                comment_buf = []
                in_line_comment = False
                buf.append(ch)
                at_line_start = True
            else:
                comment_buf.append(ch)
                buf.append(ch)
            i += 1
            continue
        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                process_comment("".join(block_comment_buf))
                block_comment_buf = []
                in_block_comment = False
                i += 2
                continue
            block_comment_buf.append(ch)
            i += 1
            continue
        if in_str:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append(nxt)
                    i += 1
                else:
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
            comment_buf = []
            buf.append(ch)
            at_line_start = False
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            block_comment_buf = []
            buf.append(ch)
            at_line_start = False
            i += 1
            continue
        if ch == "\\" and not buf_has_code:
            # psql meta-command line: skip to end of line.
            while i < n and block[i] != "\n":
                i += 1
            continue
        if ch == "'":
            in_str = True
        elif ch == '"':
            in_dq = True
        elif ch == ";":
            buf.append(ch)
            if _strip_comments("".join(buf)).strip().strip(";"):
                buf_has_code = True
            flush()
            at_line_start = False
            i += 1
            continue
        elif ch == "\n":
            at_line_start = True
            buf.append(ch)
            i += 1
            continue
        elif not ch.isspace():
            at_line_start = False
            buf_has_code = True
        buf.append(ch)
        i += 1
    if in_line_comment and comment_buf:
        process_comment("".join(comment_buf))
    flush()
    emit_setups()
    return stmts


def match_expect_error(spec: str, sqlstate: str | None, message: str) -> bool:
    """Verify an -- expect-error spec against an actual error."""
    s = spec.strip()
    if not s:
        return True
    parts = s.split(None, 1)
    if re.fullmatch(r"[0-9A-Z]{5}", parts[0]):
        if sqlstate != parts[0]:
            return False
        return len(parts) == 1 or parts[1].lower() in message.lower()
    return s.lower() in message.lower()


def created_tables(sql_texts: list[str]) -> list[str]:
    names: list[str] = []
    for sql in sql_texts:
        for m in re.finditer(r"CREATE(?:\s+OR\s+REPLACE)?\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?\"?([A-Za-z_][\w]*)\"?", sql, re.I):
            if m.group(1).lower() not in names:
                names.append(m.group(1).lower())
    return names


def created_roles(sql_texts: list[str]) -> list[str]:
    names: list[str] = []
    for sql in sql_texts:
        for m in re.finditer(r"CREATE\s+(?:ROLE|USER)\s+(?:IF\s+NOT\s+EXISTS\s+)?\"?([A-Za-z_][\w]*)\"?", sql, re.I):
            if m.group(1).lower() not in names:
                names.append(m.group(1).lower())
    return names


LINK_RE = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")


def slugify_heading(heading: str) -> str:
    # GitHub-style: lowercase, drop punctuation, each space becomes '-'
    # (runs of spaces become runs of hyphens; do not collapse them).
    h = heading.strip().lower()
    h = re.sub(r"[^\w\s-]", "", h)
    return h.replace(" ", "-")


def heading_slugs(text: str) -> set[str]:
    slugs: set[str] = set()
    in_fence = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = re.match(r"#{1,6}\s+(.*)$", line)
        if m:
            slugs.add(slugify_heading(m.group(1)))
    return slugs


def check_links(files: list[Path]) -> tuple[int, list[str]]:
    """Check relative markdown links among `files`. Returns (examined, broken)."""
    examined = 0
    broken: list[str] = []
    slug_cache: dict[Path, set[str]] = {}

    def slugs_of(p: Path) -> set[str]:
        if p not in slug_cache:
            try:
                slug_cache[p] = heading_slugs(p.read_text(encoding="utf-8"))
            except OSError:
                slug_cache[p] = set()
        return slug_cache[p]

    for path in files:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as e:
            broken.append(f"{path}: cannot read ({e})")
            continue
        for m in LINK_RE.finditer(text):
            target = m.group(1).strip()
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            examined += 1
            dest_part, _, anchor = target.partition("#")
            dest = path.parent / unquote(dest_part) if dest_part else path
            dest = dest.resolve()
            if not dest.exists():
                broken.append(f"{path}: broken link -> {target}")
                continue
            if anchor and dest.suffix == ".md" and slugify_heading(unquote(anchor)) not in slugs_of(dest):
                broken.append(f"{path}: broken anchor -> {target}")
    # docs/README.md index must mention every other docs/*.md file.
    for path in files:
        if path.name == "README.md" and path.parent.name == "docs":
            index_text = path.read_text(encoding="utf-8")
            for other in sorted(path.parent.glob("*.md")):
                if other.name != "README.md":
                    examined += 1
                    if other.name not in index_text:
                        broken.append(f"{path}: index does not link {other.name}")
    return examined, broken


def _is_copy_to_stdout(code_upper: str) -> bool:
    return code_upper.startswith("COPY") and "TO STDOUT" in code_upper


def _is_copy_from_stdin(code_upper: str) -> bool:
    return code_upper.startswith("COPY") and "FROM STDIN" in code_upper


def _copy_stdin_payload(code: str, code_upper: str) -> str:
    if "HEADER" not in code_upper:
        return ""
    m = re.search(r"COPY\s+\S+\s*\(([^)]*)\)", code, re.I)
    if m:
        cols = [c.strip() for c in m.group(1).split(",")]
        return ",".join(cols) + "\n"
    return "\n"


def default_files(root: Path) -> list[Path]:
    """The pages of the documentation site are checked by check_site_examples.py."""
    return [root / "README.md"]


SETUP_RE = re.compile(r"^<!-- setup-sql$(.*?)^-->$", re.S | re.M)


def expose_setup(text: str) -> str:
    """Turn a hidden ``<!-- setup-sql ... -->`` comment into a SQL block (same line numbers)."""
    return SETUP_RE.sub(lambda m: "```sql" + m.group(1) + "```", text)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="esuyo")
    ap.add_argument("--password", default="")
    ap.add_argument("--dbname", default="esuyo")
    ap.add_argument("--file", action="append", default=[],
                    help="markdown file to check (repeatable); default: README.md")
    ap.add_argument("--readme", default=None, help="legacy: check only this file and --guide")
    ap.add_argument("--guide", default=None, help="legacy: check only this file and --readme")
    ap.add_argument("--no-link-check", action="store_true", help="skip relative-link checks")
    args = ap.parse_args(argv)

    try:
        import psycopg
    except ImportError:
        print("error: psycopg not importable (pip install 'psycopg[binary]')", file=sys.stderr)
        return 2

    root = Path(__file__).resolve().parent.parent
    if args.readme or args.guide:
        raw = [args.readme or "README.md", args.guide or "README.md"]
        files = [Path(p) if Path(p).is_absolute() or Path(p).exists() else root / p for p in raw]
    elif args.file:
        files = [Path(p) if Path(p).is_absolute() or Path(p).exists() else root / p for p in args.file]
    else:
        files = default_files(root)

    docs: list[tuple[Path, list[tuple[str, int]]]] = []
    for path in files:
        try:
            docs.append((path, extract_sql_blocks(expose_setup(path.read_text(encoding="utf-8")))))
        except OSError as e:
            print(f"error: cannot read {path}: {e}", file=sys.stderr)
            return 2

    link_failures: list[str] = []
    links_examined = 0
    if not args.no_link_check:
        links_examined, link_failures = check_links(files)

    dsn = (
        f"host={args.host} port={args.port} dbname={args.dbname} "
        f"user={args.user} password={args.password}"
    )
    try:
        conn = psycopg.connect(dsn, autocommit=True)
    except Exception as e:
        print(f"error: cannot connect: {e}", file=sys.stderr)
        return 2
    # Each file runs on its own fresh session (a previous file may have
    # left its session under SET ROLE / SET SESSION AUTHORIZATION, from
    # which there may be no way back in-band); within a file statements
    # share one session, like a reader following that document.

    failures = 0
    total = 0
    setups_run = 0
    expected_errors = 0

    def execute_one(cur, stmt: Statement, label: str) -> None:
        nonlocal failures, setups_run, expected_errors
        text, expect, is_setup, _first = stmt
        code = _strip_comments(text)
        code_upper = code.strip().upper()
        try:
            if _is_copy_to_stdout(code_upper):
                query = text.strip().rstrip(";")
                with cur.copy(query) as cp:
                    for _chunk in cp:
                        pass
            elif _is_copy_from_stdin(code_upper):
                query = text.strip().rstrip(";")
                with cur.copy(query) as cp:
                    cp.write(_copy_stdin_payload(code, code_upper))
            else:
                cur.execute(text)
        except Exception as e:
            state = getattr(e, "sqlstate", None)
            if expect is not None and match_expect_error(expect, state, str(e)):
                expected_errors += 1
                print(f"ok (expected error {state or '?'}): {label}")
            elif expect is not None:
                failures += 1
                print(f"FAIL [expected-error mismatch, spec={expect!r}]: {label}\n  [{state}] {e}")
            else:
                failures += 1
                print(f"FAIL [{state or '?'}]: {label}\n  {e}")
            return
        if is_setup:
            setups_run += 1
            print(f"ok (setup): {label}")
        elif expect is not None:
            failures += 1
            print(f"UNEXPECTED-OK (announced as expect-error {expect!r}): {label}")
        else:
            print(f"ok: {label}")

    for idx, (path, blocks) in enumerate(docs):
        if idx > 0:
            # Drop tables/roles from the previous file so each doc's own
            # examples replay cleanly (on the previous file's session,
            # before switching to a fresh one; see the note above).
            prev_sql = [s for b, _ln in docs[idx - 1][1] for s, _e, _s, _f in split_statements(b)]
            with conn.cursor() as cur:
                for name in created_tables(prev_sql):
                    try:
                        cur.execute(f'DROP TABLE IF EXISTS "{name}"')
                    except Exception:
                        pass
                for name in reversed(created_roles(prev_sql)):
                    try:
                        cur.execute(f'DROP ROLE IF EXISTS "{name}"')
                    except Exception:
                        pass
            conn.close()
            conn = psycopg.connect(dsn, autocommit=True)
        with conn.cursor() as cur:
            for bno, (block, block_line) in enumerate(blocks, 1):
                for stmt_no, stmt in enumerate(split_statements(block)):
                    text, _expect, is_setup, first = stmt
                    if not is_setup:
                        total += 1
                    label = f"{path} block {bno} stmt {stmt_no}: {first[:80]}"
                    execute_one(cur, stmt, label)
    conn.close()

    print(f"\n{total} statements ({setups_run} setup, {expected_errors} verified expect-error), "
          f"{failures} failure(s); {links_examined} relative links examined, "
          f"{len(link_failures)} broken")
    for bf in link_failures:
        print(f"BROKEN-LINK: {bf}")
    failures += len(link_failures)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
