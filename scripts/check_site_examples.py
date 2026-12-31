#!/usr/bin/env python3
"""Run the SQL examples of the documentation site against a live
esuyo-server and check the results the pages show.

Pages are ``services/website/src/content/docs/docs/**/*.mdx``. Every ```sql fenced
block (fence attributes such as title="..." are allowed, and the block may
be indented inside components like <Tabs>) is executed statement by
statement over psycopg 3 (autocommit). Blocks of one page run in order in
one session. Pages share nothing: the tables, views, sequences and roles a
page creates are dropped before the next page. Use a throwaway server.

A ```sql block immediately followed (only blank lines between) by a
```text title="Result" block also checks the result of the LAST statement
of the sql block. The result block is psql aligned output:

     sym  | total
    ------+-------
     AAPL |    30
     MSFT |
    (2 rows)

Column names and cell values are compared after trimming whitespace,
against the server's text representation; NULL is an empty cell. Rows are
compared in order (use ORDER BY). The "(N rows)" line is optional. Cells
spanning several lines are not supported.

The ``-- expect-error[: spec]`` and ``-- setup:`` markers work as in
check_doc_examples.py; put ``-- expect-error`` on the line above the
statement. Comments are SQL comments only: an MDX comment around a block
does not stop it running.

Usage:
  python3 scripts/check_site_examples.py [--host H] [--port P]
      [--user U] [--password PW] [--dbname DB] [--root DIR] [--list]

Exit code 0 iff every statement ran as announced and every Result block
matched; 1 on any failure, including no .mdx files, no sql blocks, or a
malformed or misplaced Result block; 2 on setup errors (no psycopg,
cannot read, cannot connect).
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

import check_doc_examples as cde

PAGES_SUBDIR = Path("services") / "website" / "src" / "content" / "docs" / "docs"

FENCE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})(.*)$")
RESULT_TITLE_RE = re.compile(r"""(?:^|\s)title\s*=\s*(?:"Result"|'Result'|\{\s*["']Result["']\s*\})""")
FOOTER_RE = re.compile(r"^\((\d+) rows?\)$")


class PageError(ValueError):
    """A page breaks the authoring contract."""


@dataclass
class Fence:
    lang: str
    meta: str
    body: str
    line: int  # 1-based line of the opening fence
    end: int  # 1-based line of the closing fence


@dataclass
class Table:
    columns: list[str]
    rows: list[list[str]]


@dataclass
class Block:
    sql: str
    line: int
    result: Table | None = None
    result_line: int = 0


@dataclass
class Page:
    path: Path
    blocks: list[Block] = field(default_factory=list)

    @property
    def result_count(self) -> int:
        return sum(1 for b in self.blocks if b.result is not None)


def extract_fences(text: str) -> list[Fence]:
    """All fenced blocks, with the opening fence's indentation removed."""
    fences: list[Fence] = []
    opened: tuple[str, str, str, str, int] | None = None
    body: list[str] = []
    for lineno, line in enumerate(text.splitlines(), 1):
        m = FENCE_RE.match(line)
        if opened is None:
            # A backtick fence's info string cannot hold a backtick
            # (that would be inline code).
            if m and not (m.group(2)[0] == "`" and "`" in m.group(3)):
                info = m.group(3).strip()
                lm = re.match(r"[^\s{]*", info)
                lang = lm.group(0)
                opened = (m.group(1), m.group(2), lang, info[len(lang):].strip(), lineno)
                body = []
            continue
        indent, ticks, lang, meta, start = opened
        if m and m.group(2)[0] == ticks[0] and len(m.group(2)) >= len(ticks) and not m.group(3).strip():
            fences.append(Fence(lang, meta, "\n".join(body), start, lineno))
            opened = None
            continue
        lead = len(line) - len(line.lstrip(" \t"))
        body.append(line[min(lead, len(indent)):])
    if opened is not None:
        raise PageError(f"line {opened[4]}: fenced block is never closed")
    return fences


def _split_row(line: str, plus: list[int], ncols: int) -> list[str]:
    if ncols == 1:
        return [line.strip()]
    # Cut where the dashes line has '+', so a '|' inside a value survives;
    # fall back to splitting on '|' for hand-written, unaligned tables.
    if all(p < len(line) and line[p] == "|" for p in plus):
        edges = [-1, *plus, len(line)]
        return [line[a + 1:b].strip() for a, b in zip(edges, edges[1:])]
    return [c.strip() for c in line.split("|")]


def parse_result(body: str) -> Table:
    """Parse psql aligned output."""
    lines = [ln.rstrip() for ln in body.split("\n")]
    while lines and not lines[0]:
        lines.pop(0)
    if len(lines) < 2 or not re.fullmatch(r"\s*-[-+]*", lines[1]):
        raise PageError("Result block needs a header line and a dashes line")
    header, dashes, rest = lines[0], lines[1], lines[2:]
    plus = [i for i, ch in enumerate(dashes) if ch == "+"]
    ncols = len(plus) + 1
    columns = _split_row(header, plus, ncols)
    if len(columns) != ncols:
        raise PageError(f"Result header has {len(columns)} column(s), dashes line has {ncols}")
    # psql ends its output with a blank line; blank lines before the footer
    # are rows (a single NULL column), trailing ones are not.
    while rest and not rest[-1]:
        rest.pop()
    footer = FOOTER_RE.match(rest[-1].strip()) if rest else None
    if footer:
        rest.pop()
    rows = []
    for ln in rest:
        cells = _split_row(ln, plus, ncols)
        if len(cells) != ncols:
            raise PageError(f"Result row has {len(cells)} cell(s), expected {ncols}: {ln.strip()!r}")
        rows.append(cells)
    if footer and int(footer.group(1)) != len(rows):
        raise PageError(f"Result footer says {footer.group(1)} row(s) but {len(rows)} are listed")
    return Table(columns, rows)


def parse_page(path: Path, text: str) -> tuple[Page, list[str]]:
    """Return the page and its contract violations."""
    page = Page(path)
    errors: list[str] = []
    try:
        fences = extract_fences(text)
    except PageError as e:
        return page, [f"{path}: {e}"]
    lines = text.splitlines()
    prev: Fence | None = None
    for fence in fences:
        if RESULT_TITLE_RE.search(fence.meta):
            adjacent = (
                prev is not None
                and prev.lang == "sql"
                and not any(ln.strip() for ln in lines[prev.end:fence.line - 1])
            )
            if fence.lang != "text":
                errors.append(f'{path}: line {fence.line}: a Result block must be ```text title="Result"')
            elif not adjacent:
                errors.append(f"{path}: line {fence.line}: Result block does not follow a sql block")
            else:
                try:
                    page.blocks[-1].result = parse_result(fence.body)
                    page.blocks[-1].result_line = fence.line
                except PageError as e:
                    errors.append(f"{path}: line {fence.line}: {e}")
        elif fence.lang == "sql":
            page.blocks.append(Block(fence.body, fence.line))
        prev = fence
    for block in page.blocks:
        if block.result is None:
            continue
        real = [s for s in cde.split_statements(block.sql) if not s[2]]
        where = f"{path}: line {block.result_line}"
        if not real:
            errors.append(f"{where}: Result block follows a sql block with no statement")
        elif real[-1][1] is not None:
            errors.append(f"{where}: Result block follows an expect-error statement")
        elif cde._strip_comments(real[-1][0]).strip().upper().startswith("COPY"):
            errors.append(f"{where}: Result block cannot follow COPY")
    return page, errors


def find_pages(root: Path) -> list[Path]:
    return sorted(p for p in (root / PAGES_SUBDIR).rglob("*.mdx") if p.is_file())


def load_pages(root: Path) -> tuple[list[Page], list[str]]:
    paths = find_pages(root)
    if not paths:
        return [], [f"no .mdx files under {root / PAGES_SUBDIR}"]
    pages: list[Page] = []
    errors: list[str] = []
    for path in paths:
        page, page_errors = parse_page(path.relative_to(root), path.read_text(encoding="utf-8-sig"))
        pages.append(page)
        errors.extend(page_errors)
    if not any(p.blocks for p in pages) and not errors:
        errors.append(f"no sql blocks in {len(pages)} .mdx file(s) under {root / PAGES_SUBDIR}")
    return pages, errors


def server_table(cur, encoding: str = "utf-8") -> Table | None:
    """The current result in the server's own text form (no conversion to
    Python objects), or None if the statement returned no result set."""
    res = cur.pgresult
    if res is None or res.nfields == 0:
        return None

    def text(raw: bytes | None) -> str:
        return "" if raw is None else raw.decode(encoding, "replace").strip()

    columns = [text(res.fname(c)) for c in range(res.nfields)]
    rows = [[text(res.get_value(r, c)) for c in range(res.nfields)] for r in range(res.ntuples)]
    return Table(columns, rows)


def diff_tables(expected: Table, actual: Table | None) -> str | None:
    """None if equal, else a description of the first difference."""
    if actual is None:
        return "the statement returned no result set"
    if expected.columns != actual.columns:
        return f"columns differ: page {expected.columns}, server {actual.columns}"
    for n, (want, got) in enumerate(zip(expected.rows, actual.rows), 1):
        if want != got:
            return f"row {n} differs: page {want}, server {got}"
    if len(expected.rows) != len(actual.rows):
        return f"row count differs: page {len(expected.rows)}, server {len(actual.rows)}"
    return None


def format_table(table: Table) -> str:
    return "\n".join("  " + " | ".join(row) for row in [table.columns, *table.rows])


@dataclass
class Counts:
    statements: int = 0
    setups: int = 0
    expected_errors: int = 0
    results: int = 0
    failures: int = 0


def run_statement(cur, stmt: cde.Statement, label: str, counts: Counts) -> bool:
    """Execute one statement; True if it succeeded as a normal statement."""
    text, expect, is_setup, _first = stmt
    code = cde._strip_comments(text)
    code_upper = code.strip().upper()
    try:
        if cde._is_copy_to_stdout(code_upper):
            with cur.copy(text.strip().rstrip(";")) as cp:
                for _chunk in cp:
                    pass
        elif cde._is_copy_from_stdin(code_upper):
            with cur.copy(text.strip().rstrip(";")) as cp:
                cp.write(cde._copy_stdin_payload(code, code_upper))
        else:
            cur.execute(text)
    except Exception as e:
        state = getattr(e, "sqlstate", None)
        if expect is not None and cde.match_expect_error(expect, state, str(e)):
            counts.expected_errors += 1
            print(f"ok (expected error {state or '?'}): {label}")
        else:
            counts.failures += 1
            why = f"expected-error mismatch, spec={expect!r}; " if expect is not None else ""
            print(f"FAIL [{why}{state or '?'}]: {label}\n  {e}")
        return False
    if is_setup:
        counts.setups += 1
    elif expect is not None:
        counts.failures += 1
        print(f"UNEXPECTED-OK (announced as expect-error {expect!r}): {label}")
        return False
    print(f"ok{' (setup)' if is_setup else ''}: {label}")
    return True


def run_page(cur, page: Page, counts: Counts, encoding: str = "utf-8") -> None:
    for bno, block in enumerate(page.blocks, 1):
        stmts = cde.split_statements(block.sql)
        last = max((i for i, s in enumerate(stmts) if not s[2]), default=-1)
        for no, stmt in enumerate(stmts):
            label = f"{page.path} line {block.line} (block {bno}) stmt {no}: {stmt[3][:80]}"
            if not stmt[2]:
                counts.statements += 1
            ok = run_statement(cur, stmt, label, counts)
            # Compare at once: a later setup statement replaces the result.
            if no == last and ok and block.result is not None:
                counts.results += 1
                actual = server_table(cur, encoding)
                problem = diff_tables(block.result, actual)
                if problem:
                    counts.failures += 1
                    print(f"FAIL [result mismatch]: {page.path} line {block.result_line}: {problem}")
                    if actual is not None:
                        print(f"  server returned:\n{format_table(actual)}")


DROP_ORDER = ("VIEW", "MATERIALIZED VIEW", "TABLE", "SEQUENCE", "ROLE")

CREATE_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(MATERIALIZED\s+VIEW|VIEW|TABLE|SEQUENCE)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?"
    r'((?:"[^"]+"|[A-Za-z_]\w*)(?:\.(?:"[^"]+"|[A-Za-z_]\w*))?)',
    re.I,
)


def drop_statements(page: Page) -> list[str]:
    """DROPs for everything the page's statements create."""
    sql = [
        cde._strip_comments(s[0])
        for b in page.blocks
        for s in cde.split_statements(b.sql)
    ]
    found: dict[str, list[str]] = {kind: [] for kind in DROP_ORDER}
    for text in sql:
        for m in CREATE_RE.finditer(text):
            kind = " ".join(m.group(1).upper().split())
            name = ".".join(
                part if part.startswith('"') else f'"{part.lower()}"'
                for part in re.findall(r'"[^"]+"|\w+', m.group(2))
            )
            if name not in found[kind]:
                found[kind].append(name)
    found["ROLE"] = [f'"{name}"' for name in cde.created_roles(sql)]
    return [
        f"DROP {kind} IF EXISTS {name}"
        for kind in DROP_ORDER
        for name in reversed(found[kind])
    ]


def run_pages(connect, pages: list[Page]) -> Counts:
    counts = Counts()
    for page in pages:
        if not page.blocks:
            continue
        conn = connect()
        try:
            with conn.cursor() as cur:
                run_page(cur, page, counts, conn.info.encoding)
        finally:
            conn.close()
        # A fresh session: the page's own may be inside a transaction or
        # under SET ROLE.
        drops = drop_statements(page)
        if drops:
            conn = connect()
            try:
                with conn.cursor() as cur:
                    for sql in drops:
                        try:
                            cur.execute(sql)
                        except Exception as e:
                            print(f"warning: {page.path}: cleanup failed: {sql}: {e}")
            finally:
                conn.close()
    return counts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="esuyo")
    ap.add_argument("--password", default="")
    ap.add_argument("--dbname", default="esuyo")
    ap.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent,
                    help="repository root (default: derived from the script path)")
    ap.add_argument("--list", action="store_true",
                    help="no server: list files with their sql and Result block counts")
    args = ap.parse_args(argv)

    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")

    try:
        pages, errors = load_pages(args.root.resolve())
    except (OSError, UnicodeDecodeError) as e:
        print(f"error: cannot read pages: {e}", file=sys.stderr)
        return 2

    blocks = sum(len(p.blocks) for p in pages)
    results = sum(p.result_count for p in pages)
    if args.list:
        for page in pages:
            print(f"{page.path.as_posix()}: {len(page.blocks)} sql, {page.result_count} result")
        print(f"\n{len(pages)} file(s), {blocks} sql block(s), {results} result block(s)")
    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    if args.list:
        return 0

    try:
        import psycopg
    except ImportError:
        print("error: psycopg not importable (pip install 'psycopg[binary]')", file=sys.stderr)
        return 2

    def connect():
        return psycopg.connect(
            host=args.host, port=args.port, dbname=args.dbname,
            user=args.user, password=args.password, autocommit=True,
        )

    try:
        counts = run_pages(connect, pages)
    except psycopg.OperationalError as e:
        print(f"error: cannot connect: {e}", file=sys.stderr)
        return 2

    print(f"\n{len(pages)} file(s), {blocks} sql block(s): {counts.statements} statements "
          f"({counts.setups} setup, {counts.expected_errors} verified expect-error), "
          f"{counts.results} of {results} result block(s) compared, {counts.failures} failure(s)")
    return 1 if counts.failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
