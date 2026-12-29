#!/usr/bin/env python3
"""Unit tests for scripts/check_site_examples.py (no server needed).

Run: python3 scripts/check_site_examples_test.py
Covers fence extraction, the Result block format and placement, the
result comparison, page isolation and the command line without a server.
"""

from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import check_site_examples as cse

RESULT = '```text title="Result"\n a\n---\n 1\n(1 row)\n```\n'
SQL = "```sql\nSELECT 1 AS a;\n```\n"


def parse(text: str):
    return cse.parse_page(Path("p.mdx"), text)


class FenceTests(unittest.TestCase):
    def test_attributes_and_indentation(self) -> None:
        page, errors = parse(
            '<Tabs>\n  <TabItem label="x">\n    ```sql title="q.sql" {1}\n'
            "    SELECT 1\n      AS a;\n    ```\n\n\n"
            '    ```text title="Result"\n     a\n    ---\n     1\n    ```\n  </TabItem>\n</Tabs>\n'
        )
        self.assertEqual(errors, [])
        self.assertEqual(page.blocks[0].sql, "SELECT 1\n  AS a;")
        self.assertEqual(page.blocks[0].result, cse.Table(["a"], [["1"]]))

    def test_sql_inside_longer_fence_is_not_run(self) -> None:
        page, errors = parse("````md\n```sql\nDROP TABLE t;\n```\n````\n")
        self.assertEqual((page.blocks, errors), ([], []))

    def test_unclosed_fence(self) -> None:
        _page, errors = parse("```sql\nSELECT 1;\n")
        self.assertIn("never closed", errors[0])


class PlacementTests(unittest.TestCase):
    def test_result_must_follow_sql(self) -> None:
        for text in (RESULT, SQL + "\nprose\n\n" + RESULT, SQL + RESULT + RESULT,
                     SQL + "```bash\nls\n```\n" + RESULT):
            _page, errors = parse(text)
            self.assertEqual(len(errors), 1, text)
            self.assertIn("does not follow a sql block", errors[0])

    def test_result_must_be_text(self) -> None:
        _page, errors = parse(SQL + RESULT.replace("```text", "```txt"))
        self.assertIn("must be", errors[0])

    def test_result_after_expect_error(self) -> None:
        _page, errors = parse("```sql\n-- expect-error\nSELECT x;\n```\n" + RESULT)
        self.assertIn("expect-error", errors[0])


class ResultTests(unittest.TestCase):
    def test_psql_output(self) -> None:
        table = cse.parse_result(" sym  | total \n------+-------\n AAPL |    30\n MSFT |\n(2 rows)\n")
        self.assertEqual(table, cse.Table(["sym", "total"], [["AAPL", "30"], ["MSFT", ""]]))

    def test_pipe_inside_value(self) -> None:
        table = cse.parse_result("  v  | n\n-----+---\n a|b | 1")
        self.assertEqual(table.rows, [["a|b", "1"]])

    def test_single_null_column_and_no_rows(self) -> None:
        self.assertEqual(cse.parse_result(" a\n---\n\n(1 row)\n").rows, [[""]])
        self.assertEqual(cse.parse_result(" a\n---\n(0 rows)\n").rows, [])

    def test_malformed(self) -> None:
        for body in (" a\n 1", " a\n---+---\n", " a\n---\n 1\n(2 rows)", " a | b\n---+---\n 1"):
            with self.assertRaises(cse.PageError, msg=body):
                cse.parse_result(body)


class FakeResult:
    def __init__(self, columns: list[str], rows: list[list[bytes | None]]) -> None:
        self.columns, self.rows = columns, rows
        self.nfields, self.ntuples = len(columns), len(rows)

    def fname(self, c: int) -> bytes:
        return self.columns[c].encode()

    def get_value(self, r: int, c: int) -> bytes | None:
        return self.rows[r][c]


class FakeCursor:
    def __init__(self, result, log: list[str]) -> None:
        self.result, self.log, self.pgresult = result, log, None

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        pass

    def execute(self, sql: str) -> None:
        self.log.append(sql)
        if "boom" in sql:
            raise RuntimeError("boom")
        self.pgresult = self.result if "SELECT" in sql else None


class RunTests(unittest.TestCase):
    def run_text(self, text: str, result=None):
        page, errors = parse(text)
        self.assertEqual(errors, [])
        log: list[str] = []
        conn = SimpleNamespace(
            cursor=lambda: FakeCursor(result, log),
            close=lambda: log.append("close"),
            info=SimpleNamespace(encoding="utf-8"),
        )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            counts = cse.run_pages(lambda: conn, [page])
        return counts, log, out.getvalue()

    def test_result_match_and_null(self) -> None:
        text = "```sql\nSELECT a, b;\n```\n```text title=\"Result\"\n a | b\n---+---\n 1 |\n```\n"
        counts, _log, _out = self.run_text(text, FakeResult(["a", "b"], [[b"1", None]]))
        self.assertEqual((counts.failures, counts.results), (0, 1))

    def test_result_mismatch(self) -> None:
        counts, _log, out = self.run_text(SQL + RESULT, FakeResult(["a"], [[b"1.0"]]))
        self.assertEqual(counts.failures, 1)
        self.assertIn("row 1 differs", out)

    def test_result_of_a_statement_without_rows(self) -> None:
        counts, _log, out = self.run_text("```sql\nSET x = 1;\n```\n" + RESULT)
        self.assertEqual(counts.failures, 1)
        self.assertIn("no result set", out)

    def test_expect_error(self) -> None:
        counts, _log, _out = self.run_text("```sql\n-- expect-error: boom\nboom;\n```\n")
        self.assertEqual((counts.failures, counts.expected_errors), (0, 1))

    def test_objects_are_dropped_on_a_new_session(self) -> None:
        _counts, log, _out = self.run_text(
            '```sql\nCREATE TABLE t (a int);\nCREATE VIEW "V" AS SELECT 1;\nCREATE ROLE r;\n```\n'
        )
        self.assertEqual(
            log[log.index("close") + 1:],
            ['DROP VIEW IF EXISTS "V"', 'DROP TABLE IF EXISTS "t"', 'DROP ROLE IF EXISTS "r"', "close"],
        )


class CommandLineTests(unittest.TestCase):
    def run_list(self, files: dict[str, str]) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as tmp:
            for name, text in files.items():
                path = Path(tmp) / cse.PAGES_SUBDIR / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                code = cse.main(["--root", tmp, "--list"])
            return code, out.getvalue()

    def test_list(self) -> None:
        code, out = self.run_list({"a.mdx": SQL + RESULT, "sub/b.mdx": "text\n"})
        self.assertEqual(code, 0, out)
        self.assertIn("docs/a.mdx: 1 sql, 1 result", out)
        self.assertIn("2 file(s), 1 sql block(s), 1 result block(s)", out)

    def test_nothing_to_check_fails(self) -> None:
        for files, message in (({}, "no .mdx files"), ({"a.mdx": "text\n"}, "no sql blocks"),
                               ({"a.mdx": SQL, "b.mdx": RESULT}, "does not follow")):
            code, out = self.run_list(files)
            self.assertEqual(code, 1, out)
            self.assertIn(message, out)


if __name__ == "__main__":
    unittest.main()
