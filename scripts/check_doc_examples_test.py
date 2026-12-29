#!/usr/bin/env python3
"""Unit tests for scripts/check_doc_examples.py (no server needed).

Run: python3 scripts/check_doc_examples_test.py
Covers the marker parsing (expect-error specs, setup lines), statement
splitting with strings/comments, and the relative-link checker.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import check_doc_examples as cde


class SplitTests(unittest.TestCase):
    def test_plain_statements(self) -> None:
        stmts = cde.split_statements("SELECT 1;\nSELECT 'a;b';\n")
        self.assertEqual([s[2] for s in stmts], [False, False])
        self.assertEqual([s[1] for s in stmts], [None, None])

    def test_expect_error_sqlstate_and_text(self) -> None:
        block = "-- expect-error: 23502\nINSERT INTO t VALUES (NULL);\nSELECT 1;\n"
        stmts = cde.split_statements(block)
        self.assertEqual(stmts[0][1], "23502")
        self.assertTrue(cde.match_expect_error("23502", "23502", "not-null"))
        self.assertFalse(cde.match_expect_error("23502", "23505", "duplicate"))
        self.assertTrue(cde.match_expect_error("23502 Not-Null", "23502", "x NOT-NULL y"))
        self.assertFalse(cde.match_expect_error("23502 Not-Null", "23502", "other"))
        self.assertTrue(cde.match_expect_error("duplicate key", "23505", "Duplicate Key"))
        self.assertTrue(cde.match_expect_error("", None, "anything"))

    def test_expect_error_trailing_comment(self) -> None:
        stmts = cde.split_statements("SELECT 1; -- expect-error: 42P01\nSELECT 2;\n")
        # trailing comment belongs to the statement just flushed or the next
        # one; either way exactly one statement carries the spec.
        specs = [s[1] for s in stmts]
        self.assertIn("42P01", specs)

    def test_setup_lines_become_setup_statements_first(self) -> None:
        block = (
            "-- setup: CREATE TABLE t (a INTEGER);\n"
            "-- setup: INSERT INTO t VALUES (1);\n"
            "SELECT * FROM t;\n"
        )
        stmts = cde.split_statements(block)
        self.assertEqual([s[2] for s in stmts], [True, True, False])
        self.assertIn("CREATE TABLE t", stmts[0][0])
        self.assertIn("INSERT INTO t", stmts[1][0])

    def test_setup_multiline_statement(self) -> None:
        block = (
            "-- setup: CREATE TABLE t (a INTEGER,\n"
            "-- setup: b INTEGER);\n"
            "SELECT 1;\n"
        )
        stmts = cde.split_statements(block)
        self.assertEqual(len(stmts), 2)
        self.assertTrue(stmts[0][2])
        self.assertIn("b INTEGER", stmts[0][0])

    def test_psql_meta_line_skipped(self) -> None:
        stmts = cde.split_statements("\\d trades\nSELECT 1;\n")
        self.assertEqual(len(stmts), 1)
        self.assertIn("SELECT 1", stmts[0][0])

    def test_comment_only_fragment_not_a_statement(self) -> None:
        stmts = cde.split_statements("SELECT 1; -- a remark\n-- another\n")
        self.assertEqual(len(stmts), 1)


class SetupTests(unittest.TestCase):
    def test_hidden_setup_becomes_a_block_and_keeps_line_numbers(self) -> None:
        text = "a\n<!-- setup-sql\nCREATE TABLE t (x INT);\n-->\n```sql\nSELECT 1;\n```\n"
        shown = cde.expose_setup(text)
        self.assertEqual(shown.count("\n"), text.count("\n"))
        self.assertEqual(len(cde.extract_sql_blocks(shown)), 2)


class LinkTests(unittest.TestCase):
    def test_links_ok_and_broken(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "docs").mkdir()
            (root / "docs" / "A.md").write_text(
                "# Title A\n\n## Some Section\n\n[b](B.md#some-section) [bad](MISSING.md) [badanchor](B.md#nope)\n",
                encoding="utf-8",
            )
            (root / "docs" / "B.md").write_text("# Some Section\n", encoding="utf-8")
            (root / "docs" / "README.md").write_text(
                "[A](A.md)\n[B](B.md)\n", encoding="utf-8"
            )
            files = [root / "docs" / "README.md", root / "docs" / "A.md", root / "docs" / "B.md"]
            examined, broken = cde.check_links(files)
            self.assertGreaterEqual(examined, 5)
            self.assertEqual(len(broken), 2)
            self.assertTrue(any("MISSING.md" in b for b in broken))
            self.assertTrue(any("#nope" in b for b in broken))

    def test_index_must_link_every_doc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "docs").mkdir()
            (root / "docs" / "A.md").write_text("# A\n", encoding="utf-8")
            (root / "docs" / "README.md").write_text("nothing here\n", encoding="utf-8")
            _examined, broken = cde.check_links(
                [root / "docs" / "README.md", root / "docs" / "A.md"]
            )
            self.assertTrue(any("index does not link A.md" in b for b in broken))


class CopyPayloadTests(unittest.TestCase):
    def test_header_payload_from_column_list(self) -> None:
        code = "COPY trades (ts, sym, px) FROM STDIN WITH (FORMAT csv, HEADER true)"
        self.assertEqual(cde._copy_stdin_payload(code, code.upper()), "ts,sym,px\n")

    def test_kinds(self) -> None:
        self.assertTrue(cde._is_copy_to_stdout("COPY T TO STDOUT WITH (FORMAT CSV)"))
        self.assertTrue(cde._is_copy_from_stdin("COPY T FROM STDIN WITH (FORMAT CSV)"))
        self.assertFalse(cde._is_copy_from_stdin("COPY T FROM 'FILE'"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
