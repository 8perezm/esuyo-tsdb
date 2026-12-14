"""Durable, server-free tests for the combined harness helpers.

Run with:  python3 -m unittest scripts/test_combo_chaos.py -v
No psycopg, no server and no Linux-only syscalls are needed, so these also
run on the laptop (the Rust build/test still only runs on Linux).
"""
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import combo_chaos as cc  # noqa: E402


def pg_row(*fields):
    out = len(fields).to_bytes(2, "big")
    for f in fields:
        if f is None:
            out += (-1).to_bytes(4, "big", signed=True)
        else:
            out += len(f).to_bytes(4, "big") + f
    return out


class PgCopyDecodeTests(unittest.TestCase):
    def test_decodes_two_rows_with_null_and_utf8(self):
        payload = (cc.BIN_HEADER
                   + pg_row((7).to_bytes(8, "big", signed=True), b"I", None, b"S\xc3\xa9")
                   + pg_row((8).to_bytes(8, "big", signed=True), b"D", b"notice", b"x"))
        rows = cc.decode_pgcopy_rows(payload)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][1], b"I")
        self.assertIsNone(rows[0][2])
        self.assertEqual(rows[0][3], b"S\xc3\xa9")

    def test_incomplete_trailing_row_is_ignored(self):
        row = pg_row(b"a", b"b")
        payload = cc.BIN_HEADER + row + row[:5]
        self.assertEqual(len(cc.decode_pgcopy_rows(payload)), 1)

    def test_trailer_stops_decoding(self):
        payload = cc.BIN_HEADER + pg_row(b"a") + b"\xff\xff" + pg_row(b"b")
        self.assertEqual(len(cc.decode_pgcopy_rows(payload)), 1)


class EnvelopeTests(unittest.TestCase):
    def test_envelope_fields(self):
        row = [(3).to_bytes(8, "big", signed=True),
               (11).to_bytes(8, "big", signed=True), b"I", None,
               (42).to_bytes(8, "big", signed=True), b"AAPL"]
        env = cc.envelope(row)
        self.assertEqual(env[:4], (3, 11, "I", None))
        self.assertEqual(int.from_bytes(env[4][0], "big", signed=True), 42)

    def test_short_row_is_rejected(self):
        self.assertIsNone(cc.envelope([b"x", b"y"]))
        self.assertIsNone(cc.envelope([]))


class HistoryInvariantTests(unittest.TestCase):
    def test_acked_lost_and_duplicate_are_detected(self):
        self.assertEqual(cc.verify_ids({1, 2}, set(), set(), [1, 2]), [])
        self.assertTrue(any("LOST" in m for m in
                            cc.verify_ids({1, 2}, set(), set(), [1])))
        self.assertTrue(any("DUPLICATE" in m for m in
                            cc.verify_ids({1, 2}, set(), set(), [1, 2, 2])))

    def test_phantom_and_resurrected_rejected_detected(self):
        self.assertTrue(any("PHANTOM" in m for m in
                            cc.verify_ids(set(), set(), set(), [9])))
        self.assertTrue(any("RESURRECTED" in m for m in
                            cc.verify_ids(set(), set(), {7}, [7])))
        # An unknown outcome may legitimately have committed.
        self.assertEqual(cc.verify_ids(set(), {9}, set(), [9]), [])


class GrowthTests(unittest.TestCase):
    def test_flat_samples_pass(self):
        rows = [{"fds": 100, "threads": 30, "rss_kb": 200000} for _ in range(16)]
        self.assertEqual(cc.growth_violations(rows), [])

    def test_unbounded_growth_detected(self):
        rows = [{"fds": 100 + 30 * i, "threads": 30, "rss_kb": 200000 + 90000 * i}
                for i in range(16)]
        msgs = " ".join(cc.growth_violations(rows))
        self.assertIn("fds", msgs)
        self.assertIn("RSS", msgs)

    def test_restart_step_is_not_a_leak(self):
        # One step when a restarted node spins up its workers, then flat.
        rows = ([{"fds": 220, "threads": 23, "rss_kb": 24000} for _ in range(8)]
                + [{"fds": 240, "threads": 66, "rss_kb": 45000} for _ in range(8)])
        self.assertEqual(cc.growth_violations(rows), [])

    def test_too_few_samples_pass_vacuously(self):
        self.assertEqual(cc.growth_violations([{"fds": 1}]), [])


class DigestTests(unittest.TestCase):
    def test_wal_and_staging_excluded_layout_files_included(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            part = root / "2026.12.01" / "t"
            part.mkdir(parents=True)
            (part / "px").write_bytes(b"abc")
            # Physical-layout files are part of the convergent set.
            for name in (".attrs", ".layout", ".schema", ".deleted",
                         ".closed", ".del-7.bm"):
                (part / name).write_bytes(b"layout")
            (part / "px.parted").write_bytes(b"parted")
            (part / "CURRENT").write_bytes(b"gen-000001\n")
            # Excluded: WAL, top-level dotfiles, staging segments,
            # tmp files, derived .gidx caches, snapshot manifests.
            (root / "wal").mkdir()
            (root / "wal" / "0001").write_bytes(b"noise")
            (root / ".repl_state").write_bytes(b"node-local")
            (part / ".seal-tmp-gen-000002").mkdir()
            (part / ".seal-tmp-gen-000002" / "px").write_bytes(b"noise")
            (root / ".snapshots").mkdir()
            (root / ".snapshots" / "snapshot.manifest").write_bytes(b"noise")
            (part / "px.gidx").write_bytes(b"cache")
            (part / ".layout.tmp").write_bytes(b"tmp")
            d = cc.files_digest(root)
            self.assertEqual(
                sorted(d),
                sorted(["2026.12.01/t/px", "2026.12.01/t/.attrs",
                        "2026.12.01/t/.layout", "2026.12.01/t/.schema",
                        "2026.12.01/t/.deleted", "2026.12.01/t/.closed",
                        "2026.12.01/t/.del-7.bm", "2026.12.01/t/px.parted",
                        "2026.12.01/t/CURRENT"]))

    def test_generation_names_and_current_bytes_exact(self):
        # Different generation numbering must produce different
        # digests (no normalisation): that is exactly the physical
        # divergence the byte comparison exists to catch.
        with tempfile.TemporaryDirectory() as td:
            digests = []
            for gen in ("gen-000001", "gen-000002"):
                root = pathlib.Path(td) / gen
                part = root / "2026.12.01" / "t"
                (part / gen).mkdir(parents=True)
                (part / gen / "px").write_bytes(b"same")
                (part / "CURRENT").write_bytes((gen + "\n").encode())
                digests.append(cc.files_digest(root))
            self.assertNotEqual(digests[0], digests[1])

    def test_same_files_same_digest(self):
        with tempfile.TemporaryDirectory() as td:
            a = pathlib.Path(td) / "a"
            b = pathlib.Path(td) / "b"
            for d in (a, b):
                (d / "2026.12.01" / "t").mkdir(parents=True)
                (d / "2026.12.01" / "t" / "px").write_bytes(b"same")
            self.assertEqual(cc.files_digest(a), cc.files_digest(b))


class LivenessTests(unittest.TestCase):
    def test_recent_sample_required(self):
        self.assertFalse(cc.node_alive([]))
        self.assertTrue(cc.node_alive([{"t": 100.0}, {"t": 110.0}], now=120.0))
        self.assertFalse(cc.node_alive([{"t": 1.0}, {"t": 2.0}], now=120.0))


if __name__ == "__main__":
    unittest.main()
