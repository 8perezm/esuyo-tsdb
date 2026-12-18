#!/usr/bin/env python3
"""review-snap2 independent fault-injection matrix.

Builds a SCRATCH COPY of the branch (never the worktree), injects a set of
tests that flip a byte in every 64 KiB chunk, truncate at every chunk
boundary, forge CRC/length/count/version fields, send hostile member names,
and stress a 20k-member / oversize manifest.  Prints N for every case family.

With --negctl, disables the package CRC + path validation in the scratch copy:
the corruption must then get through and the same tests MUST FAIL.  That is
the negative control required by EXIT-GATE.

Usage (on dev-03):
  python3 run_fault_matrix.py --src ~/bench/wt-review-snap2-d3/src \
      --out ~/bench/wt-review-snap2-d3/fault-normal [--negctl] [--frag PATH]
"""
import argparse
import os
import pathlib
import shutil
import subprocess
import sys

STD_ENV = dict(os.environ)
STD_ENV.update({
    "PATH": os.path.expanduser("~/.local/bin") + ":" + os.path.expanduser("~/.cargo/bin") + ":" + os.environ.get("PATH", ""),
    "CC": os.path.expanduser("~/bench/run/ccwrap.sh"),
    "CARGO_PROFILE_DEV_DEBUG": "0",
    "CARGO_PROFILE_TEST_DEBUG": "0",
    "CARGO_INCREMENTAL": "0",
    "CARGO_BUILD_JOBS": "6",
    "CARGO_TARGET_DIR": "/dev/shm/review-snap2-target",
})


def patch(path: pathlib.Path, old: str, new: str, expect=1):
    text = path.read_text()
    got = text.count(old)
    if got != expect:
        raise SystemExit(f"PATCH MISS {path}: expected {expect} occurrence(s) of {old!r}, got {got}")
    path.write_text(text.replace(old, new))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--frag", default=str(pathlib.Path(__file__).with_name("fault_tests.rs.frag")))
    ap.add_argument("--negctl", action="store_true")
    args = ap.parse_args()

    src = pathlib.Path(os.path.expanduser(args.src))
    out = pathlib.Path(os.path.expanduser(args.out))
    if out.exists():
        shutil.rmtree(out)
    shutil.copytree(src, out, ignore=shutil.ignore_patterns(".git", "target", "kdb.md", "bench-private"))

    raft = out / "src/repl/raft.rs"
    snap = out / "src/repl/snapshot.rs"
    frag = pathlib.Path(os.path.expanduser(args.frag)).read_text()

    # Widen visibility in the scratch copy only, so the test can call the
    # product's own path validator. Logic is unchanged.
    patch(snap, "fn validate_rel_path(p: &str)", "pub(crate) fn validate_rel_path(p: &str)")

    if args.negctl:
        # Negative control: defeat the two fail-closed checks the matrix
        # relies on. The corruption MUST then be accepted (tests fail).
        patch(raft, "        if hasher.finish() != crc {\n            return Err(corrupt(format!(\n                \"snapshot file {path:?} crc mismatch in package\"", "        if false {\n            return Err(corrupt(format!(\n                \"snapshot file {path:?} crc mismatch in package\"")
        patch(
            snap,
            '            _ => return Err(Error::CorruptLog(format!("unsafe snapshot path {p:?}"))),\n',
            '            _ => {}\n',
        )
        print("NEGCTL=1 (package CRC + path validation disabled)")

    text = raft.read_text()
    if not text.rstrip().endswith("}"):
        raise SystemExit("raft.rs does not end with a closing brace")
    idx = text.rstrip().rfind("}")
    text = text[:idx] + "\n" + frag + "\n}\n"
    raft.write_text(text)
    print(f"INJECTED tests into {raft} (negctl={args.negctl})")

    log = out.parent / (out.name + ("-negctl.log" if args.negctl else "-normal.log"))
    cmd = (
        "flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo test --lib rs2_ -- --nocapture"
    )
    with open(log, "wb") as fh:
        p = subprocess.run(
            ["bash", "-c", cmd], cwd=out, env=STD_ENV, stdout=fh, stderr=subprocess.STDOUT
        )
    print(f"CARGO_RC={p.returncode} LOG={log}")
    lines = log.read_text(errors="replace").splitlines()
    ns = [ln for ln in lines if "RS2_" in ln and "_N=" in ln]
    print("COUNTS:", " | ".join(ns) if ns else "NONE")
    results = [ln for ln in lines if ln.startswith("test result:")]
    print("RESULTS:", " | ".join(results) if results else "NONE")
    fails = [ln for ln in lines if ln.startswith("test rs2_") and "FAILED" in ln]
    print("FAILED_TESTS:", len(fails))
    if args.negctl:
        # Negative control succeeds only if the corruption tests FAIL.
        if p.returncode == 0:
            print("NEGCTL_BAD=1 (broken validation still passed the matrix)")
            return 2
        print("NEGCTL_OK=1 (matrix FAILS with validation disabled)")
        return 0
    return 0 if p.returncode == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
