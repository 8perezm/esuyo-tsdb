#!/usr/bin/env python3
"""Create split + mutated minicase trees (no deletion; fresh copytree each time)."""
import json, shutil, subprocess, sys
from pathlib import Path

BASE = Path(sys.argv[1]).resolve()          # copied pristine minicase
OUT = Path(sys.argv[2]).resolve()           # evidence dir (new subdirs)
TOOL = Path(sys.argv[3]).resolve()          # split_rs.py

CASE = "minicase"
MAP = BASE / "map.toml"


def run_split(tree):
    subprocess.run([sys.executable, str(TOOL), "split",
                    "--source", str(tree / "src" / "mod.rs"),
                    "--map", str(MAP), "--module-path", "crate",
                    "--keep-source"], check=True, capture_output=True, text=True)


def verify(tree):
    r = subprocess.run([sys.executable, str(TOOL), "verify",
                        "--before", str(BASE / "src" / "mod.rs"),
                        "--manifest", str(tree / "src" / ".split-manifest.json"),
                        "--after-dir", str(tree / "src")],
                       capture_output=True, text=True)
    return {"rc": r.returncode, "out": r.stdout.strip()}


def fresh(name):
    dst = OUT / name
    if dst.exists():
        raise RuntimeError(f"target exists: {dst}")
    shutil.copytree(BASE, dst)
    return dst


def mutate_cfg_move(tree):
    p = tree / "src" / "api.rs"
    lines = p.read_text(encoding="utf-8").split("\n")
    ci = next(i for i, l in enumerate(lines) if l.strip() == '#[cfg(feature = "f1")]')
    pi = next(i for i, l in enumerate(lines) if l.strip().startswith("pub fn plain"))
    attr = lines.pop(ci)
    if pi > ci:
        pi -= 1
    lines.insert(pi, attr)
    p.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def mutate_macro_swap(tree):
    p = tree / "src" / "mod.rs"
    lines = p.read_text(encoding="utf-8").split("\n")
    ia = next(i for i, l in enumerate(lines) if "macro_rules! macro_a" in l)
    ib = next(i for i, l in enumerate(lines) if "macro_rules! macro_b" in l)
    lines[ia], lines[ib] = lines[ib], lines[ia]
    p.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def mutate_method_swap(tree):
    p = tree / "src" / "impls.rs"
    lines = p.read_text(encoding="utf-8").split("\n")
    ia = next(i for i, l in enumerate(lines) if "pub fn val(&self) -> u32 { 1 }" in l)
    ib = next(i for i, l in enumerate(lines) if "pub fn val(&self) -> u32 { 2 }" in l)
    lines[ia], lines[ib] = lines[ib], lines[ia]
    p.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def mutate_peek_swap(tree):
    # (d-untested) swap bodies of two same-named methods with NO test coverage
    p = tree / "src" / "impls.rs"
    lines = p.read_text(encoding="utf-8").split("\n")
    ia = next(i for i, l in enumerate(lines) if "pub fn peek(&self) -> u32 { 7 }" in l)
    ib = next(i for i, l in enumerate(lines) if "pub fn peek(&self) -> u32 { 8 }" in l)
    lines[ia], lines[ib] = lines[ib], lines[ia]
    p.write_text("\n".join(lines), encoding="utf-8", newline="\n")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    results = {}

    def save():
        (OUT / "verify-results.json").write_text(json.dumps(results, indent=1), encoding="utf-8")

    baseline = fresh("case_M0_baseline")
    run_split(baseline)
    results["M0_baseline"] = {"verify": verify(baseline)}
    save()
    specs = [
        ("M1_cfg_move", mutate_cfg_move),
        ("M2_macro_swap", mutate_macro_swap),
        ("M3_method_swap", mutate_method_swap),
        ("M4_peek_swap_untested", mutate_peek_swap),
    ]
    for name, fn in specs:
        t = fresh("case_" + name)
        run_split(t)
        fn(t)
        results[name] = {"verify": verify(t)}
        save()
    # pristine (unmutated, unsplit) copy for comparison
    pristine = fresh("case_pristine")
    results["pristine"] = {}
    (OUT / "verify-results.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
    print(json.dumps(results, indent=1))


if __name__ == "__main__":
    main()
