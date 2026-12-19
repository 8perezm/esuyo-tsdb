#!/usr/bin/env python3
"""loc.py -- count lines of code per extension and per file.

Prints, for a directory (or a single file):
  1. Total lines grouped by file extension (e.g. total lines of Rust),
     sorted largest-first, with file counts and share of the total.
  2. The largest files, sorted largest-first (top 50 by default).

Lines are physical lines (like `wc -l`, plus a final line that has no
trailing newline): blank lines and comments are included.  Binary files
(a NUL byte in the first 8 KiB) are skipped unless --include-binary.

When the target is inside a git repository the file list comes from
`git ls-files --cached --others --exclude-standard`, so .gitignore is
respected and generated/build output (target/, ...) is not counted.
Without git (or with --no-git) the filesystem is walked directly,
skipping .git, target, node_modules and similar directories.

Examples:
    python loc.py ./bat
    python loc.py ./bat --ext rs
    python loc.py . --top 10
    python loc.py ./bat --json
"""

import argparse
import fnmatch
import json
import os
import subprocess
import sys
from pathlib import Path

NO_EXTENSION = "(no extension)"
CHUNK_SIZE = 65536
BINARY_SNIFF_BYTES = 8192

# Directories skipped when walking the filesystem (non-git mode).
DEFAULT_EXCLUDED_DIRS = {
    ".git", ".hg", ".svn",
    "target",            # Rust / Cargo build output
    "node_modules",
    "__pycache__", ".venv", "venv", ".tox",
    ".mypy_cache", ".pytest_cache",
}


def extension_of(filename):
    """Return the lower-cased extension (with dot) or NO_EXTENSION."""
    _, ext = os.path.splitext(filename)
    ext = ext.lower()
    return ext if ext and ext != "." else NO_EXTENSION


def normalize_ext(value):
    value = value.strip().lower()
    if value in ("", NO_EXTENSION, "none", "noext"):
        return NO_EXTENSION
    return value if value.startswith(".") else "." + value


def count_lines(path, include_binary):
    """Count physical lines in *path*.

    Returns the line count, or None if the file looks binary and
    *include_binary* is False.  Raises OSError on read errors.
    """
    lines = 0
    total_bytes = 0
    last_byte = None
    is_binary = False
    sniffed = False
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break
            if not sniffed:
                sniffed = True
                if b"\x00" in chunk[:BINARY_SNIFF_BYTES]:
                    is_binary = True
            lines += chunk.count(b"\n")
            total_bytes += len(chunk)
            last_byte = chunk[-1]
    if is_binary and not include_binary:
        return None
    # A final line without a trailing newline still counts.
    if total_bytes > 0 and last_byte != 0x0A:  # '\n'
        lines += 1
    return lines


def matches_exclude(rel_posix, patterns):
    """True if a relative POSIX path matches any --exclude pattern.

    A pattern matches the full relative path, a leading directory
    prefix, any directory component, or the basename -- so `target`,
    `*.log` and `tests/snapshots` all work.
    """
    parts = rel_posix.split("/")
    for raw in patterns:
        pat = raw.strip().strip("/")
        if not pat:
            continue
        if (
            fnmatch.fnmatch(rel_posix, pat)
            or fnmatch.fnmatch(rel_posix, pat + "/*")
            or any(fnmatch.fnmatch(part, pat) for part in parts[:-1])
            or fnmatch.fnmatch(parts[-1], pat)
        ):
            return True
    return False


def git_file_list(root):
    """Files under *root* per `git ls-files`, or None if not a git repo.

    Runs with cwd=root, so (like in a shell) only files under root are
    listed, as paths relative to root.  Submodules are not recursed.
    """
    try:
        proc = subprocess.run(
            ["git", "ls-files", "--cached", "--others",
             "--exclude-standard", "-z"],
            cwd=root, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
    except OSError:
        return None  # git not installed / not executable
    if proc.returncode != 0:
        return None  # not inside a git work tree
    out = proc.stdout.decode("utf-8", "surrogateescape")
    return [root / rel for rel in out.split("\0") if rel]


def walk_file_list(root, exclude_patterns):
    """All files under *root*, skipping default and user excludes."""
    files = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            d for d in dirnames
            if d not in DEFAULT_EXCLUDED_DIRS
            and not matches_exclude(
                (Path(dirpath) / d).relative_to(root).as_posix(),
                exclude_patterns,
            )
        ]
        for name in filenames:
            files.append(Path(dirpath) / name)
    return files


def collect_files(root, use_git, exclude_patterns):
    """Return (files, source_description) for the scan root."""
    if root.is_file():
        return [root], "single file"

    if use_git:
        files = git_file_list(root)
        if files is not None:
            files = [
                f for f in files
                if f.is_file()
                and not matches_exclude(
                    f.relative_to(root).as_posix(), exclude_patterns)
            ]
            return files, ("git tracked + untracked "
                           "(.gitignore respected, submodules not recursed)")

    files = [
        f for f in walk_file_list(root, exclude_patterns)
        if not matches_exclude(f.relative_to(root).as_posix(),
                                exclude_patterns)
    ]
    return files, "filesystem walk (.git, target, node_modules, ... skipped)"


def fmt(n):
    return f"{n:,}"


def print_report(path_arg, source, results, total_lines,
                 binary_skipped, errors, top_n, ext_filter):
    total_files = len(results)

    print(f"Lines of code: {path_arg}")
    print(f"Source: {source}")
    if ext_filter:
        print(f"Extension filter: {', '.join(sorted(ext_filter))}")
    print(f"Files counted: {fmt(total_files)}"
          f"   Binary files skipped: {fmt(binary_skipped)}"
          f"   Total lines: {fmt(total_lines)}")
    if errors:
        print(f"Warnings: {fmt(errors)} file(s) could not be read "
              f"(see stderr)")

    # --- totals per extension, largest first ---------------------------
    by_ext = {}
    for lines, _rel, ext in results:
        entry = by_ext.setdefault(ext, [0, 0])
        entry[0] += lines
        entry[1] += 1
    ext_rows = sorted(by_ext.items(),
                       key=lambda kv: (-kv[1][0], kv[0]))

    print("\nLines by extension:")
    if not ext_rows:
        print("  (no files counted)")
    else:
        ext_w = max(len("Extension"), *(len(e) for e, _ in ext_rows))
        lines_w = max(len("Lines"), *(len(fmt(v[0])) for _, v in ext_rows))
        files_w = max(len("Files"), *(len(fmt(v[1])) for _, v in ext_rows))
        max_lines = ext_rows[0][1][0]
        print(f"  {'Extension':<{ext_w}}  {'Lines':>{lines_w}}"
              f"  {'Files':>{files_w}}   Share")
        print(f"  {'-' * ext_w}  {'-' * lines_w}  {'-' * files_w}  ------")
        for ext, (lines, nfiles) in ext_rows:
            share = (100.0 * lines / total_lines) if total_lines else 0.0
            bar = "#" * (round(24 * lines / max_lines) if max_lines else 0)
            print(f"  {ext:<{ext_w}}  {fmt(lines):>{lines_w}}"
                  f"  {fmt(nfiles):>{files_w}}  {share:5.1f}%  {bar}")

    # --- largest files --------------------------------------------------
    ranked = sorted(results, key=lambda r: (-r[0], r[1]))
    shown = ranked if top_n == 0 else ranked[:top_n]
    heading = "All files" if top_n == 0 else f"Top {top_n} files"
    print(f"\n{heading} (largest to smallest):")
    if not shown:
        print("  (no files counted)")
    else:
        rank_w = len(str(len(shown)))
        lines_w = max(len("Lines"), *(len(fmt(r[0])) for r in shown))
        print(f"  {'#':>{rank_w}}  {'Lines':>{lines_w}}  File")
        print(f"  {'-' * rank_w}  {'-' * lines_w}  ----")
        for i, (lines, rel, _ext) in enumerate(shown, 1):
            print(f"  {i:>{rank_w}}  {fmt(lines):>{lines_w}}  {rel}")
        if len(ranked) > len(shown):
            print(f"  ... and {fmt(len(ranked) - len(shown))} more file(s)"
                  f" (use --top 0 to show all)")


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="loc.py",
        description="Count lines of code per extension and per file.",
        epilog="examples:\n"
               "  python loc.py ./bat\n"
               "  python loc.py ./bat --ext rs\n"
               "  python loc.py . --top 10\n"
               "  python loc.py ./bat --json\n",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("path", nargs="?", default=".",
                        help="directory or file to scan (default: .)")
    parser.add_argument("--top", type=int, default=50, metavar="N",
                        help="show the N largest files; 0 shows all "
                             "(default: 50)")
    parser.add_argument("--ext", "--extension", action="append",
                        default=[], metavar="EXT",
                        help="only count this extension, e.g. --ext rs "
                             "(repeatable, or comma-separated: rs,toml)")
    parser.add_argument("--exclude", action="append", default=[],
                        metavar="PATTERN",
                        help="exclude paths matching PATTERN, e.g. "
                             "--exclude target or --exclude '*.log' "
                             "(repeatable)")
    parser.add_argument("--no-git", action="store_true",
                        help="ignore .gitignore/git; walk the filesystem")
    parser.add_argument("--include-binary", action="store_true",
                        help="count lines in binary files too instead of "
                             "skipping them")
    parser.add_argument("--json", action="store_true", dest="json_output",
                        help="output JSON instead of tables")
    args = parser.parse_args(argv)

    if args.top < 0:
        parser.error("--top must be >= 0")

    root = Path(args.path).resolve()
    if not root.exists():
        print(f"error: no such path: {args.path}", file=sys.stderr)
        return 2
    scan_base = root.parent if root.is_file() else root

    ext_filter = set()
    for value in args.ext:
        for piece in value.split(","):
            if piece.strip():
                ext_filter.add(normalize_ext(piece))

    files, source = collect_files(root, not args.no_git, args.exclude)

    results = []          # (lines, rel_posix_path, extension)
    binary_skipped = 0
    errors = 0
    for f in files:
        ext = extension_of(f.name)
        if ext_filter and ext not in ext_filter:
            continue
        try:
            lines = count_lines(f, args.include_binary)
        except OSError as exc:
            errors += 1
            print(f"warning: cannot read {f}: {exc}", file=sys.stderr)
            continue
        if lines is None:
            binary_skipped += 1
            continue
        try:
            rel = f.relative_to(scan_base).as_posix()
        except ValueError:
            rel = f.name
        results.append((lines, rel, ext))

    total_lines = sum(r[0] for r in results)
    ranked = sorted(results, key=lambda r: (-r[0], r[1]))
    shown = ranked if args.top == 0 else ranked[:args.top]

    if args.json_output:
        by_ext = {}
        for lines, _rel, ext in results:
            entry = by_ext.setdefault(ext, {"lines": 0, "files": 0})
            entry["lines"] += lines
            entry["files"] += 1
        payload = {
            "path": args.path,
            "source": source,
            "total_lines": total_lines,
            "total_files": len(results),
            "binary_files_skipped": binary_skipped,
            "read_errors": errors,
            "extensions": [
                {"extension": ext, "lines": v["lines"], "files": v["files"]}
                for ext, v in sorted(
                    by_ext.items(), key=lambda kv: (-kv[1]["lines"], kv[0]))
            ],
            "top_files": [
                {"rank": i, "lines": lines, "path": rel}
                for i, (lines, rel, _e) in enumerate(shown, 1)
            ],
        }
        json.dump(payload, sys.stdout, indent=2, ensure_ascii=False)
        print()
        return 0

    print_report(args.path, source, results, total_lines,
                 binary_skipped, errors, args.top, ext_filter)
    return 0


if __name__ == "__main__":
    sys.exit(main())
