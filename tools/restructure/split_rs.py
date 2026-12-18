#!/usr/bin/env python3
"""split_rs.py -- split one large Rust source file into a module folder.

Part of restructure step B0 (docs/RESTRUCTURE-PLAN.md rules 6 and 7).
Pure moves only: every source line is copied verbatim into the new files,
except (a) lines the tool adds by design (mod/use/pub use declarations,
`use super::*;`, duplicated inherent-impl headers), (b) visibility edits
and one-level `super::`/`self::` path rewrites listed in the edits file,
and (c) the `mod x { ... }` wrapper lines of an extracted
`#[cfg(test)] mod tests` block. The built-in proofs check that claim
mechanically (see `verify`). References from pre-existing sibling
submodule files (e.g. `sql/exec/agg_expr.rs`, which is not part of the
split) are picked up automatically from the sibling directory, or from
`--usage-file PATH` (repeatable), and count as cross-module usage.

Usage (see tools/restructure/README.md for the leader's exact steps):

  split_rs.py inventory --source src/sql/exec.rs --module-path crate::sql::exec
  split_rs.py split --source S --map M.toml --module-path crate::sql::exec
  split_rs.py verify --before PRISTINE.rs --manifest DIR/.split-manifest.json
                     --after-dir DIR
  split_rs.py negative-control --before P.rs --manifest M.json --after-dir DIR

Mapping file (TOML): one [modules.<name>] table per new module of the
ordered lists `items = [...]` (entries "fn:name", "struct:Name", "name",
"impl:Type", "impl:Type.method"), optional per-module `name_prefixes`,
`name_suffixes`, `name_contains` pattern lists, an ordered `rest_rules`
list of {pattern, module} tables matched with fnmatch against
"kind:name" / "name", and a final `rest = "module"` default. Items no rule
matches go to the rest module and are listed in proof.json ("unmapped");
they are never silently dropped. `use` items, `macro_rules!` items,
top-level macro invocations and `mod x;` declarations always stay in the
parent module file (their paths / textual scope must not move).

Known simplifications (all caught by the proofs / cargo check):
  * inherent impls are split by method only when the map has explicit
    `impl:Type.method` entries landing in more than one module;
    trait impls are never split (Rust forbids two impls of one trait);
  * cross-module usage is detected textually (word search), which can
    over-approximate (extra visibility widenings, all listed) but not
    under-approximate for ordinary name references;
  * the first top-level `{` after an item head is taken as its body
    (const-generics with `{ }` expressions in the head are not expected
    in these files; the item-set proof would catch a mis-parse).
"""
import argparse
import fnmatch
import hashlib
import json
import re
import shutil
import sys
import tempfile
import tomllib
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
MODULE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
KINDS = {
    "fn", "struct", "enum", "union", "trait", "type", "const", "static",
    "mod", "use", "macro_rules", "impl", "extern",
}
SEMI_KINDS = {"use", "type", "const", "static"}


# --------------------------------------------------------------------------
# Low-level scanning over Rust source (strings/comments/raw strings aware)
# --------------------------------------------------------------------------

def _skip_line_comment(t, i):
    j = t.find("\n", i)
    return len(t) if j < 0 else j


def _skip_block_comment(t, i):
    depth = 1
    i += 2
    while i < len(t) and depth:
        if t.startswith("/*", i):
            depth += 1
            i += 2
        elif t.startswith("*/", i):
            depth -= 1
            i += 2
        else:
            i += 1
    return i


def _skip_string(t, i):
    i += 1
    while i < len(t):
        c = t[i]
        if c == "\\":
            i += 2
        elif c == '"':
            return i + 1
        else:
            i += 1
    return i


def _raw_string_open(t, i):
    """If a raw string (r\"...\", r#\"...\"#, br...) opens at i, return
    (index after opening quote, number of hashes); else None."""
    if i > 0 and (t[i - 1].isalnum() or t[i - 1] == "_"):
        return None
    j = i
    if t.startswith("br", j):
        j += 2
    elif t.startswith("r", j):
        j += 1
    else:
        return None
    hashes = 0
    while j < len(t) and t[j] == "#":
        hashes += 1
        j += 1
    if j < len(t) and t[j] == '"':
        return j + 1, hashes
    return None


def _skip_raw_string(t, i, hashes, after_open):
    closer = '"' + "#" * hashes
    j = t.find(closer, after_open)
    return len(t) if j < 0 else j + len(closer)


CHAR_LIT_RE = re.compile(r"'(\\.|[^'\\\n])'")


def skip_literal_or_comment(t, i):
    """Return index just past a comment/string/char-literal at i, or None."""
    if t.startswith("//", i):
        return _skip_line_comment(t, i)
    if t.startswith("/*", i):
        return _skip_block_comment(t, i)
    c = t[i]
    if c == '"':
        return _skip_string(t, i)
    if c in "rb":
        raw = _raw_string_open(t, i)
        if raw:
            return _skip_raw_string(t, i, raw[1], raw[0])
        if c == "b" and i + 1 < len(t) and t[i + 1] == '"':
            return _skip_string(t, i + 1)
        return None
    if c == "'":
        m = CHAR_LIT_RE.match(t, i)
        if m:
            return m.end()
    return None


def find_matching(t, open_i, open_ch, close_ch):
    depth = 0
    i = open_i
    while i < len(t):
        skipped = skip_literal_or_comment(t, i)
        if skipped is not None:
            i = skipped
            continue
        c = t[i]
        if c == open_ch:
            depth += 1
        elif c == close_ch:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ParseError(f"unmatched {open_ch!r} at offset {open_i}")


class ParseError(Exception):
    pass


def skip_trivia(t, i):
    """Skip whitespace, comments and #[...]/#![...] attribute groups."""
    while i < len(t):
        if t[i].isspace():
            i += 1
            continue
        if t.startswith("//", i) or t.startswith("/*", i):
            i = skip_literal_or_comment(t, i)
            continue
        if t[i] == "#":
            j = i + 1
            if j < len(t) and t[j] == "!":
                j += 1
            if j < len(t) and t[j] == "[":
                i = find_matching(t, j, "[", "]") + 1
                continue
        break
    return i


def clean_segment(seg):
    """Blank out comments, string contents, char literals and #[...]
    attribute groups, preserving offsets/lengths."""
    out = list(seg)
    i = 0
    while i < len(seg):
        skipped = skip_literal_or_comment(seg, i)
        if skipped is not None:
            for k in range(i, skipped):
                if seg[k] != "\n":
                    out[k] = " "
            i = skipped
            continue
        i += 1
    s = "".join(out)
    # remove attribute groups (strings already blanked, brackets balanced)
    chars = list(s)
    i = 0
    while i < len(chars):
        if chars[i] == "#" and i + 1 < len(chars) and chars[i + 1] == "[":
            try:
                end = find_matching(s, i + 1, "[", "]")
            except ParseError:
                break
            for k in range(i, end + 1):
                if chars[k] != "\n":
                    chars[k] = " "
            i = end + 1
        else:
            i += 1
    return "".join(chars)


def collect_attrs(trivia_text):
    """Raw #[...] attribute groups in a trivia segment (strings intact)."""
    attrs = []
    i = 0
    while i < len(trivia_text):
        skipped = skip_literal_or_comment(trivia_text, i)
        if skipped is not None:
            i = skipped
            continue
        if trivia_text[i] == "#" and i + 1 < len(trivia_text) and trivia_text[i + 1] == "[":
            end = find_matching(trivia_text, i + 1, "[", "]")
            attrs.append(trivia_text[i:end + 1])
            i = end + 1
            continue
        i += 1
    return attrs


# --------------------------------------------------------------------------
# Item parsing
# --------------------------------------------------------------------------

@dataclass
class Item:
    text: str                 # verbatim chunk incl. leading trivia
    head_rel: int             # offset of item head inside text
    text_offset: int = 0      # offset of chunk in the parsed fragment
    kind: str = "?"
    name: str = ""
    visibility: str = "private"
    attrs: list = field(default_factory=list)
    start_line: int = 1
    body_open_rel: int = -1   # offset of '{' inside text, -1 if none
    body_close_rel: int = -1
    impl_target: str = ""     # short (last segment, generics stripped)
    impl_target_full: str = ""
    trait_name: str = ""
    methods: list = field(default_factory=list)    # impl sub-items
    impl_trailing: str = ""                        # trivia after last method

    @property
    def is_cfg(self):
        return any("cfg(" in a.replace(" ", "") for a in self.attrs)

    def body_inner(self):
        if self.body_open_rel < 0:
            return ""
        return self.text[self.body_open_rel + 1:self.body_close_rel]


def _first_keyword(text, head_start):
    seg = clean_segment(text[head_start:head_start + 600])
    seg = re.sub(r"^\s*pub\s*(\([^)]*\))?", " ", seg, count=1)
    toks = [m.group(0) for m in IDENT_RE.finditer(seg)]
    i = 0
    while i < len(toks):
        w = toks[i]
        if w in ("unsafe", "async", "auto", "default"):
            i += 1
            continue
        if w == "const" and i + 1 < len(toks) and toks[i + 1] == "fn":
            i += 1
            continue
        if w == "extern" and i + 1 < len(toks) and toks[i + 1] == "fn":
            i += 1
            continue
        break
    return toks[i] if i < len(toks) else ""


def _item_end(text, head_start):
    """Offset just past the item starting at head_start."""
    rest = text[head_start:head_start + 400]
    m = re.match(r"macro_rules!\s*([A-Za-z_]\w*)", rest)
    if m:
        j = skip_trivia(text, head_start + m.end())
        if j < len(text) and text[j] in "{([":
            close = {"{": "}", "(": ")", "[": "]"}[text[j]]
            end = find_matching(text, j, text[j], close) + 1
            k = skip_trivia(text, end) if False else end
            while k < len(text) and text[k] in " \t":
                k += 1
            if k < len(text) and text[k] == ";":
                end = k + 1
            return end
    m = re.match(r"([A-Za-z_][\w:]*)\s*!\s*([{\(\[])", rest)
    if m and not rest.startswith("macro_rules"):
        j = head_start + m.end() - 1
        close = {"{": "}", "(": ")", "[": "]"}[text[j]]
        end = find_matching(text, j, text[j], close) + 1
        k = end
        while k < len(text) and text[k] in " \t":
            k += 1
        if k < len(text) and text[k] == ";":
            end = k + 1
        return end
    primary = _first_keyword(text, head_start)
    semi = primary in SEMI_KINDS or (
        primary == "extern" and "crate" in IDENT_RE.findall(
            clean_segment(text[head_start:head_start + 200])))
    paren = brack = brace = 0
    i = head_start
    while i < len(text):
        skipped = skip_literal_or_comment(text, i)
        if skipped is not None:
            i = skipped
            continue
        c = text[i]
        if c == "(":
            paren += 1
        elif c == ")":
            paren -= 1
        elif c == "[":
            brack += 1
        elif c == "]":
            brack -= 1
        elif c == "{":
            if paren == 0 and brack == 0 and brace == 0 and not semi:
                return find_matching(text, i, "{", "}") + 1
            brace += 1
        elif c == "}":
            brace -= 1
        elif c == ";" and paren == 0 and brack == 0 and brace == 0:
            return i + 1
        i += 1
    return len(text)


def _last_segment_ident(expr):
    expr = expr.strip()
    # drop generics / parens / brackets at top level for the short name
    depth = 0
    for idx, c in enumerate(expr):
        if c in "<([":
            depth += 1
        elif c in ">)":
            depth -= 1
        elif c == "]":
            depth -= 1
        elif c == "<" and depth == 0:
            expr = expr[:idx]
            break
        if c == "<":
            expr = expr[:idx]
            break
    parts = [p.strip() for p in expr.split("::") if p.strip()]
    if not parts:
        return re.sub(r"\s+", " ", expr.strip())
    m = IDENT_RE.search(parts[-1])
    return m.group(0) if m else re.sub(r"\s+", " ", parts[-1])


def _strip_generics(expr):
    out = []
    depth = 0
    for c in expr:
        if c == "<":
            depth += 1
            continue
        if c == ">":
            depth -= 1
            continue
        if depth == 0:
            out.append(c)
    return re.sub(r"\s+", " ", "".join(out)).strip()


def _parse_impl_head(cleaned_head, item):
    """cleaned_head = cleaned text from item head to body '{' (excluded)."""
    s = cleaned_head.strip()
    m = re.match(r"pub\s*(\([^)]*\))?\s*", s)
    if m:
        s = s[m.end():]
    s = re.sub(r"^(unsafe|default)\s+", "", s)
    if not s.startswith("impl"):
        return
    s = s[len("impl"):].lstrip()
    if s.startswith("<"):
        depth = 0
        i = 0
        while i < len(s):
            if s[i] == "<":
                depth += 1
            elif s[i] == ">":
                depth -= 1
                if depth == 0:
                    i += 1
                    break
            i += 1
        s = s[i:].lstrip()
    s = re.split(r"\bwhere\b", s, maxsplit=1)[0].strip()
    # find top-level `for`
    for_idx = -1
    depth = 0
    for m2 in re.finditer(r"<|>|\bfor\b", s):
        tok = m2.group(0)
        if tok == "<":
            depth += 1
        elif tok == ">":
            depth -= 1
        elif tok == "for" and depth == 0:
            for_idx = m2.start()
            break
    if for_idx >= 0:
        trait_part = s[:for_idx].strip()
        type_part = s[for_idx + 3:].strip()
        item.trait_name = _last_segment_ident(trait_part)
        item.impl_target = _last_segment_ident(type_part)
        item.impl_target_full = _strip_generics(type_part)
    else:
        item.impl_target = _last_segment_ident(s)
        item.impl_target_full = _strip_generics(s)


def _make_item(chunk, head_rel, start_line, full_text_for_body):
    item = Item(text=chunk, head_rel=head_rel, start_line=start_line)
    item.attrs = collect_attrs(chunk[:head_rel])
    seg = chunk[head_rel:]
    cleaned = clean_segment(seg)
    # visibility (on cleaned segment beginning at the head)
    vm = re.match(r"\s*pub\b\s*(\(([^)]*)\))?", cleaned)
    if vm:
        content = (vm.group(2) or "").strip()
        content = re.sub(r"\s+", " ", content)
        if vm.group(1) is None:
            item.visibility = "pub"
        elif content.startswith("in "):
            item.visibility = f"pub(in {content[3:].strip()})"
        elif content in ("crate", "super", "self"):
            item.visibility = f"pub({content})"
        else:
            item.visibility = "pub"
        cleaned2 = cleaned[:vm.start()] + " " * (vm.end() - vm.start()) + cleaned[vm.end():]
    else:
        cleaned2 = cleaned
    # macro forms first (cleaned lost nothing here: '!' survives cleaning)
    mm = re.match(r"\s*macro_rules!\s*([A-Za-z_]\w*)", cleaned2)
    if mm:
        item.kind = "macro_rules"
        item.name = mm.group(1)
        return item
    mm = re.match(r"\s*([A-Za-z_][\w:]*)\s*!", cleaned2)
    primary = _first_keyword_from_cleaned(cleaned2)
    # body span in original chunk coordinates
    body_open = _find_body_open(seg)
    if body_open >= 0:
        item.body_open_rel = head_rel + body_open
        try:
            item.body_close_rel = head_rel + find_matching(seg, body_open, "{", "}")
        except ParseError:
            item.body_close_rel = -1
    if mm and primary not in KINDS and not re.match(r"\s*(pub\s*(\([^)]*\))?\s*)?(async|unsafe|const|extern|default)", cleaned2):
        # could be a macro invocation if the '!' comes before any keyword;
        # _first_keyword_from_cleaned returns the macro name itself then.
        if primary == mm.group(1).split("::")[-1] or "::" in mm.group(1):
            item.kind = "macro"
            item.name = mm.group(1).split("::")[-1]
            return item
    toks = [(m.group(0), m.start(), m.end()) for m in IDENT_RE.finditer(cleaned2)]
    if not toks:
        item.kind = "macro"
        item.name = mm.group(1).split("::")[-1] if mm else "?"
        return item
    i = 0
    while i < len(toks):
        w = toks[i][0]
        if w in ("unsafe", "async", "auto", "default"):
            i += 1
            continue
        if w == "const" and i + 1 < len(toks) and toks[i + 1][0] == "fn":
            i += 1
            continue
        if w == "extern" and i + 1 < len(toks) and toks[i + 1][0] == "fn":
            i += 1
            continue
        break
    if i >= len(toks):
        item.kind = "?"
        return item
    kw = toks[i][0]
    if kw == "extern":
        item.kind = "extern"
        if i + 1 < len(toks) and toks[i + 1][0] == "crate":
            item.kind = "extern"
            item.name = toks[i + 2][0] if i + 2 < len(toks) else ""
        return item
    if kw not in KINDS and kw != "impl":
        # macro invocation whose cleaned head starts with the macro name
        item.kind = "macro"
        item.name = mm.group(1).split("::")[-1] if mm else kw
        return item
    item.kind = kw
    if kw == "impl":
        bm = re.search(r"\{", cleaned2)
        head_clean = cleaned2[:bm.start()] if bm else cleaned2
        # visibility was blanked at the start of cleaned2; restore it for
        # the impl head parser by using the un-blanked `cleaned`
        head_clean = cleaned[:bm.start()] if bm else cleaned
        _parse_impl_head(head_clean, item)
        return item
    if kw == "use":
        rest = cleaned2[toks[i][2]:].strip().rstrip(";").strip()
        am = re.search(r"\bas\s+([A-Za-z_]\w*)\s*$", rest)
        if am:
            item.name = am.group(1)
        elif rest.endswith("::*"):
            item.name = "*"
        elif "{" in rest:
            inner = rest[rest.rfind("{") + 1:rest.rfind("}")]
            names = IDENT_RE.findall(inner)
            item.name = names[-1] if names else "?"
        else:
            parts = [p for p in rest.split("::") if p.strip()]
            item.name = parts[-1].strip() if parts else "?"
        return item
    item.name = toks[i + 1][0] if i + 1 < len(toks) else ""
    return item


def _first_keyword_from_cleaned(cleaned2):
    toks = [m.group(0) for m in IDENT_RE.finditer(cleaned2)]
    i = 0
    while i < len(toks):
        w = toks[i]
        if w in ("unsafe", "async", "auto", "default"):
            i += 1
            continue
        if w == "const" and i + 1 < len(toks) and toks[i + 1] == "fn":
            i += 1
            continue
        if w == "extern" and i + 1 < len(toks) and toks[i + 1][0] == "fn":
            i += 1
            continue
        break
    return toks[i] if i < len(toks) else ""


def _find_body_open(seg):
    paren = brack = 0
    i = 0
    while i < len(seg):
        skipped = skip_literal_or_comment(seg, i)
        if skipped is not None:
            i = skipped
            continue
        c = seg[i]
        if c == "(":
            paren += 1
        elif c == ")":
            paren -= 1
        elif c == "[":
            brack += 1
        elif c == "]":
            brack -= 1
        elif c == "{" and paren == 0 and brack == 0:
            return i
        elif c == ";" and paren == 0 and brack == 0:
            return -1
        i += 1
    return -1


def parse_items(text, base_line=1):
    """Split text into (header_text, [Item], trailing_text).

    Header = leading blank lines, //! docs and #![...] inner attributes.
    Each item chunk includes its leading trivia (blank lines, comments,
    doc comments, attributes)."""
    n = len(text)
    i = 0
    line = base_line
    header_end = 0
    while i < n:
        nl = text.find("\n", i)
        line_end = n if nl < 0 else nl
        s = text[i:line_end].strip()
        if s == "" or s.startswith("//!") or s.startswith("#!["):
            i = line_end + 1 if nl >= 0 else n
            header_end = i
            line += 1
        else:
            break
    header = text[:header_end]
    items = []
    trailing = ""
    while i < n:
        chunk_start = i
        chunk_line = line
        j = skip_trivia(text, i)
        if j >= n:
            trailing = text[chunk_start:]
            break
        end = _item_end(text, j)
        if end <= j:
            raise ParseError(f"cannot parse item at line {chunk_line}")
        chunk = text[chunk_start:end]
        item = _make_item(chunk, j - chunk_start, chunk_line, text)
        item.text_offset = chunk_start
        items.append(item)
        line += chunk.count("\n")
        i = end
    return header, items, trailing


def parse_impl_methods(item, full_base_line=1):
    """Populate item.methods / item.impl_trailing for impl items."""
    if item.kind != "impl" or item.body_open_rel < 0:
        return
    inner = item.body_inner()
    inner_line = item.start_line + item.text[:item.body_open_rel].count("\n")
    _hdr, methods, trailing = parse_items(inner, inner_line)
    # inner-attribute header of the fragment (should be empty) is prepended
    # to the first method's text for losslessness:
    if _hdr and methods:
        methods[0].text = _hdr + methods[0].text
        methods[0].head_rel += len(_hdr)
        # keep text_offset + head_rel invariant (absolute head position in
        # the impl body): header text now sits before the chunk
        methods[0].text_offset -= len(_hdr)
    elif _hdr:
        trailing = _hdr + trailing
    item.methods = methods
    item.impl_trailing = trailing


# --------------------------------------------------------------------------
# Assignment (mapping file)
# --------------------------------------------------------------------------

class Mapper:
    def __init__(self, data):
        self.modules = []          # [(name, {patterns...})] declaration order
        self.rest = data.get("rest", "rest")
        self.rest_rules = data.get("rest_rules", [])
        self.by_kind_name = {}
        self.by_name = {}
        self.by_impl = {}
        self.by_impl_full = {}
        self.by_method = {}
        self.by_method_full = {}
        mods = data.get("modules", {})
        if not isinstance(mods, dict) or not mods:
            raise ValueError("mapping file needs a non-empty [modules] table")
        for name, spec in mods.items():
            if not MODULE_NAME_RE.match(name):
                raise ValueError(f"bad module name {name!r}")
            if name == "tests":
                raise ValueError("module name 'tests' is reserved (extracted mod tests)")
            self.modules.append((name, spec or {}))
            for entry in (spec or {}).get("items", []):
                self._add_entry(name, entry)
        if self.rest not in [n for n, _ in self.modules]:
            self.modules.append((self.rest, {}))
        for name, spec in self.modules:
            for r in (spec or {}).get("name_prefixes", []):
                pass  # validated implicitly by use

    def _add_entry(self, module, entry):
        def put(d, key):
            if key in d and d[key] != module:
                raise ValueError(f"item {key!r} listed for both {d[key]} and {module}")
            d[key] = module
        if entry.startswith("impl:"):
            rest = entry[len("impl:"):]
            if "." in rest:
                target, method = rest.rsplit(".", 1)
                put(self.by_method, (target, method))
                put(self.by_method_full, (target, method))
            else:
                put(self.by_impl, rest)
                put(self.by_impl_full, rest)
        elif ":" in entry:
            kind, name = entry.split(":", 1)
            if kind not in KINDS:
                raise ValueError(f"bad kind in mapping entry {entry!r}")
            put(self.by_kind_name, (kind, name))
        else:
            put(self.by_name, entry)

    def _patterns(self, module, name):
        spec = dict(self.modules)[module]
        for p in spec.get("name_prefixes", []):
            if name.startswith(p):
                return True
        for p in spec.get("name_suffixes", []):
            if name.endswith(p):
                return True
        for p in spec.get("name_contains", []):
            if p in name:
                return True
        return False

    def _rest_lookup(self, candidates, default):
        for rule in self.rest_rules:
            pat = rule.get("pattern", "")
            mod = rule.get("module", self.rest)
            if any(fnmatch.fnmatchcase(c, pat) for c in candidates):
                return mod
        return default

    def assign(self, kind, name, impl_target="", impl_target_full=""):
        """Module for a whole top-level item, or None if unmapped."""
        if (kind, name) in self.by_kind_name:
            return self.by_kind_name[(kind, name)]
        if name and name in self.by_name:
            return self.by_name[name]
        probe = name or impl_target
        for mod, _spec in self.modules:
            if self._patterns(mod, probe):
                return mod
        cands = [f"{kind}:{name}", name]
        if kind == "impl":
            cands.append(f"impl:{impl_target}")
        return self._rest_lookup(cands, None)

    def assign_impl_method(self, item, method_name, whole_module):
        key = (item.impl_target, method_name)
        if key in self.by_method:
            return self.by_method[key]
        keyf = (item.impl_target_full, method_name)
        if keyf in self.by_method_full:
            return self.by_method_full[keyf]
        for mod, _spec in self.modules:
            if self._patterns(mod, method_name):
                return mod
        cands = [f"fn:{method_name}", method_name,
                 f"impl:{item.impl_target}.{method_name}"]
        got = self._rest_lookup(cands, None)
        return got if got is not None else whole_module

    def has_method_entries(self, item):
        return (any(t == item.impl_target for t, _ in self.by_method) or
                any(t == item.impl_target_full for t, _ in self.by_method_full))

    def whole_impl_module(self, item):
        if item.trait_name:
            key = f"{item.trait_name} for {item.impl_target}"
            if key in self.by_impl:
                return self.by_impl[key]
            keyf = f"{item.trait_name} for {item.impl_target_full}"
            if keyf in self.by_impl_full:
                return self.by_impl_full[keyf]
            # fall through to pattern/rest matching on the target name
            return self.assign("impl", "", item.impl_target, item.impl_target_full)
        if item.impl_target in self.by_impl:
            return self.by_impl[item.impl_target]
        if item.impl_target_full in self.by_impl_full:
            return self.by_impl_full[item.impl_target_full]
        m = self.assign("impl", "", item.impl_target, item.impl_target_full)
        return m


# --------------------------------------------------------------------------
# Visibility edits
# --------------------------------------------------------------------------

def path_rewrite_ops(text):
    """Ops (start, end, replacement, 'path_rewrite') fixing relative paths for an
    item moved one module deeper: every `super::` run gains one more
    `super::` (at any nesting depth), and `self::` becomes `super::`
    except inside nested `mod` bodies (where self still means the mod).
    Comments and literals are left alone."""
    ops = []
    i = 0
    depth = 0
    mod_scopes = []      # brace depths of nested mod bodies we are inside
    pending_mod = False  # saw `mod NAME`, waiting for its '{'
    n = len(text)
    while i < n:
        skipped = skip_literal_or_comment(text, i)
        if skipped is not None:
            i = skipped
            continue
        c = text[i]
        prev_ok = i == 0 or not (text[i - 1].isalnum() or text[i - 1] in "_:")
        if c.isalpha() or c == "_":
            m = IDENT_RE.match(text, i)
            word = m.group(0)
            if prev_ok and word == "super" and text.startswith("super::", i):
                ops.append((i, i, "super::", "path_rewrite"))
                j = i
                while text.startswith("super::", j):
                    j += 7
                i = j
                pending_mod = False
                continue
            if prev_ok and word == "self" and text.startswith("self::", i) \
                    and not mod_scopes:
                ops.append((i, i + 6, "super::", "path_rewrite"))
                i += 6
                pending_mod = False
                continue
            if word == "mod":
                pending_mod = True
            elif pending_mod and word not in ("mod",):
                # NAME consumed; still waiting for '{' (or ';' -> cancel)
                pass
            i = m.end()
            continue
        if c == "{":
            depth += 1
            if pending_mod:
                mod_scopes.append(depth)
                pending_mod = False
            i += 1
            continue
        if c == "}":
            if mod_scopes and depth == mod_scopes[-1]:
                mod_scopes.pop()
            depth -= 1
            i += 1
            continue
        if c == ";" and pending_mod:
            pending_mod = False
        i += 1
    return ops


def apply_ops(text, ops):
    """ops: [(start, end, replacement[, category])] on original text.
    Returns (new_text, [(before_line, after_line, category), ...]) with one
    edit record per changed line (ops never add/remove newlines)."""
    new = text
    for op in sorted(ops, key=lambda o: o[0], reverse=True):
        start, end, repl = op[0], op[1], op[2]
        new = new[:start] + repl + new[end:]
    edits = []
    old_lines = text.split("\n")
    new_lines = new.split("\n")
    if len(old_lines) != len(new_lines):
        raise AssertionError("ops changed line count")
    # original line spans for category attribution
    spans = []
    pos = 0
    for ln in old_lines:
        spans.append((pos, pos + len(ln)))
        pos += len(ln) + 1
    for li, (a, b) in enumerate(zip(old_lines, new_lines)):
        if a != b:
            cat = "visibility"
            ls, le = spans[li]
            for op in ops:
                if len(op) > 3 and ls <= op[0] <= le:
                    cat = op[3]
                    break
            edits.append((a, b, cat))
    return new, edits


def struct_field_ops(item):
    """For named-field structs: [(field_name, insert_offset)] for fields
    without an explicit visibility. For tuple structs: insert offsets
    (after '(' and after each top-level comma). Returns (kind, data)."""
    if item.kind != "struct" or item.body_open_rel < 0 and "(" not in item.text:
        # named fields need a body; tuple structs handled below
        if item.kind != "struct":
            return None, []
    head = item.text[:item.body_open_rel] if item.body_open_rel >= 0 else ""
    if item.body_open_rel >= 0:
        # named fields: scan body at brace depth 1
        body_start = item.body_open_rel + 1
        body = item.text[body_start:item.body_close_rel]
        fields = []
        depth = 1
        i = 0
        line_start = 0
        while i < len(body):
            skipped = skip_literal_or_comment(body, i)
            if skipped is not None:
                i = skipped
                continue
            c = body[i]
            if c == "{":
                depth += 1
                i += 1
                continue
            if c == "}":
                depth -= 1
                i += 1
                continue
            if depth == 1 and (c.isalpha() or c == "_"):
                m = IDENT_RE.match(body, i)
                if m:
                    name = m.group(0)
                    k = m.end()
                    while k < len(body) and body[k] in " \t":
                        k += 1
                    if k < len(body) and body[k] == ":" and body[k + 1:k + 2] != ":":
                        seg_start = body.rfind(",", 0, i) + 1
                        seg_start = max(seg_start, body.rfind("{", 0, i) + 1, line_start if body[line_start:i].strip() == "" else seg_start)
                        before = body[seg_start:i]
                        if "pub" not in before:
                            fields.append((name, body_start + i))
                    i = m.end()
                    continue
            if c == "\n":
                line_start = i + 1
            i += 1
        return "named", fields
    # tuple struct: struct Name(...);
    m = re.search(r"struct\s+[A-Za-z_]\w*\s*\(", clean_segment(item.text))
    if not m:
        return None, []
    open_paren = m.end() - 1
    depth = 0
    inserts = []
    i = open_paren
    expect_field = True
    seg_has_pub = False
    while i < len(item.text):
        skipped = skip_literal_or_comment(item.text, i)
        if skipped is not None:
            i = skipped
            continue
        c = item.text[i]
        if c in "(<[":
            depth += 1
            i += 1
            continue
        elif c in ")>]":
            depth -= 1
            if depth == 0:
                break
            i += 1
            continue
        elif c == "," and depth == 1:
            expect_field = True
            seg_has_pub = False
            i += 1
            continue
        if expect_field and depth == 1 and (c.isalpha() or c == "_"):
            m2 = IDENT_RE.match(item.text, i)
            word = m2.group(0) if m2 else c
            if word == "pub":
                seg_has_pub = True
                i = m2.end()
                continue
            if not seg_has_pub:
                inserts.append(i)
            expect_field = False
            i = m2.end() if m2 else i + 1
            continue
        i += 1
    return "tuple", inserts


# --------------------------------------------------------------------------
# Split
# --------------------------------------------------------------------------

def nonblank_lines(text):
    return [ln.rstrip() for ln in text.split("\n") if ln.strip()]


def lines_of(text):
    return [ln.rstrip() for ln in text.split("\n") if ln.strip()]


@dataclass
class Unit:
    module: str
    text: str
    item: Item = None          # whole top-level item (not for methods)
    method_item: Item = None   # impl sub-item when splitting an impl
    impl_item: Item = None
    sort_key: int = 0


def do_split(source: Path, map_data, module_path: str, out_dir: Path,
             keep_source=False, extra_usage_texts=None):
    text = source.read_text(encoding="utf-8").replace("\r\n", "\n")
    header, items, trailing = parse_items(text)
    for it in items:
        if it.kind == "impl":
            parse_impl_methods(it)
    mapper = Mapper(map_data)
    module_names = [n for n, _ in mapper.modules]
    parent_path_of_module = module_path.rsplit("::", 1)[0] if "::" in module_path else "crate"

    # ---- pass 1: assignment -------------------------------------------
    # units per module (child files), parent pieces, tests piece.
    pieces = {n: [] for n in module_names}   # module -> [Unit]
    parent_special = []                      # use / macros / mod-decls
    unmapped = []
    tests_item = None
    added_lines = []
    removed_lines = []
    edits = []               # dicts for edits file / manifest
    split_impl_groups = {}   # id(item) -> {module: [method Items]}

    def note_unmapped(desc):
        unmapped.append(desc)

    for idx, item in enumerate(items):
        if item.kind == "use":
            parent_special.append(("use", item))
            continue
        if item.kind == "macro_rules":
            parent_special.append(("macro_rules", item))
            continue
        if item.kind == "macro":
            parent_special.append(("macro", item))
            continue
        if item.kind == "mod" and item.body_open_rel < 0:
            parent_special.append(("mod_decl", item))  # existing submodule
            continue
        if item.kind == "extern" and item.name:
            parent_special.append(("extern_crate", item))
            continue
        if item.kind == "mod" and item.name == "tests" and item.is_cfg:
            tests_item = item
            continue
        if item.kind == "impl" and not item.trait_name:
            whole = mapper.whole_impl_module(item)
            # tentative method assignment
            tentative = {}
            for m in item.methods:
                tentative[id(m)] = mapper.assign_impl_method(item, m.name, whole) if m.name else whole
            distinct = set(tentative.values())
            if mapper.has_method_entries(item) and len(distinct) > 1:
                groups = {}
                for m in item.methods:
                    mod = tentative[id(m)] or mapper.rest
                    groups.setdefault(mod, []).append(m)
                split_impl_groups[id(item)] = (whole, groups)
                for mod, meths in groups.items():
                    pieces[mod].append(Unit(module=mod, text="", item=item,
                                            sort_key=idx))
                continue
            mod = whole
            if mod is None:
                mod = mapper.rest
                note_unmapped(f"impl:{item.impl_target} (line {item.start_line})")
            pieces[mod].append(Unit(module=mod, text="", item=item, sort_key=idx))
            continue
        # ordinary named item / trait impl / extern block
        if item.kind == "impl":
            mod = mapper.whole_impl_module(item)
            label = f"impl:{item.trait_name} for {item.impl_target}"
        else:
            mod = mapper.assign(item.kind, item.name)
            label = f"{item.kind}:{item.name}"
        if mod is None:
            mod = mapper.rest
            note_unmapped(f"{label} (line {item.start_line})")
        pieces[mod].append(Unit(module=mod, text="", item=item, sort_key=idx))

    # ---- usage texts per module ---------------------------------------
    usage = {}   # module ->[texts]
    def add_usage(mod, txt):
        usage.setdefault(mod, []).append(txt)
    for mod, units in pieces.items():
        for u in units:
            it = u.item
            if id(it) in split_impl_groups:
                continue  # handled below per method
            add_usage(mod, it.text)
    for idx, item in enumerate(items):
        if item.kind == "impl" and not item.trait_name and id(item) in split_impl_groups:
            whole, groups = split_impl_groups[id(item)]
            prefix = item.text[:item.body_open_rel + 1]
            for mod, meths in groups.items():
                add_usage(mod, prefix)
                for m in meths:
                    add_usage(mod, m.text)
            if item.impl_trailing:
                add_usage(whole or mapper.rest, item.impl_trailing)
        elif item.kind == "impl":
            # trait impl whole text already added via pieces (if in pieces)
            if not item.trait_name:
                pass
    for _kind, it in parent_special:
        add_usage("__parent__", it.text)
    if tests_item is not None:
        add_usage("__tests__", tests_item.text)
    extra_usage_labels = []
    for entry in (extra_usage_texts or []):
        if isinstance(entry, (tuple, list)):
            label, txt = entry[0], entry[1]
        else:
            label, txt = "<usage-file>", entry
        extra_usage_labels.append(str(label))
        add_usage("__ext__", txt)
    # also impl prefixes of unsplit inherent impls are inside item.text (ok)

    # Strip comments/strings before usage search so doc remarks and
    # string literals do not cause spurious visibility widenings.
    usage_text = {m: "\n".join(clean_segment(t) for t in v)
                  for m, v in usage.items()}

    word_res = {}
    _used_cache = {}
    def used_elsewhere(name, own_module, pattern=None):
        if not name:
            return False
        pat = pattern or (r"\b" + re.escape(name) + r"\b")
        cache_key = (pat, own_module)
        if cache_key in _used_cache:
            return _used_cache[cache_key]
        rx = word_res.get(pat)
        if rx is None:
            rx = re.compile(pat)
            word_res[pat] = rx
        result = False
        for mod, txt in usage_text.items():
            if mod == own_module:
                continue
            if rx.search(txt):
                result = True
                break
        _used_cache[cache_key] = result
        return result

    # ---- type-closure widening -------------------------------------------
    # A private type can be reachable cross-module without ever being named
    # there: as a field type of an exposed struct, an alias RHS reached via
    # a used alias (`type FxHashMap<..> = HashMap<.., FxBuild>` /
    # `type FxBuild = BuildHasherDefault<FxHasher>`), a return/param type of
    # an exposed fn (returns a private enum matched by pattern), or an
    # element type held in an exposed field (inference-only access).
    # Compute the fixpoint: types named in the signatures of exposed items
    # (non-private, used elsewhere, or already required) must be widened.
    TYPE_KINDS = ("struct", "enum", "union", "type")
    item_module = {}
    for _mod, _units in pieces.items():
        for _u in _units:
            item_module.setdefault(id(_u.item), _mod)
    type_items_by_name = {}
    for _mid, _mod in item_module.items():
        _it = next(i for i in items if id(i) == _mid)
        if _it.kind in TYPE_KINDS and _it.name:
            type_items_by_name.setdefault(_it.name, []).append(_it)
    type_names = set(type_items_by_name)

    def _is_exposed(it, mod):
        if it.visibility != "private":
            return True
        if it.name and it.name in required_widen:
            return True
        return bool(it.name and used_elsewhere(it.name, mod))

    _sig_cache = {}

    def _sig_type_tokens(it):
        """Known top-level type names mentioned in it's signature segment."""
        cached = _sig_cache.get(id(it))
        if cached is not None:
            return cached
        result = _sig_type_tokens_uncached(it)
        _sig_cache[id(it)] = result
        return result

    def _sig_type_tokens_uncached(it):
        if it.kind == "fn":
            seg = it.text[it.head_rel: it.body_open_rel if it.body_open_rel >= 0 else len(it.text)]
        elif it.kind in TYPE_KINDS:
            seg = it.text
        else:
            return set()
        toks = set(IDENT_RE.findall(clean_segment(seg)))
        toks.discard(it.name)
        return toks & type_names

    required_widen = set()
    for _round in range(12):
        _changed = False
        for _it in items:
            _mod = item_module.get(id(_it))
            if _mod is None:
                continue
            if _it.kind == "impl":
                if _it.trait_name:
                    continue
                _target_exposed = any(_is_exposed(_t, item_module.get(id(_t), _mod))
                                       for _t in type_items_by_name.get(_it.impl_target, []))
                _meth_exposed = any(_m.visibility != "private" or
                                    (_m.name and used_elsewhere(_m.name, _mod))
                                    for _m in _it.methods)
                if not (_target_exposed or _meth_exposed):
                    continue
                _toks = set()
                for _m in _it.methods:
                    _toks |= _sig_type_tokens(_m)
            elif _it.kind == "fn" or _it.kind in TYPE_KINDS:
                if not _is_exposed(_it, _mod):
                    continue
                _toks = _sig_type_tokens(_it)
            else:
                continue
            for _tok in _toks:
                for _titem in type_items_by_name.get(_tok, []):
                    if _titem.visibility == "private" and _tok not in required_widen:
                        required_widen.add(_tok)
                        _changed = True
        if not _changed:
            break

    # ---- pass 2: visibility ops + final unit texts ---------------------
    def edit_records_for(item_text, ops, module, label, reason):
        new_text, line_edits = apply_ops(item_text, ops)
        for before, after, cat in line_edits:
            edits.append({"kind": cat, "module": module,
                          "item": label,
                          "reason": reason if cat == "visibility" else
                          "relative path shifted by one module level (super::/self:: rewrite)",
                          "before": before, "after": after})
        return new_text

    def item_ops(item, module):
        ops = []
        ops.extend(path_rewrite_ops(item.text))
        if item.kind != "impl" and item.name:
            if item.visibility == "private" and \
                    (used_elsewhere(item.name, module) or
                     (item.kind in TYPE_KINDS and item.name in required_widen)):
                ops.append((item.head_rel, item.head_rel, "pub(super) ", "visibility"))
            elif item.visibility == "pub(super)":
                ops.append((item.head_rel, item.head_rel + item.text[item.head_rel:].index("pub(super)") + len("pub(super)"),
                            f"pub(in {parent_path_of_module})", "visibility"))
        # whole inherent impl moved as one piece: widen private methods
        # used from sibling modules (trait impls cannot carry visibility)
        if item.kind == "impl" and not item.trait_name:
            base = item.body_open_rel + 1
            for m in item.methods:
                if m.name and m.visibility == "private" and \
                        m.kind in ("fn", "const", "type") and \
                        used_elsewhere(m.name, module):
                    off = base + m.text_offset + m.head_rel
                    ops.append((off, off, "pub(super) ", "visibility"))
        # struct fields
        if item.kind == "struct" and item.name:
            fkind, data = struct_field_ops(item)
            if fkind == "named":
                for fname, off in data:
                    if used_elsewhere(fname, module, r"\." + re.escape(fname) + r"\b") or \
                       used_elsewhere(item.name, module, r"\b" + re.escape(item.name) + r"\s*\{"):
                        ops.append((off, off, "pub(super) ", "visibility"))
            elif fkind == "tuple":
                if used_elsewhere(item.name, module, r"\b" + re.escape(item.name) + r"\s*\(") or \
                   used_elsewhere(item.name, module, r"\." + r"\d", ):
                    for off in data:
                        ops.append((off, off, "pub(super) ", "visibility"))
        return ops

    final_texts = {}   # id(item) -> final text (whole items)
    widened = {}       # id(item) -> effective visibility after ops
    for mod, units in pieces.items():
        for u in units:
            it = u.item
            if id(it) in split_impl_groups:
                continue
            ops = item_ops(it, mod)
            label = f"{it.kind}:{it.name}" if it.name else f"impl:{it.impl_target}"
            new_text = edit_records_for(it.text, ops, mod, label,
                                        "private item used from a sibling module, or pub(super) scope changed by the move")
            final_texts[id(it)] = new_text
            vis = it.visibility
            for op in ops:
                s_, e_, r_ = op[0], op[1], op[2]
                cat_ = op[3] if len(op) > 3 else "visibility"
                if cat_ != "visibility":
                    continue
                if vis == "private" and s_ == it.head_rel and e_ == it.head_rel \
                        and r_.startswith("pub(super)"):
                    vis = "pub(super)"
                elif it.visibility == "pub(super)" and r_.startswith("pub(in "):
                    vis = f"pub(in {parent_path_of_module})"
            widened[id(it)] = vis

    # split-impl method texts with their own ops
    method_final = {}  # id(method) -> text
    for idx, item in enumerate(items):
        if id(item) not in split_impl_groups:
            continue
        whole, groups = split_impl_groups[id(item)]
        for mod, meths in groups.items():
            for m in meths:
                ops = []
                ops.extend(path_rewrite_ops(m.text))
                if m.name and m.visibility == "private" and \
                        (used_elsewhere(m.name, mod, r"[.\b]" + re.escape(m.name) + r"\s*\(") or
                         used_elsewhere(m.name, mod, r"\b" + re.escape(m.name) + r"\b")):
                    ops.append((m.head_rel, m.head_rel, "pub(super) ", "visibility"))
                new_text = edit_records_for(m.text, ops, mod,
                                            f"impl:{item.impl_target}.{m.name}",
                                            "private inherent-impl item used from a sibling module")
                method_final[id(m)] = new_text

    # ---- build child file contents -------------------------------------
    files = {}   # relpath -> (module_path_suffix, role, content)
    def join_pieces(texts):
        out = []
        for t in texts:
            if not t:
                continue
            if out and not out[-1].endswith("\n"):
                out.append("\n")
            out.append(t)
            if not t.endswith("\n"):
                out.append("\n")
        return "".join(out)

    for mod in module_names:
        texts = []
        for u in pieces.get(mod, []):
            it = u.item
            if id(it) in split_impl_groups:
                whole, groups = split_impl_groups[id(it)]
                meths = groups.get(mod, [])
                if not meths:
                    continue
                prefix = it.text[:it.body_open_rel + 1]
                prefix, _pfx_edits = apply_ops(prefix, path_rewrite_ops(prefix))
                body = "".join(method_final[id(m)] for m in meths)
                if mod == (whole or mapper.rest) and it.impl_trailing:
                    body += it.impl_trailing
                piece = prefix + "\n" + body + "\n}\n"
                texts.append(piece)
            else:
                texts.append(final_texts[id(it)])
        if not texts:
            continue
        content = "use super::*;\n" + join_pieces(texts)
        added_lines.append("use super::*;")
        files[f"{mod}.rs"] = (f"{module_path}::{mod}", "child", content)

    # split-impl added/removed accounting (once, after groups known)
    for idx, item in enumerate(items):
        if id(item) not in split_impl_groups:
            continue
        whole, groups = split_impl_groups[id(item)]
        prefix = item.text[:item.body_open_rel + 1]
        prefix_new, _pfx_edits = apply_ops(prefix, path_rewrite_ops(prefix))
        ngroups = len([g for g in groups.values() if g])
        for ln in lines_of(prefix):
            removed_lines.append(ln)
        for ln in lines_of(prefix_new):
            added_lines.extend([ln] * ngroups)
        removed_lines.append("}")
        added_lines.extend(["}"] * ngroups)
        edits.append({"kind": "impl_split", "module": ",".join(sorted(groups)),
                      "item": f"impl:{item.impl_target}",
                      "reason": f"inherent impl split by method into {ngroups} modules; header duplicated, listed in removed/added proof lines",
                      "before": lines_of(prefix)[0] if lines_of(prefix) else "",
                      "after": "(same header, duplicated per module)"})

    # ---- tests extraction ----------------------------------------------
    tests_content = None
    if tests_item is not None:
        body = tests_item.body_inner()
        tests_content = body
        if not tests_content.endswith("\n"):
            tests_content += "\n"
        removed = Counter(lines_of(tests_item.text)) - Counter(lines_of(tests_content))
        for ln, cnt in removed.items():
            removed_lines.extend([ln] * cnt)
        edits.append({"kind": "unwrap_mod", "module": "tests",
                      "item": "mod:tests",
                      "reason": "#[cfg(test)] mod tests extracted to tests.rs; wrapper/cfg lines removed (see removed proof lines)",
                      "before": "\n".join(sorted(removed.elements())),
                      "after": "(body moved verbatim to tests.rs)"})
        files["tests.rs"] = (f"{module_path}::tests", "tests", tests_content)

    # ---- parent file ----------------------------------------------------
    parent_parts = []
    if header:
        parent_parts.append(header)
        if not header.endswith("\n"):
            parent_parts.append("\n")
    for kind in ("use", "macro_rules", "macro", "mod_decl", "extern_crate"):
        for k, it in parent_special:
            if k == kind:
                parent_parts.append(it.text)
                if not it.text.endswith("\n"):
                    parent_parts.append("\n")
    if tests_item is not None:
        for a in tests_item.attrs:
            if "cfg(test)" in a.replace(" ", ""):
                parent_parts.append(a + "\n")
                added_lines.extend(lines_of(a))
        parent_parts.append("mod tests;\n")
        added_lines.append("mod tests;")
    for mod in module_names:
        if f"{mod}.rs" in files:
            parent_parts.append(f"mod {mod};\n")
            added_lines.append(f"mod {mod};")
    # re-exports
    for mod in module_names:
        for u in pieces.get(mod, []):
            it = u.item
            if it.kind in ("impl", "macro", "macro_rules") or not it.name:
                continue
            if id(it) in split_impl_groups:
                continue
            vis = widened.get(id(it), it.visibility)
            if vis == "pub":
                prefix = "pub "
            elif vis == "pub(crate)":
                prefix = "pub(crate) "
            elif vis.startswith("pub(in "):
                prefix = vis + " "
            elif vis == "pub(super)":
                prefix = ""          # widened private item: plain use in parent
            else:
                continue
            for a in it.attrs:
                if "cfg(" in a.replace(" ", ""):
                    parent_parts.append(a + "\n")
                    added_lines.extend(lines_of(a))
            line = f"{prefix}use self::{mod}::{it.name};"
            parent_parts.append(line + "\n")
            added_lines.append(line)
    if trailing:
        parent_parts.append(trailing)
    parent_content = "".join(parent_parts)
    is_mod_rs = source.name == "mod.rs"
    parent_rel = "mod.rs"
    files[parent_rel] = (module_path, "parent", parent_content)

    # ---- proofs (in memory) ---------------------------------------------
    manifest = {
        "module_path": module_path,
        "split_modules": [m for m in module_names if f"{m}.rs" in files],
        "files": [{"path": rel, "module_path": mp, "role": role}
                  for rel, (mp, role, _c) in sorted(files.items())],
        "added_lines": added_lines,
        "removed_lines": removed_lines,
        "edits": edits,
        "unmapped": unmapped,
        "extra_usage_files": extra_usage_labels,
        "source_sha256": hashlib.sha256(text.encode()).hexdigest(),
        "source_nonblank_lines": len(lines_of(text)),
    }
    after_texts = {rel: content for rel, (_mp, _role, content) in files.items()}
    report = verify_texts(text, after_texts, manifest)
    manifest["proof"] = report
    manifest["unmapped_count"] = len(unmapped)

    # ---- write -----------------------------------------------------------
    out_dir.mkdir(parents=True, exist_ok=True)
    for rel, (_mp, _role, content) in files.items():
        target = out_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8", newline="\n")
    manifest_path = out_dir / ".split-manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    if not keep_source and not is_mod_rs:
        source.unlink()
    return manifest, report


# --------------------------------------------------------------------------
# Proofs
# --------------------------------------------------------------------------

def item_keys(text, module_path, split_modules, orig_module_path=None):
    counter = Counter()
    header, items, _trailing = parse_items(text)
    orig = orig_module_path or module_path

    def canon(path):
        if path == orig:
            return path
        prefix = orig + "::"
        if path.startswith(prefix):
            rest = path[len(prefix):].split("::")
            if rest and rest[0] in split_modules:
                rest = rest[1:]
            return orig + (("::" + "::".join(rest)) if rest else "")
        return path

    def collect(txt, path, base_line=1):
        _h, its, _t = parse_items(txt, base_line)
        for it in its:
            if it.kind == "use":
                continue
            if it.kind == "mod":
                if not (it.body_open_rel < 0 and it.name in split_modules):
                    counter[(canon(path), "mod", it.name)] += 1
                if it.body_open_rel >= 0:
                    collect(it.body_inner(), path + "::" + it.name,
                            it.start_line + it.text[:it.body_open_rel].count("\n"))
                continue
            if it.kind == "impl":
                parse_impl_methods(it)
                if it.trait_name:
                    key = f"{it.trait_name} for {it.impl_target}"
                    counter[(canon(path), "traitimpl", key)] += 1
                for m in it.methods:
                    if m.kind in ("fn", "const", "type") and m.name:
                        counter[(canon(path), "implmethod",
                                 f"{it.trait_name + ' for ' if it.trait_name else ''}{it.impl_target}.{m.name}")] += 1
                continue
            if it.kind == "macro_rules":
                counter[(canon(path), "macro_rules", it.name)] += 1
                continue
            if it.kind == "macro":
                counter[(canon(path), "macro", it.name)] += 1
                continue
            counter[(canon(path), it.kind, it.name or "?")] += 1
            if it.kind == "trait" and it.body_open_rel >= 0:
                collect(it.body_inner(), path + "::" + (it.name or "?"),
                        it.start_line + it.text[:it.body_open_rel].count("\n"))

    collect(text, module_path)
    return counter


def verify_texts(before_text, after_texts, manifest):
    module_path = manifest["module_path"]
    split_modules = manifest.get("split_modules", [])
    added = Counter(manifest.get("added_lines", []))
    removed = Counter(manifest.get("removed_lines", []))
    before_lines = Counter(lines_of(before_text))
    n_before = sum(before_lines.values())
    expected = Counter(before_lines)
    ok = True
    problems = []
    for ln, cnt in removed.items():
        if expected[ln] < cnt:
            ok = False
            problems.append(f"removed line not present in source x{cnt}: {ln[:120]!r}")
        expected[ln] -= cnt
        if expected[ln] <= 0:
            del expected[ln]
    for e in manifest.get("edits", []):
        if e.get("kind") not in ("visibility", "path_rewrite"):
            continue
        b, a = e["before"].rstrip(), e["after"].rstrip()
        if expected[b] <= 0:
            ok = False
            problems.append(f"edit before-line not present: {b[:120]!r}")
        else:
            expected[b] -= 1
            if expected[b] <= 0:
                del expected[b]
        expected[a] += 1
    for ln, cnt in added.items():
        expected[ln] += cnt
    after_lines = Counter()
    for txt in after_texts.values():
        after_lines.update(lines_of(txt))
    n_after = sum(after_lines.values())
    diff_plus = after_lines - expected     # in after, not accounted for
    diff_minus = expected - after_lines    # accounted for, missing in after
    if diff_plus or diff_minus:
        ok = False
    line_proof = {
        "pass": not diff_plus and not diff_minus and ok,
        "n_source_nonblank_lines": n_before,
        "n_after_nonblank_lines": n_after,
        "added_design_lines": sum(added.values()),
        "removed_design_lines": sum(removed.values()),
        "visibility_edits": sum(1 for e in manifest.get("edits", []) if e.get("kind") == "visibility"),
        "path_rewrites": sum(1 for e in manifest.get("edits", []) if e.get("kind") == "path_rewrite"),
        "unexpected_extra_lines": sum(diff_plus.values()),
        "missing_lines": sum(diff_minus.values()),
        "extra_sample": [ln for ln, _ in diff_plus.most_common(10)],
        "missing_sample": [ln for ln, _ in diff_minus.most_common(10)],
        "problems": problems[:10],
    }
    # item-set proof
    before_items = item_keys(before_text, module_path, [])
    after_items = Counter()
    by_path = {f["path"]: f["module_path"] for f in manifest.get("files", [])}
    for rel, txt in after_texts.items():
        mp = by_path.get(rel, module_path)
        after_items.update(item_keys(txt, mp, split_modules, module_path))
    idiff_plus = after_items - before_items
    idiff_minus = before_items - after_items
    item_proof = {
        "pass": not idiff_plus and not idiff_minus,
        "n_items_before": sum(before_items.values()),
        "n_items_after": sum(after_items.values()),
        "extra_sample": [str(k) for k, _ in idiff_plus.most_common(10)],
        "missing_sample": [str(k) for k, _ in idiff_minus.most_common(10)],
    }
    return {"pass": bool(line_proof["pass"] and item_proof["pass"]),
            "line_multiset": line_proof, "item_set": item_proof}


def load_after_texts(after_dir, manifest):
    base = Path(after_dir)
    texts = {}
    for f in manifest["files"]:
        texts[f["path"]] = (base / f["path"]).read_text(encoding="utf-8")
    return texts


# --------------------------------------------------------------------------
# Subcommands
# --------------------------------------------------------------------------

def cmd_inventory(args):
    text = Path(args.source).read_text(encoding="utf-8").replace("\r\n", "\n")
    _h, items, _t = parse_items(text)
    rows = []
    for it in items:
        row = {"kind": it.kind, "name": it.name, "visibility": it.visibility,
               "cfg": it.is_cfg, "start_line": it.start_line,
               "lines": it.text.count("\n") + (0 if it.text.endswith("\n") else 1),
               "impl_target": it.impl_target, "trait": it.trait_name}
        rows.append(row)
        if it.kind == "impl":
            parse_impl_methods(it)
            for m in it.methods:
                rows.append({"kind": "implmethod", "name": m.name,
                             "visibility": m.visibility, "cfg": m.is_cfg,
                             "start_line": m.start_line,
                             "lines": m.text.count("\n"),
                             "impl_target": it.impl_target,
                             "trait": it.trait_name,
                             "method_kind": m.kind})
    print(json.dumps(rows, indent=1))
    print(f"# N items (incl impl methods): {len([r for r in rows if r['kind'] != 'implmethod'])} top-level, "
          f"{len(rows)} rows total", file=sys.stderr)
    return 0


def cmd_split(args):
    data = tomllib.loads(Path(args.map).read_text(encoding="utf-8"))
    source = Path(args.source)
    if source.name == "mod.rs":
       _default_out = source.parent
    else:
        pass
    out_dir = Path(args.out_dir) if args.out_dir else (
        source.parent if source.name == "mod.rs" else source.parent / source.stem)
    extra_usage = []
    for uf in (getattr(args, "usage_file", []) or []):
        p = Path(uf)
        extra_usage.append((str(p), p.read_text(encoding="utf-8").replace("\r\n", "\n")))
    if not getattr(args, "no_auto_usage", False):
        # pre-existing sibling submodules stay in place after the split and
        # may reference this file's private items via super:: (e.g.
        # sql/exec/agg_expr.rs): count them as cross-module usage.
        sib_dir = source.parent if source.name == "mod.rs" else source.parent / source.stem
        if sib_dir.is_dir():
            seen = {str(Path(u)) for u, _t in extra_usage}
            for p in sorted(sib_dir.glob("*.rs")):
                if p.name == "mod.rs" or str(p) in seen:
                    continue
                extra_usage.append((str(p), p.read_text(encoding="utf-8").replace("\r\n", "\n")))
    manifest, report = do_split(source, data, args.module_path, out_dir,
                                keep_source=args.keep_source,
                                extra_usage_texts=extra_usage)
    stem = source.parent.name if source.name == "mod.rs" else source.stem
    edits_path = Path(args.edits_out) if args.edits_out else source.parent / f"{stem}.edits.json"
    # NB: if not keep_source the source file is gone but its parent dir remains
    edits_path.parent.mkdir(parents=True, exist_ok=True)
    edits_path.write_text(json.dumps(manifest["edits"], indent=1), encoding="utf-8")
    proof_path = Path(args.proof_out) if args.proof_out else source.parent / f"{stem}.proof.json"
    proof_path.write_text(json.dumps(report, indent=1), encoding="utf-8")
    lp, ip = report["line_multiset"], report["item_set"]
    print(f"source: {source}  module: {args.module_path}")
    print(f"files written under: {out_dir}")
    print(f"unmapped items -> rest: {manifest['unmapped_count']} "
          f"(listed in {proof_path} manifest / edits)")
    print(f"LINE-MULTISET proof: {'PASS' if lp['pass'] else 'FAIL'} "
          f"N={lp['n_source_nonblank_lines']} source non-blank lines, "
          f"{lp['n_after_nonblank_lines']} after, "
          f"added={lp['added_design_lines']} removed={lp['removed_design_lines']} "
          f"visibility_edits={lp['visibility_edits']} "
          f"path_rewrites={lp.get('path_rewrites', 0)}")
    print(f"ITEM-SET proof: {'PASS' if ip['pass'] else 'FAIL'} "
          f"N={ip['n_items_before']} items before, {ip['n_items_after']} after")
    for s in lp["extra_sample"][:5]:
        print(f"  extra line: {s[:160]!r}")
    for s in lp["missing_sample"][:5]:
        print(f"  missing line: {s[:160]!r}")
    for s in ip["extra_sample"][:5]:
        print(f"  extra item: {s}")
    for s in ip["missing_sample"][:5]:
        print(f"  missing item: {s}")
    return 0 if report["pass"] else 3


def cmd_verify(args):
    before = Path(args.before).read_text(encoding="utf-8").replace("\r\n", "\n")
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    after = load_after_texts(args.after_dir, manifest)
    report = verify_texts(before, after, manifest)
    lp, ip = report["line_multiset"], report["item_set"]
    print(f"LINE-MULTISET proof: {'PASS' if lp['pass'] else 'FAIL'} "
          f"N={lp['n_source_nonblank_lines']} source non-blank lines, "
          f"{lp['n_after_nonblank_lines']} after")
    print(f"ITEM-SET proof: {'PASS' if ip['pass'] else 'FAIL'} "
          f"N={ip['n_items_before']} items before, {ip['n_items_after']} after")
    for s in lp["extra_sample"][:10]:
        print(f"  extra line: {s[:160]!r}")
    for s in lp["missing_sample"][:10]:
        print(f"  missing line: {s[:160]!r}")
    for s in ip["extra_sample"][:10]:
        print(f"  extra item: {s}")
    for s in ip["missing_sample"][:10]:
        print(f"  missing item: {s}")
    return 0 if report["pass"] else 3


def cmd_negative_control(args):
    before = Path(args.before).read_text(encoding="utf-8").replace("\r\n", "\n")
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    after = load_after_texts(args.after_dir, manifest)
    base_report = verify_texts(before, after, manifest)
    tmp = Path(tempfile.mkdtemp(prefix="split_rs_negctl_"))
    failures = []
    try:
        # control 1: corrupt one moved line
        victim_rel = next(r for r, f in ((f["path"], f) for f in manifest["files"])
                          if f["role"] == "child")
        lines = after[victim_rel].split("\n")
        hit = None
        for i, ln in enumerate(lines):
            m = re.search(r"\b[A-Za-z_]\w{3,}\b", ln)
            if m and "use super" not in ln:
                hit = i
                lines[i] = ln[:m.start()] + m.group(0) + "_CORRUPTED_XYZ" + ln[m.end():]
                break
        if hit is None:
            print("negative control: no corruptible line found", file=sys.stderr)
            return 2
        corrupted = dict(after)
        corrupted[victim_rel] = "\n".join(lines)
        r1 = verify_texts(before, corrupted, manifest)
        print(f"control 1 (corrupt one moved line in {victim_rel}): "
              f"proof {'FAILED as required' if not r1['pass'] else 'PASSED -- BAD'} "
              f"(line N={r1['line_multiset']['n_source_nonblank_lines']}, "
              f"items N={r1['item_set']['n_items_before']})")
        if r1["pass"]:
            failures.append("corrupted line was NOT detected")
        # control 2: drop one whole item from a child file. The first
        # child may contain only an impl block (e.g. apply_core.rs after
        # splitting `impl Engine` by method): scan all child files for a
        # droppable top-level item.
        drop_rel = None
        dropped_item = None
        child_rels = [f["path"] for f in manifest["files"] if f["role"] == "child"]
        for rel in [victim_rel] + [r for r in child_rels if r != victim_rel]:
            _h, its, _t = parse_items(after[rel])
            cand = next((it for it in its if it.kind in
                         ("fn", "struct", "const", "enum", "type", "static", "union", "trait")), None)
            if cand is not None:
                drop_rel, dropped_item = rel, cand
                break
        if dropped_item is None:
            print("negative control: no droppable item found", file=sys.stderr)
            return 2
        new_text = after[drop_rel].replace(dropped_item.text, "", 1)
        dropped = dict(after)
        dropped[drop_rel] = new_text
        r2 = verify_texts(before, dropped, manifest)
        print(f"control 2 (drop item {dropped_item.kind}:{dropped_item.name} "
              f"from {drop_rel}): proof {'FAILED as required' if not r2['pass'] else 'PASSED -- BAD'} "
              f"(line N={r2['line_multiset']['n_source_nonblank_lines']}, "
              f"items N={r2['item_set']['n_items_before']})")
        if r2["pass"]:
            failures.append("dropped item was NOT detected")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"uncorrupted tree proof: {'PASS' if base_report['pass'] else 'FAIL'} "
          f"(N={base_report['line_multiset']['n_source_nonblank_lines']} lines, "
          f"{base_report['item_set']['n_items_before']} items)")
    if failures:
        print("NEGATIVE CONTROL FAILED: " + "; ".join(failures))
        return 1
    if not base_report["pass"]:
        print("NEGATIVE CONTROL INCONCLUSIVE: clean tree does not pass")
        return 1
    print("NEGATIVE CONTROL OK: both corruptions detected, clean tree passes")
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(prog="split_rs.py", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    pi = sub.add_parser("inventory")
    pi.add_argument("--source", required=True)
    pi.add_argument("--module-path", default="")
    pi.set_defaults(fn=cmd_inventory)
    ps = sub.add_parser("split")
    ps.add_argument("--source", required=True)
    ps.add_argument("--map", required=True)
    ps.add_argument("--module-path", required=True)
    ps.add_argument("--out-dir", default="")
    ps.add_argument("--edits-out", default="")
    ps.add_argument("--proof-out", default="")
    ps.add_argument("--keep-source", action="store_true")
    ps.add_argument("--usage-file", action="append", default=[],
                    help="extra .rs file whose item references count as cross-module usage (repeatable)")
    ps.add_argument("--no-auto-usage", action="store_true",
                    help="do not auto-discover pre-existing sibling submodule .rs files")
    ps.set_defaults(fn=cmd_split)
    pv = sub.add_parser("verify")
    pv.add_argument("--before", required=True)
    pv.add_argument("--manifest", required=True)
    pv.add_argument("--after-dir", required=True)
    pv.set_defaults(fn=cmd_verify)
    pn = sub.add_parser("negative-control")
    pn.add_argument("--before", required=True)
    pn.add_argument("--manifest", required=True)
    pn.add_argument("--after-dir", required=True)
    pn.set_defaults(fn=cmd_negative_control)
    args = p.parse_args(argv)
    try:
        return args.fn(args)
    except (ParseError, ValueError, KeyError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
