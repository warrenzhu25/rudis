#!/usr/bin/env python3
"""
Keep `src/...rs:Lstart-Lend` references in the docs in step with the code.

Source-reading docs cite exact line ranges. Every refactor shifts them, and a
reader who follows a stale `L507` lands in the wrong function. This script
relocates two kinds of references:

1. Symbol tables -- rows such as
       | `src/server.rs:L48-L61` | `supervise_shard` | ... |
   The symbol's definition is found in that file and the range is set to the
   definition line through the end of its block.

2. Snippet locations -- lines such as
       **源码位置**：`src/server.rs:L11-L32` & `src/server.rs:L215-L248`
   (or "**Source:**") followed by a fenced code block. A location line that
   says "节选" (excerpt) marks a condensed snippet; it is left to the author. The code lines of the
   snippet are matched against the file, and each reference is moved to the
   cluster of lines it matches. Snippets whose code no longer matches the file
   well are reported as possibly stale; their references are left unchanged.

It also refreshes approximate file sizes written as "`src/x.rs`（约 1,234 行）".

Usage:
  python3 scripts/sync_source_refs.py            # report drift, exit 1 if any
  python3 scripts/sync_source_refs.py --write    # rewrite the docs in place
  python3 scripts/sync_source_refs.py --write docs/source-guide/01-*.md

Pure Python stdlib.
"""

import argparse
import glob
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_GLOBS = ["docs/source-guide/*.md", "docs/blog/zh-CN/*.md", "docs/blog/*.md"]

REF = r"`(src/[\w/\.\-]+\.rs):L(\d+)(?:-L(\d+))?((?:,\s*L\d+(?:-L\d+)?)*)`"
RANGE_RE = re.compile(r"L(\d+)(?:-L(\d+))?")
TABLE_ROW_RE = re.compile(r"^\|\s*" + REF + r"\s*\|\s*([^|]*`[^|]*)\|")
SNIPPET_LOC_RE = re.compile(r"^\s*(?:\*\*源码位置\*\*[：:]|\*\*Source(?: location)?:?\*\*:?)")
REF_RE = re.compile(REF)
SIZE_RE = re.compile(r"`(src/[\w/\.\-]+\.rs)`（约 ([\d,]+) 行）")

DEF_KINDS = r"(?:fn|struct|enum|trait|type|const|static|mod|impl(?:<[^>]*>)?|macro_rules!)"

_file_cache = {}


def read_lines(path):
    if path not in _file_cache:
        full = os.path.join(ROOT, path)
        if not os.path.exists(full):
            _file_cache[path] = None
        else:
            with open(full, encoding="utf-8", errors="replace") as f:
                _file_cache[path] = f.read().split("\n")
    return _file_cache[path]


def strip_code(line):
    """Drop string/char literals and comments so brace counting is reliable."""
    out = []
    i, n = 0, len(line)
    while i < n:
        c = line[i]
        if line.startswith("//", i):
            break
        if c == '"':
            i += 1
            while i < n and line[i] != '"':
                i += 2 if line[i] == "\\" else 1
            i += 1
            continue
        if c == "r" and re.match(r'r#*"', line[i:]):
            m = re.match(r'r(#*)"', line[i:])
            close = '"' + m.group(1)
            j = line.find(close, i + len(m.group(0)))
            i = n if j < 0 else j + len(close)
            continue
        if c == "'" and re.match(r"'(\\.|[^'\\])'", line[i:]):
            i += len(re.match(r"'(\\.|[^'\\])'", line[i:]).group(0))
            continue
        out.append(c)
        i += 1
    return "".join(out)


def block_end(lines, start):
    """Line index (0-based) where the item starting at `start` ends."""
    depth = 0
    seen_open = False
    in_block_comment = False
    for i in range(start, len(lines)):
        s = lines[i]
        if in_block_comment:
            if "*/" in s:
                s = s.split("*/", 1)[1]
                in_block_comment = False
            else:
                continue
        if "/*" in s and "*/" not in s.split("/*", 1)[1]:
            s = s.split("/*", 1)[0]
            in_block_comment = True
        code = strip_code(s)
        for ch in code:
            if ch == "{":
                depth += 1
                seen_open = True
            elif ch == "}":
                depth -= 1
        if seen_open and depth <= 0:
            return i
        if not seen_open and code.rstrip().endswith(";"):
            return i
    return start


def item_end(lines, start, name):
    """End of the item; for a type, also cover `impl` blocks that follow it directly."""
    end = block_end(lines, start)
    if not re.search(r"\b(struct|enum|trait)\b", lines[start]):
        return end
    impl_re = re.compile(r"^\s*(?:unsafe\s+)?impl\b[^\n{]*\b" + re.escape(name) + r"\b")
    while True:
        j = end + 1
        while j < len(lines) and (not lines[j].strip() or lines[j].strip().startswith(("//", "#["))):
            j += 1
        if j < len(lines) and impl_re.search(lines[j]) and j - end <= 6:
            end = block_end(lines, j)
        else:
            return end


def find_def(lines, name):
    pat = re.compile(
        r"^\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?(?:extern\s+\"C\"\s+)?"
        + DEF_KINDS
        + r"\s+(?:[^\n{;]*\bfor\s+)?"
        + re.escape(name)
        + r"\b"
    )
    hits = [i for i, l in enumerate(lines) if pat.search(l)]
    if hits:
        return hits[0]
    # `impl Foo` / `impl Trait for Foo`
    pat2 = re.compile(r"^\s*impl\b[^\n{]*\b" + re.escape(name) + r"\b")
    hits = [i for i, l in enumerate(lines) if pat2.search(l)]
    return hits[0] if hits else None


def symbol_names(cell):
    if not cell.strip().startswith("`"):
        return []  # a description, not a symbol
    ticked = re.findall(r"`([^`]+)`", cell)
    if ticked:
        cell = " / ".join(ticked)
    parts = re.split(r"\s*(?:/|,|、| & |\+)\s*", cell)
    names = []
    for p in parts:
        p = p.strip().strip("`")
        p = re.sub(r"\(.*$", "", p)  # foo(...)
        p = p.split("::")[-1]
        p = re.sub(r"<.*$", "", p)
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p or ""):
            names.append(p)
    return names


def ranges_of(m):
    body = m.group(0)[m.group(0).index(":") + 1 : -1]
    return [(int(a), int(b) if b else int(a)) for a, b in RANGE_RE.findall(body)]


def fmt_multi(path, rs):
    return "`" + path + ":" + ", ".join(f"L{a}-L{b}" if a != b else f"L{a}" for a, b in rs) + "`"


ALL_SRC = None


def locate_elsewhere(name):
    global ALL_SRC
    if ALL_SRC is None:
        ALL_SRC = sorted(glob.glob("src/**/*.rs", recursive=True))
    hits = []
    for f in ALL_SRC:
        lines = read_lines(f)
        if lines and find_def(lines, name) is not None:
            hits.append(f)
    return hits


def fmt(path, a, b):
    return f"`{path}:L{a}-L{b}`" if b != a else f"`{path}:L{a}`"


def fix_table_row(line, report, md):
    m = TABLE_ROW_RE.match(line)
    if not m:
        return line
    path, cell = m.group(1), m.group(5)
    old_ranges = ranges_of(m)
    names = symbol_names(cell)
    if not names:
        return line
    lines = read_lines(path)
    if lines is None:
        report.append(f"{md}: MISSING file {path}")
        return line
    spans, missing = [], []
    for n in names:
        st = find_def(lines, n)
        if st is None:
            missing.append(n)
        else:
            spans.append((st + 1, item_end(lines, st, n) + 1))
    if missing:
        where = {n: locate_elsewhere(n) for n in missing}
        if not spans and len({tuple(v) for v in where.values()}) == 1 and len(next(iter(where.values()))) == 1:
            path = next(iter(where.values()))[0]
            lines = read_lines(path)
            spans = [(find_def(lines, n) + 1, item_end(lines, find_def(lines, n), n) + 1) for n in names]
            report.append(f"{md}: {m.group(1)} -> {path} ({', '.join(names)} moved)")
        else:
            for n, w in where.items():
                report.append(f"{md}: MISSING `{n}` is not defined in {path}"
                              + (f" (found in {', '.join(w)})" if w else "") + "; fix the row by hand")
            return line
    # one range per old range when possible; otherwise one per symbol
    spans = sorted(set(spans))
    if len(old_ranges) == 1:
        spans = [(min(a for a, _ in spans), max(b for _, b in spans))]
    new_tok = fmt_multi(path, spans)
    tok = REF_RE.search(line)
    if tok.group(0) != new_tok:
        report.append(f"{md}: {tok.group(0)} -> {new_tok} ({names[0]})")
        line = line[: tok.start()] + new_tok + line[tok.end():]
    return line


def norm(l):
    l = re.sub(r"\s//.*[一-鿿].*$", "", l)  # explanatory trailing comments
    return re.sub(r"\s+", " ", l.strip())


TRIVIAL = re.compile(r"^(\}|\{|\)|\]|[\}\)\];,]+|Ok\(\(\)\)|None|break;|continue;|loop \{|else \{|\} else \{|_ => \{\}|\.\.\.|//.*)$")


def snippet_lines(block):
    out = []
    for l in block:
        n = norm(l)
        if len(n) < 12 or TRIVIAL.match(n) or n.startswith("//") or n.startswith("#") and "[" not in n:
            continue
        if "..." in n or "…" in n:
            continue
        out.append(n)
    return out


def clusters(positions, gap=40):
    positions = sorted(set(positions))
    groups, cur = [], []
    for p in positions:
        if cur and p - cur[-1] > gap:
            groups.append(cur)
            cur = []
        cur.append(p)
    if cur:
        groups.append(cur)
    return groups


def fix_snippet_loc(loc_line, block, report, md, stale):
    refs = list(REF_RE.finditer(loc_line))
    if not refs:
        return loc_line
    code = snippet_lines(block)
    if not code:
        return loc_line
    by_file = {}
    for r in refs:
        by_file.setdefault(r.group(1), []).append(r)
    new_line = loc_line
    for path, rs in by_file.items():
        lines = read_lines(path)
        if lines is None:
            report.append(f"{md}: missing file {path}")
            continue
        index = {}
        for i, l in enumerate(lines):
            index.setdefault(norm(l), []).append(i + 1)
        line_at = {}
        weight = {}
        for c in code:
            hits = index.get(c)
            if hits and len(hits) <= 6:
                for h in hits:
                    line_at.setdefault(h, c)
                weight[c] = 1.0 / len(hits)
        groups = []
        limit = max(60, 3 * len(code))
        for g in clusters(list(line_at), gap=40):
            if g[-1] - g[0] > limit:
                groups.extend(clusters(g, gap=12))
            else:
                groups.append(g)
        claimed = set()
        top = []
        units = sum(len(ranges_of(r)) for r in rs)
        for _ in range(units):
            best, best_score = None, 0.0
            for g in groups:
                if g in top:
                    continue
                score = sum(weight[c] for c in {line_at[p] for p in g} - claimed)
                if score > best_score:
                    best, best_score = g, score
            if best is None or len({line_at[p] for p in best} - claimed) < 2:
                break
            top.append(best)
            claimed |= {line_at[p] for p in best}
        distinct = len(claimed)
        share = len(code) if len(by_file) == 1 else len(code) / len(by_file)
        ratio = distinct / max(1, share)
        if not top or ratio < 0.35:
            stale.append(f"{md}: snippet at {', '.join(r.group(0) for r in rs)} matches the code poorly "
                         f"({distinct}/{len(code)} lines); check it by hand")
            continue
        # keep the snippet's own order: a snippet may quote later code first
        order = {c: i for i, c in enumerate(code)}
        top.sort(key=lambda g: min(order[line_at[p]] for p in g))
        if len(top) != units:
            stale.append(f"{md}: snippet at {', '.join(r.group(0) for r in rs)} found {len(top)} of {units} regions")
            continue
        old_all = sorted(rg for r in rs for rg in ranges_of(r))
        if old_all == sorted((g[0], g[-1]) for g in top):
            continue  # same regions, only listed in another order
        it = iter(top)
        for r in rs:
            new_ranges = [(g[0], g[-1]) for g in (next(it) for _ in ranges_of(r))]
            tok = fmt_multi(path, new_ranges)
            if tok != r.group(0):
                report.append(f"{md}: {r.group(0)} -> {tok} (snippet)")
                new_line = new_line.replace(r.group(0), tok, 1)
    return new_line


def fix_sizes(text, report, md):
    def repl(m):
        path, old = m.group(1), int(m.group(2).replace(",", ""))
        lines = read_lines(path)
        if lines is None:
            return m.group(0)
        n = len(lines)
        approx = int(round(n, -1 if n < 1000 else -1))
        if abs(approx - old) <= max(20, old * 0.03):
            return m.group(0)
        report.append(f"{md}: {path} size {old} -> {approx}")
        return f"`{path}`（约 {approx:,} 行）"
    return SIZE_RE.sub(repl, text)


def process(md, write):
    with open(md, encoding="utf-8") as f:
        text = f.read()
    report, stale = [], []
    text2 = fix_sizes(text, report, md)
    lines = text2.split("\n")
    out = []
    i = 0
    while i < len(lines):
        line = lines[i]
        if TABLE_ROW_RE.match(line):
            line = fix_table_row(line, report, md)
        elif SNIPPET_LOC_RE.match(line) and REF_RE.search(line) and "节选" not in line and "excerpt" not in line.lower():
            j = i + 1
            while j < len(lines) and not lines[j].startswith("```"):
                j += 1
            k = j + 1
            while k < len(lines) and not lines[k].startswith("```"):
                k += 1
            line = fix_snippet_loc(line, lines[j + 1:k], report, md, stale)
        out.append(line)
        i += 1
    new = "\n".join(out)
    if write and new != text:
        with open(md, "w", encoding="utf-8") as f:
            f.write(new)
    return report, stale


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--write", action="store_true", help="rewrite drifted references in place")
    ap.add_argument("files", nargs="*")
    args = ap.parse_args()
    os.chdir(ROOT)
    files = args.files or sorted({f for g in DEFAULT_GLOBS for f in glob.glob(g)})
    drift = 0
    for md in files:
        report, stale = process(md, args.write)
        for r in report:
            print(("fixed  " if args.write else "drift  ") + r)
        for s in stale:
            print("stale  " + s)
        drift += len(report)
    if drift and not args.write:
        print(f"\n{drift} reference(s) drifted; run with --write to update them.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
