#!/usr/bin/env python3
"""
Builds a Kindle-optimized EPUB 3.0 book from the Rudis engineering blog series
(`docs/blog/` or `docs/blog/zh-CN/`) with embedded Latin monospace + CJK fonts,
solving mixed CJK/English alignment and broken GitHub web-clipping on Kindle.

Zero external dependencies (pure Python stdlib).

Usage:
  python3 scripts/build_blog_epub.py --lang zh-CN -o docs/blog/rudis-blog-zh-CN.epub
  python3 scripts/build_blog_epub.py --lang en    -o docs/blog/rudis-blog-en.epub
"""

import argparse
import glob
import html
import os
import re
import uuid
import zipfile

EPUB_CSS_BASE = """
__MONO_FONT_FACE__
__CJK_FONT_FACE__
__MONO_CJK_FONT_FACE__
body {
  font-family: "RudisCJK", "Songti SC", "Noto Serif CJK SC", Georgia, serif;
  line-height: 1.65;
  margin: 0;
  padding: 0 0.4em;
  color: #000000;
  background: #ffffff;
}
h1 { font-size: 1.45em; line-height: 1.3; margin: 1.2em 0 0.6em; border-bottom: 1.5px solid #222; padding-bottom: 0.25em; }
h2 { font-size: 1.2em; line-height: 1.35; margin: 1.1em 0 0.45em; }
h3 { font-size: 1.05em; margin: 0.9em 0 0.35em; }
p { margin: 0.55em 0; text-align: left; }
ul, ol { margin: 0.5em 0 0.5em 1.3em; padding: 0; }
li { margin: 0.25em 0; }
blockquote {
  margin: 0.7em 0;
  padding: 0.35em 0.75em;
  border-left: 3px solid #222;
  background: #ffffff;
  color: #000000;
  font-size: 0.94em;
}
code {
  font-family: "RudisMonoCJK", "RudisMono", "RudisCJK", monospace;
  font-size: 0.90em;
  color: #000000;
  background: transparent;
  padding: 0 0.12em;
}
pre {
  font-family: "RudisMonoCJK", "RudisMono", "RudisCJK", monospace;
  font-size: 0.86em;
  line-height: 1.48;
  color: #000000;
  background: #ffffff;
  border: none;
  border-left: 2.5px solid #222;
  padding: 0.45em 0.65em;
  white-space: pre-wrap;
  word-break: break-word;
  overflow-wrap: anywhere;
  margin: 0.75em 0;
}
pre code { background: transparent; color: #000000; padding: 0; font-size: 1em; }
table {
  border-collapse: collapse;
  width: 100%;
  margin: 0.8em 0;
  font-size: 0.84em;
  line-height: 1.38;
}
th, td {
  border: 1px solid #444;
  padding: 0.32em 0.42em;
  text-align: left;
  vertical-align: top;
  word-break: break-word;
  color: #000000;
  background: #ffffff;
}
th { font-weight: bold; border-bottom: 2px solid #000; }
hr { border: none; border-top: 1px solid #666; margin: 1.2em 0; }
.diagram-box {
  border: 1px solid #444;
  background: #ffffff;
  color: #000000;
  padding: 0.5em 0.7em;
  margin: 0.7em 0;
  font-size: 0.88em;
}
"""

MONO_FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/noto/NotoSansMono-Regular.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
]

CJK_FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
]


MONO_CJK_COLLECTIONS = [
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc",
]


def build_mono_cjk_subset(text: str, out_path: str) -> bool:
    """Subset "Noto Sans Mono CJK SC" to the characters in `text`.

    In that font every CJK character is exactly twice as wide as a Latin one,
    so ASCII box diagrams and code mixing Chinese comments line up on e-ink
    readers. Needs fontTools (pip install fonttools); without it, or without
    the font, returns False and the book falls back to the other fonts.
    """
    try:
        from fontTools.pens.cu2quPen import Cu2QuPen
        from fontTools.pens.ttGlyphPen import TTGlyphPen
        from fontTools.subset import Options, Subsetter
        from fontTools.ttLib import TTCollection, newTable
    except ImportError:
        print("note: fontTools not installed; code blocks keep the non-2:1 fallback fonts")
        return False
    path = find_font(MONO_CJK_COLLECTIONS)
    if not path:
        print("note: Noto Sans Mono CJK SC not found; code blocks keep the fallback fonts")
        return False
    font = next(
        (f for f in TTCollection(path).fonts if f["name"].getDebugName(1) == "Noto Sans Mono CJK SC"),
        None,
    )
    if font is None:
        return False
    chars = set(text) | {chr(c) for c in range(0x20, 0x7F)}
    opts = Options()
    opts.layout_features = ["*"]
    opts.notdef_outline = True
    sub = Subsetter(opts)
    sub.populate(unicodes=[ord(c) for c in chars])
    sub.subset(font)
    # CFF -> TrueType outlines: older Kindle firmware handles TrueType best.
    order = font.getGlyphOrder()
    gs = font.getGlyphSet()
    glyf = newTable("glyf")
    glyf.glyphOrder = order
    glyf.glyphs = {}
    for name in order:
        pen = TTGlyphPen(gs)
        gs[name].draw(Cu2QuPen(pen, 1.0, reverse_direction=True))
        glyf[name] = pen.glyph()
    # Box-drawing, block and arrow characters are full-width in this font but
    # one column wide in every terminal and in our ASCII diagrams. Squeeze them
    # to half width so the diagrams' borders meet.
    cmap = font.getBestCmap()
    hmtx = font["hmtx"]
    half = font["head"].unitsPerEm // 2
    narrow = set(range(0x2190, 0x2200)) | set(range(0x2500, 0x2600))
    for cp, name in cmap.items():
        if cp in narrow and hmtx[name][0] > half and glyf[name].numberOfContours > 0:
            g = glyf[name]
            g.coordinates.scale((0.5, 1.0))
            g.recalcBounds(glyf)
            hmtx[name] = (half, g.xMin)
    font["glyf"] = glyf
    font["loca"] = newTable("loca")
    maxp = font["maxp"]
    maxp.tableVersion = 0x00010000
    for attr in ("maxZones", "maxTwilightPoints", "maxStorage", "maxFunctionDefs",
                 "maxInstructionDefs", "maxStackElements", "maxSizeOfInstructions",
                 "maxComponentElements"):
        setattr(maxp, attr, 0)
    maxp.maxZones = 1
    post = font["post"]
    post.formatType = 2.0
    post.extraNames = []
    post.mapping = {}
    post.glyphOrder = order
    del font["CFF "]
    if "VORG" in font:
        del font["VORG"]
    font.sfntVersion = "\x00\x01\x00\x00"
    font["head"].glyphDataFormat = 0
    font.save(out_path)
    return True


def find_font(candidates: list[str]) -> str | None:
    for p in candidates:
        if os.path.isfile(p):
            return p
    return None


# Pangu spacing: add subtle space between CJK and Latin/digits (outside code/tags).
_CJK = r"\u4e00-\u9fff\u3400-\u4dbf"
_RE_CJK_LATIN = re.compile(rf"([{_CJK}])([A-Za-z0-9`])")
_RE_LATIN_CJK = re.compile(rf"([A-Za-z0-9`])([{_CJK}])")


def pangu_space(text: str) -> str:
    text = _RE_CJK_LATIN.sub(r"\1 \2", text)
    text = _RE_LATIN_CJK.sub(r"\1 \2", text)
    return text


def render_inline_math(expr: str) -> str:
    s = expr.strip()
    replacements = [
        (r"\log", "log"),
        (r"\approx", "≈"),
        (r"\times", "×"),
        (r"\cdot", "·"),
        (r"\le", "≤"),
        (r"\ge", "≥"),
        (r"\neq", "≠"),
        (r"\to", "→"),
        (r"\infty", "∞"),
    ]
    for src, dst in replacements:
        s = s.replace(src, dst)
    s = re.sub(r"\\text\{([^}]*)\}", r"\1", s)
    return f"<em>{html.escape(s)}</em>"


def format_inline(text: str, add_cjk_space: bool) -> str:
    # 1. Stash inline `code` spans as placeholders so `**bold with `code` inside**`
    #    and `[`code` link](url)` match cleanly across code spans.
    code_slots: list[str] = []

    def stash_code(m: re.Match) -> str:
        idx = len(code_slots)
        code_slots.append(f"<code>{html.escape(m.group(1))}</code>")
        return f"\x00CODE{idx}\x00"

    work = re.sub(r"`([^`]+)`", stash_code, text)

    # 2. Stash inline LaTeX math `$...$` (excluding currency like `$10` / `$0.5`)
    math_slots: list[str] = []

    def stash_math(m: re.Match) -> str:
        inner = m.group(1)
        # Skip plain currency amounts like "$10" or "$5.00"
        if re.fullmatch(r"\d+(?:[.,]\d+)?[kKmMbB]?", inner):
            return m.group(0)
        idx = len(math_slots)
        math_slots.append(render_inline_math(inner))
        return f"\x00MATH{idx}\x00"

    work = re.sub(r"(?<!\\)\$([^$\n]+?)\$", stash_math, work)

    if add_cjk_space:
        work = pangu_space(work)
    s = html.escape(work)
    s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1", s)
    s = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", s)
    s = re.sub(r"(?<![\w*])\*([^*\s][^*\n]*?)\*(?![\w*])", r"<em>\1</em>", s)

    for idx, rendered in enumerate(math_slots):
        s = s.replace(f"\x00MATH{idx}\x00", rendered)
    for idx, rendered in enumerate(code_slots):
        s = s.replace(f"\x00CODE{idx}\x00", rendered)
    return s


def render_mermaid_readable(lines: list[str]) -> str:
    items = []
    for line in lines:
        s = line.strip()
        if not s or s.startswith(("flowchart", "graph", "sequenceDiagram", "%%")):
            continue
        s = re.sub(r"<br\s*/?>", " / ", s)
        s = re.sub(r'\[?"([^"]+)"\]?', r"\1", s)
        s = s.replace("-->", " → ").replace("<-->", " ↔ ")
        items.append(f"<li>{html.escape(s)}</li>")
    if not items:
        return ""
    return '<div class="diagram-box"><strong>Diagram Flow:</strong><ul>' + "".join(items) + "</ul></div>"


_SUB_UL = "\x01"
_SUB_OL = "\x02"
_PARA = "\x03"
_SEP = re.compile("([\x01\x02\x03])")


def _render_item(item: str, add_cjk_space: bool) -> str:
    """Render one list item: head text, then nested sub-lists (ul/ol) and continuation paragraphs."""
    parts = _SEP.split(item)
    out = format_inline(parts[0], add_cjk_space)
    open_tag = None
    for k in range(1, len(parts), 2):
        kind, text = parts[k], parts[k + 1]
        tag = {_SUB_UL: "ul", _SUB_OL: "ol"}.get(kind)
        if tag != open_tag:
            if open_tag:
                out += f"</{open_tag}>"
            if tag:
                out += f"<{tag}>"
            open_tag = tag
        if tag:
            out += f"<li>{format_inline(text, add_cjk_space)}</li>"
        else:
            out += f"<p>{format_inline(text, add_cjk_space)}</p>"
    if open_tag:
        out += f"</{open_tag}>"
    return out


def _gather_continuation(lines: list[str], i: int, items: list[str]) -> int:
    """Fold indented lines after a list item into it.

    Nested bullets/numbers become sub-list entries; an indented line after a
    blank line starts a new paragraph inside the same item (CommonMark loose
    item), instead of breaking out of the list.
    """
    after_blank = False
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            # Blank line: continue only if the next non-blank line is indented.
            j = i + 1
            while j < len(lines) and not lines[j].strip():
                j += 1
            if j < len(lines) and lines[j][:1] in (" ", "\t") and not lines[j].strip().startswith("```"):
                after_blank = True
                i = j
                continue
            return i
        if line[:1] not in (" ", "\t") or line.strip().startswith("```"):
            return i
        s = line.strip()
        m = re.match(r"^([-*]|\d+\.)\s+(.*)$", s)
        if m:
            items[-1] += (_SUB_OL if m.group(1)[0].isdigit() else _SUB_UL) + m.group(2)
        elif after_blank:
            items[-1] += _PARA + s
        else:
            items[-1] += " " + s
        after_blank = False
        i += 1
    return i


def _next_item(lines: list[str], i: int, pat: str) -> int | None:
    """Index of the next item of the same list, allowing blank lines between items."""
    j = i
    while j < len(lines) and not lines[j].strip():
        j += 1
    if j < len(lines) and lines[j][:1] not in (" ", "\t") and re.match(pat, lines[j]):
        return j
    return None


def markdown_to_xhtml(md: str, add_cjk_space: bool) -> tuple[str, str]:
    lines = md.splitlines()
    title = "Rudis Engineering Blog"
    out = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]
        stripped = line.strip()

        if i < 3 and (stripped.startswith("> **Language:") or stripped.startswith("> **语言：")):
            i += 1
            continue

        if stripped.startswith("```"):
            lang = stripped[3:].strip().lower()
            i += 1
            code_lines = []
            while i < n and not lines[i].strip().startswith("```"):
                code_lines.append(lines[i])
                i += 1
            i += 1
            if lang == "mermaid":
                out.append(render_mermaid_readable(code_lines))
            else:
                out.append("<pre><code>" + html.escape("\n".join(code_lines)) + "</code></pre>")
            continue

        if stripped in ("---", "***", "___"):
            out.append("<hr/>")
            i += 1
            continue

        m = re.match(r"^(#{1,4})\s+(.*)$", stripped)
        if m:
            lvl = len(m.group(1))
            raw_h = m.group(2).strip()
            if lvl == 1 and title == "Rudis Engineering Blog":
                title = raw_h
            out.append(f"<h{lvl}>{format_inline(raw_h, add_cjk_space)}</h{lvl}>")
            i += 1
            continue

        if stripped.startswith("|") and i + 1 < n and re.match(r"^\|[\s:\-|]+\|$", lines[i + 1].strip()):
            header_cells = [c.strip() for c in stripped.strip("|").split("|")]
            i += 2
            rows = []
            while i < n and lines[i].strip().startswith("|"):
                rows.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
                i += 1
            tbl = ["<table><thead><tr>"]
            for hc in header_cells:
                tbl.append(f"<th>{format_inline(hc, add_cjk_space)}</th>")
            tbl.append("</tr></thead><tbody>")
            for row in rows:
                tbl.append("<tr>")
                for cell in row:
                    tbl.append(f"<td>{format_inline(cell, add_cjk_space)}</td>")
                tbl.append("</tr>")
            tbl.append("</tbody></table>")
            out.append("".join(tbl))
            continue

        if stripped.startswith(">"):
            bq = []
            while i < n and lines[i].strip().startswith(">"):
                bq.append(re.sub(r"^\s*> ?", "", lines[i]))
                i += 1
            _, inner = markdown_to_xhtml("\n".join(bq), add_cjk_space)
            out.append(f"<blockquote>{inner}</blockquote>")
            continue

        if re.match(r"^[-*]\s+", stripped):
            items = []
            while True:
                items.append(re.sub(r"^[-*]\s+", "", lines[i].strip()))
                i = _gather_continuation(lines, i + 1, items)
                nxt = _next_item(lines, i, r"^[-*]\s+")
                if nxt is None:
                    break
                i = nxt
            out.append(
                "<ul>"
                + "".join(f"<li>{_render_item(it, add_cjk_space)}</li>" for it in items)
                + "</ul>"
            )
            continue

        if re.match(r"^\d+\.\s+", stripped):
            items = []
            first_num = int(re.match(r"^(\d+)\.", stripped).group(1))
            while True:
                items.append(re.sub(r"^\d+\.\s+", "", lines[i].strip()))
                i = _gather_continuation(lines, i + 1, items)
                nxt = _next_item(lines, i, r"^\d+\.\s+")
                if nxt is None:
                    break
                i = nxt
            out.append(
                (f'<ol start="{first_num}">' if first_num != 1 else "<ol>")
                + "".join(f"<li>{_render_item(it, add_cjk_space)}</li>" for it in items)
                + "</ol>"
            )
            continue

        if not stripped:
            i += 1
            continue

        para = [stripped]
        i += 1
        while (
            i < n
            and lines[i].strip()
            and not lines[i].strip().startswith(("#", "```", "|", ">", "---", "- ", "* "))
            and not re.match(r"^\d+\.\s+", lines[i].strip())
        ):
            para.append(lines[i].strip())
            i += 1
        out.append(f"<p>{format_inline(' '.join(para), add_cjk_space)}</p>")

    return title, "\n".join(out)


def build_epub(lang: str, output_path: str, src_dir: str = "", title: str = ""):
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    blog_dir = (
        os.path.join(repo_root, src_dir)
        if src_dir
        else (
            os.path.join(repo_root, "docs", "blog", "zh-CN")
            if lang == "zh-CN"
            else os.path.join(repo_root, "docs", "blog")
        )
    )
    files = sorted(glob.glob(os.path.join(blog_dir, "[0-9][0-9]-*.md")))
    # The series index (reading guide) goes first and a glossary, if any, last.
    if files and os.path.isfile(os.path.join(blog_dir, "README.md")):
        files.insert(0, os.path.join(blog_dir, "README.md"))
    if files and os.path.isfile(os.path.join(blog_dir, "glossary.md")):
        files.append(os.path.join(blog_dir, "glossary.md"))
    if not files:
        raise RuntimeError(f"No numbered markdown files found in {blog_dir}")

    book_title = title or (
        "Rudis 内部原理 — 工程技术博客全集"
        if lang == "zh-CN"
        else "How Rudis Works Internally — Complete Blog Series"
    )
    book_lang = "zh-CN" if lang == "zh-CN" else "en"
    book_id = f"urn:uuid:{uuid.uuid4()}"
    add_cjk_space = lang == "zh-CN"

    chapters = []
    for idx, path in enumerate(files, start=1):
        with open(path, encoding="utf-8") as f:
            md = f.read()
        ch_title, body_html = markdown_to_xhtml(md, add_cjk_space)
        fname = f"ch{idx:02d}.xhtml"
        xhtml = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<!DOCTYPE html>\n'
            f'<html xmlns="http://www.w3.org/1999/xhtml" xml:lang="{book_lang}">\n'
            f'<head><title>{html.escape(ch_title)}</title>'
            '<link rel="stylesheet" type="text/css" href="style.css"/></head>\n'
            f"<body>{body_html}</body></html>\n"
        )
        chapters.append((f"ch{idx:02d}", fname, ch_title, xhtml))

    nav_items = "\n".join(
        f'      <li><a href="{fname}">{html.escape(ch_title)}</a></li>'
        for _, fname, ch_title, _ in chapters
    )
    nav_xhtml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<!DOCTYPE html>\n'
        f'<html xmlns="http://www.w3.org/1999/xhtml" xmlns:epub="http://www.idpf.org/2007/ops" xml:lang="{book_lang}">\n'
        f"<head><title>{html.escape(book_title)}</title></head>\n"
        f'<body><nav epub:type="toc" id="toc"><h1>{html.escape(book_title)}</h1><ol>\n'
        f"{nav_items}\n"
        "</ol></nav></body></html>\n"
    )

    embedded_fonts: list[tuple[str, str, str]] = []
    mono_css = ""
    mono_path = find_font(MONO_FONT_CANDIDATES)
    if mono_path:
        embedded_fonts.append(("font_mono", "fonts/NotoSansMono-Regular.ttf", mono_path))
        mono_css = (
            '@font-face {\n'
            '  font-family: "RudisMono";\n'
            '  src: url("fonts/NotoSansMono-Regular.ttf") format("truetype");\n'
            '  font-weight: normal;\n'
            '  font-style: normal;\n'
            '}\n'
        )
    cjk_css = ""
    if lang == "zh-CN":
        cjk_path = find_font(CJK_FONT_CANDIDATES)
        if cjk_path:
            embedded_fonts.append(("font_cjk", "fonts/DroidSansFallbackFull.ttf", cjk_path))
            cjk_css = (
                '@font-face {\n'
                '  font-family: "RudisCJK";\n'
                '  src: url("fonts/DroidSansFallbackFull.ttf") format("truetype");\n'
                '  font-weight: normal;\n'
                '  font-style: normal;\n'
                '}\n'
            )

    mono_cjk_css = ""
    if lang == "zh-CN":
        import tempfile
        all_text = ""
        for path in files:
            with open(path, encoding="utf-8") as f:
                all_text += f.read()
        tmp = os.path.join(tempfile.mkdtemp(prefix="rudis-epub-"), "RudisMonoCJK.ttf")
        if build_mono_cjk_subset(all_text, tmp):
            embedded_fonts.append(("font_mono_cjk", "fonts/RudisMonoCJK.ttf", tmp))
            mono_cjk_css = (
                '@font-face {\n'
                '  font-family: "RudisMonoCJK";\n'
                '  src: url("fonts/RudisMonoCJK.ttf") format("truetype");\n'
                '  font-weight: normal;\n'
                '  font-style: normal;\n'
                '}\n'
            )

    css_text = (
        EPUB_CSS_BASE.replace("__MONO_FONT_FACE__", mono_css)
        .replace("__CJK_FONT_FACE__", cjk_css)
        .replace("__MONO_CJK_FONT_FACE__", mono_cjk_css)
    )
    font_manifest = "\n".join(
        f'    <item id="{fid}" href="{href}" media-type="font/ttf"/>'
        for fid, href, _ in embedded_fonts
    )
    manifest_items = "\n".join(
        f'    <item id="{cid}" href="{fname}" media-type="application/xhtml+xml"/>'
        for cid, fname, _, _ in chapters
    )
    spine_items = "\n".join(f'    <itemref idref="{cid}"/>' for cid, _, _, _ in chapters)

    content_opf = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<package xmlns="http://www.idpf.org/opf" version="3.0" unique-identifier="uid">\n'
        '  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">\n'
        f'    <dc:identifier id="uid">{book_id}</dc:identifier>\n'
        f"    <dc:title>{html.escape(book_title)}</dc:title>\n"
        f"    <dc:language>{book_lang}</dc:language>\n"
        "    <dc:creator>Warren Zhu</dc:creator>\n"
        "  </metadata>\n"
        "  <manifest>\n"
        '    <item id="nav" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav"/>\n'
        '    <item id="css" href="style.css" media-type="text/css"/>\n'
        f"{font_manifest}\n"
        f"{manifest_items}\n"
        "  </manifest>\n"
        "  <spine>\n"
        '    <itemref idref="nav"/>\n'
        f"{spine_items}\n"
        "  </spine>\n"
        "</package>\n"
    )

    container_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">\n'
        "  <rootfiles>\n"
        '    <rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>\n'
        "  </rootfiles>\n"
        "</container>\n"
    )

    with zipfile.ZipFile(output_path, "w") as zf:
        zf.writestr("mimetype", "application/epub+zip", compress_type=zipfile.ZIP_STORED)
        zf.writestr("META-INF/container.xml", container_xml, compress_type=zipfile.ZIP_DEFLATED)
        zf.writestr("OEBPS/style.css", css_text, compress_type=zipfile.ZIP_DEFLATED)
        zf.writestr("OEBPS/nav.xhtml", nav_xhtml, compress_type=zipfile.ZIP_DEFLATED)
        zf.writestr("OEBPS/content.opf", content_opf, compress_type=zipfile.ZIP_DEFLATED)
        for _, href, fs_path in embedded_fonts:
            zf.write(fs_path, f"OEBPS/{href}", compress_type=zipfile.ZIP_DEFLATED)
        for _, fname, _, xhtml in chapters:
            zf.writestr(f"OEBPS/{fname}", xhtml, compress_type=zipfile.ZIP_DEFLATED)

    print(
        f"Built {output_path} ({len(chapters)} chapters, {len(embedded_fonts)} embedded font(s), "
        f"{os.path.getsize(output_path) / (1024 * 1024):.2f} MB)"
    )
    verify_epub_xhtml(output_path)


def verify_epub_xhtml(epub_path: str) -> None:
    """Self-verifies generated EPUB XHTML prose has zero leftover raw `**` or `$...$` math."""
    star_hits, dollar_hits = [], []
    with zipfile.ZipFile(epub_path) as zf:
        for name in sorted(zf.namelist()):
            if not name.endswith(".xhtml") or name.endswith("nav.xhtml"):
                continue
            body = zf.read(name).decode("utf-8")
            prose = re.sub(r"<pre[^>]*>.*?</pre>", "", body, flags=re.S)
            prose = re.sub(r"<code[^>]*>.*?</code>", "", prose, flags=re.S)
            prose = re.sub(r"<[^>]+>", " ", prose)
            for m in re.finditer(r".{0,20}\*\*[^*]{0,40}", prose):
                star_hits.append((name, m.group(0).strip()))
            for m in re.finditer(r".{0,15}\$[^$\s]{1,30}\$.{0,15}", prose):
                dollar_hits.append((name, m.group(0).strip()))
    print(
        f"Verified {epub_path}: raw_bold={len(star_hits)}, raw_math={len(dollar_hits)}"
    )
    if star_hits or dollar_hits:
        for h in (star_hits + dollar_hits)[:10]:
            print("  ARTIFACT:", h)
        raise SystemExit(
            f"EPUB verification failed for {epub_path}: "
            f"{len(star_hits)} raw ** and {len(dollar_hits)} raw $...$ found!"
        )


def main():
    ap = argparse.ArgumentParser(description="Build Kindle-friendly EPUB from Rudis docs")
    ap.add_argument("--lang", choices=["en", "zh-CN"], default="zh-CN")
    ap.add_argument("--src-dir", default="", help="Optional repo-relative source directory")
    ap.add_argument("--title", default="", help="Optional EPUB title override")
    ap.add_argument("-o", "--output", default="")
    args = ap.parse_args()
    out = args.output or f"docs/blog/rudis-blog-{args.lang}.epub"
    build_epub(args.lang, out, args.src_dir, args.title)


if __name__ == "__main__":
    main()
