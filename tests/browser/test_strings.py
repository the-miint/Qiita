"""es-MX against en-US, reported and not failed (the wording is left to a native
speaker's review): the catalog's placeholder parity, catalog strings whose
es-MX text is the en-US text, and page text that shows the same in both languages.

The report is written to `<artifacts>/strings-report.txt`.
"""

from __future__ import annotations

import re
from pathlib import Path

import qiita_control_plane
from babel.messages.pofile import read_po
from conftest import ARTIFACTS_DIR
from pages_catalog import ANONYMOUS, PAGES

LOCALE = Path(qiita_control_plane.__file__).parent / "locale"
PLACEHOLDER = re.compile(r"%\((\w+)\)[sd]")

# Text nodes of the page's own wording: not user content (marked with its own
# `lang`), code, or text marked not to translate.
_PAGE_TEXT = """() => {
    const out = new Set();
    const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    while (walker.nextNode()) {
        const node = walker.currentNode;
        const parent = node.parentElement;
        const text = node.textContent.replace(/\\s+/g, " ").trim();
        if (!text || !/[A-Za-z]{3}/.test(text)) continue;
        const skipped = "[translate=no], code, pre, script, style, time, [lang]:not(html)";
        if (parent.closest(skipped)) continue;
        if (parent.closest("[hidden]") || parent.offsetParent === null) continue;
        out.add(text);
    }
    return [...out];
}"""


def _catalog_findings() -> tuple[list[str], list[str]]:
    with (LOCALE / "es_MX" / "LC_MESSAGES" / "messages.po").open("rb") as f:
        catalog = read_po(f)
    mismatches, equal = [], []
    for message in catalog:
        if not message.id:
            continue
        ids = message.id if isinstance(message.id, tuple) else (message.id,)
        strings = message.string if isinstance(message.string, tuple) else (message.string,)
        wanted = set().union(*(PLACEHOLDER.findall(i) for i in ids))
        for text in strings:
            if text and set(PLACEHOLDER.findall(text)) != wanted:
                mismatches.append(f"{ids[0]!r} -> {text!r}")
        if any(text == ids[0] for text in strings):
            equal.append(repr(ids[0]))
    return mismatches, equal


def test_es_mx_report(stack, new_context, sessions):
    mismatches, equal = _catalog_findings()
    same_on_pages: dict[str, list[str]] = {}
    for case in PAGES:
        view = case.views[0]
        texts = {}
        for language in ("en-US", "es-MX"):
            session = None if view == ANONYMOUS else sessions(view)
            page = new_context(session=session, locale=language).new_page()
            page.goto(stack.url(case.path(stack.seed)))
            texts[language] = set(page.evaluate(_PAGE_TEXT))
        same = sorted(texts["en-US"] & texts["es-MX"])
        if same:
            same_on_pages[case.name] = same
    lines = [
        "es-MX against en-US (reported, not failed)",
        "",
        f"Catalog placeholder mismatches: {len(mismatches)}",
        *(f"  {m}" for m in mismatches),
        "",
        f"Catalog strings whose es-MX text is the en-US text: {len(equal)}",
        *(f"  {e}" for e in equal),
        "",
        "Page text shown the same in both languages (first view of each page):",
    ]
    for name, same in same_on_pages.items():
        lines.append(f"  {name}:")
        lines.extend(f"    {text}" for text in same)
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    report = ARTIFACTS_DIR / "strings-report.txt"
    report.write_text("\n".join(lines) + "\n")
    print(
        f"\nes-MX report: {len(mismatches)} placeholder mismatches, {len(equal)} equal catalog"
        f" strings, same text on {len(same_on_pages)} pages; {report}"
    )
