"""es-MX against en-US, reported and not failed (the wording is left to a native
speaker's review): the catalog's placeholder mismatches
(`translation_catalog.translation_report`), catalog strings whose es-MX text is the
en-US text, and page text that shows the same in both languages.

The report is written to `<artifacts>/strings-report.txt`.
"""

from __future__ import annotations

from conftest import ARTIFACTS_DIR
from pages_catalog import ANONYMOUS, PAGES
from qiita_common.models import UiLanguage
from qiita_control_plane.languages import LOCALE_DIR
from qiita_control_plane.translation_catalog import (
    catalog_path,
    read_catalog,
    translation_report,
)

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
    (gaps,) = [g for g in translation_report().languages if g.language is UiLanguage.ES_MX]
    mismatches = [
        f"{m.message.msgid!r}: {m.reference_placeholders} -> {m.placeholders}"
        + "".join(f"; {note}" for note in (m.format_error, m.conversion_change) if note)
        for m in gaps.placeholder_mismatches
    ]
    equal = []
    for message in read_catalog(catalog_path(LOCALE_DIR, UiLanguage.ES_MX)):
        if not message.id:
            continue
        ids = message.id if isinstance(message.id, tuple) else (message.id,)
        strings = message.string if isinstance(message.string, tuple) else (message.string,)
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
