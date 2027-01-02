"""The checks the browser tier runs on a page: axe, the Tab order and focus
outline, the accessibility-tree snapshot, sideways overflow, target size, and
clipped text.

The in-page half is `checks.js`, evaluated into the page on first use (Playwright's
`evaluate` is not subject to the page's Content-Security-Policy); each check
returns what it found, so a failing assertion shows the offending elements.
"""

from __future__ import annotations

import difflib
import re
from pathlib import Path

from playwright.sync_api import Page

HERE = Path(__file__).resolve().parent
VENDOR = HERE / "vendor"
SNAPSHOTS = HERE / "snapshots"
_CHECKS_JS = (HERE / "checks.js").read_text()

# The axe rule tags run: WCAG 2.0, 2.1 and 2.2 at levels A and AA, and axe's best
# practices.
AXE_TAGS = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa", "best-practice"]

# The smallest target WCAG 2.5.8 (Target Size, Minimum) allows, in CSS pixels.
MIN_TARGET = 24


def _check(page: Page, name: str, *args):
    if not page.evaluate("() => typeof window.__checks === 'object'"):
        page.evaluate(f"() => {{ {_CHECKS_JS}\n}}")
    return page.evaluate(f"(args) => window.__checks.{name}(...args)", list(args))


def run_axe(page: Page) -> list[dict]:
    """axe's violations on the page as it stands, one dict per rule with its
    offending elements' selectors (`vendor/README.md` names the file)."""
    if not page.evaluate("() => typeof window.axe === 'object'"):
        page.evaluate(f"() => {{ {(VENDOR / 'axe.min.js').read_text()}\n}}")
    return page.evaluate(
        """async (tags) => {
            const result = await axe.run(document, {runOnly: {type: "tag", values: tags}});
            return result.violations.map(v => ({
                id: v.id, impact: v.impact, help: v.help,
                nodes: v.nodes.map(n => n.target.join(" ")).slice(0, 10),
            }));
        }""",
        AXE_TAGS,
    )


def tab_walk(page: Page, *, limit: int = 2000) -> tuple[list[str], list[str], bool]:
    """Press Tab from the top of the page until the focus leaves the page or comes
    back to the first element it reached. Returns (the focused elements in order,
    those without a visible focus outline, whether the walk left the page or
    wrapped within `limit` presses; False is a focus trap)."""
    page.evaluate("() => { document.activeElement?.blur(); window.scrollTo(0, 0); }")
    order: list[str] = []
    unoutlined: list[str] = []
    seen: list[int] = []
    for _ in range(limit):
        page.keyboard.press("Tab")
        focused = _check(page, "focused")
        if focused is None or (seen and focused["id"] == seen[0]):
            return order, unoutlined, True
        if seen and focused["id"] == seen[-1]:
            # Tab did not move the focus.
            return order, unoutlined, False
        seen.append(focused["id"])
        order.append(focused["label"])
        style = _check(page, "focusStyle")
        if not style["visible"]:
            unoutlined.append(f"{focused['label']}: outline {style['outline']}")
    return order, unoutlined, False


def unreachable_controls(page: Page, order: list[str]) -> list[str]:
    """The visible, enabled Tab stops the walk never reached."""
    reached = set(order)
    return [stop for stop in _check(page, "tabStops") if stop not in reached]


def tab_leaves_after_the_last_control(page: Page) -> bool:
    """Focus the page's last Tab stop by script, press Tab, and say whether the
    focus left the page or wrapped to its first stop."""
    _check(page, "focusLastStop")
    page.keyboard.press("Tab")
    return _check(page, "leftOrWrapped")


def sideways_overflow(page: Page) -> int:
    """How many CSS pixels the page is wider than the viewport (0: none)."""
    return _check(page, "sidewaysOverflow")


def small_targets(page: Page) -> list[str]:
    """The visible targets under 24×24 CSS pixels that WCAG 2.5.8's inline and
    spacing exceptions do not cover."""
    return _check(page, "smallTargets", MIN_TARGET)


def clipped_text(page: Page) -> list[str]:
    """Elements whose text an `overflow: hidden` or `clip` box cuts off."""
    return _check(page, "clippedText")


def set_text_spacing(page: Page) -> None:
    """Set WCAG 1.4.12's spacing values on every element, by a stylesheet the page's
    Content-Security-Policy refuses unless the context bypasses it."""
    _check(page, "setTextSpacing")


_MONTHS = "Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec"
_ISO = r"\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2})?(\.\d+)?)?( ?(UTC|[+-]\d{2}:?\d{2}|Z))?"
_AGE_UNITS = "seconds?|minutes?|hours?|days?|segundos?|minutos?|horas?|días?"
# What changes from run to run: ISO dates and times, dates with a month name, clock
# times, ports, ages and the version.
_SNAPSHOT_VARIABLES = (
    (re.compile(_ISO), "<date>"),
    (re.compile(rf"\b({_MONTHS})[a-z]* \d{{1,2}}, \d{{4}}"), "<date>"),
    (re.compile(r"\b\d{1,2}:\d{2}(:\d{2})?( ?[AaPp]\.? ?[Mm]\.?)?"), "<time>"),
    (re.compile(r"localhost:\d+"), "localhost:<port>"),
    (re.compile(rf"\b\d+ ({_AGE_UNITS})\b"), "<n> \\1"),
    (re.compile(r"\bv\d{4}\.\d+\.\d+\b"), "v<version>"),
)


def normalize_snapshot(text: str) -> str:
    """Text from a page with what changes from run to run replaced by placeholders."""
    for pattern, replacement in _SNAPSHOT_VARIABLES:
        text = pattern.sub(replacement, text)
    return text


# How many rows of a table a long page's stored accessibility tree keeps.
SNAPSHOT_ROWS_KEPT = 5


def collapse_rows(snapshot: str, keep: int = SNAPSHOT_ROWS_KEPT) -> str:
    """An accessibility-tree snapshot whose runs of sibling table rows keep their first
    `keep` rows, each whole with its cells, and give the rest as a count line. Used
    for every view of a page that lists thousands of rows (`PageCase.long`), so the
    stored file stays small and a change to a row's structure still shows in the rows
    kept."""
    out: list[str] = []
    lines = snapshot.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        indent = len(line) - len(line.lstrip())
        if not line.lstrip().startswith("- row "):
            out.append(line)
            i += 1
            continue
        rows = 0
        dropped = 0
        while i < len(lines):
            current = lines[i]
            depth = len(current) - len(current.lstrip())
            if depth < indent or (depth == indent and not current.lstrip().startswith("- row ")):
                break
            if depth == indent:
                rows += 1
            if rows <= keep:
                out.append(current)
            elif depth == indent:
                dropped += 1
            i += 1
        if dropped:
            out.append(f"{' ' * indent}- ({dropped} more rows)")
    return "\n".join(out) + ("\n" if snapshot.endswith("\n") else "")


def compare_stored(kind: str, name: str, actual: str, update: bool) -> str | None:
    """Compare `actual` with the stored `snapshots/<kind>/<name>.txt`; with `update`,
    or with no stored file yet, write it. Returns a failure message, or None."""
    path = SNAPSHOTS / kind / f"{name}.txt"
    if update or not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(actual)
        return None if update else f"{path} did not exist; written, check it in"
    stored = path.read_text()
    if stored == actual:
        return None
    diff = "\n".join(
        difflib.unified_diff(
            stored.splitlines(), actual.splitlines(), "stored", "actual", lineterm=""
        )
    )
    return f"{path} differs (rerun with --update-snapshots if the change is intended):\n{diff}"
