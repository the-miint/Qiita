"""Every page, in Chromium: axe for each view and language; for each checked view
(the page's first view, and the anonymous view of each page that the accessibility
claim covers: `pages_catalog.CHECKED_VIEWS`), the Tab order and accessibility tree
against the stored ones, keyboard reachability, no focus trap, a visible focus
outline, no sideways overflow and 24×24 targets at 390 and 320 px, and WCAG 1.4.12
text spacing and 200% zoom.

The views and pages are in `pages_catalog.py`.
"""

from __future__ import annotations

import pytest
from checks import (
    clipped_text,
    collapse_rows,
    compare_stored,
    normalize_snapshot,
    run_axe,
    set_text_spacing,
    sideways_overflow,
    small_targets,
    tab_leaves_after_the_last_control,
    tab_walk,
    unreachable_controls,
)
from pages_catalog import (
    ANONYMOUS,
    CHECKED_VIEWS,
    LANGUAGES,
    LONG_PAGE_TAB_STOPS,
    PAGE_VIEWS,
    PageCase,
)


def _ids(value):
    if isinstance(value, PageCase):
        return value.name
    return None


@pytest.fixture
def open_page(stack, new_context, sessions):
    """`open_page(case, view, language, **context_options)`: the page loaded as
    `view` in `language`, checked to have answered as expected."""

    def go(case: PageCase, view: str, language: str = "en-US", **options):
        session = None if view == ANONYMOUS else sessions(view)
        context = new_context(session=session, locale=language, **options)
        page = context.new_page()
        response = page.goto(stack.url(case.path(stack.seed)))
        expected = 404 if case.name == "not-found" else 200
        assert response is not None and response.status == expected, (case.name, view, page.url)
        page.wait_for_load_state("load")
        return page

    return go


@pytest.mark.parametrize(("case", "view"), PAGE_VIEWS, ids=lambda v: _ids(v) or v)
def test_axe_finds_nothing(open_page, case, view):
    found = {}
    for language in LANGUAGES:
        violations = run_axe(open_page(case, view, language))
        if violations:
            found[language] = violations
    assert not found, found


def _checked_id(value):
    if isinstance(value, tuple):
        case, view = value
        return f"{case.name}--{view}"
    return None


@pytest.mark.parametrize("checked", CHECKED_VIEWS, ids=_checked_id)
def test_keyboard_reaches_every_control_in_the_stored_order_with_a_visible_focus(
    open_page, request, checked
):
    case, view = checked
    page = open_page(case, view)
    if case.lists_thousands(view):
        order, unoutlined, _ = tab_walk(page, limit=LONG_PAGE_TAB_STOPS)
        assert len(order) == LONG_PAGE_TAB_STOPS, order
        assert tab_leaves_after_the_last_control(page)
    else:
        order, unoutlined, left = tab_walk(page)
        assert left, f"focus trap or more than the walk's limit of Tab stops, after {order[-3:]}"
        assert not unreachable_controls(page, order)
    assert not unoutlined, unoutlined
    failure = compare_stored(
        "tab-order",
        f"{case.name}--{view}",
        normalize_snapshot("\n".join(order) + "\n"),
        request.config.getoption("--update-snapshots"),
    )
    assert failure is None, failure


@pytest.mark.parametrize("checked", CHECKED_VIEWS, ids=_checked_id)
def test_the_accessibility_tree_matches_the_stored_snapshot(open_page, request, checked):
    case, view = checked
    page = open_page(case, view)
    snapshot = normalize_snapshot(page.locator("body").aria_snapshot() + "\n")
    if case.long:
        snapshot = collapse_rows(snapshot)
    failure = compare_stored(
        "accessibility-tree",
        f"{case.name}--{view}",
        snapshot,
        request.config.getoption("--update-snapshots"),
    )
    assert failure is None, failure


@pytest.mark.parametrize("width", [390, 320])
@pytest.mark.parametrize("checked", CHECKED_VIEWS, ids=_checked_id)
def test_no_sideways_overflow_and_24px_targets_on_a_narrow_screen(open_page, checked, width):
    case, view = checked
    found = {}
    for language in LANGUAGES:
        page = open_page(case, view, language, viewport={"width": width, "height": 800})
        overflow = sideways_overflow(page)
        small = small_targets(page)
        if overflow or small:
            found[language] = {"overflow_px": overflow, "small_targets": small}
    assert not found, found


@pytest.mark.parametrize("checked", CHECKED_VIEWS, ids=_checked_id)
def test_text_spacing_and_200_percent_zoom_lose_nothing(open_page, checked):
    """WCAG 1.4.12: with its spacing values set on every element, no text is cut off
    and nothing scrolls sideways. 200% zoom: a 1280-pixel window at 200% lays the
    page out in 640 CSS pixels, so the page is checked at that width. The spacing
    is set by a stylesheet the page's CSP would refuse, so the context bypasses
    the CSP for this test only."""
    case, view = checked
    found = {}
    for language in LANGUAGES:
        page = open_page(case, view, language, bypass_csp=True)
        set_text_spacing(page)
        spacing = {"overflow_px": sideways_overflow(page), "clipped": clipped_text(page)}
        page.set_viewport_size({"width": 640, "height": 450})
        zoom = {"overflow_px": sideways_overflow(page), "clipped": clipped_text(page)}
        if spacing["overflow_px"] or spacing["clipped"] or zoom["overflow_px"] or zoom["clipped"]:
            found[language] = {"text_spacing": spacing, "zoom_200": zoom}
    assert not found, found
