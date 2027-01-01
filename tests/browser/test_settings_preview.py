"""Settings' preview (`static/pages/settings_preview.js`): a color scheme or density
picked shows on the page before Save, with the color-scheme meta that goes with it
and the logo left as it is, "Undo" puts back the saved choices and their look, and
leaving the page with a choice not saved raises the browser's leave-page dialog,
which a Save does not. The preview and Undo in Chromium; the leave-page dialog in Chromium, Firefox
and WebKit.
"""

from __future__ import annotations

import time

import pytest
from checks import run_axe
from conftest import ENGINES
from playwright.sync_api import expect
from qiita_common.models.user import UiColorScheme, UiDensity
from qiita_common.page_paths import PAGE_ABOUT, PAGE_SETTINGS
from qiita_control_plane.pages.names import FIELD_COLOR_SCHEME, FIELD_DENSITY, SAVED_QUERY

# How long the leave-page test waits for the dialog before it fails.
DIALOG_TIMEOUT_S = 10


def _choice(page, field: str, value: str):
    return page.locator(f'input[name="{field}"][value="{value}"]')


def _look(page) -> dict[str, str]:
    return page.evaluate(
        """() => ({
            scheme: document.documentElement.dataset.scheme,
            density: document.documentElement.dataset.density,
            meta: document.querySelector('meta[name="color-scheme"]').content,
            logo: document.querySelector('.brand img').currentSrc.split('/').pop().split('?')[0],
        })"""
    )


def test_a_picked_scheme_and_density_show_before_save_and_undo_puts_them_back(stack, new_context):
    page = new_context(color_scheme="light").new_page()
    page.goto(stack.url(PAGE_SETTINGS))
    saved = _look(page)
    assert saved == {
        "scheme": "system",
        "density": "comfortable",
        "meta": "light dark",
        "logo": "logo.png",
    }
    expect(page.get_by_text("Color scheme and density show on this page")).to_be_visible()
    posts: list[str] = []
    page.on(
        "request", lambda request: posts.append(request.url) if request.method == "POST" else None
    )
    _choice(page, FIELD_COLOR_SCHEME, UiColorScheme.DARK.value).check()
    _choice(page, FIELD_DENSITY, UiDensity.COMPACT.value).check()
    expect(page.locator("html")).to_have_attribute("data-scheme", "dark")
    # The logo changes on Save, not in the preview.
    assert _look(page) == {
        "scheme": "dark",
        "density": "compact",
        "meta": "dark",
        "logo": "logo.png",
    }
    assert not run_axe(page)
    _choice(page, FIELD_COLOR_SCHEME, UiColorScheme.LIGHT.value).check()
    expect(page.locator("html")).to_have_attribute("data-scheme", "light")
    assert _look(page)["meta"] == "light"
    page.get_by_role("button", name="Undo").click()
    expect(page.locator("html")).to_have_attribute("data-scheme", "system")
    assert _look(page) == saved
    expect(_choice(page, FIELD_COLOR_SCHEME, UiColorScheme.UNSET.value)).to_be_checked()
    expect(_choice(page, FIELD_DENSITY, UiDensity.UNSET.value)).to_be_checked()
    assert posts == []


@pytest.mark.parametrize("engine", ENGINES)
def test_leaving_with_a_choice_not_saved_asks_and_a_save_does_not(stack, new_context, engine):
    page = new_context(engine).new_page()
    page.goto(stack.url(PAGE_SETTINGS))
    dialogs: list[str] = []

    def answer(dialog) -> None:
        dialogs.append(dialog.type)
        # The first time stay on the page, then leave.
        if len(dialogs) == 1:
            dialog.dismiss()
        else:
            dialog.accept()

    page.on("dialog", answer)
    about = page.get_by_role("navigation", name="Main").get_by_role("link", name="About")
    _choice(page, FIELD_COLOR_SCHEME, UiColorScheme.DARK.value).check()
    about.click()
    deadline = time.monotonic() + DIALOG_TIMEOUT_S
    while not dialogs:
        assert time.monotonic() < deadline, f"no leave-page dialog within {DIALOG_TIMEOUT_S} s"
        # Lets the browser's events reach this process; not a wait for the page.
        page.wait_for_timeout(100)
    assert dialogs == ["beforeunload"]
    expect(page).to_have_url(stack.url(PAGE_SETTINGS))
    # Undo leaves nothing to lose: no dialog.
    page.get_by_role("button", name="Undo").click()
    expect(page.locator("html")).to_have_attribute("data-scheme", "system")
    with page.expect_navigation():
        about.click()
    expect(page).to_have_url(stack.url(PAGE_ABOUT))
    assert dialogs == ["beforeunload"]
    # A choice not saved, then Save: no dialog, and the choice is kept.
    page.go_back()
    page.wait_for_load_state("load")
    _choice(page, FIELD_DENSITY, UiDensity.COMPACT.value).check()
    with page.expect_navigation():
        page.get_by_role("button", name="Save", exact=True).click()
    expect(page).to_have_url(stack.url(f"{PAGE_SETTINGS}?{SAVED_QUERY}=true"))
    expect(page.locator("html")).to_have_attribute("data-density", "compact")
    assert dialogs == ["beforeunload"]
