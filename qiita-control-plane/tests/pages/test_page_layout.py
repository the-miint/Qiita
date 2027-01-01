"""The base layout, the static assets it loads, and the stylesheet's colors."""

import re
from pathlib import Path

import pytest
from qiita_common.page_paths import (
    PAGE_ABOUT,
    PAGE_HOME,
    PAGE_LOGOUT,
    PAGE_REFERENCE,
    PAGE_SETTINGS,
    PAGE_SETTINGS_PROFILE,
    PAGE_STUDY_LIST,
    PAGE_TERMS,
    PAGE_TERMS_ACCEPT,
    PAGE_TICKET_LIST,
    PAGE_WORKFLOW,
)
from starlette.responses import HTMLResponse

from qiita_control_plane.pages import rendering
from qiita_control_plane.pages.access import PageAccess, page_access_at, serves
from qiita_control_plane.pages.names import PREFERENCES_COOKIE_NAME
from qiita_control_plane.pages.rendering import STATIC_DIR, asset_url, static_files_hash
from qiita_control_plane.pages.session import ANONYMOUS_VIEWER
from qiita_control_plane.root_paths import STATIC_PATH

from .conftest import client_for, page_settings, stub_session

_PAGES = (PAGE_HOME, PAGE_SETTINGS, "/no-such-page")


async def _get(main_app, path: str, cookie: str | None = None):
    async with client_for(main_app) as client:
        if cookie is not None:
            client.cookies.set(PREFERENCES_COOKIE_NAME, cookie)
        return await client.get(path)


@pytest.mark.parametrize("path", _PAGES)
async def test_layout_landmarks(main_app, path):
    body = (await _get(main_app, path)).text
    assert body.count("<h1") == 1
    assert '<a class="skip" href="#main">Skip to main content</a>' in body
    assert '<main id="main" tabindex="-1">' in body
    assert body.count("<header") == 1 and body.count("<footer>") == 1
    assert '<nav aria-label="Main">' in body
    assert '<div id="live" class="live" role="status" aria-live="polite">' in body
    assert f'<a href="{PAGE_TERMS}">Terms of use</a>' in body
    assert " style=" not in body
    for script in re.findall(r"<script[^>]*>", body):
        assert " src=" in script, script
    assert not re.search(r"<[^>]*\son[a-z]+\s*=", body)


@pytest.mark.parametrize("path", _PAGES)
async def test_the_no_javascript_stylesheet_loads_inside_noscript_in_head(main_app, path):
    body = (await _get(main_app, path)).text
    head = body.split("</head>", 1)[0]
    noscript = asset_url(main_app.state.settings, "pages/noscript.css")
    assert f'<noscript><link rel="stylesheet" href="{noscript}"></noscript>' in head
    assert "data-requires-js" not in body


# What scripting off changes on a page that works without it: it hides the parts
# only a script fills or opens, and shows what a script would open.
_SCRIPT_FILLED_RULES = {
    ".service-status { display: none; }",
    ".language-switch .language-toggle { display: none; }",
    ".language-switch .language-toggle + .language-options { display: flex; position: static;"
    " flex-direction: row; min-width: 0; padding: 0; border: 0; }",
}


def test_the_no_javascript_stylesheet_hides_only_pages_that_need_javascript():
    """Besides the parts a script fills or opens (the landing page's service pills,
    which would read "checking…" for good, and the header's language menu, whose
    options it shows in line), it hides only pages that need JavaScript."""
    css = (STATIC_DIR / "pages" / "noscript.css").read_text()
    rules = [line for line in css.splitlines() if "{" in line]
    assert _SCRIPT_FILLED_RULES <= set(rules)
    others = [rule for rule in rules if rule not in _SCRIPT_FILLED_RULES]
    assert others and all(rule.startswith("body[data-requires-js]") for rule in others)


async def test_the_menu_marks_the_current_page(main_app):
    body = (await _get(main_app, PAGE_SETTINGS)).text
    assert f'<a href="{PAGE_SETTINGS}" aria-current="page">Settings</a>' in body
    assert body.count('aria-current="page"') == 1


def _menu_links(body: str) -> list[str]:
    menu = body.split('<nav aria-label="Main">', 1)[1].split("</nav>", 1)[0]
    return re.findall(r'<a href="([^"]+)"', menu)


_OPEN_TO_ANYONE = [PAGE_HOME, PAGE_STUDY_LIST, PAGE_REFERENCE, PAGE_SETTINGS, PAGE_ABOUT]


@pytest.mark.parametrize(
    ("viewer", "links"),
    [
        ("anonymous", _OPEN_TO_ANYONE),
        ("terms-not-accepted", _OPEN_TO_ANYONE),
        (
            "signed-in",
            [
                PAGE_HOME,
                PAGE_STUDY_LIST,
                PAGE_TICKET_LIST,
                PAGE_WORKFLOW,
                PAGE_REFERENCE,
                PAGE_SETTINGS,
                PAGE_ABOUT,
            ],
        ),
    ],
)
async def test_the_menu_links_only_to_the_pages_the_viewer_may_open(
    main_app, as_viewer, viewer, links
):
    """Work tickets and "What can I run" need a user who has accepted the terms
    (their routers' `PageAccess.SIGNED_IN`), so the menu leaves them out for anyone
    else."""
    if viewer != "anonymous":
        as_viewer(stub_session(accepted=viewer == "signed-in"))
    body = (await _get(main_app, PAGE_ABOUT)).text
    assert _menu_links(body) == links


def test_the_menu_takes_each_pages_access_from_its_route(main_app):
    assert {path: page_access_at(main_app, path) for path in (PAGE_TICKET_LIST, PAGE_WORKFLOW)} == {
        PAGE_TICKET_LIST: PageAccess.SIGNED_IN,
        PAGE_WORKFLOW: PageAccess.SIGNED_IN,
    }
    assert {path: page_access_at(main_app, path) for path in _OPEN_TO_ANYONE} == dict.fromkeys(
        _OPEN_TO_ANYONE, PageAccess.PUBLIC
    )
    assert page_access_at(main_app, PAGE_TERMS_ACCEPT) is PageAccess.SESSION
    # A path no page route answers, and paths only a POST page route answers.
    for path in ("/no-such-page", PAGE_SETTINGS_PROFILE, PAGE_LOGOUT):
        with pytest.raises(LookupError):
            page_access_at(main_app, path)


async def test_a_path_two_page_routes_answer_takes_the_access_of_the_one_that_runs(page_app):
    """A page route included before the pages' own at Work tickets' path, open to
    anyone: the router runs it, and the menu takes its access."""

    @page_app.pages.get(PAGE_TICKET_LIST)
    async def open_tickets() -> HTMLResponse:
        return HTMLResponse("open")

    app = page_app.build()
    assert page_access_at(app, PAGE_TICKET_LIST) is PageAccess.PUBLIC
    async with client_for(app) as client:
        response = await client.get(PAGE_TICKET_LIST)
    assert (response.status_code, response.text) == (200, "open")


@pytest.mark.parametrize(
    ("viewer", "served"),
    [
        ("anonymous", {PageAccess.PUBLIC}),
        ("terms-not-accepted", {PageAccess.PUBLIC, PageAccess.SESSION}),
        ("signed-in", set(PageAccess)),
    ],
)
def test_each_access_serves_the_viewers_it_names(viewer, served):
    person = (
        ANONYMOUS_VIEWER if viewer == "anonymous" else stub_session(accepted=viewer == "signed-in")
    )
    assert {access for access in PageAccess if serves(access, person)} == served


async def test_the_language_menu_is_a_disclosure_over_the_language_buttons(main_app):
    """The toggle names the page's language and controls the options, which are the
    switch's submit buttons; the script that opens it is loaded with the form."""
    body = (await _get(main_app, PAGE_ABOUT)).text
    form = body.split('<form class="language-switch"', 1)[1].split("</form>", 1)[0]
    toggle = re.findall(r'<button type="button" class="language-toggle"[^>]*>.*?</button>', form)
    assert toggle == [
        '<button type="button" class="language-toggle" aria-expanded="false"'
        ' aria-controls="language-options"><span class="sr-only">Language</span>'
        ' <span aria-hidden="true">🇺🇸</span> English (United States)</button>'
    ]
    options = form.split('<div id="language-options" class="language-options">', 1)[1]
    assert re.findall(r'<button type="submit" name="language" value="([^"]+)"', options) == [
        "en-US",
        "es-MX",
    ]
    assert f'<script src="{asset_url(main_app.state.settings, "pages/language_menu.js")}">' in body


async def test_a_page_without_the_language_switch_loads_no_language_menu(main_app):
    body = (await _get(main_app, "/no-such-page")).text
    assert "language-switch" not in body and "language_menu.js" not in body


async def test_the_header_logo_links_home_with_no_text_beside_it(main_app):
    body = (await _get(main_app, PAGE_ABOUT)).text
    brand = body.split(f'<a class="brand" href="{PAGE_HOME}">', 1)[1].split("</a>", 1)[0]
    assert re.sub(r"<[^>]*>", "", brand).strip() == ""
    assert 'alt="Qiita"' in brand


@pytest.mark.parametrize(
    ("cookie", "scheme", "density", "logos", "meta"),
    [
        (None, "system", "comfortable", {"logo.png", "logo-clear.png"}, "light dark"),
        ("scheme:light", "light", "comfortable", {"logo.png"}, "light"),
        ("scheme:dark|density:compact", "dark", "compact", {"logo-clear.png"}, "dark"),
        ("scheme:high_contrast", "high_contrast", "comfortable", {"logo.png"}, "light"),
        ("scheme:classic", "classic", "comfortable", {"logo-clear.png"}, "light"),
    ],
)
async def test_scheme_density_and_logo_render_server_side(
    main_app, cookie, scheme, density, logos, meta
):
    body = (await _get(main_app, PAGE_HOME, cookie)).text
    assert f'data-scheme="{scheme}" data-density="{density}"' in body
    assert f'<meta name="color-scheme" content="{meta}">' in body
    assert set(re.findall(r"pages/(logo[\w-]*\.png)", body)) == logos
    assert 'alt="Qiita"' in body


def test_asset_urls_carry_the_build_sha_or_the_static_hash():
    assert asset_url(page_settings(build_sha="a28c96e"), "pages/app.css") == (
        f"{STATIC_PATH}/pages/app.css?v=a28c96e"
    )
    assert asset_url(page_settings(build_sha=None), "pages/app.css") == (
        f"{STATIC_PATH}/pages/app.css?v={static_files_hash()}"
    )


def test_the_static_hash_changes_with_a_file(tmp_path: Path):
    (tmp_path / "a.css").write_text("a")
    first = static_files_hash(tmp_path)
    (tmp_path / "a.css").write_text("b")
    assert static_files_hash(tmp_path) != first


def test_the_startup_hash_is_taken_once():
    rendering.startup_static_hash.cache_clear()
    assert rendering.startup_static_hash() == rendering.startup_static_hash()
    assert rendering.startup_static_hash.cache_info().misses == 1


@pytest.mark.parametrize(
    "name",
    [
        "pages/app.css",
        "pages/noscript.css",
        "pages/logo.png",
        "pages/logo-clear.png",
        "pages/favicon.ico",
    ],
)
async def test_static_assets_are_served(main_app, name):
    response = await _get(main_app, asset_url(main_app.state.settings, name))
    assert response.status_code == 200, name


# ---------- stylesheet colors ----------

_CSS = (STATIC_DIR / "pages" / "app.css").read_text()


def _block(selector: str) -> dict[str, str]:
    match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", _CSS)
    assert match, selector
    return dict(re.findall(r"--([\w-]+):\s*(#[0-9a-fA-F]{6})", match.group(1)))


def _luminance(color: str) -> float:
    channels = [int(color[i : i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _ratio(a: str, b: str) -> float:
    high, low = sorted((_luminance(a), _luminance(b)), reverse=True)
    return (high + 0.05) / (low + 0.05)


_SCHEMES = {
    "light": ':root, :root[data-scheme="light"]',
    "dark": ':root[data-scheme="dark"]',
    "system-dark": ':root[data-scheme="system"]',
    "high_contrast": ':root[data-scheme="high_contrast"]',
    "classic": ':root[data-scheme="classic"]',
}
# WCAG 2.2 AA: 4.5:1 for text (1.4.3), 3:1 for control outlines and focus (1.4.11).
_TEXT_PAIRS = [
    ("text", "bg"),
    ("text", "bg-alt"),
    ("text-muted", "bg"),
    ("text-muted", "bg-alt"),
    ("link", "bg"),
    ("link", "bg-alt"),
    ("link", "surface"),
    ("accent-text", "accent"),
    ("topbar-text", "topbar-bg"),
    ("topbar-text", "topbar-current"),
    ("text", "ok-bg"),
    ("text", "code-bg"),
    ("ok", "ok-bg"),
    ("run", "run-bg"),
    ("wait", "wait-bg"),
    ("bad", "bad-bg"),
    ("none", "none-bg"),
]
_NON_TEXT_PAIRS = [
    ("control-border", "bg"),
    ("focus", "bg"),
    ("topbar-focus", "topbar-bg"),
    ("topbar-focus", "topbar-current"),
]


@pytest.mark.parametrize("scheme", sorted(_SCHEMES))
def test_every_scheme_meets_aa_contrast(scheme):
    tokens = _block(_SCHEMES[scheme])
    failures = [
        f"--{fg} on --{bg}: {_ratio(tokens[fg], tokens[bg]):.2f}"
        for pairs, minimum in ((_TEXT_PAIRS, 4.5), (_NON_TEXT_PAIRS, 3.0))
        for fg, bg in pairs
        if _ratio(tokens[fg], tokens[bg]) < minimum
    ]
    assert not failures, failures


def _scrim_opacity(selector: str) -> float:
    match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", _CSS)
    assert match, selector
    found = re.search(r"--scrim-opacity:\s*([0-9.]+)", match.group(1))
    assert found, selector
    return float(found.group(1))


def _over(color: str, opacity: float, background: str) -> str:
    """`color` at `opacity` laid over `background`."""
    channels = [
        round(opacity * int(color[i : i + 2], 16) + (1 - opacity) * int(background[i : i + 2], 16))
        for i in (1, 3, 5)
    ]
    return "#" + "".join(f"{c:02x}" for c in channels)


@pytest.mark.parametrize("scheme", sorted(_SCHEMES))
def test_the_idle_dialog_stands_out_from_the_page_it_dims(scheme):
    """WCAG 1.4.11: against the page dimmed by the scrim, the idle dialog's background
    or its border (`--wait`) has at least 3:1 contrast, over each background the page
    shows."""
    tokens = _block(_SCHEMES[scheme])
    opacity = _scrim_opacity(_SCHEMES[scheme])
    failures = []
    for background in ("bg", "bg-alt", "topbar-bg"):
        dimmed = _over(tokens["scrim"], opacity, tokens[background])
        best = max(_ratio(tokens["wait-bg"], dimmed), _ratio(tokens["wait"], dimmed))
        if best < 3.0:
            failures.append(f"over --{background}: {best:.2f}")
    assert not failures, failures


def test_every_scheme_sets_every_token():
    names = [set(_block(selector)) for selector in _SCHEMES.values()]
    assert all(n == names[0] for n in names), [sorted(n ^ names[0]) for n in names]


def test_components_use_tokens_not_colors():
    """Colors appear only in the scheme blocks."""
    outside = re.sub(r":root[^{]*\{[^}]*\}", "", _CSS)
    assert not re.findall(r"#[0-9a-fA-F]{3,6}\b", outside)
