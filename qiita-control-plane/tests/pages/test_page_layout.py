"""The base layout, the static assets it loads, and the stylesheet's colors."""

import re
from pathlib import Path

import pytest
from qiita_common.page_paths import PAGE_HOME, PAGE_SETTINGS, PAGE_TERMS

from qiita_control_plane.pages import rendering
from qiita_control_plane.pages.names import PREFERENCES_COOKIE_NAME
from qiita_control_plane.pages.rendering import STATIC_DIR, asset_url, static_files_hash
from qiita_control_plane.root_paths import STATIC_PATH

from .conftest import client_for, page_settings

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


# What scripting off hides on a page that works without it: the parts only a
# script fills.
_SCRIPT_FILLED_RULES = {".service-status { display: none; }"}


def test_the_no_javascript_stylesheet_hides_only_pages_that_need_javascript():
    """Besides the parts a script fills (the landing page's service pills, which
    would read "checking…" for good), it hides only pages that need JavaScript."""
    css = (STATIC_DIR / "pages" / "noscript.css").read_text()
    rules = [line for line in css.splitlines() if "{" in line]
    assert _SCRIPT_FILLED_RULES <= set(rules)
    others = [rule for rule in rules if rule not in _SCRIPT_FILLED_RULES]
    assert others and all(rule.startswith("body[data-requires-js]") for rule in others)


async def test_the_menu_marks_the_current_page(main_app):
    body = (await _get(main_app, PAGE_SETTINGS)).text
    assert f'<a href="{PAGE_SETTINGS}" aria-current="page">Settings</a>' in body
    assert body.count('aria-current="page"') == 1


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
