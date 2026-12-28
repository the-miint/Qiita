"""The screenshot page: one self-contained HTML file with a screenshot of every page
for each view, language and the light and dark color schemes, the images embedded,
and a switcher to pick the combination. Written to `<artifacts>/screenshots.html`
for a reviewer to look at the pages without running anything. It runs only on
demand (`make browser-screenshots`, the `--screenshots` option), not in
`make test-browser` or CI.

A page taller than `MAX_HEIGHT` (the signed-in study list) is cut at that height,
and a screenshot that several combinations share is stored once.
"""

from __future__ import annotations

import base64
import html
import json
from pathlib import Path

import pytest
from conftest import ARTIFACTS_DIR
from pages_catalog import ANONYMOUS, LANGUAGES, PAGE_VIEWS

pytestmark = pytest.mark.screenshots

SCHEMES = ("light", "dark")
# The window is 1280 CSS pixels wide, shot at 0.75 image pixels per CSS pixel.
WIDTH = 1280
SCALE = 0.75
MAX_HEIGHT = 1600
JPEG_QUALITY = 40

# The page's markup, with `str.format` fields for the switcher's options and the
# images (`{{` and `}}` are literal braces).
_TEMPLATE = (Path(__file__).resolve().parent / "screenshots_template.html").read_text()


def _options(values) -> str:
    return "".join(f'<option value="{html.escape(v)}">{html.escape(v)}</option>' for v in values)


def test_write_the_screenshot_page(stack, new_context, sessions):
    images: dict[str, int] = {}
    shots: dict[str, int] = {}
    urls: dict[str, str] = {}
    for case, view in PAGE_VIEWS:
        path = case.path(stack.seed)
        urls[case.name] = path
        for language in LANGUAGES:
            for scheme in SCHEMES:
                session = None if view == ANONYMOUS else sessions(view)
                page = new_context(
                    session=session,
                    locale=language,
                    color_scheme=scheme,
                    device_scale_factor=SCALE,
                ).new_page()
                page.goto(stack.url(path))
                page.wait_for_load_state("load")
                height = min(
                    page.evaluate("() => document.documentElement.scrollHeight"), MAX_HEIGHT
                )
                image = page.screenshot(
                    type="jpeg",
                    quality=JPEG_QUALITY,
                    full_page=True,
                    clip={"x": 0, "y": 0, "width": WIDTH, "height": height},
                )
                encoded = base64.b64encode(image).decode()
                shots[f"{case.name}|{view}|{language}|{scheme}"] = images.setdefault(
                    encoded, len(images)
                )
                page.context.close()
    names = list(dict.fromkeys(case.name for case, _ in PAGE_VIEWS))
    views = list(dict.fromkeys(view for _, view in PAGE_VIEWS))
    document = _TEMPLATE.format(
        pages=_options(names),
        views=_options(views),
        languages=_options(LANGUAGES),
        schemes=_options(SCHEMES),
        images=json.dumps(list(images)),
        shots=json.dumps(shots),
        urls=json.dumps(urls),
    )
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    out = ARTIFACTS_DIR / "screenshots.html"
    out.write_text(document)
    print(
        f"\nscreenshot page: {out} ({len(shots)} screenshots, {len(images)} distinct,"
        f" {out.stat().st_size} bytes)"
    )
    assert len(shots) == len(PAGE_VIEWS) * len(LANGUAGES) * len(SCHEMES)
