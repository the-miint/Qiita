"""Checks on HTML the control plane serves, for tests.

The pages' Content-Security-Policy (`pages/security.py`) refuses inline style
and script, so an HTML page or template under it carries neither.
"""

import html
import re

from markupsafe import escape

from ..pages.names import FIELD_COLOR_SCHEME, FIELD_DENSITY, FIELD_LANGUAGE

_EVENT_HANDLER_RE = re.compile(r"<[^>]*\son[a-z]+\s*=", re.IGNORECASE)
_SCRIPT_TAG_RE = re.compile(r"<script\b[^>]*>", re.IGNORECASE)


def assert_no_inline_style_or_script(text: str, where: object = None) -> None:
    """No `<style>` block, `style=` attribute, event-handler attribute, or
    `<script>` without a `src`."""
    lowered = text.lower()
    assert "<style" not in lowered, where
    assert " style=" not in lowered, where
    assert not _EVENT_HANDLER_RE.search(text), where
    for tag in _SCRIPT_TAG_RE.findall(text):
        assert " src=" in tag, (where, tag)


def shown_settings(html: str) -> dict[str, str]:
    """The Settings form's preselected language, color scheme and density, by form
    field name; empty when the page has no form."""
    return {
        field: value
        for field in (FIELD_LANGUAGE, FIELD_COLOR_SCHEME, FIELD_DENSITY)
        for value in re.findall(rf'name="{field}" value="([^"]*)"[^>]* checked', html)
    }


_REFRESH_RE = re.compile(r'<meta http-equiv="refresh" content="0; url=([^"]*)">')


def meta_refresh_location(document: str) -> str | None:
    """Where `document`'s meta refresh moves on to, as the browser reads it; None
    without one."""
    found = _REFRESH_RE.search(document)
    return html.unescape(found.group(1)) if found else None


def sign_in_continues_to(response) -> str:
    """The page a successful browser sign-in's answer moves on to: the answer is a
    200 page (`pages.sign_in.render_sign_in_continue`) whose meta refresh and link
    both name it."""
    assert response.status_code == 200, response.text
    location = meta_refresh_location(response.text)
    assert location is not None, response.text
    assert f'href="{escape(location)}"' in response.text
    return location
