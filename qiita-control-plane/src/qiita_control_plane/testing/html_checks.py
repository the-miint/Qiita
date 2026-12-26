"""Checks on HTML the control plane serves, for tests.

The pages' Content-Security-Policy (`pages/security.py`) refuses inline style
and script, so an HTML page or template under it carries neither.
"""

import re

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
