"""Markdown files rendered into pages: the About page's bibliography
(`qiita_control_plane.bibliography`) and the sections of the terms of use.

One configuration: markdown-it-py's CommonMark preset with raw HTML off, so a
`<script>` or any other tag in the source is shown as text, never passed through
(the preset turns raw HTML on unless told otherwise). A `javascript:` link stays
text. Both hold for every text this module renders.
"""

from functools import lru_cache

from markdown_it import MarkdownIt
from markupsafe import Markup

_RENDERER = MarkdownIt("commonmark", {"html": False})

# The texts kept rendered. The terms route serves three sections (the terms, ENA's
# ABS statement and the notice for data users), read once at startup, which the
# terms pages and the study page render on every request; the bibliography, also
# read once, takes a fourth entry. A process serves one wording of each.
_CACHED_TEXTS = 4


# HTML's deepest heading.
_MAX_HEADING_LEVEL = 6


@lru_cache(maxsize=_CACHED_TEXTS)
def render_markdown(text: str, *, heading_offset: int = 0) -> Markup:
    """`text` as HTML, raw HTML in it escaped. `heading_offset` moves every heading
    down that many levels (at most to `h6`), for a file whose own title must sit
    under the page's `h1`."""
    tokens = _RENDERER.parse(text)
    if heading_offset:
        for token in tokens:
            if token.type in ("heading_open", "heading_close"):
                level = min(int(token.tag[1]) + heading_offset, _MAX_HEADING_LEVEL)
                token.tag = f"h{level}"
    return Markup(_RENDERER.renderer.render(tokens, _RENDERER.options, {}))
