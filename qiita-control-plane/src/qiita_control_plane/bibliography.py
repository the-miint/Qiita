"""The web interface's design references and the logo's provenance, which the About
page shows: `docs/web-ui-bibliography.md`, its one copy in the repo, rendered once at
startup (`pages.markdown`).

The deploy copies the file to `BIBLIOGRAPHY_PATH` (`deploy/local-deploy.sh` into
`/opt/qiita/incoming/docs/`, `deploy/activate.sh` from there). Only the tests set
`app.state.bibliography_path`, before the first load, to read the repo's copy; any
other process reads `BIBLIOGRAPHY_PATH`.

A file that is missing, unreadable or not UTF-8 does not stop the control plane: the
load answers `BibliographyUnavailable` and logs the cause and the path, and the About
page says the references cannot be shown while the rest of it, the accessibility
statement included, renders as usual. `make verify-deploy`'s `about` row fails until
the file is fixed and the control plane restarted.
"""

import logging
from dataclasses import dataclass
from pathlib import Path

from fastapi import FastAPI
from markupsafe import Markup

from .pages.markdown import render_markdown

log = logging.getLogger(__name__)

BIBLIOGRAPHY_PATH = Path("/opt/qiita/docs/web-ui-bibliography.md")
# The About page puts the file under its own `h2` ("How this interface was
# designed"), so the file's `#` title renders as an `h3`.
_HEADING_OFFSET = 2


@dataclass(frozen=True, slots=True)
class Bibliography:
    html: Markup
    path: str


@dataclass(frozen=True, slots=True)
class BibliographyUnavailable:
    """The file could not be read; `detail` is the open or read error."""

    detail: str
    path: str


def load_bibliography(path: Path) -> Bibliography | BibliographyUnavailable:
    """Read and render the file at `path`, logging the outcome. The cause comes from
    the open or read error itself, not from an `exists()` probe, which would report
    a permission error as a missing file."""
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        result: Bibliography | BibliographyUnavailable = BibliographyUnavailable(
            detail=f"{type(exc).__name__}: {exc}", path=str(path)
        )
        log.error(
            "web interface bibliography unavailable at %s: %s; the About page shows no"
            " design references until the file is fixed and the control plane restarted",
            result.path,
            result.detail,
        )
        return result
    log.info("web interface bibliography loaded from %s", path)
    return Bibliography(html=render_markdown(text, heading_offset=_HEADING_OFFSET), path=str(path))


def load_app_bibliography(app: FastAPI) -> Bibliography | BibliographyUnavailable:
    """The bibliography this process serves: loaded on first use from
    `app.state.bibliography_path`, or `BIBLIOGRAPHY_PATH` when that is unset, and kept
    on `app.state.bibliography`."""
    loaded = getattr(app.state, "bibliography", None)
    if loaded is None:
        path = getattr(app.state, "bibliography_path", None) or BIBLIOGRAPHY_PATH
        loaded = load_bibliography(path)
        app.state.bibliography = loaded
    return loaded
