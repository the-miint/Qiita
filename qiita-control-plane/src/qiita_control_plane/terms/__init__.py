"""The terms of use: the packaged file, its parser, and the copy loaded at startup.

`terms-of-use.md` beside this module is the only home of the terms text, of ENA's
access-and-benefit-sharing statement and of the notice for data users. Its first line
is the wording version (`Version: <version>`), edited by hand when the meaning
changes; a new version asks every user to accept again. Three marked sections follow,
each opened by `<!-- section: NAME -->` and closed by `<!-- end section: NAME -->` on
lines of their own: `terms` (the body), `abs-statement` and `data-user-notice`.

The control plane reads the file once, at startup (`load_app_terms`), so a wording
edit reaches users with the deploy and restart that ship it. A file that is missing,
unreadable, has no version line or lacks a section does not stop the control plane:
the load answers `TermsUnavailable` and logs the cause and the path; until the file
is fixed, every route the terms gate (`auth.terms_gate`) covers refuses every human.

This package imports nothing from `qiita_common`. `make preflight`'s `terms-file` row
runs it in the checkout's control-plane venv, where the control plane is installed
editable and `qiita_common` is a copy. The redeploy refreshes that venv's
`qiita_common` after preflight has run, so a name added to `qiita_common` since the
last refresh would fail the import (`deploy/preflight.sh`, `deploy/redeploy.sh`).
"""

import logging
import re
from dataclasses import dataclass
from enum import StrEnum
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path

from fastapi import FastAPI

log = logging.getLogger(__name__)

TERMS_FILE_NAME = "terms-of-use.md"

# `GET /api/v1/terms` answers `terms_url` as QIITA_ENDPOINT_URL + this path; this
# control plane serves no page there.
TERMS_PAGE_PATH = "/terms"

_VERSION_LINE = re.compile(r"Version: (\S+)")
_SECTION_OPEN = re.compile(r"<!-- section: ([a-z-]+) -->")
_SECTION_CLOSE = re.compile(r"<!-- end section: ([a-z-]+) -->")


class TermsSection(StrEnum):
    """The marked sections the file must carry, each exactly once."""

    TERMS = "terms"
    ABS_STATEMENT = "abs-statement"
    DATA_USER_NOTICE = "data-user-notice"


class TermsUnavailableCause(StrEnum):
    """Why the terms file could not be used."""

    MISSING = "missing"
    UNREADABLE = "unreadable"
    NO_VERSION_LINE = "no_version_line"
    BAD_SECTION = "bad_section"


@dataclass(frozen=True, slots=True)
class Terms:
    """A usable terms file: its version and the text of each section."""

    version: str
    body: str
    abs_statement: str
    data_user_notice: str
    path: str


@dataclass(frozen=True, slots=True)
class TermsUnavailable:
    """The terms file could not be used; `detail` names what was wrong with it."""

    cause: TermsUnavailableCause
    detail: str
    path: str


def packaged_terms_file() -> Traversable:
    """The terms file shipped as package data beside this module."""
    return files(__package__) / TERMS_FILE_NAME


def _sections(lines: list[str], path: str) -> dict[str, str] | TermsUnavailable:
    """Each marked section's text, stripped, keyed by its name. Refuses a section
    opened twice, opened inside another, closed without being opened or left open."""
    found: dict[str, str] = {}
    current: str | None = None
    body: list[str] = []
    for number, line in enumerate(lines, start=1):
        opened = _SECTION_OPEN.fullmatch(line.strip())
        closed = _SECTION_CLOSE.fullmatch(line.strip())
        if opened:
            name = opened.group(1)
            if current is not None:
                return _bad_section(path, f"line {number} opens {name!r} inside {current!r}")
            if name in found:
                return _bad_section(path, f"line {number} opens {name!r} a second time")
            current, body = name, []
        elif closed:
            name = closed.group(1)
            if name != current:
                return _bad_section(
                    path, f"line {number} closes {name!r}, but the open section is {current!r}"
                )
            found[name] = "\n".join(body).strip()
            current = None
        elif current is not None:
            body.append(line)
    if current is not None:
        return _bad_section(path, f"section {current!r} is never closed")
    return found


def _bad_section(path: str, detail: str) -> TermsUnavailable:
    return TermsUnavailable(TermsUnavailableCause.BAD_SECTION, detail, path)


def parse_terms(text: str, *, path: str) -> Terms | TermsUnavailable:
    """Parse the file's text. `path` is carried into the answer for the log."""
    lines = text.splitlines()
    version = _VERSION_LINE.fullmatch(lines[0].strip()) if lines else None
    if version is None:
        return TermsUnavailable(
            TermsUnavailableCause.NO_VERSION_LINE,
            "the first line is not 'Version: <version>'",
            path,
        )
    sections = _sections(lines[1:], path)
    if isinstance(sections, TermsUnavailable):
        return sections
    for section in TermsSection:
        if not sections.get(section):
            return _bad_section(path, f"section {section.value!r} is missing or empty")
    unknown = sorted(set(sections) - set(TermsSection))
    if unknown:
        return _bad_section(path, f"unknown section(s) {unknown}")
    return Terms(
        version=version.group(1),
        body=sections[TermsSection.TERMS],
        abs_statement=sections[TermsSection.ABS_STATEMENT],
        data_user_notice=sections[TermsSection.DATA_USER_NOTICE],
        path=path,
    )


def load_terms(source: Traversable | Path) -> Terms | TermsUnavailable:
    """Read and parse the terms file at `source`, logging the outcome.

    The cause comes from the open or read error itself, not from an `exists()`
    probe, which would report a permission error as a missing file.
    """
    path = str(source)
    try:
        text = source.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        result: Terms | TermsUnavailable = TermsUnavailable(
            TermsUnavailableCause.MISSING, str(exc), path
        )
    except (OSError, UnicodeDecodeError) as exc:
        result = TermsUnavailable(
            TermsUnavailableCause.UNREADABLE, f"{type(exc).__name__}: {exc}", path
        )
    else:
        result = parse_terms(text, path=path)
    if isinstance(result, TermsUnavailable):
        log.error(
            "terms of use unavailable (%s) at %s: %s; every route the terms gate covers"
            " refuses every human until the file is fixed and the control plane restarted",
            result.cause,
            result.path,
            result.detail,
        )
    else:
        log.info("terms of use version %s loaded from %s", result.version, result.path)
    return result


def load_app_terms(app: FastAPI) -> Terms | TermsUnavailable:
    """The terms this process serves: loaded from the packaged file on first use and
    kept on `app.state.terms`, which holds a `Terms` or a `TermsUnavailable`."""
    terms = getattr(app.state, "terms", None)
    if terms is None:
        terms = load_terms(packaged_terms_file())
        app.state.terms = terms
    return terms
