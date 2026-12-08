"""INSDC accession-type detection and validation.

ENA, SRA and DDBJ mirror each other, and every accession below resolves through
ENA's API regardless of which archive minted it.

Validate an accession up front, in Python and without a miint connection, so a bad
one fails loud with an actionable message before any network or DuckDB call. An
accession is a known prefix followed by ASCII digits; a sample prefix may carry one
extra letter (SAMEA, SAMEG), per ENA's accession guide. miint's
`insdc_accession_kind` accepts the same forms
(https://the-miint.github.io/duckdb-miint/insdc_ena/#insdc-accession-kind).
`ERS` is not accepted as a sample because `read_ena` cannot resolve it
(https://the-miint.github.io/duckdb-miint/insdc_ena/).
"""

from __future__ import annotations

import re
from enum import StrEnum


class InsdcAccessionKind(StrEnum):
    STUDY = "study"
    SAMPLE = "sample"
    RUN = "run"
    EXPERIMENT = "experiment"


class InvalidInsdcAccessionError(ValueError):
    """Raised when an accession is empty/blank or not a known prefix followed by digits."""


_ACCESSION_PREFIXES: dict[InsdcAccessionKind, tuple[str, ...]] = {
    InsdcAccessionKind.STUDY: ("PRJNA", "PRJEB", "PRJDB", "ERP", "SRP", "DRP"),
    InsdcAccessionKind.SAMPLE: ("SAMN", "SAME", "SAMD"),
    InsdcAccessionKind.RUN: ("SRR", "ERR", "DRR"),
    InsdcAccessionKind.EXPERIMENT: ("SRX", "ERX", "DRX"),
}


_OPTIONAL_LETTER_KINDS = frozenset({InsdcAccessionKind.SAMPLE})

_ACCESSION_PATTERNS: dict[InsdcAccessionKind, re.Pattern[str]] = {
    kind: re.compile(
        f"(?:{'|'.join(prefixes)}){'[A-Z]?' if kind in _OPTIONAL_LETTER_KINDS else ''}[0-9]+"
    )
    for kind, prefixes in _ACCESSION_PREFIXES.items()
}


def _accepted_prefixes_message() -> str:
    forms = "; ".join(
        f"{kind.value}={'/'.join(prefixes)}"
        + (", optionally followed by one letter" if kind in _OPTIONAL_LETTER_KINDS else "")
        for kind, prefixes in _ACCESSION_PREFIXES.items()
    )
    return f"one of these prefixes followed by digits, e.g. PRJEB11419: {forms}"


def detect_accession_kind(accession: str) -> InsdcAccessionKind:
    """Return the `InsdcAccessionKind` matching `accession`'s format, or raise
    `InvalidInsdcAccessionError` if empty/blank or matching no known format."""
    candidate = accession.strip() if accession else ""
    if not candidate:
        raise InvalidInsdcAccessionError(
            "ENA accession must not be empty; expected " + _accepted_prefixes_message()
        )
    for kind, pattern in _ACCESSION_PATTERNS.items():
        if pattern.fullmatch(candidate):
            return kind
    raise InvalidInsdcAccessionError(
        f"'{accession}' does not match a known INSDC accession format; "
        f"expected {_accepted_prefixes_message()}"
    )


def validate_study_accession(accession: str) -> str:
    """Validate `accession` is a well-formed INSDC STUDY accession and return it
    stripped. Raises `InvalidInsdcAccessionError` on anything else — including a
    well-formed accession of the wrong kind (sample/run/experiment)."""
    kind = detect_accession_kind(accession)
    if kind is not InsdcAccessionKind.STUDY:
        raise InvalidInsdcAccessionError(
            f"'{accession}' is a {kind.value} accession, not a study accession "
            f"(expected one of: {', '.join(_ACCESSION_PREFIXES[InsdcAccessionKind.STUDY])})"
        )
    return accession.strip()


# A run accession's form, as an error message states it.
RUN_ACCESSION_FORM = f"{'/'.join(_ACCESSION_PREFIXES[InsdcAccessionKind.RUN])} followed by digits"


def validate_run_accession(accession: str) -> str:
    """Validate `accession` is a well-formed INSDC RUN accession and return it
    stripped. Raises `InvalidInsdcAccessionError` on anything else, including a
    well-formed accession of another kind."""
    candidate = accession.strip()
    if not _ACCESSION_PATTERNS[InsdcAccessionKind.RUN].fullmatch(candidate):
        raise InvalidInsdcAccessionError(
            f"'{accession}' is not a run accession (expected {RUN_ACCESSION_FORM})"
        )
    return candidate


def validate_import_accession(accession: str) -> tuple[InsdcAccessionKind, str]:
    """Validate `accession` is an importable INSDC study or run accession; return its kind
    and stripped value. Raises `InvalidInsdcAccessionError` for any other kind."""
    kind = detect_accession_kind(accession)
    if kind not in (InsdcAccessionKind.STUDY, InsdcAccessionKind.RUN):
        raise InvalidInsdcAccessionError(
            f"'{accession}' is a {kind.value} accession; an import takes a study or run accession"
        )
    return kind, accession.strip()
