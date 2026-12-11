"""`qiita_common.insdc_accession` classifies an accession exactly as miint's
`insdc_accession_kind` does. It lives here because this suite stages miint for every
test.
"""

import itertools

import pytest
from qiita_common.insdc_accession import (
    _ACCESSION_PREFIXES,
    InvalidInsdcAccessionError,
    detect_accession_kind,
)

from qiita_control_plane.miint import connect_with_miint_staged

# miint's documented prefixes
# (https://the-miint.github.io/duckdb-miint/insdc_ena/#insdc-accession-kind); cases come from
# these and the Python table's, so a prefix either side lacks fails.
_PREFIXES = {
    "study": ("PRJEB", "PRJNA", "PRJDB", "ERP", "SRP", "DRP"),
    "sample": ("SAME", "SAMN", "SAMD"),
    "run": ("ERR", "SRR", "DRR"),
    "experiment": ("ERX", "SRX", "DRX"),
}

_ALL_PREFIXES = sorted(
    {
        *itertools.chain.from_iterable(_PREFIXES.values()),
        *itertools.chain.from_iterable(_ACCESSION_PREFIXES.values()),
    }
)

_PER_PREFIX = [
    f"{prefix}{body}"
    for prefix, body in itertools.product(
        _ALL_PREFIXES,
        ("123", "", "12a", "A123", "AB123", "x", "123.1", "١٢٣"),
    )
]

_CASES = [
    *_PER_PREFIX,
    *(prefix.lower() + "123" for prefix in _ALL_PREFIXES),
    "SAMEA3610311",
    "SAMEG330234",
    "SAMN12329471",
    "SAMD01818724",
    "SAMEa123",
    "SAMÉ123",
    "PRJEB11419,PRJNA1",
    "PRJEB11419 PRJNA1",
    "ERR1074767ERR1",
    "SRR123.1",
    "ERS1234567",
    "SRS1234567",
    "DRS1234567",
    "GCF_000005845.2",
    "FOO123",
    "12345",
    "",
    " ",
    " PRJEB11419",
    "ERR1074767\n",
    "\tSAMEA3610311 ",
    "PRJEB11419\xa0",
    "\u3000SRR1",
    "\x0cSRR1",
]


def _python_kind(accession: str) -> str | None:
    try:
        return detect_accession_kind(accession).value
    except InvalidInsdcAccessionError:
        return None


@pytest.fixture(scope="module")
def miint_kinds() -> dict[str, str | None]:
    with connect_with_miint_staged() as conn:
        rows = conn.execute(
            "SELECT a, insdc_accession_kind(s) FROM (SELECT unnest($cases) a, unnest($stripped) s)",
            {"cases": _CASES, "stripped": [a.strip() for a in _CASES]},
        ).fetchall()
    return dict(rows)


@pytest.mark.parametrize("accession", _CASES)
def test_python_check_matches_insdc_accession_kind(accession, miint_kinds):
    assert _python_kind(accession) == miint_kinds[accession]


def test_every_kind_is_covered(miint_kinds):
    """A rename on either side shows here rather than as every case agreeing on NULL."""
    assert set(miint_kinds.values()) == {*_PREFIXES, None}
