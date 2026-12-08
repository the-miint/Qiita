"""`qiita_common.insdc_accession` classifies an accession exactly as miint's
`insdc_accession_kind` does.

The Python check stays because the CLI and request validation run without miint; this
holds it to miint's rule. It runs here because this suite stages miint for every test.
"""

import itertools

import pytest
from qiita_common.insdc_accession import InvalidInsdcAccessionError, detect_accession_kind

from qiita_control_plane.miint import connect_with_miint_staged

# miint's documented prefixes (insdc_ena.md, "INSDC Accession Kind"), spelled out here
# rather than read from the Python table, so a prefix only one side knows fails.
_PREFIXES = {
    "study": ("PRJEB", "PRJNA", "PRJDB", "ERP", "SRP", "DRP"),
    "sample": ("SAME", "SAMN", "SAMD"),
    "run": ("ERR", "SRR", "DRR"),
    "experiment": ("ERX", "SRX", "DRX"),
}

_PER_PREFIX = [
    f"{prefix}{body}"
    for prefix, body in itertools.product(
        itertools.chain.from_iterable(_PREFIXES.values()),
        ("123", "", "12a", "A123", "AB123", "x", "123.1", "١٢٣"),
    )
]

_CASES = [
    *_PER_PREFIX,
    *(prefix.lower() + "123" for prefix in itertools.chain.from_iterable(_PREFIXES.values())),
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
]


def _python_kind(accession: str) -> str | None:
    try:
        return detect_accession_kind(accession).value
    except InvalidInsdcAccessionError:
        return None


@pytest.fixture(scope="module")
def miint_kinds() -> dict[str, str | None]:
    # The Python check strips surrounding whitespace, as miint's read functions do for
    # an argument; the scalar itself does not, so it is given the stripped string.
    with connect_with_miint_staged() as conn:
        rows = conn.execute(
            "SELECT a, insdc_accession_kind(trim(a, ' \t\n\r')) FROM unnest($cases) t(a)",
            {"cases": _CASES},
        ).fetchall()
    return dict(rows)


@pytest.mark.parametrize("accession", _CASES)
def test_python_check_matches_insdc_accession_kind(accession, miint_kinds):
    assert _python_kind(accession) == miint_kinds[accession]


def test_every_kind_is_covered(miint_kinds):
    """A rename on either side shows here rather than as every case agreeing on NULL."""
    assert set(miint_kinds.values()) == {*_PREFIXES, None}
