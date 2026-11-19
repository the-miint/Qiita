"""Pins tying the verify-data-type job's model constants to the vendored Rfam model."""

from __future__ import annotations

import gzip
import hashlib
import re
from pathlib import Path

from qiita_compute_orchestrator.jobs.marker_gene_check import MODEL_SHA256, RFAM_RELEASE

_WORKFLOW_DIR = Path(__file__).resolve().parents[2] / "workflows" / "verify-data-type"
_MODEL = _WORKFLOW_DIR / "rfam-15.1-rrna.hmm.gz"
_NOTICE = _WORKFLOW_DIR / "rfam-15.1-rrna.NOTICE"


def _model_bytes() -> bytes:
    return gzip.decompress(_MODEL.read_bytes())


def test_model_sha256_constant_matches_the_vendored_model():
    """The metric row claims these model bytes; re-vendoring must move the constant."""
    assert hashlib.sha256(_model_bytes()).hexdigest() == MODEL_SHA256


def test_vendored_file_name_carries_the_rfam_release():
    assert _MODEL.name == f"rfam-{RFAM_RELEASE}-rrna.hmm.gz"


def test_model_is_an_rna_hmmer_3_4_file():
    head = _model_bytes()[:200].decode()
    assert head.startswith("HMMER3/f [3.4 ")


def test_notice_records_the_model_sha_and_every_family():
    notice = _NOTICE.read_text()
    assert MODEL_SHA256 in notice
    for acc in re.findall(r"^ACC\s+(\S+)", _model_bytes().decode(), flags=re.MULTILINE):
        assert acc in notice
