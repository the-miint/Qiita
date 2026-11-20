"""Pins tying the verify-data-type job's model constants to the vendored Rfam model."""

from __future__ import annotations

import gzip
import hashlib
import re
from pathlib import Path

from qiita_compute_orchestrator.jobs.marker_gene_check import (
    CLASS_BY_ACCESSION,
    HMMER_VERSION,
    MODEL_SHA256,
    RFAM_RELEASE,
)

_WORKFLOW_DIR = Path(__file__).resolve().parents[2] / "workflows" / "verify-data-type"
_MODEL = _WORKFLOW_DIR / "rfam-15.1-rrna.hmm.gz"
_NOTICE = _WORKFLOW_DIR / "rfam-15.1-rrna.NOTICE"
_DEF = _WORKFLOW_DIR / "Apptainer.def"
_SPEC = _WORKFLOW_DIR / "sif-build.env"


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


def test_class_map_keys_are_exactly_the_models_accessions():
    accs = re.findall(r"^ACC\s+(\S+)", _model_bytes().decode(), flags=re.MULTILINE)
    assert sorted(accs) == sorted(CLASS_BY_ACCESSION)


def _spec_value(key: str) -> str:
    (value,) = re.findall(rf'^{key}="([^"]*)"$', _SPEC.read_text(), flags=re.MULTILINE)
    return value


def test_verify_match_accepts_the_pinned_hmmer_and_no_other():
    match = _spec_value("VERIFY_MATCH")
    assert re.search(match, f"  hmmer  {HMMER_VERSION}      h7d74f8d_5  bioconda")
    assert not re.search(match, "  hmmer  3.40      h7d74f8d_5  bioconda")
    assert not re.search(match, "  hmmer  3.3.2     h1b792b2_1  bioconda")


def test_sif_filename_carries_the_hmmer_version_and_rfam_release():
    assert _spec_value("SIF_FILENAME") == f"hmmer-{HMMER_VERSION}-rfam-{RFAM_RELEASE}-rrna.sif"


def test_def_installs_the_pinned_hmmer():
    assert f"hmmer={HMMER_VERSION}" in _DEF.read_text()


def test_def_checks_the_model_sha_the_job_pins_at_build_and_in_its_test():
    check = f"{MODEL_SHA256}  /opt/qiita/rfam-15.1-rrna.hmm"
    assert _DEF.read_text().count(check) == 2
