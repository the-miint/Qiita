"""Pins tying the verify-data-type job's model constants to the vendored Rfam model."""

from __future__ import annotations

import gzip
import hashlib
import re
from pathlib import Path

from qiita_common.qc_metrics import MarkerClass

from qiita_compute_orchestrator.jobs.marker_gene_check import (
    _MAX_EVALUE,
    CLASS_BY_ACCESSION,
    HMMER_VERSION,
    HMMER_Z_MB,
    MODEL_SHA256,
    RFAM_RELEASE,
)

_WORKFLOW_DIR = Path(__file__).resolve().parents[2] / "workflows" / "verify-data-type"
_MODEL = _WORKFLOW_DIR / "rfam-15.1-rrna.hmm.gz"
_NOTICE = _WORKFLOW_DIR / "rfam-15.1-rrna.NOTICE"
_DEF = _WORKFLOW_DIR / "Apptainer.def"
_ENTRYPOINT = _WORKFLOW_DIR / "entrypoint.sh"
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


_CLASS_BY_NAME = {
    "SSU_rRNA_bacteria": MarkerClass.MARKER_16S,
    "SSU_rRNA_archaea": MarkerClass.MARKER_16S,
    "SSU_rRNA_eukarya": MarkerClass.MARKER_18S,
    "LSU_rRNA_bacteria": MarkerClass.MARKER_23S_28S,
    "LSU_rRNA_archaea": MarkerClass.MARKER_23S_28S,
    "LSU_rRNA_eukarya": MarkerClass.MARKER_23S_28S,
    "5S_rRNA": MarkerClass.MARKER_5S_5_8S,
    "5_8S_rRNA": MarkerClass.MARKER_5S_5_8S,
}


def test_each_accessions_class_follows_its_models_name():
    pairs = re.findall(r"^NAME\s+(\S+)\s*\nACC\s+(\S+)", _model_bytes().decode(), re.MULTILINE)
    assert {acc: _CLASS_BY_NAME[name] for name, acc in pairs} == CLASS_BY_ACCESSION


def _spec_value(key: str) -> str:
    (value,) = re.findall(rf'^{key}="([^"]*)"$', _SPEC.read_text(), flags=re.MULTILINE)
    return value


# `micromamba list -n hmmer hmmer` in the built image (micromamba 1.5.8).
_REAL_LIST_OUTPUT = """\
List of packages in environment: "/opt/conda/envs/hmmer"

  Name   Version  Build       Channel
\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
  hmmer  3.4      h7d74f8d_5  bioconda
"""


def test_verify_match_accepts_the_pinned_hmmer_and_no_other():
    match = _spec_value("VERIFY_MATCH")
    assert HMMER_VERSION == "3.4"
    assert re.search(match, _REAL_LIST_OUTPUT, flags=re.MULTILINE)
    assert not re.search(match, "  hmmer  3.40      h7d74f8d_5  bioconda")
    assert not re.search(match, "  hmmer  3.3.2     h1b792b2_1  bioconda")


def test_sif_filename_carries_the_hmmer_version_and_rfam_release():
    assert _spec_value("SIF_FILENAME") == f"hmmer-{HMMER_VERSION}-rfam-{RFAM_RELEASE}-rrna.sif"


def test_def_installs_and_tests_the_pinned_hmmer():
    text = _DEF.read_text()
    assert f"hmmer={HMMER_VERSION}" in text
    assert f'"HMMER {HMMER_VERSION} "*' in text


def test_def_checks_the_model_sha_the_job_pins_at_build():
    check = f"{MODEL_SHA256}  /opt/qiita/rfam-15.1-rrna.hmm"
    assert _DEF.read_text().count(check) == 1


def test_def_test_scans_with_the_jobs_z_and_e_value():
    (e_value, z) = re.search(r"-E (\S+) -Z (\S+)", _DEF.read_text()).groups()
    assert (float(e_value), z) == (_MAX_EVALUE, HMMER_Z_MB)


def test_def_and_entrypoint_read_the_version_line_with_the_same_sed():
    """%test checks the line the entrypoint will write for the verdict job."""
    pattern = r"nhmmer -h \| sed (-n '[^']*')"
    seds = [re.findall(pattern, f.read_text()) for f in (_DEF, _ENTRYPOINT)]
    assert len(seds[0]) == len(seds[1]) == 1
    assert seds[0] == seds[1]
