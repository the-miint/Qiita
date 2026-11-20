"""verify-data-type's `entrypoint.sh` run under bash against a stand-in `micromamba`.

The real nhmmer is only in the SIF, which `make test` does not build, so these show the
script's argv, its outputs and its exit paths, not that nhmmer succeeds.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from qiita_compute_orchestrator.jobs.marker_gene_check import HMMER_Z_MB

pytestmark = pytest.mark.skipif(shutil.which("jq") is None, reason="entrypoint needs jq")

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOWS = _REPO_ROOT / "workflows"
_MODEL_BYTES = b"HMMER3/f [3.4 | Aug 2023]\nNAME  stand-in\n"
_VERSION_LINE = "HMMER 3.4 (Aug 2023)"

_TBLOUT_HEADER = (
    "# target name accession query name accession hmmfrom hmm to alifrom ali to\n"
    "# Option settings: nhmmer -o /dev/null --tblout hits.tbl -E 1e-3 -Z 1.5\n"
)

# Drops `run -n <env>`, logs the command, and answers `nhmmer -h` (the real first lines, as
# nhmmer 3.4 prints them) and `nhmmer --tblout`.
_MICROMAMBA = """#!/bin/bash
shift 3
printf '%s\\n' "$*" >> "${STUB_LOG}"
if [[ "$2" == "-h" ]]; then
    printf '# nhmmer :: search a DNA model, alignment, or sequence against a DNA database\\n'
    printf '# HMMER 3.4 (Aug 2023); http://hmmer.org/\\n'
    printf '# Copyright (C) 2023 Howard Hughes Medical Institute.\\n'
    exit 0
fi
[[ -n "${STUB_NHMMER_FAILS:-}" ]] && exit 1
while [[ $# -gt 0 ]]; do
    [[ "$1" == "--tblout" ]] && { printf '%s' "${STUB_TBLOUT}" > "$2"; break; }
    shift
done
"""


def _stage(tmp_path: Path) -> dict[str, Path]:
    """The entrypoint, `_lib.sh` and the manifest writer copied under a private `/opt/qiita`."""
    opt = tmp_path / "opt" / "qiita"
    opt.mkdir(parents=True)
    for source in (
        _WORKFLOWS / "verify-data-type" / "entrypoint.sh",
        _WORKFLOWS / "_shared" / "_lib.sh",
        _WORKFLOWS / "_shared" / "manifest_writer.py",
    ):
        text = source.read_text().replace("/opt/qiita", str(opt))
        (opt / source.name).write_text(text)
    (opt / "entrypoint.sh").chmod(0o755)

    stubs = tmp_path / "stubs"
    stubs.mkdir()
    (stubs / "micromamba").write_text(_MICROMAMBA)
    (stubs / "micromamba").chmod(stat.S_IRWXU)
    (stubs / "python3").symlink_to(sys.executable)

    sample = tmp_path / "sample.fasta"
    sample.write_text(">1\nACGT\n")
    inputs = tmp_path / "in"
    inputs.mkdir()
    (inputs / "params.json").write_text(
        json.dumps({"inputs": {"marker_sample_fasta": str(sample)}})
    )
    outputs = tmp_path / "out"
    outputs.mkdir()
    model = tmp_path / "model.hmm"
    model.write_bytes(_MODEL_BYTES)
    return {
        "entrypoint": opt / "entrypoint.sh",
        "stubs": stubs,
        "inputs": inputs,
        "outputs": outputs,
        "model": model,
        "sample": sample,
        "log": tmp_path / "stub.log",
    }


def _run(tmp_path: Path, *, tblout: str = _TBLOUT_HEADER, **extra_env: str):
    s = _stage(tmp_path)
    env = {
        "PATH": f"{s['stubs']}:{os.environ['PATH']}",
        "QIITA_INPUT_PATH": str(s["inputs"]),
        "QIITA_OUTPUT_PATH": str(s["outputs"]),
        "QIITA_CPUS": "3",
        "QIITA_MARKER_MODEL": str(s["model"]),
        "STUB_LOG": str(s["log"]),
        "STUB_TBLOUT": tblout,
        **extra_env,
    }
    result = subprocess.run(
        ["bash", str(s["entrypoint"])], env=env, capture_output=True, text=True, check=False
    )
    return result, s


def test_nhmmer_runs_with_the_pinned_arguments(tmp_path):
    result, s = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    (argv,) = [ln.split() for ln in s["log"].read_text().splitlines() if "--tblout" in ln]
    assert argv[0] == "nhmmer"
    assert argv[argv.index("-o") + 1] == "/dev/null"
    assert argv[argv.index("--tblout") + 1] == str(s["outputs"] / "marker_hits.tbl")
    assert argv[argv.index("-E") + 1] == "1e-3"
    assert argv[argv.index("-Z") + 1] == HMMER_Z_MB
    assert argv[argv.index("--cpu") + 1] == "3"
    assert argv[-2:] == [str(s["model"]), str(s["sample"])]


def test_both_outputs_are_declared_in_the_manifest(tmp_path):
    result, s = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    manifest = json.loads((s["outputs"] / "manifest.json").read_text())
    assert manifest["outputs"] == {
        "marker_hits": "marker_hits.tbl",
        "marker_model": "marker_model.json",
    }


def test_marker_model_carries_the_baked_models_sha_and_the_hmmer_version(tmp_path):
    result, s = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    assert json.loads((s["outputs"] / "marker_model.json").read_text()) == {
        "model_sha256": hashlib.sha256(_MODEL_BYTES).hexdigest(),
        "hmmer_version": _VERSION_LINE,
    }


def test_a_scan_with_no_hits_is_a_success(tmp_path):
    result, s = _run(tmp_path, tblout=_TBLOUT_HEADER + "# [ok]\n")
    assert result.returncode == 0, result.stderr
    assert (s["outputs"] / "marker_hits.tbl").read_text().startswith("# target name")


def test_a_missing_model_fails_before_nhmmer_runs(tmp_path):
    s = _stage(tmp_path)
    s["model"].unlink()
    env = {
        "PATH": f"{s['stubs']}:{os.environ['PATH']}",
        "QIITA_INPUT_PATH": str(s["inputs"]),
        "QIITA_OUTPUT_PATH": str(s["outputs"]),
        "QIITA_MARKER_MODEL": str(s["model"]),
        "STUB_LOG": str(s["log"]),
    }
    result = subprocess.run(
        ["bash", str(s["entrypoint"])], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode == 64
    assert not s["log"].exists()


def test_a_failed_nhmmer_fails_the_step_with_its_status(tmp_path):
    result, s = _run(tmp_path, STUB_NHMMER_FAILS="1")
    assert result.returncode == 1
    assert not (s["outputs"] / "manifest.json").exists()
