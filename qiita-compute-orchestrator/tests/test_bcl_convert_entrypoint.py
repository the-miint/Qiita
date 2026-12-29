"""bcl-convert's `entrypoint.sh` run under bash against a stand-in `bcl-convert`.

The real bcl-convert is only in the SIF, which `make test` does not build, so these show
the limit and arguments the script starts bcl-convert with, not that a conversion succeeds.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(shutil.which("jq") is None, reason="entrypoint needs jq")

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ENTRYPOINT = _REPO_ROOT / "workflows" / "bcl-convert" / "entrypoint.sh"

# Logs its argv and the open-file soft limit it was started under, then writes one
# FASTQ where the entrypoint's manifest and chmod steps expect the convert output.
_BCL_CONVERT = """#!/bin/bash
printf 'soft=%s\\n' "$(ulimit -Sn)" >> "${STUB_LOG}"
printf 'argv=%s\\n' "$*" >> "${STUB_LOG}"
while [[ $# -gt 0 ]]; do
    [[ "$1" == "--output-directory" ]] && { mkdir -p "$2"; : > "$2/s_R1.fastq.gz"; }
    shift
done
"""

# The SIF's manifest writer is /opt/qiita/manifest_writer.py under python3.11; the
# stand-in only records that the entrypoint reached it.
_PYTHON311 = """#!/bin/bash
printf 'manifest=%s\\n' "$*" >> "${STUB_LOG}"
"""


def _run(tmp_path: Path, soft_limit: int):
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name, body in (("bcl-convert", _BCL_CONVERT), ("python3.11", _PYTHON311)):
        (stubs / name).write_text(body)
        (stubs / name).chmod(stat.S_IRWXU)
    inputs, outputs = tmp_path / "in", tmp_path / "out"
    inputs.mkdir()
    outputs.mkdir()
    (inputs / "params.json").write_text(
        json.dumps(
            {"inputs": {"samplesheet": str(tmp_path / "sheet.csv"), "bcl_input_dir": str(tmp_path)}}
        )
    )
    log = tmp_path / "stub.log"
    env = {
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "QIITA_INPUT_PATH": str(inputs),
        "QIITA_OUTPUT_PATH": str(outputs),
        "QIITA_CPUS": "2",
        "STUB_LOG": str(log),
    }
    _soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    def lower_soft_limit() -> None:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft_limit, hard))

    result = subprocess.run(
        ["bash", str(_ENTRYPOINT)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        preexec_fn=lower_soft_limit,
    )
    lines = log.read_text().splitlines() if log.exists() else []
    return result, dict(ln.split("=", 1) for ln in lines), hard


def _hard_limit_above(soft: int) -> int:
    _soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard <= soft:
        pytest.skip(f"hard open-file limit {hard} leaves nothing to raise from {soft}")
    return hard


def test_bcl_convert_starts_with_the_soft_limit_raised_to_the_hard_limit(tmp_path):
    _hard_limit_above(256)
    result, log, hard = _run(tmp_path, soft_limit=256)
    assert result.returncode == 0, result.stderr
    want = "unlimited" if hard == resource.RLIM_INFINITY else str(hard)
    assert log["soft"] == want


def test_bcl_convert_runs_in_strict_mode(tmp_path):
    result, log, _hard = _run(tmp_path, soft_limit=256)
    assert result.returncode == 0, result.stderr
    argv = log["argv"].split()
    assert argv[argv.index("--strict-mode") + 1] == "true"
