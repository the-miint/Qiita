"""jobs.krepp_index_register against the small index from conftest: it puts the
jest_nulls step's nulls into the build, seals it, and hands register-index its meta."""

from __future__ import annotations

import json
import types
from pathlib import Path

import pytest
from helpers import place_krepp_build, write_jest_nulls
from qiita_common.krepp import SHA256SUMS_SHA256_PARAM
from qiita_common.models import INDEX_TYPE_KREPP, ReferenceIndexState
from qiita_common.placement_constants import JEST_VERSION

from qiita_compute_orchestrator.derived_store import krepp_build_relpath
from qiita_compute_orchestrator.jobs import krepp_index_register as job
from qiita_compute_orchestrator.krepp_build import (
    JEST_PRE_NULL,
    JEST_VERSION_FILE,
    MANIFEST_JEST_NULL_TRIALS_KEY,
    MANIFEST_JEST_VERSION_KEY,
    KreppBuildInvalid,
)
from qiita_compute_orchestrator.miint import open_miint_conn
from qiita_compute_orchestrator.publish import PARTIAL_SUFFIX

_JOB = "qiita_compute_orchestrator.jobs.krepp_index_register"


@pytest.fixture
def derived(krepp_built_index, tmp_path, monkeypatch):
    """PATH_DERIVED holding build `t1` of reference 18 (index and JEST tree, no
    nulls), and `made`, the jest_nulls step's output directory."""
    root = tmp_path / "derived"
    folder = root / krepp_build_relpath(18, "t1")
    place_krepp_build(krepp_built_index, folder)
    made = tmp_path / "step" / "jest_nulls"
    made.mkdir(parents=True)
    write_jest_nulls(made, flat=True)
    monkeypatch.setattr(f"{_JOB}.get_settings", lambda: types.SimpleNamespace(path_derived=root))
    return types.SimpleNamespace(folder=folder, made=made)


async def _run(derived, tmp_path: Path) -> dict:
    ws = tmp_path / "ws"
    ws.mkdir(exist_ok=True)
    out = await job.execute(
        job.Inputs(reference_idx=18, work_ticket_idx=1, build_label="t1", jest_nulls=derived.made),
        ws,
    )
    return json.loads(out["krepp_index_meta"].read_text())


async def test_registers_the_build_with_the_nulls_made_for_it(derived, tmp_path):
    meta = await _run(derived, tmp_path)
    assert meta["index_type"] == INDEX_TYPE_KREPP
    assert meta["fs_path"] == "references/18/krepp/t1"
    assert meta["state"] == ReferenceIndexState.REGISTERED
    assert meta["params"]["m"] == 4
    assert meta["params"][MANIFEST_JEST_NULL_TRIALS_KEY] == 3
    assert meta["params"][MANIFEST_JEST_VERSION_KEY] == JEST_VERSION
    assert (
        json.loads((derived.folder / "manifest.json").read_text())[MANIFEST_JEST_VERSION_KEY]
        == JEST_VERSION
    )
    assert len(meta["params"][SHA256SUMS_SHA256_PARAM]) == 64
    assert (derived.folder / "SHA256SUMS").is_file()
    assert (derived.folder / JEST_PRE_NULL).read_bytes() == (
        derived.made / "pre_null.json"
    ).read_bytes()


async def test_a_retry_finds_the_same_nulls_in_the_folder(derived, tmp_path):
    first = await _run(derived, tmp_path)
    again = await _run(derived, tmp_path)
    assert again == first


async def test_refuses_a_null_in_the_folder_that_differs_from_the_one_made(derived, tmp_path):
    """A null put there by hand, or made for another tree: the step does not overwrite
    it."""
    (derived.folder / JEST_PRE_NULL).write_text("{}")
    with pytest.raises(KreppBuildInvalid, match="differs from the one this registration made"):
        await _run(derived, tmp_path)
    assert not (derived.folder / "SHA256SUMS").exists()


async def test_a_copy_cut_short_is_cleared_and_made_again(derived, tmp_path):
    """A partial copy left by a killed attempt is not a file of the build."""
    partial = derived.folder / (JEST_PRE_NULL + PARTIAL_SUFFIX)
    partial.write_text('{"format": "jest_pre')
    meta = await _run(derived, tmp_path)
    assert not partial.exists()
    assert meta["params"][MANIFEST_JEST_NULL_TRIALS_KEY] == 3


async def test_refuses_when_the_step_made_no_null(derived, tmp_path):
    (derived.made / "post_null.json").unlink()
    with pytest.raises(KreppBuildInvalid, match="wrote no post_null.json"):
        await _run(derived, tmp_path)


@pytest.mark.parametrize("text", [None, "", "0.4.13\n", "JEST 0.4.13\nJEST 0.4.14\n"])
async def test_refuses_a_jest_version_the_step_did_not_write_as_jest_does(derived, tmp_path, text):
    path = derived.made / JEST_VERSION_FILE
    if text is None:
        path.unlink()
    else:
        path.write_text(text)
    with pytest.raises(KreppBuildInvalid, match=JEST_VERSION_FILE):
        await _run(derived, tmp_path)
    assert not (derived.folder / "SHA256SUMS").exists()


async def test_records_the_builds_krepp_version(derived, tmp_path):
    """The fixture index was built by the staged miint, so the version recorded is the
    one that miint reports for the krepp it links."""
    meta = await _run(derived, tmp_path)
    with open_miint_conn() as conn:
        (linked,) = conn.execute(
            "SELECT version FROM miint_versions() WHERE library = 'krepp-version'"
        ).fetchone()
    assert meta["params"]["krepp_version"] == linked


def test_the_null_step_writes_the_names_this_step_reads():
    """jest_nulls.sh cannot import this package; a renamed null or output fails here
    rather than at a registration."""
    from qiita_compute_orchestrator.krepp_build import JEST_POST_NULL

    script = (
        Path(__file__).resolve().parents[3] / "workflows" / "assembly-placement" / "jest_nulls.sh"
    ).read_text()
    for name in (*(Path(rel).name for rel in (JEST_PRE_NULL, JEST_POST_NULL)), JEST_VERSION_FILE):
        assert f'"${{OUT}}/{name}"' in script
    assert "qiita_finish jest_nulls=jest_nulls" in script
    assert "jest_nulls" in job.Inputs.model_fields
