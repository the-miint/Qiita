"""jobs.krepp_index_check against the small index from conftest: the tree it hands the
jest_nulls step, and its refusals. The reference's tree, which the job streams from the
data plane, is stubbed by a local table."""

from __future__ import annotations

import types
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from helpers import KREPP_JEST_LABELLED, KREPP_TREE_NEWICK, place_krepp_build

from qiita_compute_orchestrator.derived_store import krepp_build_relpath
from qiita_compute_orchestrator.jobs import krepp_index_check as job
from qiita_compute_orchestrator.krepp_build import (
    JEST_LABELLED_TREE,
    KreppBuildInvalid,
)
from qiita_compute_orchestrator.node_cache import all_files
from qiita_compute_orchestrator.publish import PARTIAL_SUFFIX

_JOB = "qiita_compute_orchestrator.jobs.krepp_index_check"


@pytest.fixture
def derived(krepp_built_index, tmp_path, monkeypatch):
    """PATH_DERIVED holding build `t1` of reference 18, and a hook to set the tree the
    data plane would stream for the reference (default: the build's own, numbered
    edge_id = node_index)."""
    root = tmp_path / "derived"
    folder = root / krepp_build_relpath(18, "t1")
    place_krepp_build(krepp_built_index, folder)
    monkeypatch.setattr(f"{_JOB}.get_settings", lambda: types.SimpleNamespace(path_derived=root))
    state = {
        "lake_sql": "SELECT * REPLACE (node_index AS edge_id) FROM read_newick('{nwk}')",
    }
    nwk = tmp_path / "lake.nwk"
    nwk.write_text(KREPP_TREE_NEWICK)

    @asynccontextmanager
    async def _stream(conn, *, reference_idx, relation="reference_phylogeny"):
        assert reference_idx == 18
        conn.execute(
            f"CREATE OR REPLACE TEMP VIEW {relation} AS {state['lake_sql'].format(nwk=nwk)}"
        )
        yield relation

    monkeypatch.setattr(f"{_JOB}.open_reference_phylogeny_stream", _stream)
    return types.SimpleNamespace(folder=folder, state=state)


async def _run(tmp_path: Path, build_label: str = "t1", **context) -> Path:
    out = await job.execute(
        job.Inputs(reference_idx=18, work_ticket_idx=1, build_label=build_label, **context),
        tmp_path,
    )
    return out["jest_tree"]


async def test_hands_on_the_jest_tree_of_a_build_whose_tree_is_the_references(derived, tmp_path):
    tree = await _run(tmp_path)
    assert tree.read_text() == KREPP_JEST_LABELLED
    assert tree.parent == tmp_path
    assert not (derived.folder / "SHA256SUMS").exists()


async def test_refuses_a_build_without_the_jest_tree(derived, tmp_path):
    (derived.folder / JEST_LABELLED_TREE).unlink()
    with pytest.raises(KreppBuildInvalid, match="labelled.nwk is missing"):
        await _run(tmp_path)


async def test_refuses_a_tree_numbered_another_way(derived, tmp_path):
    derived.state["lake_sql"] = (
        "SELECT * REPLACE (node_index + 100 AS edge_id) FROM read_newick('{nwk}')"
    )
    with pytest.raises(KreppBuildInvalid, match="is not reference 18's tree") as exc:
        await _run(tmp_path)
    assert exc.value.check == "tree"


async def test_accepts_a_build_whose_lengths_are_an_ulp_from_the_references(derived, tmp_path):
    # See BRANCH_LENGTH_RELATIVE_TOLERANCE.
    derived.state["lake_sql"] = (
        "SELECT * REPLACE (node_index AS edge_id, nextafter(branch_length, 2.0) AS branch_length)"
        " FROM read_newick('{nwk}')"
    )
    await _run(tmp_path)


async def test_refuses_a_tree_whose_lengths_differ(derived, tmp_path):
    derived.state["lake_sql"] = (
        "SELECT * REPLACE (node_index AS edge_id, branch_length * (1 + 1e-8) AS branch_length)"
        " FROM read_newick('{nwk}')"
    )
    with pytest.raises(KreppBuildInvalid, match="is not reference 18's tree"):
        await _run(tmp_path)


async def test_refuses_a_reference_tree_without_edge_numbers(derived, tmp_path):
    derived.state["lake_sql"] = (
        "SELECT * REPLACE (NULL::BIGINT AS edge_id) FROM read_newick('{nwk}')"
    )
    with pytest.raises(KreppBuildInvalid, match="mint-edge-id"):
        await _run(tmp_path)


async def test_refuses_a_jest_tree_with_other_edges(derived, tmp_path):
    (derived.folder / JEST_LABELLED_TREE).write_text(KREPP_JEST_LABELLED.replace("{6}", "{9}"))
    with pytest.raises(KreppBuildInvalid, match="JEST's labeled tree"):
        await _run(tmp_path)


async def test_makes_a_build_from_another_and_checks_it(derived, tmp_path):
    """The new folder's index files are the source's own (hard links), so the index is
    not stored twice, and its JEST tree is a copy; a retry finds them in place."""
    new = derived.folder.parent / "t2"
    for _ in range(2):
        tree = await _run(tmp_path, "t2", from_build_label="t1")
        assert tree.read_text() == KREPP_JEST_LABELLED
    names = all_files(derived.folder / "index")
    assert names and all_files(new / "index") == names
    for name in names:
        assert (new / "index" / name).samefile(derived.folder / "index" / name)
    assert not (new / JEST_LABELLED_TREE).samefile(derived.folder / JEST_LABELLED_TREE)
    assert (new / JEST_LABELLED_TREE).read_text() == KREPP_JEST_LABELLED


@pytest.mark.parametrize(
    ("edit", "match"),
    [
        (lambda new, _src: (new / "index" / "extra").write_text("x"), "index files t1 does not"),
        (
            lambda new, src: (new / "index" / sorted(all_files(src / "index"))[0]).write_text("x"),
            "is not t1's",
        ),
        (lambda new, _src: (new / JEST_LABELLED_TREE).write_text("(a,b);\n"), "differs from t1's"),
    ],
)
async def test_refuses_to_make_a_build_over_a_folder_holding_other_files(
    derived, tmp_path, edit, match
):
    new = derived.folder.parent / "t2"
    (new / "index").mkdir(parents=True)
    (new / "jest").mkdir()
    edit(new, derived.folder)
    with pytest.raises(KreppBuildInvalid, match=match) as exc:
        await _run(tmp_path, "t2", from_build_label="t1")
    assert exc.value.check == "from_build"


async def test_refuses_to_make_a_build_from_itself(derived, tmp_path):
    with pytest.raises(KreppBuildInvalid, match="the build it would be made from"):
        await _run(tmp_path, "t1", from_build_label="t1")


async def test_refuses_to_make_a_build_from_one_that_is_not_there(derived, tmp_path):
    with pytest.raises(KreppBuildInvalid, match="is not a directory"):
        await _run(tmp_path, "t2", from_build_label="t0")


async def test_refuses_to_make_a_build_from_one_without_a_jest_tree_before_linking(
    derived, tmp_path
):
    (derived.folder / JEST_LABELLED_TREE).unlink()
    with pytest.raises(KreppBuildInvalid, match="has no jest/labelled.nwk"):
        await _run(tmp_path, "t2", from_build_label="t1")
    assert not (derived.folder.parent / "t2").exists()


async def test_refuses_a_file_that_is_not_part_of_a_build_before_the_nulls(derived, tmp_path):
    (derived.folder / "jest" / "null.txt").write_text("0.1\n")
    with pytest.raises(KreppBuildInvalid, match="not part of a build"):
        await _run(tmp_path)


async def test_passes_the_nulls_and_a_null_copy_a_killed_sealing_step_left(derived, tmp_path):
    from helpers import write_jest_nulls

    write_jest_nulls(derived.folder)
    (derived.folder / "jest" / ("pre_null.json" + PARTIAL_SUFFIX)).write_text("{")
    assert (await _run(tmp_path)).read_text() == KREPP_JEST_LABELLED


@pytest.mark.parametrize("rel", ["jest/labelled.nwk.partial", "other.partial"])
async def test_refuses_a_partial_copy_that_is_not_a_nulls(derived, tmp_path, rel):
    (derived.folder / rel).write_text("x")
    with pytest.raises(KreppBuildInvalid, match="not part of a build"):
        await _run(tmp_path)


async def test_refuses_a_build_with_a_file_the_job_does_not_own(derived, tmp_path, monkeypatch):
    """chmod needs the owner, and sealing makes every file read-only."""
    monkeypatch.setattr(job.os, "geteuid", lambda: -7)
    with pytest.raises(KreppBuildInvalid, match="not owned by the job's account") as exc:
        await _run(tmp_path)
    assert exc.value.check == "owner"
