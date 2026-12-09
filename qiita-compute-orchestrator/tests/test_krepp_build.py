"""krepp_build: the inventory and the sealing registration does, against a small
index the staged miint builds. The sealed-folder checks themselves are in
test_node_cache.

The index is built once per session in a subprocess with a timeout:
`krepp_index_create` can hang (duckdb-miint#318), and a hang must fail the session's
fixture rather than the whole run. Building it also pins the two things Qiita reads
of what krepp writes — `metadata-*.txt` texts carrying RECORDED_METADATA_KEYS and
`tree-*` files — because `inventory_index` succeeding on it is that check.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import pytest
from helpers import write_jest_nulls

from qiita_compute_orchestrator.krepp_build import (
    JEST_LABELLED_TREE,
    JEST_POST_NULL,
    JEST_PRE_NULL,
    MANIFEST_JEST_NULL_TRIALS_KEY,
    RECORDED_METADATA_KEYS,
    KreppBuildInvalid,
    inventory_index,
    write_build_files,
)
from qiita_compute_orchestrator.node_cache import (
    MANIFEST,
    SHA256SUMS,
    SealedFolderInvalid,
    verify_sealed,
)


@pytest.fixture
def build(krepp_built_index, tmp_path) -> Path:
    """A build folder: the index plus JEST's files, not yet registered."""
    folder = tmp_path / "w43_test"
    shutil.copytree(krepp_built_index, folder / "index")
    (folder / "jest").mkdir()
    (folder / JEST_LABELLED_TREE).write_text(
        "((g0:1{0},g1:1{1}):1{2},(g2:1{3},g3:1{4}):1{5}){6};\n"
    )
    write_jest_nulls(folder)
    return folder


def _register(folder: Path) -> tuple[str, dict]:
    return write_build_files(folder, reference_idx=18, build_label=folder.name, threads=2)


def test_inventory_reads_what_krepp_writes(krepp_built_index):
    inv = inventory_index(krepp_built_index)
    assert len(inv.files) == 14
    assert set(inv.settings) == set(RECORDED_METADATA_KEYS)
    assert (inv.settings["m"], inv.settings["frac"]) == ("4", "false")
    assert (inv.settings["k"], inv.settings["w"], inv.settings["h"]) == ("19", "25", "9")
    assert inv.settings["krepp version"].startswith("v")
    # krepp writes the backbone tree as Newick carrying the edge numbers it was given.
    assert "{6}" in (krepp_built_index / "tree-m4r0-no_frac").read_text()


def test_registration_is_deterministic(build):
    first, manifest = _register(build)
    again, _ = _register(build)
    assert first == again
    assert first == hashlib.sha256((build / SHA256SUMS).read_bytes()).hexdigest()
    listed = [line.split("  ", 1)[1] for line in (build / SHA256SUMS).read_text().splitlines()]
    assert SHA256SUMS not in listed and MANIFEST in listed
    assert manifest["build_label"] == build.name and manifest["settings"]["m"] == "4"
    assert manifest[MANIFEST_JEST_NULL_TRIALS_KEY] == 3
    assert verify_sealed(build, first) == manifest


def test_registration_refuses_a_folder_edited_since(build):
    _register(build)
    write_jest_nulls(build, trials=4)
    with pytest.raises(SealedFolderInvalid, match="changed since it was sealed"):
        _register(build)


@pytest.mark.parametrize(
    ("edit", "check"),
    [
        (lambda f: (f / "extra.txt").write_text("x"), "inventory"),
        (lambda f: (f / JEST_PRE_NULL).unlink(), "inventory"),
        (lambda f: (f / JEST_POST_NULL).unlink(), "inventory"),
        (lambda f: (f / "jest" / "null.txt").write_text("0.1\n"), "inventory"),
        (lambda f: (f / "index" / "extra").symlink_to(f / JEST_PRE_NULL), "link"),
        (lambda f: (f / "index" / "sub").symlink_to(f / "jest"), "link"),
    ],
)
def test_registration_refuses_a_folder_that_is_not_a_build(build, edit, check):
    edit(build)
    with pytest.raises(SealedFolderInvalid) as exc:
        _register(build)
    assert exc.value.check == check


def test_registration_refuses_partitions_that_disagree_on_a_recorded_setting(build):
    txt = build / "index" / "metadata-m4r1-no_frac.txt"
    txt.write_text(txt.read_text().replace("w: 25", "w: 31"))
    with pytest.raises(
        KreppBuildInvalid,
        match=r"disagree on 'w': '25' in \['metadata-m4r0-no_frac.txt'\]; '31' in \['metadata-m4r1",
    ):
        _register(build)


def test_registration_refuses_an_index_without_metadata_text(build):
    for txt in (build / "index").glob("metadata-*.txt"):
        txt.unlink()
    with pytest.raises(KreppBuildInvalid, match=r"holds no metadata-\*\.txt"):
        _register(build)


def test_registration_refuses_metadata_without_a_recorded_setting(build):
    txt = build / "index" / "metadata-m4r1-no_frac.txt"
    txt.write_text(
        "".join(ln for ln in txt.read_text().splitlines(True) if not ln.startswith("h: "))
    )
    with pytest.raises(KreppBuildInvalid, match=r"\['metadata-m4r1-no_frac.txt'\] lack 'h'"):
        _register(build)


def test_registration_refuses_differing_trees(build):
    tree = build / "index" / "tree-m4r1-no_frac"
    tree.write_text(tree.read_text().replace("{6}", "{9}"))
    with pytest.raises(KreppBuildInvalid) as exc:
        _register(build)
    assert exc.value.check == "tree"


def _edit_null(folder: Path, rel: str, **fields) -> None:
    null = json.loads((folder / rel).read_text())
    null.update(fields)
    (folder / rel).write_text(json.dumps(null))


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        (lambda f: _edit_null(f, JEST_PRE_NULL, format="jest_postconsensus_null"), "has format"),
        (lambda f: _edit_null(f, JEST_POST_NULL, trials=4, scores=[0.1] * 4), "counts differ"),
        (lambda f: _edit_null(f, JEST_PRE_NULL, scores=[0.1]), "holds 1 scores for 3 trials"),
        (lambda f: _edit_null(f, JEST_POST_NULL, trials=True), "has trials True"),
        (lambda f: (f / JEST_PRE_NULL).write_text("1.0\n2.0\n"), "not readable JSON"),
    ],
)
def test_registration_refuses_nulls_jest_would_not_take(build, edit, message):
    """A 0.3 null.txt in place of a 0.4 null, nulls of different trial counts, or a
    null missing scores: JEST would refuse each at the first placement."""
    edit(build)
    with pytest.raises(KreppBuildInvalid, match=message) as exc:
        _register(build)
    assert exc.value.check == "jest_null"
