"""publish.published: a path holds a complete file or directory, or none."""

from __future__ import annotations

import pytest

from qiita_compute_orchestrator.publish import partial_path, published


def test_renames_each_partial_into_place(tmp_path):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    with published(a, b) as (pa, pb):
        pa.write_text("A")
        pb.write_text("B")
        assert not a.exists() and not b.exists()
    assert (a.read_text(), b.read_text()) == ("A", "B")
    assert not partial_path(a).exists() and not partial_path(b).exists()


def test_a_failed_write_leaves_neither_the_file_nor_its_partial(tmp_path):
    a = tmp_path / "a.parquet"
    with pytest.raises(RuntimeError), published(a) as (pa,):
        pa.write_text("half")
        raise RuntimeError("killed")
    assert not a.exists() and not partial_path(a).exists()


def test_a_partial_that_a_killed_run_left_is_removed_first(tmp_path):
    a = tmp_path / "a.parquet"
    partial_path(a).write_text("left by a killed run")
    with published(a) as (pa,):
        assert not pa.exists()
        pa.write_text("new")
    assert a.read_text() == "new"


@pytest.mark.parametrize("earlier", ["file", "directory"])
def test_a_directory_is_not_published_over_an_earlier_copy(tmp_path, earlier):
    a = tmp_path / "read.parquet"
    if earlier == "file":
        a.write_text("earlier")
    else:
        a.mkdir()
        (a / "part_00000.parquet").write_text("earlier")
    with pytest.raises(OSError), published(a) as (pa,):
        pa.mkdir()
        (pa / "part_00000.parquet").write_text("new")
    assert (a if earlier == "file" else a / "part_00000.parquet").read_text() == "earlier"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["read.parquet"]


def test_a_partial_directory_that_a_killed_run_left_is_removed_first(tmp_path):
    a = tmp_path / "read.parquet"
    (partial_path(a) / "part_00000.parquet").parent.mkdir()
    (partial_path(a) / "part_00000.parquet").write_text("left by a killed run")
    with pytest.raises(RuntimeError), published(a) as (pa,):
        assert not pa.exists()
        pa.mkdir()
        raise RuntimeError("killed")
    assert not a.exists() and not partial_path(a).exists()
