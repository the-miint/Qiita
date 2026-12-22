"""`key_split`: one Parquet file per key value, at a buffer bounded by a byte budget."""

from __future__ import annotations

import resource

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qiita_compute_orchestrator import key_split


def _reader(batches: list[dict]) -> pa.RecordBatchReader:
    schema = pa.schema([("k", pa.int64()), ("v", pa.string())])
    return pa.RecordBatchReader.from_batches(
        schema, [pa.RecordBatch.from_pydict(b, schema=schema) for b in batches]
    )


def test_each_keys_rows_go_to_its_own_file_in_stream_order(tmp_path):
    """Rows of a key from several batches land in its file in the order they came, and
    the count per key is returned. A one-byte buffer writes a row group per add."""
    reader = _reader(
        [
            {"k": [2, 1, 2], "v": ["a", "b", "c"]},
            {"k": [1, 2], "v": ["d", "e"]},
        ]
    )
    split = key_split.split_by_key(
        reader,
        "k",
        lambda k: tmp_path / f"{k}.parquet",
        max_keys=2,
        buffer_bytes=1,
        keep_key=True,
    )
    assert split == {1: (tmp_path / "1.parquet", 2), 2: (tmp_path / "2.parquet", 3)}
    assert pq.read_table(tmp_path / "1.parquet").to_pydict() == {"k": [1, 1], "v": ["b", "d"]}
    assert pq.read_table(tmp_path / "2.parquet").to_pydict() == {
        "k": [2, 2, 2],
        "v": ["a", "c", "e"],
    }
    assert pq.ParquetFile(tmp_path / "2.parquet").metadata.num_row_groups == 2


def test_each_key_buffers_its_share_of_the_budget(tmp_path):
    """A key's rows are written once they reach `buffer_bytes // max_keys`: with room
    for one and a half rows per key, three one-row batches of one key make a row group
    of two rows and one of one."""
    row = pa.table({"k": pa.array([1], pa.int64()), "v": ["a"]}).nbytes
    reader = _reader([{"k": [1], "v": ["a"]}, {"k": [1], "v": ["b"]}, {"k": [1], "v": ["c"]}])
    split = key_split.split_by_key(
        reader,
        "k",
        lambda k: tmp_path / f"{k}.parquet",
        max_keys=4,
        buffer_bytes=4 * (row * 3 // 2),
        keep_key=True,
    )
    meta = pq.ParquetFile(split[1][0]).metadata
    assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [2, 1]


def test_the_key_column_is_left_out_unless_kept(tmp_path):
    split = key_split.split_by_key(
        _reader([{"k": [5], "v": ["a"]}]),
        "k",
        lambda k: tmp_path / f"{k}.parquet",
        max_keys=1,
        buffer_bytes=1 << 20,
        keep_key=False,
    )
    assert pq.read_table(split[5][0]).to_pydict() == {"v": ["a"]}


def test_a_stream_with_no_rows_writes_no_file(tmp_path):
    split = key_split.split_by_key(
        _reader([]),
        "k",
        lambda k: tmp_path / f"{k}.parquet",
        max_keys=1,
        buffer_bytes=1,
        keep_key=True,
    )
    assert split == {}
    assert list(tmp_path.iterdir()) == []


def test_open_file_limit_is_raised_to_what_the_split_needs(monkeypatch):
    calls = []
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1024, 4096))
    monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: calls.append(limits))
    key_split.raise_open_file_limit(1000)
    assert calls == []
    key_split.raise_open_file_limit(1280)
    assert calls == [(1280, 4096)]
    with pytest.raises(RuntimeError, match="needs 5000 open files; the hard limit is 4096"):
        key_split.raise_open_file_limit(5000)


def test_a_value_beyond_max_keys_is_refused(tmp_path):
    with pytest.raises(ValueError, match="more than max_keys=2"):
        key_split.split_by_key(
            _reader([{"k": [1, 2, 3], "v": ["a", "b", "c"]}]),
            "k",
            lambda k: tmp_path / f"{k}.parquet",
            max_keys=2,
            buffer_bytes=1,
            keep_key=True,
        )


def test_max_keys_below_one_is_refused(tmp_path):
    with pytest.raises(ValueError, match="max_keys must be at least 1"):
        key_split.split_by_key(
            _reader([]),
            "k",
            lambda k: tmp_path / f"{k}.parquet",
            max_keys=0,
            buffer_bytes=1,
            keep_key=True,
        )


class _RecordingWriter(pq.ParquetWriter):
    closed: list[str] = []
    fail_close = False

    def close(self):
        super().close()
        type(self).closed.append(str(self.where))
        if type(self).fail_close:
            raise OSError(f"close failed: {self.where}")


@pytest.fixture
def recording_writer(monkeypatch):
    _RecordingWriter.closed = []
    _RecordingWriter.fail_close = False
    monkeypatch.setattr(key_split.pq, "ParquetWriter", _RecordingWriter)
    return _RecordingWriter


def test_a_failed_close_after_a_failed_split_keeps_the_splits_error(
    tmp_path, recording_writer, caplog
):
    """Both writers are closed, each failed close is logged, and the split's own error
    is the one raised."""
    recording_writer.fail_close = True
    with caplog.at_level("WARNING"), pytest.raises(ValueError, match="more than max_keys"):
        key_split.split_by_key(
            _reader([{"k": [1, 2, 3], "v": ["a", "b", "c"]}]),
            "k",
            lambda k: tmp_path / f"{k}.parquet",
            max_keys=2,
            buffer_bytes=1,
            keep_key=True,
        )
    assert len(recording_writer.closed) == 2
    assert caplog.text.count("could not close the split file") == 2


def test_a_failed_close_after_a_split_is_raised_once_all_are_closed(
    tmp_path, recording_writer, caplog
):
    """The first failed close is raised; the second is logged."""
    recording_writer.fail_close = True
    with caplog.at_level("WARNING"), pytest.raises(OSError, match="close failed"):
        key_split.split_by_key(
            _reader([{"k": [1, 2], "v": ["a", "b"]}]),
            "k",
            lambda k: tmp_path / f"{k}.parquet",
            max_keys=2,
            buffer_bytes=1,
            keep_key=True,
        )
    assert len(recording_writer.closed) == 2
    assert caplog.text.count("could not close the split file") == 1


def test_an_interrupt_during_the_split_closes_every_writer_and_propagates(
    tmp_path, recording_writer, monkeypatch
):
    """A `BaseException` that is not an `Exception` (a KeyboardInterrupt, or the
    CancelledError of a cancelled job) still closes every writer opened so far, and
    is the one raised."""
    adds = []

    def interrupting_add(self, data):
        adds.append(data.num_rows)
        if len(adds) == 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(key_split.RowGroupBuffer, "add", interrupting_add)
    try:
        key_split.split_by_key(
            _reader([{"k": [1, 2], "v": ["a", "b"]}]),
            "k",
            lambda k: tmp_path / f"{k}.parquet",
            max_keys=2,
            buffer_bytes=1,
            keep_key=True,
        )
    except KeyboardInterrupt:
        # Counted while the traceback still holds the split's frame, so a writer the
        # split left open is not yet closed by its finalizer.
        closed_when_raised = len(recording_writer.closed)
    else:
        pytest.fail("the interrupt was not raised")
    assert closed_when_raised == 2
