"""Real-miint contract pins for `read_fastx`, on the build Qiita stages.

The first two pin the `sequence_index` it assigns, which `assembly_hash` composes
into its synthetic per-contig `read_id`. Two halves of the column's upstream
contract (https://the-miint.github.io/duckdb-miint/reading/) are what the id rests
on: dense 1..N over ONE file, restarting at 1 in the next file of a multi-path
scan; and the same record taking the same ordinal in a second scan of the same
bytes. Why the id needs each is in `assembly_hash`.

The third pins that one multi-path scan closes each file once it has read it,
which `stage_local_fasta` relies on when it hands its whole manifest to one call.
The reading page does not state it (duckdb-miint#378).

The last four pin the exception class of the input miint refuses, and of a file it cannot
open: a plain `duckdb.Error`, not one of its subclasses (out of memory, I/O). The reading
page does not state the class (duckdb-miint#604). `miint.fastq_refusal_is_bad_input`
turns exactly that class into BAD_INPUT and lets the subclasses propagate.

Runs against the team-mirror miint build staged by the session-autouse fixture in
tests/conftest.py (`open_miint_conn` is LOAD-only).
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import textwrap

import duckdb
import pytest
from helpers import INTERLEAVED_IDS_MIINT_REFUSES, fastq_text, write_fasta

from qiita_compute_orchestrator.miint import open_miint_conn

# `assembly_hash`'s scan: a list of paths, `include_filepath` on so each row carries
# the file its ordinal is relative to.
_SCAN = (
    "SELECT filepath, sequence_index, read_id"
    " FROM read_fastx(?, include_filepath:=true{opts})"
    " ORDER BY filepath, sequence_index"
)


def test_sequence_index_restarts_at_one_in_each_file(tmp_path):
    """Dense 1..N per file, 1-based, restarting in the next file of one scan.

    The two files hold different record counts, so a scan-global counter would put
    `b.fa` at 4..5 rather than 1..2.
    """
    a = str(
        write_fasta(tmp_path / "a.fa", [("a1", "ACGTACGT"), ("a2", "AAAACCCC"), ("a3", "TTTTGGGG")])
    )
    b = str(write_fasta(tmp_path / "b.fa", [("b1", "CCCCAAAA"), ("b2", "GGGGTTTT")]))

    with open_miint_conn() as conn:
        rows = conn.execute(_SCAN.format(opts=""), [[a, b]]).fetchall()

    assert rows == [(a, 1, "a1"), (a, 2, "a2"), (a, 3, "a3"), (b, 1, "b1"), (b, 2, "b2")]


def test_sequence_index_is_the_same_in_a_second_scan(tmp_path):
    """A second scan of the same files pairs every ordinal with the same record.

    The second scan reads under a 4 KB batch budget, below either file's size
    (~12 kB and ~6 kB of 2 kb records), so the two runs do not divide the files the
    same way.
    """
    a = str(write_fasta(tmp_path / "a.fa", [(f"a{i}", "ACGT" * 500 + "A" * i) for i in range(6)]))
    b = str(write_fasta(tmp_path / "b.fa", [(f"b{i}", "TGCA" * 500 + "T" * i) for i in range(3)]))
    paths = [a, b]

    with open_miint_conn() as conn:
        first = conn.execute(_SCAN.format(opts=""), [paths]).fetchall()
        second = conn.execute(_SCAN.format(opts=", max_batch_bytes:='4KB'"), [paths]).fetchall()

    assert first == [(a, i + 1, f"a{i}") for i in range(6)] + [
        (b, i + 1, f"b{i}") for i in range(3)
    ]
    assert second == first


# More paths than the scan's process may hold open at once. `read_fastx` reads one
# file per thread, so the threads are pinned well under the limit: a large host's
# default would hold that many files open on any build.
_DESCRIPTOR_LIMIT = 128
_MANY_PATHS = 300
_THREADS = 8


def test_a_scan_of_many_paths_closes_each_file_once_read(tmp_path):
    """One scan of more gzipped files than the process may open at once reads them all.

    A build that holds every listed file open until the call ends (duckdb-miint#260,
    fixed by duckdb-miint#261) fails this scan at the descriptor limit, so the child's
    exit status is what tells the builds apart. The scan runs in a child process so
    the lowered limit touches nothing else, and the child reports the limit it ran
    under, so nothing that raised it can pass the test.
    """
    paths = [
        str(write_fasta(tmp_path / f"g{i:04d}.fa.gz", [(f"g{i}", "ACGTACGT")]))
        for i in range(_MANY_PATHS)
    ]
    script = textwrap.dedent(
        f"""
        import json, resource, sys
        _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, ({_DESCRIPTOR_LIMIT}, hard))
        from qiita_compute_orchestrator.miint import open_miint_conn
        with open_miint_conn() as conn:
            conn.execute("SET threads = {_THREADS}")
            [(reads,)] = conn.execute(
                "SELECT count(*) FROM read_fastx(?)", [json.load(sys.stdin)]
            ).fetchall()
        print(json.dumps([reads, resource.getrlimit(resource.RLIMIT_NOFILE)[0]]))
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps(paths),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [_MANY_PATHS, _DESCRIPTOR_LIMIT]


@pytest.mark.parametrize(
    ("ids", "message"),
    [case[1:] for case in INTERLEAVED_IDS_MIINT_REFUSES],
    ids=[case[0] for case in INTERLEAVED_IDS_MIINT_REFUSES],
)
def test_an_interleaved_read_miint_refuses_raises_a_plain_duckdb_error(tmp_path, ids, message):
    """An id `interleaved_shuffled` cannot pair raises `duckdb.Error` itself."""
    path = tmp_path / "both.fastq"
    path.write_text(fastq_text(ids))

    with open_miint_conn() as conn, pytest.raises(duckdb.Error, match=message) as caught:
        conn.execute(
            "SELECT * FROM read_fastx(?, interleaved_shuffled:=true)", [str(path)]
        ).fetchall()
    assert type(caught.value) is duckdb.Error


def test_mismatched_mates_raise_a_plain_duckdb_error(tmp_path):
    """R1 and R2 files whose ids differ at the same record raise `duckdb.Error` itself."""
    r1 = tmp_path / "r1.fastq"
    r2 = tmp_path / "r2.fastq"
    r1.write_text(fastq_text(["x/1"]))
    r2.write_text(fastq_text(["y/2"]))

    with open_miint_conn() as conn, pytest.raises(duckdb.Error) as caught:
        conn.execute("SELECT * FROM read_fastx(?, sequence2:=?)", [str(r1), str(r2)]).fetchall()
    assert type(caught.value) is duckdb.Error


def _truncated_gzip(path):
    data = gzip.compress(fastq_text([f"r{n}" for n in range(2000)]).encode())
    path.write_bytes(data[: len(data) // 2])


@pytest.mark.parametrize(
    ("write", "message"),
    [
        pytest.param("@r1\nACGT\nIIII\n@r2\nGGGG\n+\nIIII\n", "no '\\+' line", id="no-plus-line"),
        pytest.param("@r1\nACGT\n+\nII\n", "does not match quality length", id="short-quality"),
        pytest.param(
            "@r1\nACGT\n+\nIIII\n@r2\nGG", "the input ends before", id="ends-inside-a-record"
        ),
        pytest.param(_truncated_gzip, "unexpected end of file", id="truncated-gzip"),
    ],
)
def test_a_malformed_fastq_raises_a_plain_duckdb_error(tmp_path, write, message):
    """Each of these FASTQ shapes, which miint cannot parse, raises `duckdb.Error` itself."""
    path = tmp_path / ("reads.fastq.gz" if callable(write) else "reads.fastq")
    if callable(write):
        write(path)
    else:
        path.write_text(write)

    with open_miint_conn() as conn, pytest.raises(duckdb.Error, match=message) as caught:
        conn.execute("SELECT * FROM read_fastx(?)", [str(path)]).fetchall()
    assert type(caught.value) is duckdb.Error


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through mode 000")
def test_an_unreadable_fastq_raises_a_plain_duckdb_error(tmp_path):
    """A FASTQ miint cannot open raises the same class as input it refuses, so a job
    checks readability before the read (golay_demux) or reads the file first
    (`is_empty_sequence_file`, in fastq_to_parquet)."""
    path = tmp_path / "reads.fastq"
    path.write_text(fastq_text(["r1"]))
    path.chmod(0)
    try:
        with (
            open_miint_conn() as conn,
            pytest.raises(duckdb.Error, match="Permission denied") as caught,
        ):
            conn.execute("SELECT * FROM read_fastx(?)", [str(path)]).fetchall()
    finally:
        path.chmod(0o600)
    assert type(caught.value) is duckdb.Error
