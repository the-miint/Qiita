"""real-miint smoke for golay_demux's demux half (`_run_demux`).

exercise the in-job Golay cloud, the revcomp, and the barcode→prep_sample
assignment on tiny synthetic FASTQ, using miint's read_fastx and
sequence_dna_reverse_complement. the ingest half is the shared
mint_or_reuse_sequence_range, already covered by test_ingest_reads.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

import qiita_compute_orchestrator.jobs.golay_demux as golay
from qiita_compute_orchestrator.jobs.golay_demux import (
    Inputs,
    _bits_to_dna,
    _find_undetermined,
    _golay_codeword,
    _MultiplexedReads,
    _prep_sample_file,
    _run_demux,
)
from qiita_compute_orchestrator.miint import duckdb_tmp_dir, open_miint_conn


def _write_fastq(path: Path, records: list[tuple[str, str]], *, gzip: bool = True) -> None:
    """Write `(read_id, sequence)` records at phred 40 through miint's FASTQ writer,
    in list order (the demux pairs I1 with R1/R2 by record order); gzipped unless
    `gzip=False`."""
    compression = ", COMPRESSION 'gzip'" if gzip else ""
    with open_miint_conn() as conn:
        conn.execute("CREATE TABLE r (ord INTEGER, read_id VARCHAR, sequence1 VARCHAR)")
        conn.executemany(
            "INSERT INTO r VALUES (?, ?, ?)", [(i, *rec) for i, rec in enumerate(records)]
        )
        conn.execute(
            "COPY (SELECT read_id, sequence1, "
            "repeat([40::UTINYINT], length(sequence1)) AS qual1 "
            f"FROM r ORDER BY ord) TO '{path}' (FORMAT FASTQ{compression})"
        )


def _rc(seq: str) -> str:
    """miint's hardened reverse-complement (not a hand-rolled map)."""
    with open_miint_conn() as conn:
        return conn.execute("SELECT sequence_dna_reverse_complement(?)", [seq]).fetchone()[0]


def _write_barcode_map(path: Path, roster: list[tuple[int, str, bool]]) -> None:
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "CREATE TEMP TABLE t (prep_sample_idx BIGINT, barcode VARCHAR, barcodes_are_rc BOOLEAN)"
        )
        conn.executemany("INSERT INTO t VALUES (?,?,?)", roster)
        conn.execute(f"COPY t TO '{path}' (FORMAT PARQUET)")


def _demux(
    tmp_path,
    bc_map,
    i1,
    r1,
    r2=None,
    *,
    threshold: float | None = 1.5,
    index_reads_are_rc: bool | None = None,
    named: bool = False,
):
    """(inputs, reads) for `_run_demux`. By default the inputs name a convert_dir, as a
    golay-demux ticket does; the reads are located from it in execute, so any dir stands
    in here. `named=True` names the read paths instead, as a golay-demux-fastq ticket
    does. `threshold=None` and `index_reads_are_rc=None` leave each at the job's default."""
    chosen: dict[str, object] = {} if threshold is None else {"golay_error_threshold": threshold}
    if index_reads_are_rc is not None:
        chosen["index_reads_are_rc"] = index_reads_are_rc
    if named:
        chosen.update(index_reads_path=i1, forward_reads_path=r1, reverse_reads_path=r2)
    else:
        chosen["convert_dir"] = tmp_path
    inputs = Inputs(
        barcode_map=bc_map,
        reads_staging_root=tmp_path / "staging",
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        work_ticket_idx=1,
        **chosen,
    )
    reads = _MultiplexedReads(index_reads_path=i1, forward_reads_path=r1, reverse_reads_path=r2)
    return inputs, reads


def test_run_demux_assigns_reads_by_golay_barcode(tmp_path):
    """Two valid Golay barcodes (codewords) → two samples. Each I1 read carries the
    RC of its sample's barcode (Illumina submits I1 RC to the prep), so after the
    demux RCs it back and joins the in-job cloud, its paired R1 read lands under the
    right prep_sample."""
    bc0 = _bits_to_dna(_golay_codeword(0))  # "CCCCCCCCCCCC"
    bc1 = _bits_to_dna(_golay_codeword(1))
    assert bc0 != bc1

    # I1 reads = RC(barcode): the demux RCs I1 back to the codeword before matching.
    i1 = tmp_path / "I1.fastq.gz"
    r1 = tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [("read0", _rc(bc0)), ("read1", _rc(bc1))])
    _write_fastq(r1, [("read0", "ACGTACGTACGTACGT"), ("read1", "TTTTGGGGCCCCAAAA")])

    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False), (12, bc1, False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)

    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT prep_sample_idx, sequence1 FROM read_parquet('{demuxed}/*.parquet') "
            "ORDER BY prep_sample_idx"
        ).fetchall()
    assert rows == [(11, "ACGTACGTACGTACGT"), (12, "TTTTGGGGCCCCAAAA")]


def test_run_demux_writes_each_prep_samples_reads_to_its_own_file(tmp_path, monkeypatch):
    """Each prep_sample's reads land in its own file with their lane-wide
    `sequence_index`, so its durable write reads only them, and `_run_demux` returns
    the count per prep_sample. The split shares its buffer among the roster's
    prep_samples."""
    real_split = golay.split_by_key
    max_keys: list[int] = []

    def recording_split(*args, **kwargs):
        max_keys.append(kwargs["max_keys"])
        return real_split(*args, **kwargs)

    monkeypatch.setattr(golay, "split_by_key", recording_split)
    bc0 = _bits_to_dna(_golay_codeword(0))
    bc1 = _bits_to_dna(_golay_codeword(1))
    i1, r1 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz"
    order = [("a", bc1), ("b", bc0), ("c", bc1), ("d", bc1)]
    _write_fastq(i1, [(name, _rc(bc)) for name, bc in order])
    _write_fastq(r1, [(name, "ACGTACGTACGTACGT") for name, _ in order])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False), (12, bc1, False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        counts = _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)

    assert counts == [(11, 1), (12, 3)]
    assert max_keys == [2]
    assert sorted(p.name for p in demuxed.iterdir()) == ["11.parquet", "12.parquet"]
    with duckdb.connect(":memory:") as conn:
        by_file = {
            idx: conn.execute(
                "SELECT prep_sample_idx, read_id, sequence_index FROM read_parquet(?) "
                "ORDER BY sequence_index",
                [str(_prep_sample_file(demuxed, idx))],
            ).fetchall()
            for idx in (11, 12)
        }
    assert by_file == {
        11: [(11, "b", 2)],
        12: [(12, "a", 1), (12, "c", 3), (12, "d", 4)],
    }


def test_run_demux_returns_no_counts_when_no_read_matched(tmp_path):
    """No read matches a barcode: no file is written and no prep_sample is counted
    (execute's StepNoData)."""
    bc0 = _bits_to_dna(_golay_codeword(0))
    i1, r1 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [("bad", "AAAAAAAAAAAA")])
    _write_fastq(r1, [("bad", "ACGTACGTACGTACGT")])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        assert _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2) == []
    assert list(demuxed.iterdir()) == []


def test_run_demux_reads_an_uncompressed_index_file(tmp_path):
    """A legacy Qiita barcode file can be plain FASTQ, not gzip; the demux reads it
    like a gzipped one."""
    bc0 = _bits_to_dna(_golay_codeword(0))
    i1 = tmp_path / "barcodes.fastq"
    r1 = tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [("read0", _rc(bc0))], gzip=False)
    assert i1.read_bytes().startswith(b"@read0")  # plain text, not gzip
    _write_fastq(r1, [("read0", "ACGTACGTACGTACGT")])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)

    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT prep_sample_idx, sequence1 FROM read_parquet('{demuxed}/*.parquet')"
        ).fetchall()
    assert rows == [(11, "ACGTACGTACGTACGT")]


def test_run_demux_drops_unmatched_index(tmp_path):
    """An I1 read that decodes to no prep barcode (too many errors) is dropped —
    non-matching reads simply don't appear in the demuxed output."""
    bc0 = _bits_to_dna(_golay_codeword(0))
    i1 = tmp_path / "I1.fastq.gz"
    r1 = tmp_path / "R1.fastq.gz"
    # A garbage index (all A → far from the all-C codeword) matches nothing.
    _write_fastq(i1, [("read0", _rc(bc0)), ("bad", "AAAAAAAAAAAA")])
    _write_fastq(r1, [("read0", "ACGTACGTACGTACGT"), ("bad", "GGGGGGGGGGGGGGGG")])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)

    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT prep_sample_idx FROM read_parquet('{demuxed}/*.parquet')"
        ).fetchall()
    assert rows == [(11,)]


def _flip(word: int, bits: list[int]) -> int:
    """`word` with each bit in `bits` flipped."""
    for bit in bits:
        word ^= 1 << bit
    return word


@pytest.mark.parametrize(
    ("threshold", "expected"),
    [
        # 0-3 bit-errors from A go to A; 4 from A (and 4 from B) drop; 5 from A is
        # 3 from B, so it goes to B; 4 from A away from B drops.
        (None, {"a0": 11, "a1": 11, "a2": 11, "a3": 11, "b3": 12}),
        (1.5, {"a0": 11, "a1": 11}),
    ],
    ids=["default", "1.5"],
)
def test_run_demux_assigns_within_the_threshold_in_bit_errors(tmp_path, threshold, expected):
    """Roster barcodes A and B are codewords 8 bits apart, the code's minimum distance.
    Index reads carry A with k of the bits where A and B differ flipped, so each is k
    bit-errors from A and 8 - k from B, plus one read 4 bit-errors from A on bits
    where A and B agree. The filter assigns a read to the roster barcode it is fewer
    bit-errors than the threshold from, and drops it otherwise."""
    a = _golay_codeword(0)
    b = next(_golay_codeword(m) for m in range(1, 4096) if bin(_golay_codeword(m)).count("1") == 8)
    differ = [bit for bit in range(24) if (a ^ b) >> bit & 1]
    agree = [bit for bit in range(24) if not (a ^ b) >> bit & 1]
    index = {f"a{k}": _flip(a, differ[:k]) for k in range(5)}
    index["b3"] = _flip(a, differ[:5])  # 5 from A, 3 from B
    index["a4_off_b"] = _flip(a, agree[:4])  # 4 from A, 12 from B

    i1, r1 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [(name, _rc(_bits_to_dna(word))) for name, word in index.items()])
    _write_fastq(r1, [(name, "ACGTACGTACGTACGT") for name in index])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, _bits_to_dna(a), False), (12, _bits_to_dna(b), False)])

    inputs, reads = _demux(tmp_path, bc_map, i1, r1, threshold=threshold)
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)
    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT read_id, prep_sample_idx FROM read_parquet('{demuxed}/*.parquet')"
        ).fetchall()
    assert dict(rows) == expected


def test_run_demux_raises_on_barcode_that_is_not_a_codeword(tmp_path):
    """A barcode decoding to no codeword fails loud, not silent-drop. Here a real
    codeword flagged barcodes_are_rc, whose RC is (almost always) not a codeword."""
    bc1 = _bits_to_dna(_golay_codeword(1))
    i1, r1 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [("r", _rc(bc1))])
    _write_fastq(r1, [("r", "ACGTACGTACGTACGT")])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc1, True)])  # wrong rc flag
    with (
        duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp,
        pytest.raises(ValueError, match="no Golay codeword"),
    ):
        inputs, reads = _demux(tmp_path, bc_map, i1, r1)
        _run_demux(inputs, reads, tmp_path / "_demuxed", duckdb_tmp, memory_gb=2)


_WORDS = [_bits_to_dna(_golay_codeword(m)) for m in (1, 2, 3, 4)]


# One base substitution, 1 or 2 Golay bit-errors (see the cloud's comment in the job).
_SUBSTITUTE = {"A": "C", "C": "A", "G": "T", "T": "G"}


def _orientation_reads(tmp_path, *, n_rc: int, n_codeword: int, n_rc_errored: int = 0):
    """(barcode_map, I1, R1) for prep_samples 11..14 (`_WORDS`), with `n_rc` index reads
    that are a barcode's reverse complement, `n_rc_errored` that are one with its last
    base substituted, and `n_codeword` that are a barcode as written, cycling through
    the four barcodes; the first index read is lower case."""
    assert all(w != _rc(w) for w in _WORDS)
    rc_words = [_rc(w) for w in _WORDS]
    errored = [w[:-1] + _SUBSTITUTE[w[-1]] for w in rc_words]
    index = (
        [rc_words[i % 4] for i in range(n_rc)]
        + [errored[i % 4] for i in range(n_rc_errored)]
        + [_WORDS[i % 4] for i in range(n_codeword)]
    )
    index[0] = index[0].lower()
    i1, r1 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz"
    _write_fastq(i1, [(f"read{i}", seq) for i, seq in enumerate(index)])
    _write_fastq(r1, [(f"read{i}", "ACGTACGTACGTACGT") for i in range(len(index))])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11 + i, w, False) for i, w in enumerate(_WORDS)])
    return bc_map, i1, r1


def _demux_orientation(tmp_path, bc_map, i1, r1, index_reads_are_rc):
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        inputs, reads = _demux(
            tmp_path, bc_map, i1, r1, threshold=None, index_reads_are_rc=index_reads_are_rc
        )
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)
    return demuxed


def test_run_demux_matches_index_reads_as_read_when_they_are_the_codeword(tmp_path):
    """A run whose I1 reads are the codeword itself, not its reverse complement:
    with `index_reads_are_rc=False` every read lands under its own prep_sample."""
    bc_map, i1, r1 = _orientation_reads(tmp_path, n_rc=0, n_codeword=120)
    demuxed = _demux_orientation(tmp_path, bc_map, i1, r1, False)
    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT read_id, prep_sample_idx FROM read_parquet('{demuxed}/*.parquet')"
        ).fetchall()
    assert dict(rows) == {f"read{i}": 11 + i % 4 for i in range(120)}


_DEFAULT_REFUSED = r"decode to a roster barcode when not reverse-complemented and"


@pytest.mark.parametrize(
    ("n_rc", "n_rc_errored", "n_codeword", "index_reads_are_rc", "refusal"),
    [
        (
            0,
            0,
            120,
            None,
            r"120 decode to a roster barcode when not reverse-complemented and 0 as"
            r" .*; resubmit with --index-reads-not-rc \(index_reads_are_rc false\)$",
        ),
        (
            120,
            0,
            0,
            False,
            r"120 decode to a roster barcode when reverse-complemented and 0 as"
            r" .*; resubmit without --index-reads-not-rc \(index_reads_are_rc true\)$",
        ),
        (0, 0, 100, None, rf"100 {_DEFAULT_REFUSED} 0 as"),
        (0, 0, 99, None, None),
        (200, 0, 150, None, None),
        (50, 0, 150, None, rf"150 {_DEFAULT_REFUSED} 50 as"),
        (100, 0, 101, None, rf"101 {_DEFAULT_REFUSED} 100 as"),
        (120, 0, 120, None, None),
        (0, 150, 120, None, None),
    ],
    ids=[
        "codeword-reads-at-default",
        "rc-reads-matched-as-read",
        "at-the-floor",
        "below-the-floor",
        "more-in-chosen",
        "more-in-opposite",
        "one-more-in-opposite",
        "tie",
        "chosen-reads-with-correctable-errors",
    ],
)
def test_run_demux_refuses_index_reads_in_the_other_orientation(
    tmp_path, n_rc, n_rc_errored, n_codeword, index_reads_are_rc, refusal
):
    """The demux refuses when the orientation the ticket does not use has more reads
    that decode to a roster barcode and at least `_ORIENTATION_REFUSAL_MIN_MATCHES`, in
    both directions, naming the orientation and whether to resubmit with or without
    the flag; otherwise it runs. Reads in the chosen orientation that carry a
    correctable error count for it, as the assignment does."""
    assert golay._ORIENTATION_REFUSAL_MIN_MATCHES == 100
    bc_map, i1, r1 = _orientation_reads(
        tmp_path, n_rc=n_rc, n_codeword=n_codeword, n_rc_errored=n_rc_errored
    )
    if refusal is None:
        _demux_orientation(tmp_path, bc_map, i1, r1, index_reads_are_rc)
    else:
        with pytest.raises(ValueError, match=refusal):
            _demux_orientation(tmp_path, bc_map, i1, r1, index_reads_are_rc)


def test_run_demux_carries_r2(tmp_path):
    """R2 rides through as sequence2 when reverse_reads_path is set."""
    bc0 = _bits_to_dna(_golay_codeword(0))
    i1, r1, r2 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz", tmp_path / "R2.fastq.gz"
    _write_fastq(i1, [("read0", _rc(bc0))])
    _write_fastq(r1, [("read0", "ACGTACGTACGTACGT")])
    _write_fastq(r2, [("read0", "TTTTGGGGCCCCAAAA")])
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False)])
    demuxed = tmp_path / "_demuxed"
    with duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp:
        inputs, reads = _demux(tmp_path, bc_map, i1, r1, r2=r2)
        _run_demux(inputs, reads, demuxed, duckdb_tmp, memory_gb=2)
    with duckdb.connect(":memory:") as conn:
        rows = conn.execute(
            f"SELECT prep_sample_idx, sequence1, sequence2 FROM read_parquet('{demuxed}/*.parquet')"
        ).fetchall()
    assert rows == [(11, "ACGTACGTACGTACGT", "TTTTGGGGCCCCAAAA")]


# ---------------------------------------------------------------------------
# _find_undetermined — locate the bcl_convert Undetermined I1/R1/R2 in convert_dir
# ---------------------------------------------------------------------------


def _touch(convert_dir: Path, *names: str) -> None:
    convert_dir.mkdir(parents=True, exist_ok=True)
    for n in names:
        (convert_dir / n).write_bytes(b"")


def test_find_undetermined_locates_i1_r1_r2(tmp_path):
    _touch(
        tmp_path,
        "Undetermined_S0_L001_I1_001.fastq.gz",
        "Undetermined_S0_L001_R1_001.fastq.gz",
        "Undetermined_S0_L001_R2_001.fastq.gz",
        "Reports",  # ignored, not a fastq.gz
    )
    reads = _find_undetermined(tmp_path)
    assert reads.index_reads_path.name == "Undetermined_S0_L001_I1_001.fastq.gz"
    assert reads.forward_reads_path.name == "Undetermined_S0_L001_R1_001.fastq.gz"
    assert reads.reverse_reads_path.name == "Undetermined_S0_L001_R2_001.fastq.gz"


def test_find_undetermined_r2_optional(tmp_path):
    _touch(
        tmp_path,
        "Undetermined_S0_L001_I1_001.fastq.gz",
        "Undetermined_S0_L001_R1_001.fastq.gz",
    )
    reads = _find_undetermined(tmp_path)
    assert reads.reverse_reads_path is None


def test_find_undetermined_requires_i1(tmp_path):
    _touch(tmp_path, "Undetermined_S0_L001_R1_001.fastq.gz")
    with pytest.raises(ValueError, match="Undetermined I1"):
        _find_undetermined(tmp_path)


def test_find_undetermined_rejects_multiple_lanes(tmp_path):
    _touch(
        tmp_path,
        "Undetermined_S0_L001_I1_001.fastq.gz",
        "Undetermined_S0_L002_I1_001.fastq.gz",
        "Undetermined_S0_L001_R1_001.fastq.gz",
        "Undetermined_S0_L002_R1_001.fastq.gz",
    )
    with pytest.raises(ValueError, match="exactly one Undetermined I1"):
        _find_undetermined(tmp_path)


# ---------------------------------------------------------------------------
# a FASTQ miint refuses — BAD_INPUT only when the ticket named it
# ---------------------------------------------------------------------------


def _mismatched_mates(tmp_path, *, records: int = 1, mismatch_at: int = 0):
    """I1, R1 and R2 of `records` records, R2's read id at `mismatch_at` differing from
    R1's, which miint refuses."""
    bc0 = _bits_to_dna(_golay_codeword(0))
    i1, r1, r2 = tmp_path / "I1.fastq.gz", tmp_path / "R1.fastq.gz", tmp_path / "R2.fastq.gz"
    index_read = _rc(bc0)
    _write_fastq(i1, [(f"read{n}", index_read) for n in range(records)])
    _write_fastq(r1, [(f"read{n}", "ACGTACGTACGTACGT") for n in range(records)])
    _write_fastq(
        r2,
        [("other" if n == mismatch_at else f"read{n}", "TTTTGGGGCCCCAAAA") for n in range(records)],
    )
    bc_map = tmp_path / "barcode_map.parquet"
    _write_barcode_map(bc_map, [(11, bc0, False)])
    return bc_map, i1, r1, r2


@pytest.mark.parametrize(
    ("records", "mismatch_at"),
    [pytest.param(1, 0, id="first-record"), pytest.param(5000, 4000, id="record-4000-of-5000")],
)
def test_run_demux_refuses_named_reads_miint_cannot_read_as_bad_input(
    tmp_path, records, mismatch_at
):
    """Read paths the ticket named: miint's refusal becomes a ValueError (BAD_INPUT)
    naming the three files and carrying miint's message, wherever in the files it is."""
    bc_map, i1, r1, r2 = _mismatched_mates(tmp_path, records=records, mismatch_at=mismatch_at)
    inputs, reads = _demux(tmp_path, bc_map, i1, r1, r2=r2, named=True)
    with (
        duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp,
        pytest.raises(
            ValueError,
            match="could not read FASTQ .*I1.fastq.gz and .*R1.fastq.gz and .*R2.fastq.gz:"
            " Mismatched read IDs",
        ),
    ):
        _run_demux(inputs, reads, tmp_path / "_demuxed", duckdb_tmp, memory_gb=2)


def test_run_demux_leaves_a_refusal_of_bcl_convert_output_as_miint_raised_it(tmp_path):
    """Reads found in convert_dir are bcl_convert's output, not the submitter's input,
    so the same refusal propagates as miint raised it."""
    bc_map, i1, r1, r2 = _mismatched_mates(tmp_path)
    inputs, reads = _demux(tmp_path, bc_map, i1, r1, r2=r2)
    with (
        duckdb_tmp_dir(tmp_path / "ws") as duckdb_tmp,
        pytest.raises(duckdb.Error, match="Mismatched read IDs") as raised,
    ):
        _run_demux(inputs, reads, tmp_path / "_demuxed", duckdb_tmp, memory_gb=2)
    assert type(raised.value) is duckdb.Error
