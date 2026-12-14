"""Isolated unit tests for the derive jobs.

Each turns a derived host reference's roster (every source member, marked kept or
excluded, with mask intervals for a contig whose flag masks it) into what the
derived reference needs from the source's lake rows: `reference_mask` writes the
masked copies, `reference_derive` stages membership, taxonomy and the masked copies'
sequences for register-files, and `reference_derive_chunks` writes the kept and
masked chunks for the index builders. The data-plane streams are stubbed with local
Parquets.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from qiita_common.chunking import reassemble_chunks_expr
from qiita_common.duckdb_relation import registered
from qiita_common.taxonomy import RANK_COLUMNS, quote_rank

SOURCE = 4
DERIVED = 9

# Source members 1..4; 3 and 4 are the flagged (EBV) contigs.
_ROSTER = [(1, False), (2, False), (3, True), (4, True)]
_CHUNKS = [(1, 0, "ACGT"), (1, 1, "GGGG"), (2, 0, "TTTT"), (3, 0, "CCCC"), (4, 0, "AAAA")]
_HUMAN = ("Eukaryota", "Chordata", "Mammalia", "Primates", "Hominidae", "Homo")
# Distinct per feature (strain, taxon id), so a join that hands one feature another's
# lineage, or drops the taxon id, shows.
_TAXONOMY = {f: (*_HUMAN, "Homo sapiens", f"hap{f}", 9600 + f) for f in (1, 2, 3, 4)}


def _copy(conn, select: str, path: Path, params: list | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn.execute(f"COPY ({select}) TO '{path}' (FORMAT PARQUET)", params or [])
    return path


def _roster(path: Path, rows) -> Path:
    """The roster derive-host-membership writes. A row is `(feature_idx, excluded)`, or
    `(feature_idx, excluded, mask)` where `mask` is `(accession, oriented hash, length,
    [(start, stop), ...])`."""
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE TABLE r (feature_idx BIGINT, excluded BOOLEAN, accession VARCHAR,"
            " oriented_sequence_hash UUID, sequence_length_bp BIGINT,"
            " mask_intervals STRUCT(start_bp BIGINT, stop_bp BIGINT)[])"
        )
        for r in rows:
            accession, oriented, length, intervals = r[2] if len(r) > 2 else (None,) * 4
            conn.execute(
                "INSERT INTO r VALUES (?, ?, ?, ?, ?, ?)",
                [
                    r[0],
                    r[1],
                    accession,
                    oriented,
                    length,
                    None
                    if intervals is None
                    else [{"start_bp": a, "stop_bp": b} for a, b in intervals],
                ],
            )
        return _copy(conn, "SELECT * FROM r", path)


def _masked_outputs(path: Path, masked: list[tuple[int, str, str, int, str]]) -> dict[str, Path]:
    """What reference_mask and mint-features hand the staging jobs, for masked copies
    `(source_feature_idx, read_id, sequence_hash, minted feature_idx, sequence)`."""
    path.mkdir(parents=True, exist_ok=True)
    (path / "masked_sequence_chunks").mkdir()
    with duckdb.connect() as conn:
        conn.execute(
            "CREATE TABLE m (source_feature_idx BIGINT, read_id VARCHAR, sequence_hash UUID,"
            " feature_idx BIGINT, sequence VARCHAR)"
        )
        if masked:
            conn.executemany("INSERT INTO m VALUES (?, ?, ?, ?, ?)", masked)
        return {
            "manifest": _copy(
                conn,
                "SELECT read_id, sequence_hash, length(sequence)::BIGINT AS sequence_length_bp,"
                " source_feature_idx FROM m",
                path / "manifest.parquet",
            ),
            "feature_map": _copy(
                conn, "SELECT sequence_hash, feature_idx FROM m", path / "feature_map.parquet"
            ),
            "masked_sequence_chunks": _copy(
                conn,
                "SELECT sequence_hash, 0 AS chunk_index, sequence AS chunk_data FROM m",
                path / "masked_sequence_chunks" / "part_00000.parquet",
            ).parent,
        }


def _chunks(path: Path, rows) -> Path:
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE c (feature_idx BIGINT, chunk_index INTEGER, chunk_data VARCHAR)")
        if rows:
            conn.executemany("INSERT INTO c VALUES (?, ?, ?)", rows)
        return _copy(conn, "SELECT * FROM c", path)


def _taxonomy(path: Path, rows: dict | list) -> Path:
    """The `reference_taxonomy_visible` shape the source streams; `rows` maps a feature
    to its lineage, or is a list of `(feature, lineage)` pairs to repeat a feature."""
    pairs = rows.items() if isinstance(rows, dict) else rows
    ranks = ", ".join(f"{quote_rank(c)} VARCHAR" for c in RANK_COLUMNS)
    with duckdb.connect() as conn:
        conn.execute(
            f"CREATE TABLE t (reference_idx BIGINT, feature_idx BIGINT, {ranks},"
            " ncbi_taxon_id BIGINT)"
        )
        if rows:
            conn.executemany(
                f"INSERT INTO t VALUES (?, ?, {', '.join('?' * len(RANK_COLUMNS))}, ?)",
                [(SOURCE, f, *r) for f, r in pairs],
            )
        return _copy(conn, "SELECT * FROM t", path)


def _fake_stream(parquet: Path, captured: dict, key: str, default_relation: str):
    """A stream opener that registers the Parquet as an Arrow reader, through the seam
    the real opener uses, so a connection the job leaves with a part-read result is
    refused here as it is against the data plane."""

    @asynccontextmanager
    async def fake(conn, *, reference_idx, relation=default_relation, **kwargs):
        captured[key] = {"reference_idx": reference_idx, **kwargs}
        with registered(conn, relation, pq.read_table(str(parquet)).to_reader()):
            yield relation

    return fake


def _inputs(module, tmp_path, roster, masked=()):
    """`module.Inputs` for `roster`, with the masked copies `masked` (see
    `_masked_outputs`); fields the module does not take are dropped."""
    fields = {
        "derivation_roster": _roster(tmp_path / "src" / "roster.parquet", roster),
        "source_reference_idx": SOURCE,
        "reference_idx": DERIVED,
        **_masked_outputs(tmp_path / "src" / "masked", list(masked)),
    }
    return module.Inputs(**{k: v for k, v in fields.items() if k in module.Inputs.model_fields})


@pytest.fixture
def stage(tmp_path, monkeypatch):
    """Run reference_derive; returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import _derived_taxonomy, reference_derive

    def _run(roster=_ROSTER, taxonomy=_TAXONOMY, masked=()):
        captured: dict = {}
        monkeypatch.setattr(
            _derived_taxonomy,
            "open_reference_taxonomy_stream",
            _fake_stream(
                _taxonomy(tmp_path / "src" / "taxonomy.parquet", taxonomy),
                captured,
                "taxonomy",
                "reference_taxonomy",
            ),
        )
        inputs = _inputs(reference_derive, tmp_path, roster, masked)
        out = asyncio.run(reference_derive.execute(inputs, tmp_path / "stage"))
        return out, captured

    return _run


@pytest.fixture
def copy_chunks(tmp_path, monkeypatch):
    """Run reference_derive_chunks; returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import reference_derive_chunks

    def _run(roster=_ROSTER, chunks=_CHUNKS, masked=()):
        captured: dict = {}
        monkeypatch.setattr(
            reference_derive_chunks,
            "open_reference_chunk_stream",
            _fake_stream(
                _chunks(tmp_path / "src" / "chunks.parquet", chunks),
                captured,
                "chunks",
                "reference_chunks",
            ),
        )
        inputs = _inputs(reference_derive_chunks, tmp_path, roster, masked)
        out = asyncio.run(reference_derive_chunks.execute(inputs, tmp_path / "chunks"))
        return out, captured

    return _run


def _rows(path: Path, select: str = "*") -> list[tuple]:
    with duckdb.connect() as conn:
        return conn.execute(f"SELECT {select} FROM read_parquet('{path}') ORDER BY ALL").fetchall()


def _columns(path: Path) -> list[tuple[str, str]]:
    with duckdb.connect() as conn:
        described = conn.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
    return [(r[0], r[1]) for r in described]


def test_stages_membership_and_taxonomy_of_the_kept_features(stage):
    out, captured = stage()

    staging = out["staging_dir"]
    assert sorted(p.name for p in staging.iterdir()) == [
        "reference_membership.parquet",
        "reference_taxonomy.parquet",
    ]
    assert _rows(staging / "reference_membership.parquet") == [(DERIVED, 1), (DERIVED, 2)]
    taxonomy = _rows(staging / "reference_taxonomy.parquet")
    assert taxonomy == [(DERIVED, f, *_TAXONOMY[f]) for f in (1, 2)]
    assert captured["taxonomy"] == {"reference_idx": SOURCE}


def test_stages_the_lake_columns(stage):
    out, _ = stage()
    staging = out["staging_dir"]
    assert _columns(staging / "reference_taxonomy.parquet") == [
        ("reference_idx", "BIGINT"),
        ("feature_idx", "BIGINT"),
        *((c, "VARCHAR") for c in RANK_COLUMNS),
        ("ncbi_taxon_id", "BIGINT"),
    ]
    assert _columns(staging / "reference_membership.parquet") == [
        ("reference_idx", "BIGINT"),
        ("feature_idx", "BIGINT"),
    ]


def test_a_kept_feature_hidden_from_taxonomy_is_unclassified(stage, caplog):
    """A globally excluded feature has no row in the visible taxonomy; the derived
    reference records it unclassified, as reference_load does a feature with no
    supplied lineage."""
    hidden = {f: r for f, r in _TAXONOMY.items() if f != 2}
    with caplog.at_level(logging.WARNING):
        out, _ = stage(taxonomy=hidden)
    taxonomy = _rows(out["staging_dir"] / "reference_taxonomy.parquet")
    assert taxonomy[1][:2] == (DERIVED, 2)
    assert set(taxonomy[1][2:]) == {None}
    assert "unclassified" in caplog.text


def test_copies_the_kept_chunks_from_the_whole_source(copy_chunks):
    out, captured = copy_chunks()

    assert _rows(out["reference_sequence_chunks"], "feature_idx, chunk_index, chunk_data") == [
        (1, 0, "ACGT"),
        (1, 1, "GGGG"),
        (2, 0, "TTTT"),
    ]
    assert captured["chunks"] == {"reference_idx": SOURCE, "feature_idx": None}


def test_chunk_copy_duckdb_takes_the_whole_allocation(copy_chunks, monkeypatch):
    """Under SLURM the chunk copy's DuckDB limit is the allocation less the pool's
    headroom, however large the allocation: no cap holds it below what an OOM retry
    grants."""
    from qiita_compute_orchestrator import miint
    from qiita_compute_orchestrator.jobs import reference_derive_chunks

    applied = {}
    real = reference_derive_chunks.apply_duckdb_settings

    def _capture(conn, tmp, *, memory_gb, threads, **kwargs):
        applied["memory_gb"] = memory_gb
        return real(conn, tmp, memory_gb=min(memory_gb, 2), threads=threads, **kwargs)

    monkeypatch.setattr(miint, "slurm_alloc_gb", lambda: 128)
    monkeypatch.setattr(reference_derive_chunks, "apply_duckdb_settings", _capture)
    copy_chunks()
    threads = reference_derive_chunks._DUCKDB_THREADS
    assert applied["memory_gb"] == 128 - miint.duckdb_headroom_gb(threads)


def test_chunk_copy_reads_the_stream_while_it_is_held_on_the_probe_side(copy_chunks, monkeypatch):
    """The copy's SELECT is built inside `stream_on_probe_side`, and nothing else is."""
    from qiita_compute_orchestrator.jobs import reference_derive_chunks

    events: list[str] = []
    real_hold, real_select = (
        reference_derive_chunks.stream_on_probe_side,
        reference_derive_chunks.chunks_select,
    )

    @contextmanager
    def _hold(conn):
        events.append("hold")
        with real_hold(conn):
            yield
        events.append("release")

    def _select(stream):
        events.append("select")
        return real_select(stream)

    monkeypatch.setattr(reference_derive_chunks, "stream_on_probe_side", _hold)
    monkeypatch.setattr(reference_derive_chunks, "chunks_select", _select)
    copy_chunks()
    assert events == ["hold", "select", "release"]


_BAD_ROSTERS = [
    pytest.param([], "empty", id="empty"),
    pytest.param([(1, False), (2, False)], "excludes nothing", id="nothing-excluded"),
    pytest.param([(3, True), (4, True)], "keeps nothing", id="nothing-kept"),
    pytest.param([(1, False), (1, True), (3, True)], "more than once", id="repeated"),
    pytest.param([(1, None), (3, True)], "NULL", id="null-excluded"),
    pytest.param([(None, False), (3, True)], "NULL", id="null-feature"),
]


@pytest.mark.parametrize(("roster", "match"), _BAD_ROSTERS)
@pytest.mark.parametrize("job", ["stage", "copy_chunks"])
def test_both_jobs_refuse_a_bad_roster(request, job, roster, match):
    with pytest.raises(ValueError, match=match):
        request.getfixturevalue(job)(roster=roster)


@pytest.mark.parametrize(
    ("taxonomy", "match"),
    [
        pytest.param({}, "no taxonomy", id="empty"),
        pytest.param({**_TAXONOMY, 99: _TAXONOMY[1]}, "not in the roster", id="stray"),
        pytest.param(
            [*_TAXONOMY.items(), (1, _TAXONOMY[2])], "more than one lineage", id="two-lineages"
        ),
    ],
)
def test_stage_refuses_taxonomy_that_disagrees_with_the_roster(stage, taxonomy, match):
    with pytest.raises(ValueError, match=match):
        stage(taxonomy=taxonomy)


def test_identical_repeated_taxonomy_rows_are_kept_once(stage, caplog):
    repeated = [*_TAXONOMY.items(), (1, _TAXONOMY[1]), (1, _TAXONOMY[1]), (2, _TAXONOMY[2])]
    with caplog.at_level(logging.WARNING):
        out, _ = stage(taxonomy=repeated)
    taxonomy = _rows(out["staging_dir"] / "reference_taxonomy.parquet")
    assert taxonomy == [(DERIVED, f, *_TAXONOMY[f]) for f in (1, 2)]
    assert "2 feature(s) have repeated taxonomy rows" in caplog.text


def test_taxonomy_without_repeats_warns_of_none(stage, caplog):
    with caplog.at_level(logging.WARNING):
        stage()
    assert "repeated taxonomy rows" not in caplog.text


def test_a_failed_stage_leaves_nothing_staged(stage, tmp_path):
    """register-files registers whatever staging holds, so a partial membership must
    not be left there."""
    with pytest.raises(ValueError):
        stage(taxonomy={})
    assert not list((tmp_path / "stage").rglob("*.parquet"))


def test_copy_refuses_a_kept_feature_with_no_chunks(copy_chunks, tmp_path):
    with pytest.raises(ValueError, match="no sequence chunks"):
        copy_chunks(chunks=[c for c in _CHUNKS if c[0] != 2])
    assert not list((tmp_path / "chunks").rglob("*.parquet"))


@pytest.mark.parametrize("name", ["reference_derive", "reference_derive_chunks", "reference_mask"])
def test_missing_roster_raises(tmp_path, name):
    import importlib

    module = importlib.import_module(f"qiita_compute_orchestrator.jobs.{name}")
    inputs = _inputs(module, tmp_path, _ROSTER).model_copy(
        update={"derivation_roster": tmp_path / "absent.parquet"}
    )
    with pytest.raises(FileNotFoundError, match="derivation_roster"):
        asyncio.run(module.execute(inputs, tmp_path / "workspace"))


# ---------------------------------------------------------------------------
# Masked contigs
# ---------------------------------------------------------------------------

# Feature 3 is a 40 bp contig whose bases 10..20 are virus; it is masked rather than
# left out. 4 is left out whole.
_CONTIG = "ACGTACGTAC" + "GGGGGGGGGG" + "TTGACCATGA" + "CATTAGCCAT"
_MASKED = "ACGTACGTAC" + "N" * 10 + "TTGACCATGA" + "CATTAGCCAT"


def _miint(sql: str, sequence: str) -> str:
    from qiita_compute_orchestrator.miint import open_miint_conn

    with open_miint_conn() as conn:
        return conn.execute(f"SELECT ({sql})::VARCHAR FROM (SELECT ? AS s)", [sequence]).fetchone()[
            0
        ]


def _revcomp(sequence: str) -> str:
    return _miint("sequence_dna_reverse_complement(s)", sequence)


def _oriented_hash(sequence: str) -> str:
    """What the CLI records for `sequence` as the curator's FASTA holds it."""
    from qiita_common.chunking import oriented_sequence_hash_expr

    return _miint(oriented_sequence_hash_expr("s"), sequence)


def _masked_roster(oriented: str = _CONTIG, length: int = len(_CONTIG), intervals=((10, 20),)):
    return [
        (1, False),
        (2, False),
        (3, True, ("HG#2#c3", _oriented_hash(oriented), length, list(intervals))),
        (4, True),
    ]


@pytest.fixture
def mask(tmp_path, monkeypatch):
    """Run reference_mask against source chunks holding `_CONTIG` as feature 3;
    returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import reference_mask

    def _run(roster, stored: str = _CONTIG):
        captured: dict = {}
        # Split across two chunks, so the job reassembles before it masks.
        chunks = [(3, 0, stored[:15]), (3, 1, stored[15:]), (1, 0, "ACGT")]
        monkeypatch.setattr(
            reference_mask,
            "open_reference_chunk_stream",
            _fake_stream(
                _chunks(tmp_path / "src" / "chunks.parquet", chunks),
                captured,
                "chunks",
                "reference_chunks",
            ),
        )
        inputs = _inputs(reference_mask, tmp_path, roster)
        out = asyncio.run(reference_mask.execute(inputs, tmp_path / "mask"))
        return out, captured

    return _run


def _masked_sequence(out) -> tuple[list[tuple], str]:
    """The manifest rows and the masked copy's reassembled sequence."""
    with duckdb.connect() as conn:
        manifest = conn.execute(
            "SELECT read_id, sequence_hash::VARCHAR, sequence_length_bp, source_feature_idx"
            " FROM read_parquet(?)",
            [str(out["manifest"])],
        ).fetchall()
        (sequence,) = conn.execute(
            f"SELECT {reassemble_chunks_expr()} FROM read_parquet(?)",
            [str(out["masked_sequence_chunks"] / "part_*.parquet")],
        ).fetchone()
    return manifest, sequence


def _canonical_hash(sequence: str) -> str:
    """The hash a load mints `sequence` under (`qiita_common.chunking`)."""
    from qiita_common.chunking import canonical_sequence_hash_expr

    return _miint(canonical_sequence_hash_expr("s"), sequence)


def test_mask_writes_ns_over_the_intervals(mask):
    out, captured = mask(_masked_roster())
    manifest, sequence = _masked_sequence(out)
    assert sequence == _MASKED
    assert manifest == [("HG#2#c3", _canonical_hash(_MASKED), len(_CONTIG), 3)]
    assert captured["chunks"] == {"reference_idx": SOURCE, "feature_idx": [3]}


def test_mask_places_intervals_counted_on_the_other_strand(mask):
    """The curator's FASTA held the reverse complement of the stored bytes: the
    interval [20, 30) on it is [10, 20) on the stored strand, and the masked copy keeps
    the stored strand."""
    out, _ = mask(_masked_roster(oriented=_revcomp(_CONTIG), intervals=((20, 30),)))
    assert _masked_sequence(out)[1] == _MASKED


def test_mask_places_intervals_on_a_lower_case_contig_flagged_on_the_other_strand(mask):
    """Chunks stored before loads upper-cased them may be lower case. The curator's
    upper-case FASTA holds the other strand; [22, 28) on it is [12, 18) on the stored
    strand, across the chunk edge at 15. The copy is stored upper case, as a load
    stores, and minted under the hash of those bytes."""
    out, _ = mask(
        _masked_roster(oriented=_revcomp(_CONTIG), intervals=((22, 28),)),
        stored=_CONTIG.lower(),
    )
    expected = _CONTIG[:12] + "N" * 6 + _CONTIG[18:]
    manifest, sequence = _masked_sequence(out)
    assert sequence == expected
    assert manifest == [("HG#2#c3", _canonical_hash(expected), len(_CONTIG), 3)]


def test_mask_refuses_intervals_already_lower_case_n(mask):
    """A lower-case `n` is already masked: the copy would be the source member's own
    sequence, so the job refuses before anything is minted."""
    stored = _CONTIG[:10].lower() + "n" * 10 + _CONTIG[20:].lower()
    with pytest.raises(ValueError, match="changes nothing"):
        mask(_masked_roster(oriented=stored.upper()), stored=stored)


def test_mask_takes_several_intervals_in_one_pass(mask):
    out, _ = mask(_masked_roster(intervals=((0, 2), (10, 20), (39, 40))))
    assert _masked_sequence(out)[1] == "NN" + _MASKED[2:39] + "N"


def test_mask_reverses_the_order_of_several_intervals_on_the_other_strand(mask):
    """[0, 1), [20, 30) and [38, 40) on the reverse complement are [0, 2), [10, 20)
    and [39, 40) on the stored strand, in the opposite order, and touching intervals
    are two stretches."""
    out, _ = mask(
        _masked_roster(oriented=_revcomp(_CONTIG), intervals=((0, 1), (20, 25), (25, 30), (38, 40)))
    )
    assert _masked_sequence(out)[1] == "NN" + _MASKED[2:39] + "N"


@pytest.mark.parametrize(
    ("flagged", "stored", "match"),
    [
        pytest.param({"length": 41}, _CONTIG, "length", id="other-length"),
        pytest.param({"oriented": _CONTIG[::-1]}, _CONTIG, "neither strand", id="other-sequence"),
        pytest.param({"oriented": _MASKED}, _MASKED, "changes nothing", id="already-n"),
    ],
)
def test_mask_refuses_intervals_it_cannot_place(mask, flagged, stored, match):
    # The roster is built here, not in the parameters: hashing needs miint, which
    # the session fixture stages only after collection.
    with pytest.raises(ValueError, match=match):
        mask(_masked_roster(**flagged), stored=stored)


def test_mask_refuses_a_masked_contig_the_source_does_not_hold(mask):
    roster = [(1, False), (5, True, ("gone", _oriented_hash(_CONTIG), 40, [(10, 20)]))]
    with pytest.raises(ValueError, match="no sequence chunks"):
        mask(roster)


def test_mask_with_nothing_masked_writes_empty_outputs_without_streaming(mask):
    out, captured = mask(_ROSTER)
    manifest, sequence = _masked_sequence(out)
    assert (manifest, sequence) == ([], None)
    assert captured == {}


_MASKED_HASH = "00000000-0000-0000-0000-0000000000aa"
_MASKED_COPY = (3, "HG#2#c3", _MASKED_HASH, 77, _MASKED)


def test_stage_holds_the_masked_copy_in_place_of_its_contig(stage):
    out, _ = stage(roster=_masked_roster(), masked=[_MASKED_COPY])
    staging = out["staging_dir"]
    assert sorted(p.name for p in staging.iterdir()) == [
        "reference_membership.parquet",
        "reference_sequence_chunks",
        "reference_sequences.parquet",
        "reference_taxonomy.parquet",
    ]
    assert _rows(staging / "reference_membership.parquet") == [
        (DERIVED, 1),
        (DERIVED, 2),
        (DERIVED, 77),
    ]
    # The masked copy carries the lineage of the contig it was made from.
    taxonomy = _rows(staging / "reference_taxonomy.parquet")
    assert taxonomy[2] == (DERIVED, 77, *_TAXONOMY[3])
    assert _rows(
        staging / "reference_sequences.parquet",
        "feature_idx, sequence_hash::VARCHAR, sequence_length_bp",
    ) == [(77, _MASKED_HASH, len(_MASKED))]
    assert _rows(
        staging / "reference_sequence_chunks" / "part_*.parquet",
        "feature_idx, chunk_index, chunk_data",
    ) == [(77, 0, _MASKED)]


@pytest.mark.parametrize(
    ("masked", "match"),
    [
        pytest.param([], "do not match", id="copy-missing"),
        pytest.param(
            [_MASKED_COPY, (4, "x", "00000000-0000-0000-0000-0000000000bb", 78, "AC")],
            "do not match",
            id="stray-copy",
        ),
        pytest.param([(3, "HG#2#c3", _MASKED_HASH, 2, _MASKED)], "member of the", id="is-kept"),
        pytest.param([(3, "HG#2#c3", _MASKED_HASH, 4, _MASKED)], "member of the", id="is-left-out"),
    ],
)
def test_stage_refuses_masked_copies_that_disagree_with_the_roster(stage, masked, match):
    with pytest.raises(ValueError, match=match):
        stage(roster=_masked_roster(), masked=masked)


def test_copy_adds_the_masked_copies_chunks(copy_chunks):
    out, _ = copy_chunks(roster=_masked_roster(), masked=[_MASKED_COPY])
    assert _rows(out["reference_sequence_chunks"], "feature_idx, chunk_index, chunk_data") == [
        (1, 0, "ACGT"),
        (1, 1, "GGGG"),
        (2, 0, "TTTT"),
        (77, 0, _MASKED),
    ]


_H = "00000000-0000-0000-0000-0000000000ff"


@pytest.mark.parametrize(
    ("row", "match"),
    [
        pytest.param((3, False, ("c3", _H, 40, [(1, 2)])), "kept", id="kept"),
        pytest.param((3, True, ("c3", None, 40, [(1, 2)])), "orientation", id="no-orientation"),
        pytest.param((3, True, ("c3", _H, 40, [])), "intervals", id="no-intervals"),
        pytest.param((3, True, ("c3", _H, 40, [(1, 5), (4, 8)])), "overlap", id="overlap"),
        pytest.param((3, True, ("c3", _H, 40, [(30, 41)])), "leave", id="past-the-end"),
    ],
)
def test_roster_refuses_a_masked_row_the_mask_cannot_use(stage, row, match):
    """`_H` stands in for an orientation hash; the roster is refused before any
    sequence is compared with it."""
    with pytest.raises(ValueError, match=match):
        stage(roster=[(1, False), row, (4, True)])


def test_roster_whose_only_survivors_are_masked_keeps_them(copy_chunks):
    roster = [_masked_roster()[2], (4, True)]
    out, _ = copy_chunks(roster=roster, masked=[_MASKED_COPY])
    assert _rows(out["reference_sequence_chunks"], "feature_idx") == [(77,)]


# ---------------------------------------------------------------------------
# reference_subset_derive: a genome-subset derivation, nothing masked
# ---------------------------------------------------------------------------


@pytest.fixture
def stage_subset(tmp_path, monkeypatch):
    """Run reference_subset_derive; returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import _derived_taxonomy, reference_subset_derive

    def _run(roster=_ROSTER, taxonomy=_TAXONOMY):
        captured: dict = {}
        monkeypatch.setattr(
            _derived_taxonomy,
            "open_reference_taxonomy_stream",
            _fake_stream(
                _taxonomy(tmp_path / "src" / "taxonomy.parquet", taxonomy),
                captured,
                "taxonomy",
                "reference_taxonomy",
            ),
        )
        inputs = _inputs(reference_subset_derive, tmp_path, roster)
        out = asyncio.run(reference_subset_derive.execute(inputs, tmp_path / "stage"))
        return out, captured

    return _run


def test_a_subset_stages_membership_and_taxonomy_of_the_kept_features(stage_subset):
    out, captured = stage_subset()
    staging = out["staging_dir"]
    assert sorted(p.name for p in staging.iterdir()) == [
        "reference_membership.parquet",
        "reference_taxonomy.parquet",
    ]
    assert _rows(staging / "reference_membership.parquet") == [(DERIVED, 1), (DERIVED, 2)]
    taxonomy = _rows(staging / "reference_taxonomy.parquet")
    assert taxonomy == [(DERIVED, f, *_TAXONOMY[f]) for f in (1, 2)]
    assert captured["taxonomy"] == {"reference_idx": SOURCE}


def test_a_subset_of_a_source_with_no_taxonomy_stages_none(stage_subset):
    """A source loaded without taxonomy streams none; its subset gets none, where a
    host derivation (`test_stage_refuses_taxonomy_that_disagrees_with_the_roster`)
    refuses."""
    out, _ = stage_subset(taxonomy={})
    staging = out["staging_dir"]
    assert sorted(p.name for p in staging.iterdir()) == ["reference_membership.parquet"]
    assert _rows(staging / "reference_membership.parquet") == [(DERIVED, 1), (DERIVED, 2)]


@pytest.mark.parametrize(
    ("roster", "message"),
    [
        ([(1, True), (2, True)], "keeps nothing"),
        ([(1, False), (2, False)], "excludes nothing"),
        ([(1, False), (1, True)], "lists a feature more than once"),
    ],
)
def test_a_subset_roster_that_cannot_describe_a_derivation_is_refused(
    stage_subset, tmp_path, roster, message
):
    with pytest.raises(ValueError, match=message):
        stage_subset(roster=roster)
    assert not (tmp_path / "stage" / "staging").exists()
