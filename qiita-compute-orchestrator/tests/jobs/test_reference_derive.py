"""Isolated unit tests for the two derive jobs.

Both turn a derived host reference's roster (every source member, marked kept or
excluded) into what the derived reference needs from the source's lake rows:
`reference_derive` stages its membership and taxonomy for register-files, and
`reference_derive_chunks` writes the kept features' sequence chunks for the index
builders. The data-plane streams are stubbed with local Parquets.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
import pytest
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
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE r (feature_idx BIGINT, excluded BOOLEAN)")
        if rows:
            conn.executemany("INSERT INTO r VALUES (?, ?)", rows)
        return _copy(conn, "SELECT * FROM r", path)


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
    @asynccontextmanager
    async def fake(conn, *, reference_idx, relation=default_relation, **kwargs):
        captured[key] = {"reference_idx": reference_idx, **kwargs}
        conn.execute(
            f"CREATE OR REPLACE VIEW {relation} AS SELECT * FROM read_parquet('{parquet}')"
        )
        try:
            yield relation
        finally:
            conn.execute(f"DROP VIEW IF EXISTS {relation}")

    return fake


def _inputs(module, tmp_path, roster):
    return module.Inputs(
        derivation_roster=_roster(tmp_path / "src" / "roster.parquet", roster),
        source_reference_idx=SOURCE,
        reference_idx=DERIVED,
        work_ticket_idx=42,
    )


@pytest.fixture
def stage(tmp_path, monkeypatch):
    """Run reference_derive; returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import reference_derive

    def _run(roster=_ROSTER, taxonomy=_TAXONOMY):
        captured: dict = {}
        monkeypatch.setattr(
            reference_derive,
            "open_reference_taxonomy_stream",
            _fake_stream(
                _taxonomy(tmp_path / "src" / "taxonomy.parquet", taxonomy),
                captured,
                "taxonomy",
                "reference_taxonomy",
            ),
        )
        inputs = _inputs(reference_derive, tmp_path, roster)
        out = asyncio.run(reference_derive.execute(inputs, tmp_path / "stage"))
        return out, captured

    return _run


@pytest.fixture
def copy_chunks(tmp_path, monkeypatch):
    """Run reference_derive_chunks; returns (outputs, captured stream args)."""
    from qiita_compute_orchestrator.jobs import reference_derive_chunks

    def _run(roster=_ROSTER, chunks=_CHUNKS):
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
        inputs = _inputs(reference_derive_chunks, tmp_path, roster)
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
            [*_TAXONOMY.items(), (1, _TAXONOMY[2])], "more than one taxonomy row", id="repeated"
        ),
    ],
)
def test_stage_refuses_taxonomy_that_disagrees_with_the_roster(stage, taxonomy, match):
    with pytest.raises(ValueError, match=match):
        stage(taxonomy=taxonomy)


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


@pytest.mark.parametrize("name", ["reference_derive", "reference_derive_chunks"])
def test_missing_roster_raises(tmp_path, name):
    import importlib

    module = importlib.import_module(f"qiita_compute_orchestrator.jobs.{name}")
    inputs = module.Inputs(
        derivation_roster=tmp_path / "absent.parquet",
        source_reference_idx=SOURCE,
        reference_idx=DERIVED,
        work_ticket_idx=42,
    )
    with pytest.raises(FileNotFoundError, match="derivation_roster"):
        asyncio.run(module.execute(inputs, tmp_path / "workspace"))
