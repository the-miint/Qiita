"""contig_place and njoin_place against the conftest krepp index, with the run's
contigs staged in place of the lake stream and the build in place of the node cache."""

from __future__ import annotations

import errno
import json
import re
import shutil
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from helpers import krepp_genomes, write_jest_nulls
from qiita_common.assembly_constants import KIND_LCG, KIND_MAG, KIND_UNBINNED
from qiita_common.duckdb_miint import linked_library_version
from qiita_common.duckdb_relation import registered
from qiita_common.krepp import KREPP_LIBRARY
from qiita_common.placement_constants import (
    JEST_POST_ALPHA,
    JEST_PRE_ALPHA,
    JEST_VERSION,
    MEMBERSHIP_FINGERPRINT_SQL,
    NJOIN_GAP_BASES,
    PLACEMENT_TABLES,
)

from qiita_compute_orchestrator.jobs import _placement, contig_place, njoin_place, placement_load
from qiita_compute_orchestrator.jobs._assembly_subjects import MIN_RESIDUE_LENGTH_BP
from qiita_compute_orchestrator.krepp_build import (
    JEST_FILES,
    MANIFEST_JEST_NULL_TRIALS_KEY,
    MANIFEST_JEST_VERSION_KEY,
)
from qiita_compute_orchestrator.miint import open_miint_conn
from qiita_compute_orchestrator.node_cache import MANIFEST

# feature_idx -> (kind, genome_idx, sequence). 1-3 are pieces of g0 in one MAG, 4 a
# piece of g3 in the same MAG, 5 an LCG made of g2, 6 a short unbinned contig (not a
# subject), 7 a MAG contig of random sequence the index cannot place.
_G = krepp_genomes()
_CONTIGS = {
    1: (KIND_MAG, 900, _G["g0"][:6000]),
    2: (KIND_MAG, 900, _G["g0"][6000:12000]),
    3: (KIND_MAG, 900, _G["g0"][12000:18000]),
    4: (KIND_MAG, 900, _G["g3"][:6000]),
    5: (KIND_LCG, 901, _G["g2"]),
    6: (KIND_UNBINNED, 902, _G["g1"][:5000]),
    7: (KIND_MAG, 900, "ACGT" * 10),
}


@pytest.fixture(scope="module")
def placer_version() -> str:
    """The krepp the staged miint links, as the control plane would mint it."""
    with open_miint_conn() as conn:
        return linked_library_version(conn, KREPP_LIBRARY)


@pytest.fixture
def build(krepp_built_index, tmp_path, monkeypatch):
    folder = tmp_path / "build"
    shutil.copytree(krepp_built_index, folder / "index")
    (folder / "jest").mkdir()
    (folder / "jest" / "labelled.nwk").write_text("((g0:1{0},g1:1{1})E0:1{2});\n")
    write_jest_nulls(folder)
    (folder / MANIFEST).write_text(
        json.dumps({MANIFEST_JEST_NULL_TRIALS_KEY: 3, MANIFEST_JEST_VERSION_KEY: JEST_VERSION})
    )
    # The master is another folder with the same files, as a node's copy is, so a test
    # can tell which one a step read.
    master = tmp_path / "master"
    shutil.copytree(folder, master)
    b = _placement.Build(reference_index_idx=77, folder=folder, master=master)
    for module in (contig_place, njoin_place):
        monkeypatch.setattr(module, "open_build", lambda *_a: b)

    async def _stage(conn, *, prep_sample_idx, processing_idx, table):
        # Registered on `conn`, as the real stream is (`open_doget_stream`), so a
        # SELECT the job leaves part-read before staging fails here too.
        chunks = pa.table(
            {
                "read_id": pa.array(list(_CONTIGS), pa.int64()),
                "sequence1": [s for _k, _g, s in _CONTIGS.values()],
            }
        )
        with registered(conn, "chunks", chunks):
            conn.execute(f"CREATE TABLE {table} AS SELECT read_id, sequence1 FROM chunks")
        return len(_CONTIGS)

    for module in (contig_place, njoin_place):
        monkeypatch.setattr(module, "stage_contigs", _stage)
    return b


def _membership(path, rows=None):
    with duckdb.connect() as con:
        con.execute(
            "CREATE TABLE m (feature_idx BIGINT, kind VARCHAR, bin_id VARCHAR, genome_idx BIGINT)"
        )
        con.executemany(
            "INSERT INTO m VALUES (?, ?, ?, ?)",
            rows or [(f, k, str(g), g) for f, (k, g, _s) in _CONTIGS.items()],
        )
        con.execute(f"COPY m TO '{path}' (FORMAT PARQUET)")
    return path


# The JEST settings a placement is minted with, as the runner binds them.
_JEST = {
    "jest_version": JEST_VERSION,
    "jest_pre_alpha": JEST_PRE_ALPHA,
    "jest_post_alpha": JEST_POST_ALPHA,
}
_MINTED = {**_JEST, "njoin_gap_bases": NJOIN_GAP_BASES}


def _inputs(tmp_path, placer_version, **extra):
    return contig_place.Inputs(
        prep_sample_idx=1,
        work_ticket_idx=1,
        assembly_processing_idx=1,
        placer_version=placer_version,
        **_JEST,
        placement_build_idx="77",
        placement_build_path="references/1/krepp/t",
        placement_build_sums_sha256="a" * 64,
        assembly_membership=extra.pop("membership", None) or _membership(tmp_path / "m.parquet"),
        **extra,
    )


def _rows(path, sql="SELECT * FROM t ORDER BY ALL"):
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE t AS SELECT * FROM read_parquet('{path}')")
        return con.execute(sql).fetchall()


def test_the_residue_cut_is_below_the_short_unbinned_fixture():
    assert len(_CONTIGS[6][2]) < MIN_RESIDUE_LENGTH_BP


async def test_contig_place_gives_every_subject_contig_an_outcome(build, tmp_path, placer_version):
    out = await contig_place.execute(
        _inputs(tmp_path, placer_version, batch_size=2, batch_bases=None), tmp_path / "ws1"
    )
    status = _rows(
        out["contig_status"], "SELECT feature_idx, genome_idx, kind, placed FROM t ORDER BY 1"
    )
    assert [r[0] for r in status] == [1, 2, 3, 4, 5, 7], "the short unbinned contig is no subject"
    placed = {r[0]: r[3] for r in status}
    assert placed[1] and placed[5]
    assert not placed[7], "random sequence is tried and not placed"
    edges = {r[0] for r in _rows(out["placements"], "SELECT feature_idx FROM t")}
    assert edges == {f for f, p in placed.items() if p}
    info = json.loads(out["placement_info"].read_text())
    assert info["placer_batch_settings"] == {"batch_size": "2"}
    assert info["placer_version"] == placer_version
    assert {k: info[k] for k in _JEST} == _JEST
    settings = json.loads((out["jest_inputs"] / "settings.json").read_text())
    assert settings == {"pre_alpha": JEST_PRE_ALPHA, "post_alpha": JEST_POST_ALPHA, "trials": 3}
    with duckdb.connect() as con:
        # Shuffled rows and other genomes give the same fingerprint; another kind does not.
        con.execute("CREATE TABLE m (feature_idx BIGINT, kind VARCHAR, bin_id VARCHAR)")
        rows = [(f, k, str(g)) for f, (k, g, _s) in reversed(_CONTIGS.items())]
        con.executemany("INSERT INTO m VALUES (?, ?, ?)", rows)
        (same,) = con.execute(f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM m").fetchone()
        con.execute("UPDATE m SET kind = 'LCG' WHERE feature_idx = 1")
        (other,) = con.execute(f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM m").fetchone()
    assert info["membership_fingerprint"] == same != other
    assert sorted(p.name for p in out["jest_inputs"].iterdir()) == [
        "labelled.nwk",
        "post_null.json",
        "pre_null.json",
        "settings.json",
    ]
    for rel in JEST_FILES:
        linked = out["jest_inputs"] / Path(rel).name
        assert linked.samefile(build.master / rel), f"{rel} is a link to the master copy"


@pytest.mark.parametrize(
    ("recorded", "named"),
    [
        ({}, "records no JEST version"),
        ({MANIFEST_JEST_VERSION_KEY: "0.4.12"}, "made by JEST 0.4.12"),
    ],
)
async def test_contig_place_refuses_a_build_whose_nulls_another_jest_made(
    build, tmp_path, placer_version, recorded, named
):
    """A build whose manifest records no JEST version, or another one: the jest_filter
    image may refuse its nulls, or read them otherwise, after the placement ran."""
    (build.folder / MANIFEST).write_text(json.dumps({MANIFEST_JEST_NULL_TRIALS_KEY: 3, **recorded}))
    with pytest.raises(RuntimeError, match=f"{named}.*run JEST {JEST_VERSION}"):
        await contig_place.execute(_inputs(tmp_path, placer_version), tmp_path / "ws")


async def test_contig_place_names_the_filesystem_rule_when_a_link_crosses_filesystems(
    build, tmp_path, placer_version, monkeypatch
):
    def _cross(src, dst):
        raise OSError(errno.EXDEV, "Invalid cross-device link", str(src))

    monkeypatch.setattr(contig_place.os, "link", _cross)
    with pytest.raises(RuntimeError, match="PATH_DERIVED and PATH_SCRATCH must be one filesystem"):
        await contig_place.execute(_inputs(tmp_path, placer_version), tmp_path / "ws")


async def test_contig_place_passes_on_a_link_error_that_is_not_a_cross_filesystem_one(
    build, tmp_path, placer_version, monkeypatch
):
    def _refused(src, dst):
        raise OSError(errno.EPERM, "Operation not permitted", str(src))

    monkeypatch.setattr(contig_place.os, "link", _refused)
    with pytest.raises(OSError) as exc:
        await contig_place.execute(_inputs(tmp_path, placer_version), tmp_path / "ws")
    assert exc.value.errno == errno.EPERM
    assert "one filesystem" not in str(exc.value)


async def test_contig_place_refuses_another_placer_version(build, tmp_path):
    with pytest.raises(RuntimeError, match="one placement uses one krepp"):
        await contig_place.execute(_inputs(tmp_path, "not-this-one"), tmp_path / "ws")


@pytest.mark.parametrize("drop", [1, 5])
async def test_contig_place_refuses_an_export_that_differs_from_the_lake(
    build, tmp_path, drop, placer_version
):
    rows = [(f, k, str(g), g) for f, (k, g, _s) in _CONTIGS.items() if f != drop]
    with pytest.raises(RuntimeError, match="in the lake only, e.g. \\[" + str(drop)):
        await contig_place.execute(
            _inputs(
                tmp_path, placer_version, membership=_membership(tmp_path / "m2.parquet", rows)
            ),
            tmp_path / "ws",
        )


async def test_contig_place_refuses_a_contig_in_two_subjects(build, tmp_path, placer_version):
    rows = [(f, k, str(g), g) for f, (k, g, _s) in _CONTIGS.items()] + [(1, KIND_LCG, "x", 5)]
    with pytest.raises(RuntimeError, match="more than one subject"):
        await contig_place.execute(
            _inputs(
                tmp_path, placer_version, membership=_membership(tmp_path / "m3.parquet", rows)
            ),
            tmp_path / "ws",
        )


def _select_kept(status, jest, cap_fraction=0.33):
    with duckdb.connect() as con:
        con.execute(
            "CREATE TABLE status (feature_idx BIGINT, genome_idx BIGINT, kind VARCHAR,"
            " bp BIGINT, placed BOOLEAN)"
        )
        con.executemany("INSERT INTO status VALUES (?, ?, ?, ?, ?)", status)
        con.execute("CREATE TABLE jest_filter (feature_idx BIGINT, jest_pass BOOLEAN)")
        if jest:
            con.executemany("INSERT INTO jest_filter VALUES (?, ?)", jest)
        njoin_place.select_kept(con, cap_fraction)
        mag = dict(con.execute("SELECT genome_idx, cap_applied FROM mag").fetchall())
        kept = sorted(r[0] for r in con.execute("SELECT feature_idx FROM kept").fetchall())
    return mag, kept


@pytest.mark.parametrize("unplaced_bp", [0, 100])
def test_njoin_keeps_passing_and_unplaced_contigs_below_the_cap(unplaced_bp):
    """One contig of 100 bp fails JEST in a MAG of 400 (+ an unplaced contig); dropping
    it stays under the cap, so it alone is left out."""
    status = [(1, 9, KIND_MAG, 100, True), (2, 9, KIND_MAG, 300, True)]
    if unplaced_bp:
        status.append((3, 9, KIND_MAG, unplaced_bp, False))
    mag, kept = _select_kept(status, [(1, False), (2, True)])
    assert mag == {9: False}
    assert kept == ([2, 3] if unplaced_bp else [2])


def test_njoin_cap_is_false_not_null_when_jest_fails_nothing():
    mag, kept = _select_kept(
        [(1, 9, KIND_MAG, 100, True), (2, 9, KIND_MAG, 300, True)], [(1, True), (2, True)]
    )
    assert mag == {9: False}
    assert kept == [1, 2]


def test_njoin_keeps_every_contig_above_the_cap():
    """Dropping the failed contig would take more than the cap's share of the MAG's
    bases, so none is dropped. The other non-MAG subject gets no row."""
    failed = 331
    status = [
        (1, 9, KIND_MAG, failed, True),
        (2, 9, KIND_MAG, 1000 - failed, True),
        (5, 8, KIND_LCG, 500, True),
    ]
    mag, kept = _select_kept(status, [(1, False), (2, True)])
    assert mag == {9: True}
    assert kept == [1, 2]


def test_njoin_cap_boundary_is_strict():
    """Exactly the cap's share dropped does not apply the cap."""
    status = [(1, 9, KIND_MAG, 33, True), (2, 9, KIND_MAG, 67, True)]
    mag, kept = _select_kept(status, [(1, False), (2, True)])
    assert mag == {9: False}
    assert kept == [2]


def test_njoin_cap_follows_the_tickets_fraction():
    """The same MAG keeps every contig under a 0.33 cap and drops the failed one under
    a 0.5 cap."""
    status = [(1, 9, KIND_MAG, 400, True), (2, 9, KIND_MAG, 600, True)]
    assert _select_kept(status, [(1, False), (2, True)], 0.33) == ({9: True}, [1, 2])
    assert _select_kept(status, [(1, False), (2, True)], 0.5) == ({9: False}, [2])


@pytest.mark.parametrize("fraction", [0, -0.1, 1.5, "a", "0"])
def test_njoin_refuses_a_cap_fraction_out_of_range(fraction):
    with pytest.raises(ValueError):
        njoin_place.Inputs(
            prep_sample_idx=1,
            work_ticket_idx=1,
            assembly_processing_idx=1,
            placer_version="v",
            placement_build_idx="77",
            placement_build_path="references/1/krepp/t",
            placement_build_sums_sha256="a" * 64,
            contig_status="s",
            jest_result="j",
            placement_info="i",
            cap_fraction=fraction,
            **_MINTED,
        )


def _jest_result(tmp_path):
    """A jest_filter result for the fixture's MAG 900: contig 4 (a piece of another
    genome) fails, 1-3 pass."""
    jest = tmp_path / "jest_result"
    jest.mkdir()
    with duckdb.connect() as con:
        # Contig 4 (a piece of another genome) fails JEST; 1-3 pass.
        con.execute(
            "COPY (SELECT * FROM (VALUES (900::BIGINT, 1::BIGINT, 0.0, 0.0, true),"
            " (900, 2, 0.0, 0.0, true), (900, 3, 0.0, 0.0, true), (900, 4, 0.0, 1.0, false))"
            " t(genome_idx, feature_idx, pre_p, post_p, jest_pass))"
            f" TO '{jest}/filter.parquet' (FORMAT PARQUET)"
        )
        con.execute(
            "COPY (SELECT 900::BIGINT AS genome_idx, 0::BIGINT AS jest_consensus_edge)"
            f" TO '{jest}/consensus.parquet' (FORMAT PARQUET)"
        )
    return jest


def _njoin_inputs(first, jest, placer_version, **minted):
    return njoin_place.Inputs(
        prep_sample_idx=1,
        work_ticket_idx=1,
        assembly_processing_idx=1,
        placer_version=placer_version,
        placement_build_idx="77",
        placement_build_path="references/1/krepp/t",
        placement_build_sums_sha256="a" * 64,
        contig_status=first["contig_status"],
        jest_result=jest,
        placement_info=first["placement_info"],
        batch_size=1,
        cap_fraction=0.33,
        **{**_MINTED, **minted},
    )


def _load_inputs(first, jest, out, placer_version, **minted):
    return placement_load.Inputs(
        prep_sample_idx=1,
        work_ticket_idx=5,
        assembly_processing_idx=2,
        placement_processing_idx=6,
        placer_version=placer_version,
        placement_reference_idx=3,
        placements=first["placements"],
        contig_status=first["contig_status"],
        jest_result=jest,
        njoin_placements=out["njoin_placements"],
        njoin_status=out["njoin_status"],
        njoin_info=out["njoin_info"],
        **{**_MINTED, **minted},
    )


async def test_a_redrive_after_a_setting_changed_refuses_the_kept_steps_outputs(
    build, tmp_path, placer_version
):
    """A redrive keeps the steps that completed and binds the settings of the processing
    it mints. When a JEST alpha or the N-join gap changed in between, the next step
    refuses what the kept step recorded, and nothing is staged. Control: the settings
    the kept steps recorded pass."""
    first = await contig_place.execute(_inputs(tmp_path, placer_version), tmp_path / "ws1")
    jest = _jest_result(tmp_path)
    with pytest.raises(
        RuntimeError, match=re.escape(f"contig_place recorded jest_pre_alpha={JEST_PRE_ALPHA!r}")
    ):
        await njoin_place.execute(
            _njoin_inputs(first, jest, placer_version, jest_pre_alpha=JEST_PRE_ALPHA * 10),
            tmp_path / "ws2",
        )
    out = await njoin_place.execute(_njoin_inputs(first, jest, placer_version), tmp_path / "ws3")
    for changed in ({"njoin_gap_bases": 50}, {"jest_version": "0.4.0"}):
        workspace = tmp_path / f"ws_load_{next(iter(changed))}"
        workspace.mkdir()
        with pytest.raises(RuntimeError, match=f"minted for {next(iter(changed))}="):
            await placement_load.execute(
                _load_inputs(first, jest, out, placer_version, **changed), workspace
            )
        assert not (workspace / placement_load.STAGING_DIR).exists()
    workspace = tmp_path / "ws_load"
    workspace.mkdir()
    await placement_load.execute(_load_inputs(first, jest, out, placer_version), workspace)
    assert json.loads(out["njoin_info"].read_text())["njoin_gap_bases"] == NJOIN_GAP_BASES


async def test_njoin_places_each_mag_once_on_the_same_krepp(build, tmp_path, placer_version):
    first = await contig_place.execute(_inputs(tmp_path, placer_version), tmp_path / "ws1")
    jest = _jest_result(tmp_path)
    inputs = njoin_place.Inputs(
        prep_sample_idx=1,
        work_ticket_idx=1,
        assembly_processing_idx=1,
        placer_version=placer_version,
        placement_build_idx="77",
        placement_build_path="references/1/krepp/t",
        placement_build_sums_sha256="a" * 64,
        contig_status=first["contig_status"],
        jest_result=jest,
        placement_info=first["placement_info"],
        batch_size=1,
        cap_fraction=0.33,
        **_MINTED,
    )
    out = await njoin_place.execute(inputs, tmp_path / "ws2")
    status = _rows(out["njoin_status"])
    # 4 (6,000 of 24,040 bp) is dropped: under the cap.
    assert status == [(900, False, True, 0)]
    assert {r[0] for r in _rows(out["njoin_placements"], "SELECT genome_idx FROM t")} == {900}

    (tmp_path / "ws_load").mkdir()
    staged = (
        await placement_load.execute(
            placement_load.Inputs(
                prep_sample_idx=1,
                work_ticket_idx=5,
                assembly_processing_idx=2,
                placement_processing_idx=6,
                placer_version=placer_version,
                **_MINTED,
                placement_reference_idx=3,
                placements=first["placements"],
                contig_status=first["contig_status"],
                jest_result=jest,
                njoin_placements=out["njoin_placements"],
                njoin_status=out["njoin_status"],
                njoin_info=out["njoin_info"],
            ),
            tmp_path / "ws_load",
        )
    )["placement_staging"]
    assert sorted(p.stem for p in staged.iterdir()) == sorted(PLACEMENT_TABLES)
    for table, columns in PLACEMENT_TABLES.items():
        with duckdb.connect() as con:
            got = con.execute(
                "SELECT column_name, column_type FROM"
                f" (DESCRIBE SELECT * FROM '{staged}/{table}.parquet')"
            ).fetchall()
            keys = con.execute(
                f"SELECT DISTINCT prep_sample_idx, processing_idx FROM '{staged}/{table}.parquet'"
            ).fetchall()
        assert got == list(columns), table
        assert keys in ([(1, 6)], []), table
    # Each contig keeps the subject and kind contig_place read from membership.
    assert _rows(
        staged / "placement_contig_status.parquet",
        "SELECT feature_idx, genome_idx, kind FROM t ORDER BY 1",
    ) == _rows(first["contig_status"], "SELECT feature_idx, genome_idx, kind FROM t ORDER BY 1")
    # Subjects: the MAG (joined), the LCG (its contig's placement).
    assert _rows(
        staged / "placement_genome_status.parquet",
        "SELECT genome_idx, placed, cap_applied, jest_consensus_edge FROM t ORDER BY 1",
    ) == [(900, True, False, 0), (901, True, None, None)]
    assert {
        r[0] for r in _rows(staged / "placement_genome.parquet", "SELECT genome_idx FROM t")
    } == {900, 901}
    run = _rows(
        staged / "placement_run.parquet",
        "SELECT assembly_processing_idx, reference_idx, placer_batch_settings,"
        " work_ticket_idx FROM t",
    )
    assert run == [(2, 3, {"batch_bases": "1000000", "njoin_batch_size": "1"}, 5)]

    # Another placer version: refused by njoin_place (the loaded krepp, and what
    # contig_place recorded) and by placement_load (what the steps recorded).
    other = inputs.model_copy(update={"placer_version": "not-this-one"})
    with pytest.raises(RuntimeError, match="minted for placer_version='not-this-one'"):
        await njoin_place.execute(other, tmp_path / "ws3")
    info = json.loads(out["njoin_info"].read_text())
    info["placer_version"] = "not-this-one"
    out["njoin_info"].write_text(json.dumps(info))
    with pytest.raises(RuntimeError, match="recorded placer_version='not-this-one'"):
        await placement_load.execute(
            placement_load.Inputs(
                prep_sample_idx=1,
                work_ticket_idx=5,
                assembly_processing_idx=2,
                placement_processing_idx=6,
                placer_version=placer_version,
                **_MINTED,
                placement_reference_idx=3,
                placements=first["placements"],
                contig_status=first["contig_status"],
                jest_result=jest,
                njoin_placements=out["njoin_placements"],
                njoin_status=out["njoin_status"],
                njoin_info=out["njoin_info"],
            ),
            tmp_path / "ws4",
        )


def test_batch_settings_do_not_change_placements(krepp_built_index):
    """The placer's batching arguments are outside the placement's processing params
    (`_placement.PLACE_KREPP_BATCH_SETTINGS`), so they must not change what it places.
    Control: `chisq`, a result-affecting argument, changes it on the same queries."""
    import random

    rng = random.Random(7)

    def mutate(seq, rate):
        return "".join(rng.choice("ACGT") if rng.random() < rate else c for c in seq)

    queries = []
    for i in range(60):
        g, h = rng.choice(sorted(_G)), rng.choice(sorted(_G))
        length = rng.choice([800, 2000, 5000, 12000])
        start = rng.randrange(0, 20000 - length)
        seq = mutate(_G[g][start : start + length], rng.choice([0.0, 0.05, 0.1, 0.15, 0.2]))
        if i % 3 == 0:
            seq = seq[: length // 2] + mutate(_G[h][start + length // 2 : start + length], 0.1)
        queries.append((i, seq))

    def placed(conn, batch_settings):
        _placement.place(
            conn,
            query_table="q",
            index_dir=krepp_built_index,
            batch_settings=batch_settings,
            out_table="p",
        )
        return conn.execute("SELECT * FROM p ORDER BY ALL").fetchall()

    def raw(conn, extra=""):
        return conn.execute(
            f"SELECT * FROM place_krepp(query_table := 'q', index_path := ?{extra}) ORDER BY ALL",
            [str(krepp_built_index)],
        ).fetchall()

    with open_miint_conn() as conn:
        conn.execute("CREATE TEMP TABLE q (read_id BIGINT, sequence1 VARCHAR)")
        conn.executemany("INSERT INTO q VALUES (?, ?)", queries)
        default = placed(conn, {})
        assert len(default) > len(queries), "some query has more than one candidate edge"
        for batch_size, batch_bases in [(1, None), (7, None), (None, 1000), (1, 1000)]:
            batch = _placement.place_krepp_batch_settings(batch_size, batch_bases)
            assert placed(conn, batch) == default, batch
        assert raw(conn, ", chisq := 0.5") != raw(conn), "control: chisq changes it"


def test_place_names_rows_by_the_query_read_id(krepp_built_index):
    with open_miint_conn() as conn:
        conn.execute(
            "CREATE TEMP TABLE q AS SELECT 42::BIGINT AS read_id, ? AS sequence1",
            [_G["g1"][:8000]],
        )
        _placement.place(
            conn,
            query_table="q",
            index_dir=krepp_built_index,
            batch_settings={},
            out_table="p",
        )
        rows = conn.execute("SELECT DISTINCT read_id, typeof(read_id) FROM p").fetchall()
    assert rows == [(42, "BIGINT")]


def test_place_refuses_a_setting_it_does_not_write():
    with pytest.raises(ValueError, match="not"):
        _placement.place(
            None,
            query_table="q",
            index_dir=None,
            batch_settings={"threads": "8"},
            out_table="p",
        )


def test_a_build_whose_folder_changed_is_refused_without_its_path(tmp_path, monkeypatch):
    """A user may read the failure reason, so it names neither the folder nor the
    build's idx; the node cache logs both for the operator."""
    from qiita_compute_orchestrator import node_cache

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    monkeypatch.delenv("PATH_NODE_LOCAL", raising=False)
    relpath = "references/7/krepp/31"
    folder = tmp_path / "derived" / relpath
    folder.mkdir(parents=True)
    (folder / "index.bin").write_text("x")
    sums, _ = node_cache.seal(folder, {})
    (folder / "index.bin").write_text("changed")
    with pytest.raises(ValueError, match="the placement's krepp build is not") as ei:
        _placement.open_build("31", relpath, sums)
    assert isinstance(ei.value.__cause__, node_cache.SealedFolderInvalid)
    for leaked in (relpath, str(tmp_path), "31"):
        assert leaked not in str(ei.value)
