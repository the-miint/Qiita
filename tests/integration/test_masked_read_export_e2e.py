"""End-to-end masked-read export against live components, driven through the real
`qiita mask export` CLI `main()` as a regular user who holds VIEWER on the study:
the real control plane (`cp_server`: auth, the roster, ticket signing), the real
Flight wire and Rust streaming DoGet, and the real `read_masked` redaction.

This is the layer that unit tests faking httpx and pyarrow.flight cannot reach. It
proves, against the running control plane, data plane and integration Postgres:

  * a ticket the control plane signs for a `QM`, after checking the caller's access,
    is accepted by the data plane;
  * the data plane's `read_masked` macro REDACTS every non-'pass' read (host/QC
    hits never cross the Flight boundary), the privacy invariant, while the
    'pass' reads stream through;
  * the real `FlightStreamReader` feeds the CLI's writers, producing correct parquet
    AND paired fastq (R1/R2) on the caller's disk;
  * a caller who may not read the study gets nothing.

The route-level access rules are the route tests' to cover; here the value is the
whole path from a person's token to files on their disk.

Shared fixtures (`cp_server`, `data_plane`, `postgres_pool`, `human_admin_session`,
`regular_user_session`, `ducklake_connect`) live in conftest.py.
"""

from __future__ import annotations

import secrets
from pathlib import Path

import duckdb
import httpx
import pytest
from qiita_common.api_paths import LOOPBACK_HOST, URL_READ_MASKED_EXPORT
from qiita_common.models import (
    ReadMaskReason,
    SampleResolutionReason,
    SampleResolutionState,
    Tier,
)
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.repositories.block import MASK_SAMPLE_COMPLETED
from qiita_control_plane.terms import load_terms, packaged_terms_file
from qiita_control_plane.testing.db_teardown import (
    delete_output_equivalences,
    teardown_entity_graph,
)

from conftest import ducklake_connect


def _u8(values: list[int]) -> str:
    """A UTINYINT[] literal — read.qual1/qual2 are PHRED arrays in that type."""
    return "[" + ",".join(str(v) for v in values) + "]::UTINYINT[]"


def _parse_fastq(path: Path) -> dict[str, tuple[str, str]]:
    """Parse a 4-line-per-record gzip FASTQ into {read_id: (sequence, qual)}; the
    read order over the Flight stream isn't guaranteed, so we key by id, not
    position. The export writes `<stem>.fastq.gz` (FORMAT FASTQ + COMPRESSION
    'gzip')."""
    import gzip

    with gzip.open(path, "rt") as fh:
        lines = fh.read().splitlines()
    out: dict[str, tuple[str, str]] = {}
    for i in range(0, len(lines), 4):
        out[lines[i][1:]] = (lines[i + 1], lines[i + 3])  # strip leading '@'
    return out


def _seed_lake(data_path, *, prep: int, mask_idx: int, reads: list[tuple]) -> None:
    """Write `reads` into `read` and `read_mask` under `mask_idx`, with zero trims.
    Each read is `(sequence_idx, read_id, sequence1, sequence2, reason)`, optionally
    followed by the two mates' PHRED values (Q40 and Q30 when absent).

    These DuckLake rows are intentionally NOT torn down: the `data_plane` catalog is
    module-scoped and reset on the next module load, and every test gets a freshly
    minted prep_sample_idx and mask_idx whose DoGet ticket filters to exactly its own
    rows, so leftover rows cannot reach a sibling test."""
    rows, masks = [], []
    for idx, rid, s1, s2, reason, *quals in reads:
        q1, q2 = quals or ([40] * len(s1), [30] * len(s2))
        rows.append(f"({prep}, {idx}, '{rid}', '{s1}', {_u8(q1)}, '{s2}', {_u8(q2)})")
        masks.append(f"({mask_idx}, {prep}, {idx}, '{reason.value}', 0, 0, 0, 0)")
    conn = ducklake_connect(data_path)
    try:
        conn.execute(
            "INSERT INTO qiita_lake.read"
            " (prep_sample_idx, sequence_idx, read_id, sequence1, qual1, sequence2, qual2)"
            " VALUES " + ", ".join(rows)
        )
        conn.execute(
            "INSERT INTO qiita_lake.read_mask"
            " (mask_idx, prep_sample_idx, sequence_idx, reason,"
            "  left_trim1, right_trim1, left_trim2, right_trim2) VALUES " + ", ".join(masks)
        )
    finally:
        conn.close()


async def _export_entity_id(postgres_pool, *, column: str, idx: int) -> str:
    return await postgres_pool.fetchval(
        f"SELECT export_entity_id FROM qiita.exported_entity WHERE {column} = $1", idx
    )


async def _export_id(postgres_pool, mask_idx: int, prep_sample_idx: int) -> str:
    """The prep_sample's live `QM` under the mask, which the roster minted and the
    export names its files with."""
    return await postgres_pool.fetchval(
        "SELECT export_id FROM qiita.exported_identifier"
        " WHERE mask_idx = $1 AND prep_sample_idx = $2 AND NOT retired",
        mask_idx,
        prep_sample_idx,
    )


async def _sequenced_sample(postgres_pool, *, owner: int, study_idx: int, **pool_kw) -> dict:
    """A biosample with an accession and a sequenced prep_sample, both linked to
    `study_idx`, on a new run and pool unless `pool_kw` names an existing pair
    (`sequencing_run_idx`, `sequenced_pool_idx`)."""
    from qiita_control_plane.testing.db_seeds import (
        seed_biosample,
        seed_biosample_to_study_link,
        seed_sequenced_prep_sample,
        seed_sequenced_sample_subtype,
    )

    accession = f"SAMN{secrets.token_hex(4)}"
    bs = await seed_biosample(
        postgres_pool, owner_idx=owner, created_by_idx=owner, biosample_accession=accession
    )
    ps = await seed_sequenced_prep_sample(postgres_pool, biosample_idx=bs, owner_idx=owner)
    await seed_biosample_to_study_link(
        postgres_pool, biosample_idx=bs, study_idx=study_idx, created_by_idx=owner
    )
    await postgres_pool.execute(
        "INSERT INTO qiita.prep_sample_to_study (prep_sample_idx, study_idx, created_by_idx)"
        " VALUES ($1, $2, $3)",
        ps,
        study_idx,
        owner,
    )
    run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
        postgres_pool,
        prep_sample_idx=ps,
        owner_idx=owner,
        sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
        **pool_kw,
    )
    return {
        "biosample_idx": bs,
        "prep_sample_idx": ps,
        "accession": accession,
        "qb": await _export_entity_id(postgres_pool, column="biosample_idx", idx=bs),
        "run_idx": run_idx,
        "pool_idx": pool_idx,
    }


@pytest.fixture
async def seeded(postgres_pool, human_admin_session, regular_user_session):
    """A private study the regular user holds VIEWER on, one sequenced sample linked to
    it on a new run, and a mask the sample is masked-complete under, in the
    integration Postgres."""
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition
    from qiita_control_plane.testing.db_seeds import seed_study, seed_study_access

    owner = human_admin_session["principal_idx"]
    study_idx = await seed_study(
        postgres_pool, owner_idx=owner, title=f"masked-export-e2e-{secrets.token_hex(4)}"
    )
    await seed_study_access(
        postgres_pool,
        study_idx=study_idx,
        principal_idx=regular_user_session["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=owner,
    )
    sample = await _sequenced_sample(postgres_pool, owner=owner, study_idx=study_idx)
    async with postgres_pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="host_filter",
            filter_version="1.0.0",
            params={"k": secrets.token_hex(4)},
            principal_idx=owner,
        )
    mask_idx = mask["mask_idx"]
    # The completion gate the per-sample read-mask workflow's terminal step writes; the
    # export refuses a prep_sample without it.
    await postgres_pool.execute(
        "INSERT INTO qiita.mask_sample (mask_idx, prep_sample_idx, state) VALUES ($1, $2, $3)",
        mask_idx,
        sample["prep_sample_idx"],
        MASK_SAMPLE_COMPLETED,
    )
    instrument_run_id = await postgres_pool.fetchval(
        "SELECT instrument_run_id FROM qiita.sequencing_run WHERE idx = $1", sample["run_idx"]
    )
    yield {
        **sample,
        "study_idx": study_idx,
        "instrument_run_id": instrument_run_id,
        "mask_idx": mask_idx,
        "owner": owner,
        "reader_idx": regular_user_session["principal_idx"],
    }
    await postgres_pool.execute(
        "DELETE FROM qiita.exported_processing WHERE mask_idx = ANY($1::bigint[])",
        [mask_idx],
    )
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[study_idx],
        biosample_idxs=[sample["biosample_idx"]],
        prep_sample_idxs=[sample["prep_sample_idx"]],
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.sequenced_pool WHERE idx = $1", sample["pool_idx"]
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.sequencing_run WHERE idx = $1", sample["run_idx"]
    )
    await postgres_pool.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)


def _paired_reads() -> list[tuple]:
    """A paired sample: r1 and r3 pass, r2 is a host hit the data plane must redact.
    Zero trims, so passing reads stream through unchanged: the trim arithmetic is
    pinned by the data plane's own Rust tests; here it is the wiring and the
    redaction."""
    pass_, host = ReadMaskReason.PASS, ReadMaskReason.HOST_RYPE
    return [
        (1, "r1", "ACGTACGT", "TTTTGGGG", pass_, [40] * 8, [30] * 8),
        (2, "r2", "AAAACCCC", "GGGGCCCC", host, [40] * 8, [40] * 8),
        (3, "r3", "CCCCAAAA", "TTAATTAA", pass_, [35] * 8, [20] * 8),
    ]


def _cli_export(cp_server, data_plane, *, run: str, mask_idx: int, fmt: str, out_dir, extra=()):
    from qiita_control_plane.cli import user as cli

    return cli.main(
        [
            "--base-url",
            cp_server,
            "mask",
            "export",
            "--run",
            run,
            "--mask-idx",
            str(mask_idx),
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            f"grpc://{LOOPBACK_HOST}:{data_plane['port']}",
            *extra,
        ]
    )


async def test_masked_read_export_e2e_parquet_and_fastq(
    cp_server, data_plane, seeded, regular_user_session, postgres_pool, tmp_path, monkeypatch
):
    """The viewer exports the run in both formats from the live planes. The host read
    is absent from both outputs (redaction), and the two pass reads' bytes and
    phred+33 quals round-trip into parquet and R1/R2 fastq."""
    prep, mask_idx = seeded["prep_sample_idx"], seeded["mask_idx"]
    _seed_lake(data_plane["data_path"], prep=prep, mask_idx=mask_idx, reads=_paired_reads())
    monkeypatch.setenv(QIITA_TOKEN_ENV, regular_user_session["token"])

    def export(fmt: str, out_dir: Path) -> int:
        return _cli_export(
            cp_server,
            data_plane,
            run=seeded["instrument_run_id"],
            mask_idx=mask_idx,
            fmt=fmt,
            out_dir=out_dir,
        )

    # --- parquet: exactly the two pass reads, with their real bytes. ---
    pq_dir = tmp_path / "parquet"
    assert export("parquet", pq_dir) == 0
    stem = f"{seeded['accession']}.{await _export_id(postgres_pool, mask_idx, prep)}"
    pq = pq_dir / f"{stem}.parquet"
    assert pq.is_file()
    # The file leaves the system, so it carries no mask_idx, prep_sample_idx or
    # sequence_idx
    columns = duckdb.connect(":memory:").execute(f"DESCRIBE SELECT * FROM read_parquet('{pq}')")
    assert [c[0] for c in columns.fetchall()] == [
        "read_id",
        "sequence1",
        "qual1",
        "sequence2",
        "qual2",
    ]
    rows = (
        duckdb.connect(":memory:")
        .execute(f"SELECT read_id, sequence1, sequence2 FROM read_parquet('{pq}') ORDER BY read_id")
        .fetchall()
    )
    assert [r[0] for r in rows] == ["r1", "r3"]  # r2 (host_rype) redacted by the view
    by_id = {r[0]: r for r in rows}
    assert by_id["r1"][1] == "ACGTACGT" and by_id["r1"][2] == "TTTTGGGG"
    assert by_id["r3"][1] == "CCCCAAAA" and by_id["r3"][2] == "TTAATTAA"

    # --- fastq: paired → R1/R2, redaction holds, quals encode phred+33. ---
    fq_dir = tmp_path / "fastq"
    assert export("fastq", fq_dir) == 0
    r1 = _parse_fastq(fq_dir / f"{stem}.R1.fastq.gz")
    r2 = _parse_fastq(fq_dir / f"{stem}.R2.fastq.gz")
    assert set(r1) == {"r1", "r3"} and set(r2) == {"r1", "r3"}  # host read absent
    # R1 carries sequence1/qual1; R2 carries sequence2/qual2. Q40→'I', Q35→'D',
    # Q30→'?', Q20→'5' (value + 33 as ASCII).
    assert r1["r1"] == ("ACGTACGT", "IIIIIIII")
    assert r1["r3"] == ("CCCCAAAA", "DDDDDDDD")
    assert r2["r1"] == ("TTTTGGGG", "????????")
    assert r2["r3"] == ("TTAATTAA", "55555555")
    # A paired sample never produces the single-file form.
    assert not (fq_dir / f"{stem}.fastq.gz").exists()


async def test_masked_read_export_e2e_parquet_idempotent_recount(
    cp_server,
    data_plane,
    seeded,
    regular_user_session,
    postgres_pool,
    tmp_path,
    monkeypatch,
    capsys,
):
    """Re-export idempotency over the REAL count_doget DoAction: a second run with
    nothing changed skips (the data plane's count of the ticket's rows matches the
    on-disk parquet record count); after a pass read is added, the next run sees the
    higher count and overwrites. Proves the count and the skip/overwrite decision end
    to end against the live data plane, which the faked CLI unit tests cannot reach
    (they stub the count response)."""
    prep, mask_idx = seeded["prep_sample_idx"], seeded["mask_idx"]
    # Two 'pass' reads + one host hit (redacted): the on-disk parquet starts at 2 rows.
    _seed_lake(data_plane["data_path"], prep=prep, mask_idx=mask_idx, reads=_paired_reads())
    monkeypatch.setenv(QIITA_TOKEN_ENV, regular_user_session["token"])
    # One out_dir reused across runs; the CLI creates it on the first run.
    out_dir = tmp_path / "exp"

    def export() -> int:
        return _cli_export(
            cp_server,
            data_plane,
            run=seeded["instrument_run_id"],
            mask_idx=mask_idx,
            fmt="parquet",
            out_dir=out_dir,
        )

    def rows() -> int:
        stem_files = list(out_dir.glob(f"{seeded['accession']}.QM*.parquet"))
        assert len(stem_files) == 1, stem_files
        return (
            duckdb.connect(":memory:")
            .execute(f"SELECT count(*) FROM read_parquet('{stem_files[0]}')")
            .fetchone()[0]
        )

    # Run 1: first export streams the two pass reads.
    assert export() == 0
    assert "exported 1 prep_sample(s)" in capsys.readouterr().out
    assert rows() == 2

    # Run 2: nothing changed → live count matches on disk → skipped, file untouched.
    assert export() == 0
    assert "exported 0 prep_sample(s) (skipped 1 already up to date)" in capsys.readouterr().out
    assert rows() == 2

    # Add a third pass read so the live count_doget now returns 3, not 2.
    _seed_lake(
        data_plane["data_path"],
        prep=prep,
        mask_idx=mask_idx,
        reads=[(4, "r4", "GGGGTTTT", "CCCCAAAA", ReadMaskReason.PASS)],
    )

    # Run 3: count (3) differs from on disk (2) → re-stream and overwrite.
    assert export() == 0
    assert "exported 1 prep_sample(s)" in capsys.readouterr().out
    assert rows() == 3


async def test_masked_read_export_e2e_a_caller_who_cannot_read_the_study_gets_nothing(
    cp_server,
    data_plane,
    seeded,
    regular_user_session,
    postgres_pool,
    tmp_path,
    monkeypatch,
    capsys,
):
    """Without the grant, the run is reported missing, exactly as an unknown one
    would be, and the export exits 1 having minted no ticket and written no file."""
    prep, mask_idx = seeded["prep_sample_idx"], seeded["mask_idx"]
    _seed_lake(data_plane["data_path"], prep=prep, mask_idx=mask_idx, reads=_paired_reads())
    await postgres_pool.execute(
        "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        seeded["study_idx"],
        seeded["reader_idx"],
    )
    monkeypatch.setenv(QIITA_TOKEN_ENV, regular_user_session["token"])
    out_dir = tmp_path / "exp"

    rc = _cli_export(
        cp_server,
        data_plane,
        run=seeded["instrument_run_id"],
        mask_idx=mask_idx,
        fmt="parquet",
        out_dir=out_dir,
    )

    assert rc == 1
    assert seeded["instrument_run_id"] in capsys.readouterr().err
    assert not out_dir.exists() or list(out_dir.iterdir()) == []
    assert await _export_id(postgres_pool, mask_idx, prep) is None


@pytest.fixture
async def group_seeded(seeded, postgres_pool):
    """`seeded` plus a second mask decided similar to its mask (`mask_2`, the newer
    one), and two more samples of the study on the same pool: `ps_2`, completed under
    both masks, and `ps_3`, with no run under either."""
    from qiita_common.models import DefinitionKind, OutputEquivalenceVerdict
    from qiita_control_plane.definition_similarity import decide_equivalence, open_equivalence
    from qiita_control_plane.repositories.mask_definition import mint_mask_definition

    owner = seeded["owner"]
    async with postgres_pool.acquire() as conn:
        mask_2 = (
            await mint_mask_definition(
                conn,
                filter_workflow="host_filter",
                filter_version="1.0.0",
                params={"k": secrets.token_hex(4)},
                principal_idx=owner,
            )
        )["mask_idx"]
    assert mask_2 > seeded["mask_idx"]
    async with postgres_pool.acquire() as conn, conn.transaction():
        equivalence, _ = await open_equivalence(
            conn,
            kind=DefinitionKind.MASK,
            definition_idxs=[seeded["mask_idx"], mask_2],
            principal_idx=owner,
        )
        await decide_equivalence(
            conn,
            output_equivalence_idx=equivalence["output_equivalence_idx"],
            verdict=OutputEquivalenceVerdict.SIMILAR,
            reason="same filter, checked against a mock community",
            principal_idx=owner,
        )
    on_pool = {
        "sequencing_run_idx": seeded["run_idx"],
        "sequenced_pool_idx": seeded["pool_idx"],
    }
    s_2 = await _sequenced_sample(
        postgres_pool, owner=owner, study_idx=seeded["study_idx"], **on_pool
    )
    s_3 = await _sequenced_sample(
        postgres_pool, owner=owner, study_idx=seeded["study_idx"], **on_pool
    )
    await postgres_pool.executemany(
        "INSERT INTO qiita.mask_sample (mask_idx, prep_sample_idx, state) VALUES ($1, $2, $3)",
        [
            (seeded["mask_idx"], s_2["prep_sample_idx"], MASK_SAMPLE_COMPLETED),
            (mask_2, s_2["prep_sample_idx"], MASK_SAMPLE_COMPLETED),
        ],
    )
    yield {**seeded, "mask_2": mask_2, "s_2": s_2, "s_3": s_3}
    await postgres_pool.execute("DELETE FROM qiita.exported_processing WHERE mask_idx = $1", mask_2)
    await delete_output_equivalences(postgres_pool, [equivalence["output_equivalence_idx"]])
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[s_2["biosample_idx"], s_3["biosample_idx"]],
        prep_sample_idxs=[s_2["prep_sample_idx"], s_3["prep_sample_idx"]],
    )
    await postgres_pool.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_2)


async def test_masked_read_export_e2e_across_a_mask_group(
    cp_server,
    data_plane,
    group_seeded,
    regular_user_session,
    postgres_pool,
    tmp_path,
    monkeypatch,
    capsys,
):
    """A run whose samples resolve to two masks of one group, exported by naming the
    older mask: the first sample's reads come from the older mask, the second's from
    the newer one (it also has a different pass set under the older mask, which must
    not be read), the third is listed and skipped, and the manifest names each file
    by the sample's and its mask's public handles."""
    import json

    from qiita_control_plane.cli._terms import NOTICE_FILENAME
    from qiita_control_plane.cli.user.mask_export import MANIFEST_NAME

    g = group_seeded
    ps_1, ps_2, ps_3 = (
        g["prep_sample_idx"],
        g["s_2"]["prep_sample_idx"],
        g["s_3"]["prep_sample_idx"],
    )
    mask_1, mask_2 = g["mask_idx"], g["mask_2"]
    pass_, host = ReadMaskReason.PASS, ReadMaskReason.HOST_RYPE
    g_path = data_plane["data_path"]
    _seed_lake(
        g_path,
        prep=ps_1,
        mask_idx=mask_1,
        reads=[(1, "a1", "ACGTACGT", "TTTTGGGG", pass_), (2, "a2", "AAAACCCC", "GGGGCCCC", host)],
    )
    # ps_2 under the older mask: a pass set the export must not read.
    _seed_lake(
        g_path,
        prep=ps_2,
        mask_idx=mask_1,
        reads=[(1, "b1", "CCCCAAAA", "TTAATTAA", pass_), (2, "b2", "GGGGTTTT", "CCCCAAAA", pass_)],
    )
    conn = ducklake_connect(g_path)
    try:
        conn.execute(
            "INSERT INTO qiita_lake.read_mask"
            " (mask_idx, prep_sample_idx, sequence_idx, reason,"
            "  left_trim1, right_trim1, left_trim2, right_trim2) VALUES"
            f" ({mask_2}, {ps_2}, 1, '{host.value}', 0, 0, 0, 0),"
            f" ({mask_2}, {ps_2}, 2, '{pass_.value}', 0, 0, 0, 0)"
        )
    finally:
        conn.close()

    # The roster the viewer reads: the group, each sample's resolution by its handle.
    auth = {"Authorization": f"Bearer {regular_user_session['token']}"}
    roster = httpx.get(
        f"{cp_server}{URL_READ_MASKED_EXPORT}",
        params={"mask_idx": mask_1, "instrument_run_id": g["instrument_run_id"]},
        headers=auth,
        timeout=30.0,
    )
    assert roster.status_code == 200, roster.text
    roster = roster.json()
    assert roster["group"] == [mask_1, mask_2]
    handles = {
        idx: await postgres_pool.fetchval(
            "SELECT export_processing_id FROM qiita.exported_processing"
            " WHERE mask_idx = $1 AND NOT retired",
            idx,
        )
        for idx in (mask_1, mask_2)
    }
    by_qb = {s["biosample_export_entity_id"]: s for s in roster["samples"]}
    assert by_qb[g["qb"]]["export_processing_id"] == handles[mask_1]
    assert by_qb[g["s_2"]["qb"]]["export_processing_id"] == handles[mask_2]
    assert [
        (s["biosample_export_entity_id"], s["state"], s["reason"]) for s in roster["left_out"]
    ] == [(g["s_3"]["qb"], SampleResolutionState.NOT_PROCESSED, SampleResolutionReason.NO_RUN)]

    monkeypatch.setenv(QIITA_TOKEN_ENV, regular_user_session["token"])
    out_dir = tmp_path / "exp"
    rc = _cli_export(
        cp_server,
        data_plane,
        run=g["instrument_run_id"],
        mask_idx=mask_1,
        fmt="parquet",
        out_dir=out_dir,
        extra=("--allow-partial",),
    )

    assert rc == 0
    captured = capsys.readouterr()
    assert "exported 2 prep_sample(s)" in captured.out
    ql_3 = await postgres_pool.fetchval(
        "SELECT export_prep_sample_id FROM qiita.exported_prep_sample"
        " WHERE prep_sample_idx = $1 AND NOT retired",
        ps_3,
    )
    assert (
        f"{ql_3} ({g['s_3']['qb']}, {g['s_3']['accession']}): not_processed (no_run)"
        in captured.err
    )
    name_1 = f"{g['accession']}.{await _export_id(postgres_pool, mask_1, ps_1)}.parquet"
    name_2 = f"{g['s_2']['accession']}.{await _export_id(postgres_pool, mask_2, ps_2)}.parquet"
    idxs = {str(i) for i in (g["run_idx"], g["pool_idx"], ps_1, ps_2, ps_3, mask_1, mask_2)}
    for name in (name_1, name_2):
        assert not idxs & set(name.split(".")), name

    def read_ids(name):
        rows = duckdb.connect(":memory:").execute(
            f"SELECT read_id FROM read_parquet('{out_dir / name}') ORDER BY read_id"
        )
        return [r[0] for r in rows.fetchall()]

    assert read_ids(name_1) == ["a1"]
    assert read_ids(name_2) == ["b2"]  # mask_2's pass set, not mask_1's (b1, b2)

    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [name_1, name_2, MANIFEST_NAME, NOTICE_FILENAME]
    )
    # The notice comes from the control plane's terms file, through GET /api/v1/terms.
    packaged = load_terms(packaged_terms_file())
    assert (out_dir / NOTICE_FILENAME).read_text().startswith(packaged.data_user_notice)

    text = (out_dir / MANIFEST_NAME).read_text()
    files = json.loads(text)["files"]
    assert set(files) == {name_1, name_2}
    assert files[name_1]["biosample_accession"] == g["accession"]
    assert files[name_2]["biosample_accession"] == g["s_2"]["accession"]
    assert files[name_1]["export_processing_id"] == handles[mask_1]
    assert files[name_2]["export_processing_id"] == handles[mask_2]
    # Both files were exported under the one decision set that grouped the masks.
    assert files[name_1]["decisions"] == files[name_2]["decisions"]
    assert files[name_1]["decisions"]["equivalences_used"] == 1
    assert handles[mask_1] != handles[mask_2]
    for name, (ps, mask) in {name_1: (ps_1, mask_1), name_2: (ps_2, mask_2)}.items():
        assert files[name]["export_id"] == await _export_id(postgres_pool, mask, ps)
    assert "_idx" not in text
