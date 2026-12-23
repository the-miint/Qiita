"""DB tests for DELETE /study/{study_idx} — whole-study purge.

Exercises the gate and the Postgres teardown against a real Postgres. The
data-plane read purge is stubbed by the autouse `stub_data_plane_purge` fixture
(no data plane in this tier); the DuckLake delete itself is the pool delete's,
covered by the Rust tests.
"""

import asyncio
import secrets
import uuid

import asyncpg
import pyarrow.flight as _flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_STUDY_BY_IDX, compute_reads_staging_path
from qiita_common.models import GenomeSource, Tier, WorkTicketState
from qiita_common.models.ena_import import BatchItemState

from qiita_control_plane.actions.sequenced_pool import FORCE_DELETE_HINT
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.ena_import_batch import (
    insert_ena_import_batch,
    insert_ena_import_batch_item,
)
from qiita_control_plane.repositories.mask_definition import mint_mask_definition
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.routes import study as _study_routes
from qiita_control_plane.testing.db_seeds import (
    retire_biosample_to_study_link,
    seed_bare_feature,
    seed_biosample,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_feature_genome,
    seed_field_exception,
    seed_genome,
    seed_local_metadata_value,
    seed_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_study,
    seed_study_access,
)
from qiita_control_plane.testing.db_teardown import (
    teardown_ena_import_batch,
    teardown_entity_graph,
)

pytestmark = pytest.mark.db

# Every FK into qiita.study and qiita.biosample, as (referencing table, column).
# delete_study_cascade clears each before deleting the study and its biosamples;
# study.parent_study_idx is the gate's (a child study refuses the delete). A
# migration adding an FK to either table fails test_every_fk_into_study_and_biosample
# _is_handled until the cascade handles it and it is added here.
_HANDLED_FKS = frozenset(
    {
        ("biosample_field_exception", "biosample_idx"),
        ("biosample_metadata", "biosample_idx"),
        ("biosample_study_field", "study_idx"),
        ("biosample_to_study", "biosample_idx"),
        ("biosample_to_study", "study_idx"),
        ("ena_experiment", "biosample_idx"),
        ("ena_import_batch_item", "study_idx"),
        ("exported_entity", "biosample_idx"),
        ("exported_entity", "study_idx"),
        ("prep_sample", "biosample_idx"),
        ("prep_sample_study_field", "study_idx"),
        ("prep_sample_to_study", "study_idx"),
        ("study", "parent_study_idx"),
        ("study_access", "study_idx"),
        ("study_tag_to_study", "study_idx"),
        ("work_ticket", "study_idx"),
    }
)


@pytest.fixture(autouse=True)
def stub_data_plane_purge(monkeypatch):
    """Stub the data-plane read purge; return the prep_sample lists it was handed."""
    calls: list[list[int]] = []

    async def _fake(*, prep_sample_idxs, signing_key, data_plane_url):
        calls.append(sorted(prep_sample_idxs))
        return {"read_rows_deleted": 7, "read_mask_rows_deleted": 3}

    monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _fake)
    return calls


def _install_settings(app):
    from qiita_control_plane.config import Settings

    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )


async def _client(postgres_pool, session):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    _install_settings(app)
    return AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {session['token']}"},
    )


@pytest.fixture
async def admin_client(postgres_pool, human_admin_session):
    async with await _client(postgres_pool, human_admin_session) as ac:
        yield ac


class _Graph:
    """Everything a test seeded, for assertions and a teardown that tolerates
    rows the delete already removed."""

    def __init__(self) -> None:
        self.study_idxs: list[int] = []
        self.biosample_idxs: list[int] = []
        self.prep_sample_idxs: list[int] = []
        self.ql_idxs: list[int] = []
        self.pools: list[tuple[int, int]] = []
        self.batch_idxs: list[int] = []
        self.features: list[int] = []
        self.tags: list[int] = []

    async def add_prep_sample(self, pool, prep_sample_idx: int) -> None:
        """Record a seeded prep_sample and its `QL`. A study delete retires the `QL`
        and deletes the `QB` that it then names, which leaves the entity sweep no key
        to find it by, so cleanup deletes it by idx."""
        self.prep_sample_idxs.append(prep_sample_idx)
        ql_idx = await pool.fetchval(
            "SELECT idx FROM qiita.exported_prep_sample WHERE prep_sample_idx = $1 AND NOT retired",
            prep_sample_idx,
        )
        assert ql_idx is not None, prep_sample_idx
        self.ql_idxs.append(ql_idx)

    async def cleanup(self, pool) -> None:
        await teardown_ena_import_batch(pool, self.batch_idxs)
        await pool.execute(
            "DELETE FROM qiita.exported_prep_sample WHERE idx = ANY($1::bigint[])", self.ql_idxs
        )
        for _run_idx, pool_idx in self.pools:
            await pool.execute(
                "DELETE FROM qiita.work_ticket WHERE sequenced_pool_idx = $1", pool_idx
            )
        await pool.execute(
            "DELETE FROM qiita.work_ticket WHERE prep_sample_idx = ANY($1::bigint[])",
            self.prep_sample_idxs,
        )
        await pool.execute(
            "DELETE FROM qiita.work_ticket WHERE study_idx = ANY($1::bigint[])", self.study_idxs
        )
        await pool.execute(
            "UPDATE qiita.study SET parent_study_idx = NULL WHERE idx = ANY($1::bigint[])",
            self.study_idxs,
        )
        await teardown_entity_graph(
            pool,
            study_idxs=self.study_idxs,
            biosample_idxs=self.biosample_idxs,
            prep_sample_idxs=self.prep_sample_idxs,
        )
        for run_idx, pool_idx in self.pools:
            await pool.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
            await pool.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
        await pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", self.features
        )
        await pool.execute("DELETE FROM qiita.study_tag WHERE idx = ANY($1::bigint[])", self.tags)


async def _new_study(pool, graph: _Graph, owner: int, **kwargs) -> int:
    study_idx = await seed_study(
        pool, owner_idx=owner, title=f"study-del-{secrets.token_hex(4)}", **kwargs
    )
    graph.study_idxs.append(study_idx)
    return study_idx


async def _add_sample(
    pool, graph: _Graph, owner: int, study_idx: int, *, into: tuple[int, int] | None = None
) -> dict:
    """A biosample linked to `study_idx`, with a sequenced prep_sample linked to it,
    in a new pool or in `into` (run_idx, pool_idx)."""
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=owner
    )
    graph.biosample_idxs.append(biosample_idx)
    await graph.add_prep_sample(pool, prep_sample_idx)
    await seed_biosample_to_study_link(
        pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner
    )
    run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
        pool,
        prep_sample_idx=prep_sample_idx,
        owner_idx=owner,
        sequenced_pool_item_id=secrets.token_hex(4),
        sequencing_run_idx=into[0] if into else None,
        sequenced_pool_idx=into[1] if into else None,
    )
    if into is None:
        graph.pools.append((run_idx, pool_idx))
    await pool.execute(
        "INSERT INTO qiita.prep_sample_to_study (prep_sample_idx, study_idx, created_by_idx)"
        " VALUES ($1, $2, $3)",
        prep_sample_idx,
        study_idx,
        owner,
    )
    return {
        "biosample_idx": biosample_idx,
        "prep_sample_idx": prep_sample_idx,
        "run_pool": (run_idx, pool_idx),
    }


async def _seed_two_sample_study(pool, graph: _Graph, owner: int, **study_kwargs) -> dict:
    study_idx = await _new_study(pool, graph, owner, **study_kwargs)
    first = await _add_sample(pool, graph, owner, study_idx)
    second = await _add_sample(pool, graph, owner, study_idx, into=first["run_pool"])
    return {"study_idx": study_idx, "samples": [first, second], "run_pool": first["run_pool"]}


async def _seed_ena_item(pool, graph: _Graph, owner: int, study_idx: int, state: str) -> int:
    async with pool.acquire() as conn, conn.transaction():
        batch_idx = await insert_ena_import_batch(conn, submitted_by_principal_idx=owner)
        item_idx = await insert_ena_import_batch_item(
            conn, batch_idx=batch_idx, ena_study_accession=f"PRJEB{secrets.randbelow(10**8)}"
        )
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item"
            " SET study_idx = $2, study_created = true, state = $3 WHERE idx = $1",
            item_idx,
            study_idx,
            state,
        )
    graph.batch_idxs.append(batch_idx)
    return item_idx


async def _seed_ticket(
    db,
    *,
    state: str,
    pool_idx: int | None = None,
    study_idx: int | None = None,
    prep_sample_idx: int | None = None,
):
    """A work ticket in `state` on a sequenced pool, a prep_sample, or a study
    (a study_prep ticket, with prep_idx 1, which no FK constrains)."""
    if pool_idx is not None:
        kind = "sequenced_pool"
    elif prep_sample_idx is not None:
        kind = "prep_sample"
    else:
        kind = "study_prep"
    action_id = "study-delete-test-action"
    version = f"v-{uuid.uuid4()}"
    await db.execute(
        "INSERT INTO qiita.action ("
        "  action_id, version, target_kind, scopes, audience, steps,"
        "  cpu_ceiling, mem_ceiling_gb, walltime_ceiling"
        ") VALUES ($1, $2, $3::qiita.scope_target_kind, $4::text[], $5::jsonb, '[]'::jsonb,"
        "          1, 1, '1 minute')",
        action_id,
        version,
        kind,
        ["prep_sample:write"],
        '{"service": false, "human_roles": ["system_admin"]}',
    )
    await db.execute(
        "INSERT INTO qiita.work_ticket"
        " (action_id, action_version, originator_principal_idx, scope_target_kind,"
        "  sequenced_pool_idx, prep_sample_idx, study_idx, prep_idx, state)"
        " VALUES ($1, $2, (SELECT MIN(idx) FROM qiita.principal),"
        "         $3::qiita.scope_target_kind, $4, $5, $6, $7, $8::qiita.work_ticket_state)",
        action_id,
        version,
        kind,
        pool_idx,
        prep_sample_idx,
        study_idx,
        None if study_idx is None else 1,
        state,
    )


async def _purge_only(**_kwargs):
    """A data-plane purge stub that writes nothing, for a re-issued delete."""
    return {}


async def _study_exists(pool, study_idx: int) -> bool:
    return await pool.fetchval("SELECT 1 FROM qiita.study WHERE idx = $1", study_idx) == 1


async def test_delete_study_removes_everything_only_it_holds(
    admin_client, postgres_pool, human_admin_session, stub_data_plane_purge
):
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)
        study_idx = seeded["study_idx"]
        run_idx, pool_idx = seeded["run_pool"]
        first = seeded["samples"][0]
        await seed_local_metadata_value(
            postgres_pool,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=first["biosample_idx"],
            study_idx=study_idx,
            display_name="note",
            value="b",
            created_by_idx=owner,
        )
        await seed_local_metadata_value(
            postgres_pool,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=first["prep_sample_idx"],
            study_idx=study_idx,
            display_name="note",
            value="p",
            created_by_idx=owner,
        )
        await seed_study_access(
            postgres_pool, study_idx=study_idx, principal_idx=owner, access_tier=Tier.ADMIN
        )
        item_idx = await _seed_ena_item(
            postgres_pool, graph, owner, study_idx, BatchItemState.DOWNLOADING
        )
        # A running import of an unrelated study does not block this one.
        unrelated = await _new_study(postgres_pool, graph, owner)
        await _seed_ena_item(postgres_pool, graph, owner, unrelated, BatchItemState.REGISTERED)
        _, study_field_idx = await seed_local_metadata_value(
            postgres_pool,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=seeded["samples"][1]["biosample_idx"],
            study_idx=study_idx,
            display_name="hidden",
            value="h",
            created_by_idx=owner,
        )
        await seed_field_exception(
            postgres_pool,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=seeded["samples"][1]["biosample_idx"],
            tier_override=Tier.ADMIN,
            created_by_idx=owner,
            study_field_idx=study_field_idx,
        )
        tag_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.study_tag (name, created_by_idx) VALUES ($1, $2) RETURNING idx",
            f"study-del-{secrets.token_hex(4)}",
            owner,
        )
        graph.tags.append(tag_idx)
        await postgres_pool.execute(
            "INSERT INTO qiita.study_tag_to_study (study_tag_idx, study_idx, created_by_idx)"
            " VALUES ($1, $2, $3)",
            tag_idx,
            study_idx,
            owner,
        )
        study_handle = await postgres_pool.fetchval(
            "SELECT export_entity_id FROM qiita.exported_entity WHERE study_idx = $1", study_idx
        )
        biosample_handles = [
            r["export_entity_id"]
            for r in await postgres_pool.fetch(
                "SELECT export_entity_id FROM qiita.exported_entity"
                " WHERE biosample_idx = ANY($1::bigint[]) ORDER BY biosample_idx",
                graph.biosample_idxs,
            )
        ]

        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=study_idx))

        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "study_idx": study_idx,
            "export_entity_id": study_handle,
            "sequenced_pool_idxs": [pool_idx],
            "prep_sample_deleted": 2,
            "biosample_deleted": 2,
            "biosample_export_entity_ids": biosample_handles,
            "work_ticket_deleted": 0,
            "ena_import_item_detached": 1,
            "read_rows_deleted": 7,
            "read_mask_rows_deleted": 3,
            "staged_reads_reaped": 0,
        }
        assert stub_data_plane_purge == [sorted(graph.prep_sample_idxs)]
        assert not await _study_exists(postgres_pool, study_idx)
        for table, column, idxs in (
            ("biosample", "idx", graph.biosample_idxs),
            ("biosample_field_exception", "biosample_idx", graph.biosample_idxs),
            ("prep_sample", "idx", graph.prep_sample_idxs),
            ("exported_entity", "biosample_idx", graph.biosample_idxs),
        ):
            assert (
                await postgres_pool.fetchval(
                    f"SELECT count(*) FROM qiita.{table} WHERE {column} = ANY($1::bigint[])", idxs
                )
                == 0
            ), table
        for table in (
            "exported_entity",
            "study_access",
            "study_tag_to_study",
            "biosample_study_field",
            "prep_sample_study_field",
        ):
            assert (
                await postgres_pool.fetchval(
                    f"SELECT count(*) FROM qiita.{table} WHERE study_idx = $1", study_idx
                )
                == 0
            ), table
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", pool_idx
            )
            is None
        )
        # The run stays, as the pool delete leaves it.
        assert (
            await postgres_pool.fetchval(
                "SELECT 1 FROM qiita.sequencing_run WHERE idx = $1", run_idx
            )
            == 1
        )
        item = await postgres_pool.fetchrow(
            "SELECT state, study_idx, study_created, failure_reason"
            " FROM qiita.ena_import_batch_item WHERE idx = $1",
            item_idx,
        )
        assert dict(item) == {
            "state": BatchItemState.FAILED,
            "study_idx": None,
            "study_created": False,
            "failure_reason": "the study it named was deleted",
        }
    finally:
        await graph.cleanup(postgres_pool)


async def test_delete_empty_study(admin_client, postgres_pool, human_admin_session):
    graph = _Graph()
    try:
        study_idx = await _new_study(postgres_pool, graph, human_admin_session["principal_idx"])
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=study_idx))
        assert resp.status_code == 200, resp.text
        assert resp.json()["sequenced_pool_idxs"] == []
        assert not await _study_exists(postgres_pool, study_idx)
    finally:
        await graph.cleanup(postgres_pool)


async def _study_bioproject(pool, seeded):
    await pool.execute(
        "UPDATE qiita.study SET bioproject_accession = 'PRJEB1' || $2 WHERE idx = $1",
        seeded["study_idx"],
        str(secrets.randbelow(10**8)),
    )


async def _study_ena(pool, seeded):
    await pool.execute(
        "UPDATE qiita.study SET ena_study_accession = 'ERP1' || $2 WHERE idx = $1",
        seeded["study_idx"],
        str(secrets.randbelow(10**8)),
    )


def _biosample_column(column):
    async def _set(pool, seeded):
        await pool.execute(
            f"UPDATE qiita.biosample SET {column} = 'SAMEA1' || $2 WHERE idx = $1",
            seeded["samples"][0]["biosample_idx"],
            str(secrets.randbelow(10**9)),
        )

    return _set


async def _biosample_experiment(pool, seeded):
    await pool.execute(
        "INSERT INTO qiita.ena_experiment (ena_experiment_accession, biosample_idx)"
        " VALUES ('ERX1' || $2, $1)",
        seeded["samples"][0]["biosample_idx"],
        str(secrets.randbelow(10**9)),
    )


@pytest.mark.parametrize(
    ("accession", "reason"),
    [
        ("study_bioproject", "it carries accession PRJEB1"),
        ("study_ena", "it carries accession ERP1"),
        ("biosample_accession", "1 of its biosample(s) carry an ENA accession"),
        ("ena_sample_accession", "1 of its biosample(s) carry an ENA accession"),
        ("ena_experiment", "1 of its biosample(s) carry an ENA accession"),
    ],
)
async def test_an_accession_blocks_unless_forced(
    admin_client, postgres_pool, human_admin_session, stub_data_plane_purge, accession, reason
):
    """Each accession on the study or a biosample is a soft block: 409 naming it
    without force, nothing touched, and force deletes."""
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)
        arrange = {
            "study_bioproject": _study_bioproject,
            "study_ena": _study_ena,
            "biosample_accession": _biosample_column("biosample_accession"),
            "ena_sample_accession": _biosample_column("ena_sample_accession"),
            "ena_experiment": _biosample_experiment,
        }[accession]
        await arrange(postgres_pool, seeded)
        url = URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"])

        resp = await admin_client.delete(url)
        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert reason in detail
        assert detail.endswith(FORCE_DELETE_HINT)
        assert stub_data_plane_purge == []
        assert await _study_exists(postgres_pool, seeded["study_idx"])

        resp = await admin_client.delete(url, params={"force": "true"})
        assert resp.status_code == 200, resp.text
        assert not await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def test_deleted_prep_samples_handles_are_retired_naming_the_biosample(
    admin_client, postgres_pool, human_admin_session
):
    """A QM<n> and the QL<n> naming one of the study's prep_samples are retired by
    the pool teardown while the biosample and its QB<n> still exist, so each retired
    row records both, though the delete then removes that QB<n>."""
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    mask_idx = handle_idx = None
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)
        first = seeded["samples"][0]
        accession = f"SAMN{secrets.randbelow(10**9)}"
        await postgres_pool.execute(
            "UPDATE qiita.biosample SET biosample_accession = $2 WHERE idx = $1",
            first["biosample_idx"],
            accession,
        )
        qb = await postgres_pool.fetchval(
            "SELECT export_entity_id FROM qiita.exported_entity WHERE biosample_idx = $1",
            first["biosample_idx"],
        )
        async with postgres_pool.acquire() as conn:
            mask_idx = (
                await mint_mask_definition(
                    conn,
                    filter_workflow="read-mask",
                    filter_version="1.0.0",
                    params={"filter_workflow": "read-mask", "probe": str(uuid.uuid4())},
                    principal_idx=owner,
                )
            )["mask_idx"]
        handle_idx = await postgres_pool.fetchval(
            "INSERT INTO qiita.exported_identifier (mask_idx, prep_sample_idx, created_by_idx)"
            " VALUES ($1, $2, $3) RETURNING idx",
            mask_idx,
            first["prep_sample_idx"],
            owner,
        )
        ql_idx = await postgres_pool.fetchval(
            "SELECT idx FROM qiita.exported_prep_sample WHERE prep_sample_idx = $1 AND NOT retired",
            first["prep_sample_idx"],
        )
        assert ql_idx is not None

        resp = await admin_client.delete(
            URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]), params={"force": "true"}
        )

        assert resp.status_code == 200, resp.text
        assert qb in resp.json()["biosample_export_entity_ids"]
        row = await postgres_pool.fetchrow(
            "SELECT retired, prep_sample_idx, named_biosample_accession,"
            "       named_biosample_export_entity_id"
            "  FROM qiita.exported_identifier WHERE idx = $1",
            handle_idx,
        )
        assert dict(row) == {
            "retired": True,
            "prep_sample_idx": None,
            "named_biosample_accession": accession,
            "named_biosample_export_entity_id": qb,
        }
        ql_row = await postgres_pool.fetchrow(
            "SELECT retired, prep_sample_idx, named_biosample_accession,"
            "       named_biosample_export_entity_id"
            "  FROM qiita.exported_prep_sample WHERE idx = $1",
            ql_idx,
        )
        assert dict(ql_row) == dict(row)
        assert (
            await postgres_pool.fetchval(
                "SELECT count(*) FROM qiita.exported_entity WHERE export_entity_id = $1", qb
            )
            == 0
        )
    finally:
        if handle_idx is not None:
            # The delete nulled its prep_sample_idx and deleted the QB it names, the
            # two keys the entity sweep finds a handle by.
            await postgres_pool.execute(
                "DELETE FROM qiita.exported_identifier WHERE idx = $1", handle_idx
            )
        await graph.cleanup(postgres_pool)
        if mask_idx is not None:
            await postgres_pool.execute(
                "DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx
            )


@pytest.mark.parametrize("on", ["pool", "study"])
async def test_terminal_ticket_blocks_unless_forced(
    admin_client, postgres_pool, human_admin_session, on
):
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(
            postgres_pool, graph, human_admin_session["principal_idx"]
        )
        if on == "pool":
            await _seed_ticket(
                postgres_pool, state=WorkTicketState.COMPLETED, pool_idx=seeded["run_pool"][1]
            )
        else:
            await _seed_ticket(
                postgres_pool, state=WorkTicketState.COMPLETED, study_idx=seeded["study_idx"]
            )
        url = URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"])

        resp = await admin_client.delete(url)
        assert resp.status_code == 409, resp.text
        assert "1 terminal work ticket(s)" in resp.json()["detail"]

        resp = await admin_client.delete(url, params={"force": "true"})
        assert resp.status_code == 200, resp.text
        assert resp.json()["work_ticket_deleted"] == 1
    finally:
        await graph.cleanup(postgres_pool)


async def _share_biosample(pool, graph, owner, seeded):
    other = await _new_study(pool, graph, owner)
    await seed_biosample_to_study_link(
        pool,
        biosample_idx=seeded["samples"][0]["biosample_idx"],
        study_idx=other,
        created_by_idx=owner,
    )


async def _mix_pool(pool, graph, owner, seeded):
    other = await _new_study(pool, graph, owner)
    await _add_sample(pool, graph, owner, other, into=seeded["run_pool"])


async def _unpooled_prep_sample(pool, graph, owner, seeded):
    prep_sample_idx = await seed_sequenced_prep_sample(
        pool, biosample_idx=seeded["samples"][0]["biosample_idx"], owner_idx=owner
    )
    await graph.add_prep_sample(pool, prep_sample_idx)


async def _child_study(pool, graph, owner, seeded):
    child = await _new_study(pool, graph, owner)
    await pool.execute(
        "UPDATE qiita.study SET parent_study_idx = $2 WHERE idx = $1", child, seeded["study_idx"]
    )


async def _submitted_biosample(pool, graph, owner, seeded):
    await pool.execute(
        "UPDATE qiita.biosample SET last_submission_at = now() WHERE idx = $1",
        seeded["samples"][1]["biosample_idx"],
    )


async def _submitted_study(pool, graph, owner, seeded):
    await pool.execute(
        "UPDATE qiita.study SET last_submission_at = now() WHERE idx = $1", seeded["study_idx"]
    )


async def _running_import(pool, graph, owner, seeded):
    await _seed_ena_item(pool, graph, owner, seeded["study_idx"], BatchItemState.REGISTERED)


def _running_import_by_accession(state, column):
    """An import item in `state` naming the study by its accession in `column`
    only, as one still resolving or not yet picked up does."""

    async def _arrange(pool, graph, owner, seeded):
        accession = f"PRJEB{secrets.randbelow(10**8)}"
        await pool.execute(
            f"UPDATE qiita.study SET {column} = $2 WHERE idx = $1",
            seeded["study_idx"],
            accession,
        )
        async with pool.acquire() as conn, conn.transaction():
            batch_idx = await insert_ena_import_batch(conn, submitted_by_principal_idx=owner)
            item_idx = await insert_ena_import_batch_item(
                conn, batch_idx=batch_idx, ena_study_accession=accession
            )
            await conn.execute(
                "UPDATE qiita.ena_import_batch_item SET state = $2 WHERE idx = $1", item_idx, state
            )
        graph.batch_idxs.append(batch_idx)

    return _arrange


async def _retired_link_to_another_study(pool, graph, owner, seeded):
    other = await _new_study(pool, graph, owner)
    biosample_idx = seeded["samples"][0]["biosample_idx"]
    await seed_biosample_to_study_link(
        pool, biosample_idx=biosample_idx, study_idx=other, created_by_idx=owner
    )
    await retire_biosample_to_study_link(
        pool, biosample_idx=biosample_idx, study_idx=other, retired_by_idx=owner
    )


async def _genome_a_reference_claims(pool, graph, owner, seeded):
    genome_idx, _ = await seed_genome(
        pool, source=GenomeSource.QIITA, prep_sample_idx=seeded["samples"][0]["prep_sample_idx"]
    )
    feature_idx = await seed_bare_feature(pool)
    await seed_feature_genome(pool, feature_idx=feature_idx, genome_idx=genome_idx)
    graph.features.append(feature_idx)


async def _in_flight_pool_ticket(pool, graph, owner, seeded):
    await _seed_ticket(pool, state=WorkTicketState.PROCESSING, pool_idx=seeded["run_pool"][1])


async def _in_flight_study_ticket(pool, graph, owner, seeded):
    await _seed_ticket(pool, state=WorkTicketState.QUEUED, study_idx=seeded["study_idx"])


@pytest.mark.parametrize(
    ("arrange", "reason"),
    [
        (_share_biosample, "1 of its biosample(s) are also linked to another study"),
        (_mix_pool, "hold 1 prep_sample(s) of biosamples not linked to this study"),
        (_unpooled_prep_sample, "1 prep_sample(s) of its biosamples are in no sequenced pool"),
        (_child_study, "1 child study(ies) name it as their parent"),
        (_submitted_biosample, "1 of its biosample(s) have a recorded submission attempt"),
        (_submitted_study, "it has a recorded submission attempt"),
        (_running_import, "1 ENA import item(s) naming it are still running"),
        (
            _running_import_by_accession(BatchItemState.PENDING, "bioproject_accession"),
            "1 ENA import item(s) naming it are still running",
        ),
        (
            _running_import_by_accession(BatchItemState.RESOLVING, "ena_study_accession"),
            "1 ENA import item(s) naming it are still running",
        ),
        (_retired_link_to_another_study, "1 of its biosample(s) are also linked to another study"),
        (_genome_a_reference_claims, "claimed by a reference"),
        (_in_flight_pool_ticket, "1 in-flight work ticket(s)"),
        (_in_flight_study_ticket, "1 in-flight work ticket(s) reference it"),
    ],
)
async def test_hard_blocks_refuse_even_with_force(
    admin_client, postgres_pool, human_admin_session, stub_data_plane_purge, arrange, reason
):
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)
        await arrange(postgres_pool, graph, owner, seeded)

        resp = await admin_client.delete(
            URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]), params={"force": "true"}
        )

        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert reason in detail
        assert not detail.endswith(FORCE_DELETE_HINT)
        assert stub_data_plane_purge == []
        assert await _study_exists(postgres_pool, seeded["study_idx"])
        assert await postgres_pool.fetchval(
            "SELECT count(*) FROM qiita.prep_sample WHERE idx = ANY($1::bigint[])",
            graph.prep_sample_idxs,
        ) == len(graph.prep_sample_idxs)
    finally:
        await graph.cleanup(postgres_pool)


async def test_study_that_changed_during_the_purge_is_refused(
    admin_client, postgres_pool, human_admin_session, monkeypatch
):
    """A biosample linked to the study after the precheck read it: the teardown's
    re-gate sees a different plan from the one whose reads were purged, and 409s
    with nothing removed from Postgres."""
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)

        async def _purge_then_link(*, prep_sample_idxs, signing_key, data_plane_url):
            late = await seed_biosample(postgres_pool, owner_idx=owner, created_by_idx=owner)
            graph.biosample_idxs.append(late)
            await seed_biosample_to_study_link(
                postgres_pool,
                biosample_idx=late,
                study_idx=seeded["study_idx"],
                created_by_idx=owner,
            )
            return {}

        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_then_link)
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))

        assert resp.status_code == 409, resp.text
        assert "changed while it was being deleted" in resp.json()["detail"]
        assert await _study_exists(postgres_pool, seeded["study_idx"])

        # Re-issued as is, the delete takes the late biosample too.
        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_only)
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))
        assert resp.status_code == 200, resp.text
        assert resp.json()["biosample_deleted"] == 3
        assert not await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def test_data_plane_failure_removes_nothing(
    admin_client, postgres_pool, human_admin_session, monkeypatch
):
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(
            postgres_pool, graph, human_admin_session["principal_idx"]
        )

        async def _boom(**_kwargs):
            raise _flight.FlightError("data plane unreachable")

        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _boom)
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))

        assert resp.status_code == 502, resp.text
        assert "nothing removed yet" in resp.json()["detail"]
        assert await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def test_unknown_study_is_404(admin_client):
    resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=99_999_999))
    assert resp.status_code == 404, resp.text


async def test_wet_lab_admin_is_403(postgres_pool, wet_lab_admin_session, human_admin_session):
    """wet_lab_admin holds study:write but not study:delete."""
    graph = _Graph()
    try:
        study_idx = await _new_study(postgres_pool, graph, human_admin_session["principal_idx"])
        async with await _client(postgres_pool, wet_lab_admin_session) as client:
            resp = await client.delete(URL_STUDY_BY_IDX.format(study_idx=study_idx))
        assert resp.status_code == 403, resp.text
        assert await _study_exists(postgres_pool, study_idx)
    finally:
        await graph.cleanup(postgres_pool)


async def test_every_fk_into_study_and_biosample_is_handled(postgres_pool):
    rows = await postgres_pool.fetch(
        "SELECT c.conrelid::regclass::text AS tbl, a.attname AS col"
        "  FROM pg_constraint c"
        "  JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)"
        " WHERE c.contype = 'f'"
        "   AND c.confrelid IN ('qiita.study'::regclass, 'qiita.biosample'::regclass)"
    )
    found = {(r["tbl"].removeprefix("qiita."), r["col"]) for r in rows}
    assert found == _HANDLED_FKS


@pytest.mark.parametrize(
    "write",
    ["link_to_this_study", "link_to_another_study", "into_its_pool", "ticket_on_its_prep_sample"],
)
async def test_teardown_waits_for_a_write_made_during_the_purge(
    admin_client, postgres_pool, human_admin_session, monkeypatch, write
):
    """A write still uncommitted when the teardown starts, holding a key-share lock
    on a row the teardown locks: a biosample link to this study (the study row),
    one of this study's biosamples linked to another study (the biosample row), or
    another study's prep_sample put into this study's pool (the pool row), or a work
    ticket on one of its prep_samples (the prep_sample row). The teardown waits
    for it to commit, and the re-gate then refuses with 409."""
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    held: list = []
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)
        other = await _new_study(postgres_pool, graph, owner)
        if write == "link_to_this_study":
            biosample_idx = await seed_biosample(
                postgres_pool, owner_idx=owner, created_by_idx=owner
            )
            graph.biosample_idxs.append(biosample_idx)
            target = seeded["study_idx"]
        elif write == "link_to_another_study":
            biosample_idx = seeded["samples"][0]["biosample_idx"]
            target = other
        elif write == "ticket_on_its_prep_sample":
            pass
        else:
            biosample_idx, foreign_prep = await seed_biosample_with_sequenced_prep_sample(
                postgres_pool, owner_idx=owner
            )
            graph.biosample_idxs.append(biosample_idx)
            await graph.add_prep_sample(postgres_pool, foreign_prep)
            await seed_biosample_to_study_link(
                postgres_pool, biosample_idx=biosample_idx, study_idx=other, created_by_idx=owner
            )

        async def _purge_while_a_write_is_uncommitted(**_kwargs):
            conn = await postgres_pool.acquire()
            tr = conn.transaction()
            await tr.start()
            held.append(conn)
            if write == "ticket_on_its_prep_sample":
                await _seed_ticket(
                    conn,
                    state=WorkTicketState.QUEUED,
                    prep_sample_idx=seeded["samples"][0]["prep_sample_idx"],
                )
            elif write == "into_its_pool":
                run_idx, pool_idx = seeded["run_pool"]
                await seed_sequenced_sample_subtype(
                    conn,
                    prep_sample_idx=foreign_prep,
                    owner_idx=owner,
                    sequenced_pool_item_id=secrets.token_hex(4),
                    sequencing_run_idx=run_idx,
                    sequenced_pool_idx=pool_idx,
                )
            else:
                await conn.execute(
                    "INSERT INTO qiita.biosample_to_study"
                    " (biosample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                    biosample_idx,
                    target,
                    owner,
                )

            async def _commit_later():
                await asyncio.sleep(0.5)
                await tr.commit()
                await postgres_pool.release(conn)

            held.append(asyncio.create_task(_commit_later()))
            return {}

        monkeypatch.setattr(
            _study_routes, "delete_pool_reads_data", _purge_while_a_write_is_uncommitted
        )
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))

        # Refused by the re-gate after the wait, not by the conflict mapping that a
        # write the locks did not hold off would reach.
        assert resp.status_code == 409, resp.text
        assert "could not be torn down" not in resp.json()["detail"]
        assert await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        if len(held) == 2:
            await held[1]
        await graph.cleanup(postgres_pool)


def _fk_violation():
    exc = asyncpg.ForeignKeyViolationError("simulated")
    exc.constraint_name = "some_table_study_idx_fkey"
    return exc


@pytest.mark.parametrize(
    ("make_error", "says", "does_not_say"),
    [
        (
            lambda: asyncpg.DeadlockDetectedError("simulated"),
            "The teardown deadlocked with a concurrent write; re-issuing the delete retries it",
            "does not clear",
        ),
        (
            _fk_violation,
            (
                "A row still references a row the delete removes, through"
                " some_table_study_idx_fkey: either one written concurrently, which"
                " re-issuing the delete clears, or one the delete does not clear"
            ),
            "deadlocked",
        ),
    ],
)
async def test_teardown_conflict_is_409_and_rolls_back(
    admin_client, postgres_pool, human_admin_session, monkeypatch, make_error, says, does_not_say
):
    """A deadlock with a concurrent writer, or a referencing row the locks did not
    hold off, rolls the teardown back and answers 409 naming which, without the
    error's own text; re-issuing the delete then completes it."""
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(
            postgres_pool, graph, human_admin_session["principal_idx"]
        )
        real_cascade = _study_routes.delete_study_cascade

        async def _cascade_then_conflict(conn, study_idx, plan):
            await real_cascade(conn, study_idx, plan)
            raise make_error()

        monkeypatch.setattr(_study_routes, "delete_study_cascade", _cascade_then_conflict)
        url = URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"])
        resp = await admin_client.delete(url)

        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert "could not be torn down" in detail
        assert "its reads were already purged" in detail
        assert says in detail
        assert does_not_say not in detail
        assert "simulated" not in detail
        assert await _study_exists(postgres_pool, seeded["study_idx"])

        monkeypatch.setattr(_study_routes, "delete_study_cascade", real_cascade)
        resp = await admin_client.delete(url)
        assert resp.status_code == 200, resp.text
        assert not await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def _write_an_accession(pool, seeded):
    await pool.execute(
        "UPDATE qiita.biosample SET ena_sample_accession = 'SAMEA1' || $2 WHERE idx = $1",
        seeded["samples"][0]["biosample_idx"],
        str(secrets.randbelow(10**9)),
    )


async def _write_a_completed_study_ticket(pool, seeded):
    await _seed_ticket(pool, state=WorkTicketState.COMPLETED, study_idx=seeded["study_idx"])


@pytest.mark.parametrize(
    ("write", "reason"),
    [
        (_write_an_accession, "1 of its biosample(s) carry an ENA accession"),
        (_write_a_completed_study_ticket, "1 terminal work ticket(s) reference it"),
    ],
)
async def test_soft_block_written_during_the_purge_refuses_an_unforced_delete(
    admin_client, postgres_pool, human_admin_session, monkeypatch, write, reason
):
    """The teardown re-gates with the caller's force: a soft block that appears
    while the reads are purged refuses a delete made without force, and the 409
    says the reads are already gone."""
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(
            postgres_pool, graph, human_admin_session["principal_idx"]
        )

        async def _purge_then_write(**_kwargs):
            await write(postgres_pool, seeded)
            return {}

        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_then_write)
        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))

        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert reason in detail
        assert "Its reads were already purged; nothing else was removed" in detail
        assert await _study_exists(postgres_pool, seeded["study_idx"])

        # Re-issued with force, the delete finishes.
        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_only)
        resp = await admin_client.delete(
            URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]), params={"force": "true"}
        )
        assert resp.status_code == 200, resp.text
        assert not await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def test_hard_block_written_during_the_purge_says_the_reads_are_gone(
    admin_client, postgres_pool, human_admin_session, monkeypatch
):
    """A hard block that appears while the reads are purged refuses even a forced
    delete, and the 409 says the reads are already gone."""
    owner = human_admin_session["principal_idx"]
    graph = _Graph()
    try:
        seeded = await _seed_two_sample_study(postgres_pool, graph, owner)

        async def _purge_then_add_a_child(**_kwargs):
            await _child_study(postgres_pool, graph, owner, seeded)
            return {}

        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_then_add_a_child)
        resp = await admin_client.delete(
            URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]), params={"force": "true"}
        )

        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert "1 child study(ies) name it as their parent" in detail
        assert "Its reads were already purged; nothing else was removed" in detail
        assert await _study_exists(postgres_pool, seeded["study_idx"])

        # Once the child no longer names it, a re-issued forced delete finishes.
        await postgres_pool.execute(
            "UPDATE qiita.study SET parent_study_idx = NULL WHERE parent_study_idx = $1",
            seeded["study_idx"],
        )
        monkeypatch.setattr(_study_routes, "delete_pool_reads_data", _purge_only)
        resp = await admin_client.delete(
            URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]), params={"force": "true"}
        )
        assert resp.status_code == 200, resp.text
        assert not await _study_exists(postgres_pool, seeded["study_idx"])
    finally:
        await graph.cleanup(postgres_pool)


async def test_delete_reaps_every_prep_samples_staged_reads(
    admin_client, postgres_pool, human_admin_session, tmp_path
):
    """The staged read copy of each deleted prep_sample is removed from the
    staging root, and the answer counts them."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    graph = _Graph()
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_scratch_staging=tmp_path,
    )
    try:
        seeded = await _seed_two_sample_study(
            postgres_pool, graph, human_admin_session["principal_idx"]
        )
        staged = [
            compute_reads_staging_path(tmp_path, sample["prep_sample_idx"])
            for sample in seeded["samples"]
        ]
        for path in staged:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"PAR1-fake")

        resp = await admin_client.delete(URL_STUDY_BY_IDX.format(study_idx=seeded["study_idx"]))

        assert resp.status_code == 200, resp.text
        assert resp.json()["staged_reads_reaped"] == 2
        assert [path.exists() for path in staged] == [False, False]
    finally:
        _install_settings(app)
        await graph.cleanup(postgres_pool)
