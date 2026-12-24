"""DB tests for the masked-read export a signed-in caller drives (`qiita mask export`):

  * GET  /read-masked/export — the roster. The caller names prep_samples by public names
    (a study's `QS`, a biosample's `QB`, a run's `instrument_run_id`); the route
    narrows them to the prep_samples the caller may read, resolves each across the
    mask's group, and names each one that it lists for export by its minted `QM` and
    its mask's `QP`.
  * POST /read-masked/export/ticket — a DoGet ticket on `read_masked` for one `QM`.

Both read at `Tier.VIEWER` through the read rule (`filter_prep_samples_caller_can_read`;
docs/architecture/data-model.md, "Who reads a study's data"); wet_lab_admin and above
bypass it.
"""

import base64
import json
import secrets
import struct
import time
import typing

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_READ_MASKED_EXPORT, URL_READ_MASKED_EXPORT_TICKET
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER, Scope, TokenOrigin
from qiita_common.models import (
    EXPORT_ID_PREFIX,
    EXPORT_PROCESSING_PREFIX,
    JOINING_VERDICTS,
    MASKED_READ_EXPORT_COLUMNS,
    PREP_SAMPLE_EXPORT_PREFIX,
    DefinitionGroupRefusal,
    DefinitionKind,
    MaskDefinitionStatus,
    MaskSampleState,
    SampleResolutionReason,
    SampleResolutionState,
    Tier,
    WorkTicketState,
)

from qiita_control_plane.auth.tickets import token_expiry
from qiita_control_plane.definition_similarity import decide_equivalence, open_equivalence
from qiita_control_plane.main import app
from qiita_control_plane.repositories import IncompleteMintError
from qiita_control_plane.repositories.block import (
    MASK_SAMPLE_COMPLETED,
    MASK_SAMPLE_INVALIDATED,
    MASK_SAMPLE_PENDING,
)
from qiita_control_plane.repositories.exported_identifier import mint_exported_mask_identifiers
from qiita_control_plane.repositories.mask_definition import (
    MaskDefinitionNotFound,
    transition_mask_definition_status,
)
from qiita_control_plane.testing.db_seeds import (
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_output_equivalences, delete_principal

from . import test_mask_definition_read as mask_read
from .conftest import _grant_study_access, _seed_study, role_keyed_clients  # noqa: F401
from .test_mask_definition_read import _seed_gate_row, _seed_mask, _seed_mask_ticket

pytestmark = pytest.mark.db

ctx = mask_read.ctx

# Keys the export must never send a caller: every internal idx that names study data.
# A mask's idx is a global config's name (`qiita mask list` prints it), so the
# `mask_idx`, `group` and `definition_idx` a response carries are not in this set.
_STUDY_DATA_IDX_KEYS = frozenset(
    {
        "prep_sample_idx",
        "work_ticket_idx",
        "study_idx",
        "biosample_idx",
        "sequenced_pool_idx",
        "sequencing_run_idx",
    }
)


@pytest.fixture(autouse=True)
def _signing_key(ctx):
    """A known signing key on app.state, so the ticket route's
    get_flight_signing_key resolves."""
    from qiita_control_plane.config import Settings

    app.state.settings = Settings(
        database_url="unused", flight_signing_key=b"\x00" * 32, data_plane_url="unused"
    )


def _keys_at_any_depth(value) -> set[str]:
    if isinstance(value, dict):
        return set(value) | {k for v in value.values() for k in _keys_at_any_depth(v)}
    if isinstance(value, list):
        return {k for v in value for k in _keys_at_any_depth(v)}
    return set()


def _decode_ticket_payload(ticket_b64: str) -> dict:
    """The JSON payload of a signed Flight ticket.
    Wire: <1B version><4B payload_len><payload><64B Ed25519 signature><8B expiry>."""
    raw = base64.b64decode(ticket_b64)
    payload_len = struct.unpack(">I", raw[1:5])[0]
    return json.loads(raw[5 : 5 + payload_len])


async def _export_entity_id(pool, *, column: str, idx: int) -> str:
    handle = await pool.fetchval(
        f"SELECT export_entity_id FROM qiita.exported_entity WHERE {column} = $1", idx
    )
    assert handle is not None, (column, idx)
    return handle


async def _live_qm(pool, *, mask_idx: int, prep_sample_idx: int) -> str | None:
    return await pool.fetchval(
        "SELECT export_id FROM qiita.exported_identifier"
        " WHERE mask_idx = $1 AND prep_sample_idx = $2 AND NOT retired",
        mask_idx,
        prep_sample_idx,
    )


async def _live_qp(pool, *, mask_idx: int) -> str | None:
    return await pool.fetchval(
        "SELECT export_processing_id FROM qiita.exported_processing"
        " WHERE mask_idx = $1 AND NOT retired",
        mask_idx,
    )


async def _live_ql(pool, *, prep_sample_idx: int) -> str | None:
    return await pool.fetchval(
        "SELECT export_prep_sample_id FROM qiita.exported_prep_sample"
        " WHERE prep_sample_idx = $1 AND NOT retired",
        prep_sample_idx,
    )


async def _mint_qm(ctx, *, mask_idx: int, prep_sample_idx: int, **kwargs) -> str:
    """Mint a `QM` directly, so a ticket test does not depend on the roster."""
    async with ctx["pool"].acquire() as conn, conn.transaction():
        rows = await mint_exported_mask_identifiers(
            conn,
            mask_idx=mask_idx,
            prep_sample_idxs=[prep_sample_idx],
            created_by_idx=ctx["admin_session"]["principal_idx"],
            **kwargs,
        )
    return rows[0]["export_id"]


async def _new_run(ctx, *, pools: int) -> tuple[str, int, list[int]]:
    """A sequencing run with `pools` pools, tracked for teardown. Returns
    `(instrument_run_id, run_idx, pool_idxs)`."""
    owner = ctx["admin_session"]["principal_idx"]
    instrument_run_id = f"export-run-{secrets.token_hex(4)}"
    run_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        instrument_run_id,
        owner,
    )
    ctx["created"]["sequencing_run"].append(run_idx)
    pool_idxs = []
    for _ in range(pools):
        pool_idx = await ctx["pool"].fetchval(
            "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
            " VALUES ($1, $2) RETURNING idx",
            run_idx,
            owner,
        )
        ctx["created"]["sequenced_pool"].append(pool_idx)
        pool_idxs.append(pool_idx)
    return instrument_run_id, run_idx, pool_idxs


_FRESH = object()


async def _sample(
    ctx,
    *,
    run_idx: int | None,
    pool_idx: int | None,
    studies: list[int],
    accession: str | None | object = _FRESH,
) -> dict:
    """A prep_sample on `pool_idx` (unpooled when None), linked to each of `studies`,
    its biosample with `accession`, a fresh one unless given. Returns its idxs (its
    biosample's too), accession and `QB`."""
    pool = ctx["pool"]
    owner = ctx["admin_session"]["principal_idx"]
    if accession is _FRESH:
        accession = f"SAMN{secrets.token_hex(4)}"
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=owner, biosample_accession=accession
    )
    ctx["created"]["biosample"].append(biosample_idx)
    ctx["created"]["prep_sample"].append(prep_sample_idx)
    for study_idx in studies:
        await seed_biosample_to_study_link(
            pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner
        )
        await pool.execute(
            "INSERT INTO qiita.prep_sample_to_study (prep_sample_idx, study_idx, created_by_idx)"
            " VALUES ($1, $2, $3)",
            prep_sample_idx,
            study_idx,
            owner,
        )
    if pool_idx is None:
        await pool.execute(
            "INSERT INTO qiita.sequenced_sample (prep_sample_idx, created_by_idx) VALUES ($1, $2)",
            prep_sample_idx,
            owner,
        )
    else:
        await seed_sequenced_sample_subtype(
            pool,
            prep_sample_idx=prep_sample_idx,
            owner_idx=owner,
            sequenced_pool_item_id=f"item-{secrets.token_hex(4)}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
    return {
        "prep_sample_idx": prep_sample_idx,
        "biosample_idx": biosample_idx,
        "accession": accession,
        "qb": await _export_entity_id(pool, column="biosample_idx", idx=biosample_idx),
    }


async def _drop_from_selection(ctx, prep_sample_idx: int, *, by: str) -> None:
    """Take a prep_sample out of every selection that the export makes: retire it
    (`by="retired"`), or give its sequenced_sample an ENA status (`by="ena_status"`)."""
    if by == "retired":
        await ctx["pool"].execute(
            "UPDATE qiita.prep_sample"
            " SET retired = true, retired_at = now(), retired_by_idx = $2 WHERE idx = $1",
            prep_sample_idx,
            ctx["admin_session"]["principal_idx"],
        )
    elif by == "ena_status":
        await ctx["pool"].execute(
            "UPDATE qiita.sequenced_sample"
            " SET ena_status = 'suppressed', ena_availability_checked_at = now()"
            " WHERE prep_sample_idx = $1",
            prep_sample_idx,
        )
    else:
        raise ValueError(f"unknown way to leave the selection: {by!r}")


@pytest_asyncio.fixture
async def world(ctx):
    """One mask, three studies, and prep_samples placed to exercise every rule.

    Studies: `granted` (private, the regular user holds VIEWER), `hidden` (private,
    no grant), `public` (public default, no grant).

    Run `run` has two pools, `lane1` and `lane2`; `other_run` and `hidden_run` have
    one each. Every prep_sample is masked-complete under `mask` unless noted:

    - `done` (lane1, granted) and `second` (lane2, granted): processed;
    - `unmasked` (lane1, granted): no run under the mask, so left out;
    - `hidden_ps` (lane1, hidden): not readable by the user;
    - `shared` (lane1, granted and hidden): readable through its `granted` link;
    - `public_ps` (lane2, public): readable through the public default;
    - `retired` (lane1, granted): a retired prep_sample, never listed;
    - `flagged` (lane1, granted): ENA status set, never listed;
    - `elsewhere` (other_run, granted): processed, on another run;
    - `hidden_only` (hidden_run, hidden): the only prep_sample on its run.
    """
    pool = ctx["pool"]
    admin = ctx["admin_session"]["principal_idx"]
    mask = await _seed_mask(ctx, params=json.dumps({"t": f"export-{secrets.token_hex(4)}"}))
    granted = await _seed_study(ctx, owner_idx=admin, suffix="granted")
    await _grant_study_access(
        ctx,
        study_idx=granted,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=admin,
    )
    hidden = await _seed_study(ctx, owner_idx=admin, suffix="hidden")
    public = await _seed_study(ctx, owner_idx=admin, suffix="public", default_tier=Tier.PUBLIC)

    run_id, run_idx, (lane1, lane2) = await _new_run(ctx, pools=2)
    other_run_id, other_run_idx, (other_pool,) = await _new_run(ctx, pools=1)
    hidden_run_id, hidden_run_idx, (hidden_pool,) = await _new_run(ctx, pools=1)

    placement = {
        "done": (run_idx, lane1, [granted]),
        "second": (run_idx, lane2, [granted]),
        "unmasked": (run_idx, lane1, [granted]),
        "hidden_ps": (run_idx, lane1, [hidden]),
        "shared": (run_idx, lane1, [granted, hidden]),
        "public_ps": (run_idx, lane2, [public]),
        "retired": (run_idx, lane1, [granted]),
        "flagged": (run_idx, lane1, [granted]),
        "elsewhere": (other_run_idx, other_pool, [granted]),
        "hidden_only": (hidden_run_idx, hidden_pool, [hidden]),
    }
    samples = {
        name: await _sample(ctx, run_idx=r, pool_idx=p, studies=s)
        for name, (r, p, s) in placement.items()
    }
    for name, sample in samples.items():
        if name != "unmasked":
            await _seed_gate_row(
                ctx,
                mask_idx=mask,
                prep_sample_idx=sample["prep_sample_idx"],
                state=MASK_SAMPLE_COMPLETED,
            )
    await _drop_from_selection(ctx, samples["retired"]["prep_sample_idx"], by="retired")
    await _drop_from_selection(ctx, samples["flagged"]["prep_sample_idx"], by="ena_status")

    yield {
        "mask": mask,
        "granted_study_idx": granted,
        "hidden_study_idx": hidden,
        "qs": {
            "granted": await _export_entity_id(pool, column="study_idx", idx=granted),
            "hidden": await _export_entity_id(pool, column="study_idx", idx=hidden),
            "public": await _export_entity_id(pool, column="study_idx", idx=public),
        },
        "run": run_id,
        "other_run": other_run_id,
        "hidden_run": hidden_run_id,
        **samples,
    }

    await pool.execute(
        "DELETE FROM qiita.exported_processing WHERE mask_idx = ANY($1::bigint[])",
        ctx["created"]["mask"],
    )


async def _roster(client, mask_idx: int, **params):
    return await client.get(URL_READ_MASKED_EXPORT, params={"mask_idx": mask_idx, **params})


def _by_qb(entries: list[dict]) -> dict[str, dict]:
    return {e["biosample_export_entity_id"]: e for e in entries}


def _qbs(world, *names: str) -> set[str]:
    return {world[name]["qb"] for name in names}


# ---------------------------------------------------------------------------
# Roster: what a caller reads
# ---------------------------------------------------------------------------


async def test_a_viewer_reads_a_studys_processed_prep_samples_by_public_handles(ctx, world):
    """Each processed prep_sample comes back named by its minted `QM`, its mask's
    `QP`, its biosample's `QB` and accession; the one with no run is left out with
    its state and reason."""
    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["missing"] == []
    assert body["mask_idx"] == world["mask"]
    samples = _by_qb(body["samples"])
    assert set(samples) == _qbs(world, "done", "second", "shared", "elsewhere")
    qp = await _live_qp(ctx["pool"], mask_idx=world["mask"])
    for name in ("done", "second", "shared", "elsewhere"):
        sample = samples[world[name]["qb"]]
        assert sample["biosample_accession"] == world[name]["accession"]
        assert sample["export_processing_id"] == qp
        assert sample["export_id"] == await _live_qm(
            ctx["pool"], mask_idx=world["mask"], prep_sample_idx=world[name]["prep_sample_idx"]
        )
        assert sample["export_id"].startswith(EXPORT_ID_PREFIX)
    assert qp.startswith(EXPORT_PROCESSING_PREFIX)
    left_out = _by_qb(body["left_out"])
    assert set(left_out) == _qbs(world, "unmasked")
    assert left_out[world["unmasked"]["qb"]] == {
        "export_prep_sample_id": await _live_ql(
            ctx["pool"], prep_sample_idx=world["unmasked"]["prep_sample_idx"]
        ),
        "biosample_export_entity_id": world["unmasked"]["qb"],
        "biosample_accession": world["unmasked"]["accession"],
        "state": SampleResolutionState.NOT_PROCESSED,
        "reason": SampleResolutionReason.NO_RUN,
    }


async def test_a_private_study_without_a_grant_is_missing(ctx, world):
    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["hidden"])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["samples"], body["left_out"], body["missing"]) == (
        [],
        [],
        [world["qs"]["hidden"]],
    )


async def test_a_public_default_study_is_read_without_a_grant(ctx, world):
    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["public"])

    assert resp.status_code == 200, resp.text
    assert set(_by_qb(resp.json()["samples"])) == _qbs(world, "public_ps")


async def test_a_prep_sample_is_read_through_any_study_it_links_to(ctx, world):
    """`shared` is linked to `hidden` too, but one link that admits the caller is
    enough; `hidden_ps`, linked to `hidden` alone, is narrowed out."""
    body = (await _roster(ctx["user"], world["mask"], instrument_run_id=world["run"])).json()

    listed = set(_by_qb(body["samples"])) | set(_by_qb(body["left_out"]))
    assert world["shared"]["qb"] in _by_qb(body["samples"])
    assert world["hidden_ps"]["qb"] not in listed
    assert body["missing"] == []


async def test_a_narrowed_out_prep_sample_gets_no_handle(ctx, world):
    """Narrowing comes before minting: reading a run mints nothing for the
    prep_samples that the caller cannot read."""
    resp = await _roster(ctx["user"], world["mask"], instrument_run_id=world["run"])

    assert resp.status_code == 200, resp.text
    assert (
        await _live_qm(
            ctx["pool"],
            mask_idx=world["mask"],
            prep_sample_idx=world["hidden_ps"]["prep_sample_idx"],
        )
        is None
    )


async def test_a_run_covers_every_pool_on_it(ctx, world):
    body = (await _roster(ctx["user"], world["mask"], instrument_run_id=world["run"])).json()

    assert set(_by_qb(body["samples"])) == _qbs(world, "done", "second", "shared", "public_ps")
    assert set(_by_qb(body["left_out"])) == _qbs(world, "unmasked")


@pytest.mark.parametrize("role", ["wet", "admin"])
async def test_the_bypass_roles_read_every_prep_sample(ctx, world, role):
    body = (await _roster(ctx[role], world["mask"], instrument_run_id=world["run"])).json()

    assert set(_by_qb(body["samples"])) == _qbs(
        world, "done", "second", "public_ps", "hidden_ps", "shared"
    )
    assert set(_by_qb(body["left_out"])) == _qbs(world, "unmasked")


@pytest.mark.parametrize("role", ["user", "wet"])
async def test_retired_and_ena_flagged_prep_samples_are_never_listed(ctx, world, role):
    body = (await _roster(ctx[role], world["mask"], study=world["qs"]["granted"])).json()

    listed = set(_by_qb(body["samples"])) | set(_by_qb(body["left_out"]))
    assert not listed & _qbs(world, "retired", "flagged")
    assert _qbs(world, "done", "second") <= set(_by_qb(body["samples"]))


@pytest.mark.parametrize("by", ["retired", "ena_status"])
@pytest.mark.parametrize("role", ["user", "wet", "admin"])
async def test_a_run_holding_only_prep_samples_out_of_the_selection_is_missing_for_every_caller(
    ctx, world, role, by
):
    """A run has no read rule of its own, so it is `missing` when it selects no
    prep_sample that the caller may read. A retired or ENA-flagged prep_sample is never
    selected, so a run holding only one is not found even by a role that reads every
    prep_sample. Before the change, the run is not in `missing` and its prep_sample is
    listed."""
    run_id, run_idx, (pool_idx,) = await _new_run(ctx, pools=1)
    sample = await _sample(
        ctx, run_idx=run_idx, pool_idx=pool_idx, studies=[world["granted_study_idx"]]
    )
    before = (await _roster(ctx[role], world["mask"], instrument_run_id=run_id)).json()
    assert before["missing"] == []
    assert sample["qb"] in _by_qb(before["samples"]) | _by_qb(before["left_out"])

    await _drop_from_selection(ctx, sample["prep_sample_idx"], by=by)
    resp = await _roster(ctx[role], world["mask"], instrument_run_id=run_id)

    assert resp.status_code == 200, resp.text
    assert resp.json()["missing"] == [run_id]


async def test_selectors_combine_as_and(ctx, world):
    body = (
        await _roster(
            ctx["user"],
            world["mask"],
            study=world["qs"]["granted"],
            instrument_run_id=world["run"],
        )
    ).json()

    assert set(_by_qb(body["samples"])) == _qbs(world, "done", "second", "shared")
    assert set(_by_qb(body["left_out"])) == _qbs(world, "unmasked")


async def test_biosamples_are_named_by_a_repeated_qb(ctx, world):
    body = (
        await _roster(
            ctx["user"], world["mask"], biosample=[world["done"]["qb"], world["public_ps"]["qb"]]
        )
    ).json()

    assert set(_by_qb(body["samples"])) == _qbs(world, "done", "public_ps")
    assert body["missing"] == []


def _missing_name(world, param: str, kind: str) -> str:
    if kind == "unknown":
        return {
            "study": "QS999999999",
            "biosample": "QB999999999",
            "instrument_run_id": f"no-such-run-{secrets.token_hex(4)}",
        }[param]
    return {
        "study": world["qs"]["hidden"],
        "biosample": world["hidden_ps"]["qb"],
        "instrument_run_id": world["hidden_run"],
    }[param]


@pytest.mark.parametrize("kind", ["unknown", "unreadable"])
@pytest.mark.parametrize("param", ["study", "biosample", "instrument_run_id"])
async def test_unknown_and_unreadable_names_are_missing_alike(ctx, world, param, kind):
    """An unknown name and one the caller cannot read get the same answer, so the
    roster tells nobody whether a study, a biosample or a run exists."""
    name = _missing_name(world, param, kind)
    resp = await _roster(ctx["user"], world["mask"], **{param: name})

    assert resp.status_code == 200, resp.text
    assert resp.json() | {"decisions": None} == {
        "mask_idx": world["mask"],
        "group": [world["mask"]],
        "deprecated": False,
        "deprecation_reason": None,
        "decisions": None,
        "samples": [],
        "left_out": [],
        "missing": [name],
    }


@pytest.mark.parametrize(
    ("param", "value"),
    [("study", "QB1"), ("study", "1"), ("biosample", "QS1"), ("biosample", "QB")],
)
async def test_a_malformed_handle_is_422(ctx, world, param, value):
    resp = await _roster(ctx["user"], world["mask"], **{param: value})
    assert resp.status_code == 422, resp.text


async def test_the_roster_sends_no_study_data_idx(ctx, world):
    resp = await _roster(ctx["wet"], world["mask"], instrument_run_id=world["run"])

    assert resp.status_code == 200, resp.text
    keys = _keys_at_any_depth(resp.json())
    assert {"export_prep_sample_id", "biosample_accession"} <= keys  # reaches nested
    assert not keys & _STUDY_DATA_IDX_KEYS


async def test_the_handles_are_minted_once(ctx, world):
    first = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])
    second = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])

    assert first.status_code == second.status_code == 200
    assert first.json()["samples"] == second.json()["samples"]


async def test_a_left_out_prep_sample_gets_no_handle(ctx, world):
    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])

    assert resp.status_code == 200, resp.text
    assert (
        await _live_qm(
            ctx["pool"],
            mask_idx=world["mask"],
            prep_sample_idx=world["unmasked"]["prep_sample_idx"],
        )
        is None
    )


@pytest.mark.parametrize("accession", [None, "../evil'"])
async def test_a_processed_prep_sample_with_no_usable_accession_is_left_out_without_a_handle(
    ctx, world, accession
):
    """The export names its files by the accession, so a processed prep_sample whose
    biosample has none, or one unfit for a file name, is left out before anything is
    minted for it, and the others are still named."""
    sample = await _sample(
        ctx,
        run_idx=None,
        pool_idx=None,
        studies=[world["granted_study_idx"]],
        accession=accession,
    )
    await _seed_gate_row(
        ctx,
        mask_idx=world["mask"],
        prep_sample_idx=sample["prep_sample_idx"],
        state=MASK_SAMPLE_COMPLETED,
    )

    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert set(_by_qb(body["samples"])) == _qbs(world, "done", "second", "shared", "elsewhere")
    entry = _by_qb(body["left_out"])[sample["qb"]]
    assert (entry["state"], entry["reason"]) == (
        SampleResolutionState.NOT_PROCESSED,
        SampleResolutionReason.NO_USABLE_ACCESSION,
    )
    assert (
        await _live_qm(
            ctx["pool"], mask_idx=world["mask"], prep_sample_idx=sample["prep_sample_idx"]
        )
        is None
    )


async def test_a_mask_reached_only_through_a_prep_sample_with_no_usable_accession_gets_no_qp(
    ctx, world
):
    """The roster publishes a mask's `QP` only when it lists for export a prep_sample
    that resolves to that mask. A mask reached only through a prep_sample whose
    biosample has no usable accession therefore gets no handle, and its settings stay
    editable."""
    sample = await _sample(
        ctx, run_idx=None, pool_idx=None, studies=[world["granted_study_idx"]], accession=None
    )
    await _seed_gate_row(
        ctx,
        mask_idx=world["mask"],
        prep_sample_idx=sample["prep_sample_idx"],
        state=MASK_SAMPLE_COMPLETED,
    )

    resp = await _roster(ctx["user"], world["mask"], biosample=[sample["qb"]])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["samples"] == []
    assert _by_qb(body["left_out"])[sample["qb"]]["reason"] == (
        SampleResolutionReason.NO_USABLE_ACCESSION
    )
    assert await _live_qp(ctx["pool"], mask_idx=world["mask"]) is None
    assert (
        await _live_qm(
            ctx["pool"], mask_idx=world["mask"], prep_sample_idx=sample["prep_sample_idx"]
        )
        is None
    )


async def test_each_entry_names_its_prep_sample_by_its_ql(ctx, world):
    """A biosample can have several prep_samples, so every entry, exported or left
    out, carries its prep_sample's own live `QL` beside its biosample's `QB`."""
    body = (await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])).json()

    entries = _by_qb(body["samples"]) | _by_qb(body["left_out"])
    assert set(entries) == _qbs(world, "done", "second", "shared", "elsewhere", "unmasked")
    for name in ("done", "second", "shared", "elsewhere", "unmasked"):
        ql = await _live_ql(ctx["pool"], prep_sample_idx=world[name]["prep_sample_idx"])
        assert ql is not None and ql.startswith(PREP_SAMPLE_EXPORT_PREFIX), name
        assert entries[world[name]["qb"]]["export_prep_sample_id"] == ql, name


async def test_an_unpooled_prep_sample_in_a_named_study_is_listed(ctx, world):
    """A sequenced_sample on no pool is still selected by its study; only the run
    filter needs a pool."""
    unpooled = await _sample(ctx, run_idx=None, pool_idx=None, studies=[world["granted_study_idx"]])
    await _seed_gate_row(
        ctx,
        mask_idx=world["mask"],
        prep_sample_idx=unpooled["prep_sample_idx"],
        state=MASK_SAMPLE_COMPLETED,
    )

    body = (await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])).json()

    assert unpooled["qb"] in _by_qb(body["samples"])


@pytest.mark.parametrize("with_study", [False, True])
async def test_a_run_the_caller_cannot_read_is_missing_whatever_its_size(
    ctx, world, monkeypatch, with_study
):
    """Probing a run for a readable prep_sample is not capped: a run the caller can
    read nothing on is `missing`, never a 413 that would say it exists and is big.
    Every run is above a cap of 0."""
    monkeypatch.setattr("qiita_control_plane.routes.read_masked_export.GATE_ROSTER_HARD_CAP", 0)
    params = {"instrument_run_id": world["hidden_run"]}
    if with_study:
        params["study"] = world["qs"]["granted"]

    resp = await _roster(ctx["user"], world["mask"], **params)

    assert resp.status_code == 200, resp.text
    assert resp.json()["missing"] == [world["hidden_run"]]


# ---------------------------------------------------------------------------
# Roster: refusals and callers
# ---------------------------------------------------------------------------


async def test_a_roster_without_a_selector_is_422(ctx, world):
    resp = await _roster(ctx["user"], world["mask"])
    assert resp.status_code == 422, resp.text


async def test_a_roster_without_a_mask_is_422(ctx, world):
    resp = await ctx["user"].get(URL_READ_MASKED_EXPORT, params={"study": world["qs"]["granted"]})
    assert resp.status_code == 422, resp.text


async def test_an_unknown_mask_is_404(ctx, world):
    resp = await _roster(ctx["user"], 999_999_999, study=world["qs"]["granted"])
    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("name", ["study", "run"])
async def test_a_roster_above_the_cap_is_413(ctx, world, monkeypatch, name):
    """The detail speaks to a person: no "roster", and no query parameter names. A
    run named alone is counted from its probe's rows, so it is capped too."""
    monkeypatch.setattr("qiita_control_plane.routes.read_masked_export.GATE_ROSTER_HARD_CAP", 1)
    params = (
        {"study": world["qs"]["granted"]}
        if name == "study"
        else {"instrument_run_id": world["run"]}
    )
    resp = await _roster(ctx["user"], world["mask"], **params)
    assert resp.status_code == 413, resp.text
    assert "roster" not in resp.text
    assert "instrument_run_id" not in resp.text


async def test_the_cap_counts_only_the_prep_samples_the_caller_may_read(ctx, world, monkeypatch):
    """The user may read 5 of the run's 6 listed prep_samples (not `hidden_ps`). At a
    cap of 5 the run is answered whole, so neither a refusal nor its absence says how
    many the user cannot read."""
    monkeypatch.setattr("qiita_control_plane.routes.read_masked_export.GATE_ROSTER_HARD_CAP", 5)
    resp = await _roster(ctx["user"], world["mask"], instrument_run_id=world["run"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert len(body["samples"]) + len(body["left_out"]) == 5


async def _readable_biosample_with_an_unreadable_prep_sample(ctx, world) -> dict:
    """A biosample that the user may read through `granted`, whose only prep_sample is
    linked to `hidden` alone and masked-complete under `world["mask"]`."""
    other = await _sample(ctx, run_idx=None, pool_idx=None, studies=[world["hidden_study_idx"]])
    await seed_biosample_to_study_link(
        ctx["pool"],
        biosample_idx=other["biosample_idx"],
        study_idx=world["granted_study_idx"],
        created_by_idx=ctx["admin_session"]["principal_idx"],
    )
    await _seed_gate_row(
        ctx,
        mask_idx=world["mask"],
        prep_sample_idx=other["prep_sample_idx"],
        state=MASK_SAMPLE_COMPLETED,
    )
    return other


async def test_a_biosample_selection_counts_only_its_readable_prep_samples(ctx, world, monkeypatch):
    """A biosample readable through `granted` can carry a prep_sample linked to
    `hidden` alone. When it is named beside `done`'s biosample, the user may read one
    of the two prep_samples: at a cap of 1 the roster answers with that one, and lists
    nothing for the other."""
    other = await _readable_biosample_with_an_unreadable_prep_sample(ctx, world)
    monkeypatch.setattr("qiita_control_plane.routes.read_masked_export.GATE_ROSTER_HARD_CAP", 1)

    resp = await _roster(ctx["user"], world["mask"], biosample=[world["done"]["qb"], other["qb"]])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["missing"] == []
    assert set(_by_qb(body["samples"])) == _qbs(world, "done")
    assert body["left_out"] == []


async def test_a_readable_biosample_with_no_readable_prep_sample_selects_nothing(ctx, world):
    """A biosample that the user may read is not `missing`, so when none of its
    prep_samples is readable it selects nothing and is answered like a biosample with
    no prep_sample, with nothing minted."""
    other = await _readable_biosample_with_an_unreadable_prep_sample(ctx, world)

    resp = await _roster(ctx["user"], world["mask"], biosample=[other["qb"]])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["missing"], body["samples"], body["left_out"]) == ([], [], [])
    assert await _live_qp(ctx["pool"], mask_idx=world["mask"]) is None


@pytest.mark.parametrize(
    ("target", "error"),
    [
        ("mint_exported_mask_processing", MaskDefinitionNotFound(1)),
        ("mint_exported_mask_identifiers", IncompleteMintError({})),
    ],
)
async def test_a_mint_racing_a_change_is_409_and_mints_nothing(
    ctx, world, monkeypatch, target, error
):
    """The `QP` and the `QM`s are minted in one transaction, so a `QM` mint that
    fails after the `QP`'s leaves no `QP` behind, and the mask's settings stay
    editable. The detail does not say "roster"."""

    async def raising(*args, **kwargs):
        raise error

    monkeypatch.setattr(f"qiita_control_plane.routes.read_masked_export.{target}", raising)
    resp = await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"])
    assert resp.status_code == 409, resp.text
    assert "roster" not in resp.text
    assert await _live_qp(ctx["pool"], mask_idx=world["mask"]) is None
    for name in ("done", "second", "elsewhere"):
        assert (
            await _live_qm(
                ctx["pool"], mask_idx=world["mask"], prep_sample_idx=world[name]["prep_sample_idx"]
            )
            is None
        )


async def test_a_roster_needs_a_complete_profile(ctx, world):
    """An incomplete profile is refused before anything is read, so nothing is
    minted for the prep_samples it names."""
    from qiita_control_plane.auth.token import mint_api_token

    admin = ctx["admin_session"]["principal_idx"]
    caller = await seed_user_principal(
        ctx["pool"],
        prefix="export-incomplete",
        suffix=secrets.token_hex(4),
        profile_complete=False,
    )
    await _grant_study_access(
        ctx,
        study_idx=world["granted_study_idx"],
        principal_idx=caller,
        access_tier=Tier.VIEWER,
        granted_by_idx=admin,
    )
    token, _ = await mint_api_token(
        ctx["pool"],
        principal_idx=caller,
        label="export-incomplete",
        scopes=[Scope.READ_MASKED_EXPORT],
        origin=TokenOrigin.CLI,
    )
    app.state.pool = ctx["pool"]
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {token}"},
        ) as client:
            resp = await _roster(client, world["mask"], study=world["qs"]["granted"])
        assert resp.status_code == 422, resp.text
        assert resp.json()["detail"]["reason"] == "profile_incomplete"
        assert await _live_qp(ctx["pool"], mask_idx=world["mask"]) is None
        assert (
            await _live_qm(
                ctx["pool"],
                mask_idx=world["mask"],
                prep_sample_idx=world["done"]["prep_sample_idx"],
            )
            is None
        )
    finally:
        # Any handle a wrongly admitted caller minted references them; clear it so
        # the assertion above, not the teardown, reports the failure.
        for table in ("exported_identifier", "exported_processing"):
            await ctx["pool"].execute(
                f"DELETE FROM qiita.{table} WHERE created_by_idx = $1", caller
            )
        for table in ("study_access", "api_token"):
            await ctx["pool"].execute(f"DELETE FROM qiita.{table} WHERE principal_idx = $1", caller)
        await delete_principal(ctx["pool"], [caller])


async def test_anonymous_is_401(ctx, world):
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        roster = await _roster(anon, world["mask"], study=world["qs"]["granted"])
        ticket = await anon.post(URL_READ_MASKED_EXPORT_TICKET, json={"export_id": "QM1"})
    assert (roster.status_code, ticket.status_code) == (401, 401)


async def test_a_service_account_is_refused(ctx, world, compute_worker_service_account):
    """The worker holds `read_masked:doget`; neither human route is its."""
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )
    headers = {"Authorization": f"Bearer {compute_worker_service_account['token']}"}
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        roster = await client.get(
            URL_READ_MASKED_EXPORT,
            params={"mask_idx": world["mask"], "study": world["qs"]["granted"]},
            headers=headers,
        )
        ticket = await client.post(
            URL_READ_MASKED_EXPORT_TICKET, json={"export_id": qm}, headers=headers
        )
    assert (roster.status_code, ticket.status_code) == (403, 403), (roster.text, ticket.text)


async def test_a_roster_needs_read_masked_export(ctx, world, make_pat_client):
    """A roster publishes handles, so a token without the export's scope is refused
    before anything is minted, with the stale-token marker, since the user's role
    carries the scope."""
    client = await make_pat_client(label="no-masked-export", scopes=[Scope.PREP_SAMPLE_READ])
    resp = await _roster(client, world["mask"], study=world["qs"]["granted"])
    assert resp.status_code == 403, resp.text
    assert resp.headers.get(STALE_TOKEN_SCOPE_HEADER) == "1"
    assert await _live_qp(ctx["pool"], mask_idx=world["mask"]) is None


# ---------------------------------------------------------------------------
# Ticket
# ---------------------------------------------------------------------------


async def _ticket(client, export_id: str, **body):
    return await client.post(URL_READ_MASKED_EXPORT_TICKET, json={"export_id": export_id, **body})


@pytest.mark.parametrize("name", ["done", "public_ps"])
async def test_a_reader_gets_a_ticket_for_the_qm_the_roster_named(ctx, world, name):
    """The signed filter is the `QM`'s own pair, on `read_masked`, at the data
    plane's 3600 s maximum (expiry is checked only when a DoGet starts)."""
    study = "granted" if name == "done" else "public"
    roster = await _roster(ctx["user"], world["mask"], study=world["qs"][study])
    qm = _by_qb(roster.json()["samples"])[world[name]["qb"]]["export_id"]
    before = int(time.time())

    resp = await _ticket(ctx["user"], qm)

    assert resp.status_code == 201, resp.text
    ticket = resp.json()["ticket"]
    payload = _decode_ticket_payload(ticket)
    assert payload["table"] == "read_masked"
    assert payload["filter"] == {
        "prep_sample_idx": [world[name]["prep_sample_idx"]],
        "mask_idx": [world["mask"]],
    }
    # The rows leave the system, so no idx rides in them
    assert payload["columns"] == list(MASKED_READ_EXPORT_COLUMNS)
    assert not [c for c in payload["columns"] if c.endswith("_idx")]
    assert before + 3600 - 5 <= token_expiry(base64.b64decode(ticket)) <= before + 3600 + 5


async def test_an_unreadable_qm_is_404_like_an_unknown_one(ctx, world):
    """Access comes before the gate: once the user cannot read the prep_sample, its
    `QM` gets the unknown `QM`'s answer, whether or not its gate is complete. The
    wet_lab_admin's answers show the pair is otherwise exportable, then not."""
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["hidden_ps"]["prep_sample_idx"]
    )
    unknown = "QM999999999"

    unknown_resp = await _ticket(ctx["user"], unknown)
    assert unknown_resp.status_code == 404, unknown_resp.text
    for gate, wet_status in ((MASK_SAMPLE_COMPLETED, 201), (MASK_SAMPLE_PENDING, 409)):
        await ctx["pool"].execute(
            "UPDATE qiita.mask_sample SET state = $3 WHERE mask_idx = $1 AND prep_sample_idx = $2",
            world["mask"],
            world["hidden_ps"]["prep_sample_idx"],
            gate,
        )
        resp = await _ticket(ctx["user"], qm)
        assert resp.status_code == 404, (gate, resp.text)
        assert json.dumps(resp.json()).replace(qm, "QM?") == json.dumps(
            unknown_resp.json()
        ).replace(unknown, "QM?")
        assert (await _ticket(ctx["wet"], qm)).status_code == wet_status, gate


async def test_the_404_names_the_qm_alone(ctx, world):
    resp = await _ticket(ctx["user"], "QM999999999")
    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"] == "QM999999999 not found"


@pytest.mark.parametrize("change", ["retired", "ena_status"])
@pytest.mark.parametrize("role", ["user", "wet"])
async def test_a_qm_whose_prep_sample_left_the_selection_is_404_like_an_unknown_one(
    ctx, world, role, change
):
    """The ticket re-applies the roster's selection rule: once a prep_sample is
    retired, or its sequenced_sample gets an ENA status, its `QM` gets the unknown
    `QM`'s answer, as the roster no longer lists it."""
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )
    await _drop_from_selection(ctx, world["done"]["prep_sample_idx"], by=change)
    unknown = "QM999999999"
    unknown_resp = await _ticket(ctx[role], unknown)

    resp = await _ticket(ctx[role], qm)

    assert resp.status_code == 404, resp.text
    assert json.dumps(resp.json()).replace(qm, "QM?") == json.dumps(unknown_resp.json()).replace(
        unknown, "QM?"
    )


@pytest.mark.parametrize("role", ["user", "wet"])
async def test_a_retired_qm_is_404(ctx, world, role):
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )
    await ctx["pool"].execute(
        "UPDATE qiita.exported_identifier"
        " SET retired = true, retired_at = now(), retire_reason = 'retired by a test'"
        " WHERE export_id = $1",
        qm,
    )
    resp = await _ticket(ctx[role], qm)
    assert resp.status_code == 404, resp.text


# What each gate state that is not `completed` says; a state that `MaskSampleState`
# gains without an entry here fails the test below with a KeyError.
_NOT_COMPLETED_SAYS = {
    None: "has not been masked",
    MASK_SAMPLE_PENDING: "export it again once",
    MASK_SAMPLE_INVALIDATED: "withdrawn",
}


@pytest.mark.parametrize(
    "gate", [None, *(s for s in typing.get_args(MaskSampleState) if s != MASK_SAMPLE_COMPLETED)]
)
async def test_a_qm_whose_gate_is_not_completed_is_409_saying_which(ctx, world, gate):
    """The completion gate is checked per ticket: a `QM` minted while the gate was
    complete does not outlive one that no longer is. Each state gets the one reading
    that applies to it, in the caller's words."""
    ps = world["done"]["prep_sample_idx"]
    qm = await _mint_qm(ctx, mask_idx=world["mask"], prep_sample_idx=ps)
    if gate is None:
        await ctx["pool"].execute(
            "DELETE FROM qiita.mask_sample WHERE mask_idx = $1 AND prep_sample_idx = $2",
            world["mask"],
            ps,
        )
    elif gate == MASK_SAMPLE_INVALIDATED:
        await _withdraw_gate(ctx, mask_idx=world["mask"], prep_sample_idx=ps)
    else:
        await ctx["pool"].execute(
            "UPDATE qiita.mask_sample SET state = $3 WHERE mask_idx = $1 AND prep_sample_idx = $2",
            world["mask"],
            ps,
            gate,
        )

    resp = await _ticket(ctx["user"], qm)

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["mask_state"] == gate
    assert _NOT_COMPLETED_SAYS[gate] in detail["reason"]
    for insider in ("mask_sample", "covering block", "covered", "masked-complete", "None"):
        assert insider not in detail["reason"], insider


@pytest.mark.parametrize(
    "body",
    [
        {"export_id": "QS1"},
        {"export_id": "QM"},
        {"export_id": "QM-1"},
        {"export_id": "12"},
        {},
        {"export_id": "QM1", "mask_idx": 1},
    ],
)
async def test_a_bad_ticket_body_is_422(ctx, body):
    resp = await ctx["user"].post(URL_READ_MASKED_EXPORT_TICKET, json=body)
    assert resp.status_code == 422, resp.text


async def test_a_ticket_needs_read_masked_export(ctx, world, make_pat_client):
    """A user's token minted without the scope is refused with the stale-token
    marker, since the user's role carries it."""
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )
    client = await make_pat_client(label="no-masked-export", scopes=[Scope.PREP_SAMPLE_READ])
    resp = await _ticket(client, qm)
    assert resp.status_code == 403, resp.text
    assert resp.headers.get(STALE_TOKEN_SCOPE_HEADER) == "1"


# ---------------------------------------------------------------------------
# Across a mask group, and a deprecated mask
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def group(ctx):
    """Masks `low` < `high`, joined by a verdict, and four prep_samples in a study
    the user holds VIEWER on:

    - `on_low`: completed under `low` only, so processed under `low`;
    - `on_both`: completed under both, so processed under `high`, the newest;
    - `running`: completed under `low`, a ticket running under `high`, so incomplete;
    - `none`: no run under either, so not processed.
    """
    pool = ctx["pool"]
    admin = ctx["admin_session"]["principal_idx"]
    low = await _seed_mask(ctx, params=json.dumps({"t": f"low-{secrets.token_hex(4)}"}))
    high = await _seed_mask(ctx, params=json.dumps({"t": f"high-{secrets.token_hex(4)}"}))
    assert low < high
    async with pool.acquire() as conn, conn.transaction():
        equivalence, _ = await open_equivalence(
            conn, kind=DefinitionKind.MASK, definition_idxs=[low, high], principal_idx=admin
        )
        await decide_equivalence(
            conn,
            output_equivalence_idx=equivalence["output_equivalence_idx"],
            verdict=sorted(JOINING_VERDICTS)[0],
            reason="same filter, checked against a mock community",
            principal_idx=admin,
        )
    study = await _seed_study(ctx, owner_idx=admin, suffix="group")
    await _grant_study_access(
        ctx,
        study_idx=study,
        principal_idx=ctx["user_session"]["principal_idx"],
        access_tier=Tier.VIEWER,
        granted_by_idx=admin,
    )
    _, run_idx, (pool_idx,) = await _new_run(ctx, pools=1)
    samples = {
        name: await _sample(ctx, run_idx=run_idx, pool_idx=pool_idx, studies=[study])
        for name in ("on_low", "on_both", "running", "none")
    }
    for name in ("on_low", "on_both", "running"):
        await _seed_gate_row(
            ctx,
            mask_idx=low,
            prep_sample_idx=samples[name]["prep_sample_idx"],
            state=MASK_SAMPLE_COMPLETED,
        )
    await _seed_gate_row(
        ctx,
        mask_idx=high,
        prep_sample_idx=samples["on_both"]["prep_sample_idx"],
        state=MASK_SAMPLE_COMPLETED,
    )
    await _seed_mask_ticket(
        ctx,
        mask_idx=high,
        prep_sample_idx=samples["running"]["prep_sample_idx"],
        state=WorkTicketState.PROCESSING,
    )

    yield {
        "low": low,
        "high": high,
        "qs": await _export_entity_id(pool, column="study_idx", idx=study),
        **samples,
    }

    await pool.execute(
        "DELETE FROM qiita.exported_processing WHERE mask_idx = ANY($1::bigint[])",
        ctx["created"]["mask"],
    )
    await delete_output_equivalences(pool, [equivalence["output_equivalence_idx"]])


async def test_a_409_under_a_later_mask_mints_nothing_under_an_earlier_one(ctx, group, monkeypatch):
    """Every mask's handles are minted in one transaction: a `QM` mint that fails
    under `high` leaves no `QP` or `QM` under `low`, which mints first."""
    minted: list[int] = []

    async def failing_under_high(conn, *, mask_idx, **kwargs):
        minted.append(mask_idx)
        if mask_idx == group["high"]:
            raise IncompleteMintError({})
        return await mint_exported_mask_identifiers(conn, mask_idx=mask_idx, **kwargs)

    monkeypatch.setattr(
        "qiita_control_plane.routes.read_masked_export.mint_exported_mask_identifiers",
        failing_under_high,
    )
    resp = await _roster(ctx["user"], group["low"], study=group["qs"])
    assert resp.status_code == 409, resp.text
    assert minted == [group["low"], group["high"]]
    assert await _live_qp(ctx["pool"], mask_idx=group["low"]) is None
    assert (
        await _live_qm(
            ctx["pool"], mask_idx=group["low"], prep_sample_idx=group["on_low"]["prep_sample_idx"]
        )
        is None
    )


@pytest.mark.parametrize("anchor", ["low", "high"])
async def test_each_prep_sample_is_named_under_the_member_it_resolved_to(ctx, group, anchor):
    """Either member names the whole group. A processed prep_sample's `QM` and `QP`
    are those of the member it resolved to; the others are left out with why."""
    resp = await _roster(ctx["user"], group[anchor], study=group["qs"])

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["group"] == [group["low"], group["high"]]
    samples = _by_qb(body["samples"])
    assert set(samples) == {group["on_low"]["qb"], group["on_both"]["qb"]}
    for name, member in (("on_low", "low"), ("on_both", "high")):
        sample = samples[group[name]["qb"]]
        assert sample["export_processing_id"] == await _live_qp(ctx["pool"], mask_idx=group[member])
        assert sample["export_id"] == await _live_qm(
            ctx["pool"], mask_idx=group[member], prep_sample_idx=group[name]["prep_sample_idx"]
        )
    left_out = _by_qb(body["left_out"])
    assert (
        left_out[group["running"]["qb"]]["state"],
        left_out[group["running"]["qb"]]["reason"],
    ) == (SampleResolutionState.INCOMPLETE, SampleResolutionReason.IN_PROGRESS)
    assert (
        left_out[group["none"]["qb"]]["state"],
        left_out[group["none"]["qb"]]["reason"],
    ) == (SampleResolutionState.NOT_PROCESSED, SampleResolutionReason.NO_RUN)


async def test_a_qm_under_a_member_the_prep_sample_did_not_resolve_to_is_409(ctx, group):
    """`on_both` is complete under `low` but resolves to `high`. The refusal says so
    without sending the prep_sample's idx or a work ticket's."""
    qm = await _mint_qm(
        ctx, mask_idx=group["low"], prep_sample_idx=group["on_both"]["prep_sample_idx"]
    )

    resp = await _ticket(ctx["user"], qm)

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == DefinitionGroupRefusal.RESOLVED_ELSEWHERE
    assert not _keys_at_any_depth(detail) & _STUDY_DATA_IDX_KEYS


async def test_a_qm_whose_prep_sample_has_a_run_going_under_a_newer_member_is_409(ctx, group):
    """`running` is complete under `low`, but a run under `high` is still going, so
    it resolves to neither: its `QM` under `low` gets no ticket."""
    qm = await _mint_qm(
        ctx, mask_idx=group["low"], prep_sample_idx=group["running"]["prep_sample_idx"]
    )

    resp = await _ticket(ctx["user"], qm)

    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert detail["reason"] == DefinitionGroupRefusal.INCOMPLETE
    assert not _keys_at_any_depth(detail) & _STUDY_DATA_IDX_KEYS


async def test_the_roster_and_ticket_record_and_take_the_decision_set(ctx, group):
    roster = await _roster(ctx["user"], group["low"], study=group["qs"])
    assert roster.status_code == 200, roster.text
    decisions = roster.json()["decisions"]
    assert (decisions["as_of"], decisions["equivalences_used"]) == (False, 1)
    qm = _by_qb(roster.json()["samples"])[group["on_both"]["qb"]]["export_id"]

    ticket = await _ticket(ctx["user"], qm, as_of_event=decisions["decision_set"])
    assert ticket.status_code == 201, ticket.text
    assert ticket.json()["decisions"] == {**decisions, "as_of": True}

    unknown = "sha256:" + "f" * 64
    assert (
        await _roster(ctx["user"], group["low"], study=group["qs"], as_of_event=unknown)
    ).status_code == 422
    assert (await _ticket(ctx["user"], qm, as_of_event=unknown)).status_code == 422


async def test_the_flag_changes_nothing_for_an_active_mask(ctx, group):
    plain = await _roster(ctx["user"], group["low"], study=group["qs"])
    flagged = await _roster(ctx["user"], group["low"], study=group["qs"], include_deprecated="true")
    assert (plain.status_code, flagged.status_code) == (200, 200)
    assert plain.json() == flagged.json()
    assert flagged.json()["deprecated"] is False

    # `on_low` resolves to `low` and `on_both` to `high`: the flag changes neither.
    for name, expected in (("on_low", 201), ("on_both", 409)):
        qm = await _mint_qm(
            ctx, mask_idx=group["low"], prep_sample_idx=group[name]["prep_sample_idx"]
        )
        for flag in (False, True):
            resp = await _ticket(ctx["user"], qm, include_deprecated=flag)
            assert resp.status_code == expected, (name, flag, resp.text)


async def _deprecate(ctx, mask_idx: int) -> None:
    await transition_mask_definition_status(
        ctx["pool"],
        mask_idx=mask_idx,
        status=MaskDefinitionStatus.DEPRECATED,
        reason="filter found to keep host reads",
        superseded_by=None,
        principal_idx=ctx["admin_session"]["principal_idx"],
    )


def _refused_as_deprecated(resp) -> None:
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert (detail["reason"], detail["deprecation_reason"]) == (
        "deprecated",
        "filter found to keep host reads",
    )
    assert "--include-deprecated" in detail["detail"]


async def test_a_deprecated_mask_is_read_only_under_the_flag(ctx, world):
    """Without the flag the roster refuses; with it, each prep_sample is resolved to
    the deprecated mask alone, and its `QM` there gets a ticket only with the flag."""
    await _deprecate(ctx, world["mask"])
    _refused_as_deprecated(await _roster(ctx["user"], world["mask"], study=world["qs"]["granted"]))

    resp = await _roster(
        ctx["user"], world["mask"], study=world["qs"]["granted"], include_deprecated="true"
    )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert (body["deprecated"], body["deprecation_reason"], body["group"]) == (
        True,
        "filter found to keep host reads",
        [world["mask"]],
    )
    qm = _by_qb(body["samples"])[world["done"]["qb"]]["export_id"]
    _refused_as_deprecated(await _ticket(ctx["user"], qm))
    assert (await _ticket(ctx["user"], qm, include_deprecated=True)).status_code == 201


async def _withdraw_gate(ctx, *, mask_idx: int, prep_sample_idx: int) -> None:
    await ctx["pool"].execute(
        "UPDATE qiita.mask_sample SET state = $4, invalidated_at = now(),"
        " invalidated_by_idx = $3, invalidation_reason = 'withdrawn by a test'"
        " WHERE mask_idx = $1 AND prep_sample_idx = $2",
        mask_idx,
        prep_sample_idx,
        ctx["admin_session"]["principal_idx"],
        MASK_SAMPLE_INVALIDATED,
    )


async def test_under_the_flag_a_prep_sample_not_complete_there_is_left_out_with_no_handle(
    ctx, world
):
    """The flag keeps the completion rule: under the deprecated mask alone, a
    withdrawn prep_sample and one with no run are left out with why, and get no `QM`."""
    await _withdraw_gate(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["second"]["prep_sample_idx"]
    )
    await _deprecate(ctx, world["mask"])

    resp = await _roster(
        ctx["user"], world["mask"], study=world["qs"]["granted"], include_deprecated="true"
    )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert set(_by_qb(body["samples"])) == _qbs(world, "done", "shared", "elsewhere")
    left_out = _by_qb(body["left_out"])
    assert {qb: entry["reason"] for qb, entry in left_out.items()} == {
        world["second"]["qb"]: SampleResolutionReason.WITHDRAWN,
        world["unmasked"]["qb"]: SampleResolutionReason.NO_RUN,
    }
    for name in ("second", "unmasked"):
        assert (
            await _live_qm(
                ctx["pool"], mask_idx=world["mask"], prep_sample_idx=world[name]["prep_sample_idx"]
            )
            is None
        )


async def test_a_deprecated_masks_qm_is_refused_under_the_flag_once_withdrawn(ctx, world):
    qm = await _mint_qm(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )
    await _deprecate(ctx, world["mask"])
    await _withdraw_gate(
        ctx, mask_idx=world["mask"], prep_sample_idx=world["done"]["prep_sample_idx"]
    )

    resp = await _ticket(ctx["user"], qm, include_deprecated=True)

    assert resp.status_code == 409, resp.text
