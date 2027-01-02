"""Reference management routes.

POST /reference creates a reference and is the only mutation endpoint
on this router that humans drive. GET /reference/{id} stays anonymous-OK
(`get_current_principal` directly, no guard). PATCH /reference/{id}/status
moves the reference through its lifecycle and is driven by the workflow
runner. POST /reference/{id}/ticket/doget signs a Flight ticket so a
client can pull active reference rows from the data plane.

Feature minting, membership writes, and DuckLake registration used to
live here as per-primitive routes; they're now reached through the
generic POST /api/v1/library/{name} dispatch (routes/library.py) so
workflow runners and HTTP callers share one transport.
"""

import asyncio
import base64
import json
from collections.abc import Awaitable
from pathlib import Path
from typing import Annotated

import asyncpg
import httpx
import pyarrow.flight as _flight
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import Field, ValidationError
from qiita_common.amplicon_constants import (
    AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
    AMPLICON_SEQUENCE_TABLE,
)
from qiita_common.api_paths import (
    PATH_REFERENCE_BY_IDX,
    PATH_REFERENCE_DOGET,
    PATH_REFERENCE_EXCLUSION,
    PATH_REFERENCE_EXCLUSION_BY_IDX,
    PATH_REFERENCE_EXCLUSION_SYNC,
    PATH_REFERENCE_FEATURE_GENOME_SYNC,
    PATH_REFERENCE_GENOME_MAP,
    PATH_REFERENCE_GENOME_MAP_DOGET,
    PATH_REFERENCE_GENOME_MEMBER,
    PATH_REFERENCE_INDEX,
    PATH_REFERENCE_INDEX_REMOVE,
    PATH_REFERENCE_PHYLOGENY_MINT_EDGE_ID,
    PATH_REFERENCE_PLACEMENT_RUN_CURRENT,
    PATH_REFERENCE_PREFIX,
    PATH_REFERENCE_ROOT,
    PATH_REFERENCE_SHARD_INDEX_STATUS,
    PATH_REFERENCE_STATUS,
    PATH_REFERENCE_SYLPH_DATABASE_BY_IDX,
)
from qiita_common.assembly_constants import (
    ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    ASSEMBLED_SEQUENCE_TABLE,
    ASSEMBLY_GENOME_MAP_TABLE,
    ASSEMBLY_MEMBERSHIP_TABLE,
    BIN_QUALITY_TABLE,
)
from qiita_common.auth_constants import Scope
from qiita_common.flight_constants import REFERENCE_SEQUENCES_TABLE
from qiita_common.genome_map import REFERENCE_GENOME_MAP_TABLE
from qiita_common.models import (
    CurrentPlacementRuns,
    DoGetTicketRequest,
    DoGetTicketResponse,
    GenomeMapEntry,
    GenomeMapResponse,
    ReferenceCreateRequest,
    ReferenceDeleteResponse,
    ReferenceExclusionCreateRequest,
    ReferenceExclusionListItem,
    ReferenceExclusionMutationResponse,
    ReferenceExclusionSyncResponse,
    ReferenceFeatureGenomeSyncResponse,
    ReferenceGenomeMapTicketResponse,
    ReferenceGenomeMember,
    ReferenceIndex,
    ReferenceKind,
    ReferencePhylogenyEdgeIdMintResponse,
    ReferenceResponse,
    ReferenceShardIndexStatus,
    ReferenceStatus,
    ReferenceStatusUpdate,
    SylphDatabaseDeleteResponse,
    WorkTicketState,
)
from qiita_common.placement_constants import PLACEMENT_GENOME_CANDIDATE_TABLE
from qiita_common.sylph_constants import SYLPH_BUILD_TICKET_PARAM, SYLPH_PROFILE_TABLE

from ..actions.library import (
    MIRROR_SYNC_FAILURES,
    DataPlaneRefused,
    MirrorSyncRefused,
    current_placement_runs,
    delete_reference_data,
    feature_genome_sync_dest,
    mint_phylogeny_edge_id_data,
    sync_feature_genome_data,
    sync_reference_exclusion_data,
)
from ..actions.reference import (
    REFERENCE_RETURNING,
    IllegalStatusTransition,
    ReferenceDeleteBlocked,
    ReferenceNotFound,
    assert_reference_deletable,
    delete_reference_cascade,
    transition_reference_status,
)
from ..auth.guards import (
    require_any_scope,
    require_complete_profile,
    require_scope,
)
from ..auth.principal import (
    HumanUser,
    Principal,
    get_current_principal,
)
from ..auth.tickets import check_projection, sign_ticket
from ..block_read import READ_BLOCK_TABLE, READ_MASKED_BLOCK_TABLE, READ_MASKED_TABLE
from ..deps import (
    TxConnFactory,
    get_data_plane_url,
    get_db_pool,
    get_flight_signing_key,
    get_scratch_staging,
    get_tx_conn_factory,
)
from ..error_responses import error_responses
from ..miint import linked_krepp_version
from ..repositories.processing import processing_idxs_containing
from ..repositories.reference_exclusion import (
    add_exclusion,
    list_for_reference,
    remove_exclusion,
)
from ..repositories.reference_handle import reference_label
from ..repositories.reference_index import (
    KreppBuildNotFound,
    KreppBuildTransitionRefused,
    active_krepp_build,
    remove_krepp_build,
)
from ..repositories.reference_membership import (
    count_genome_map,
    count_reference_shards,
    fetch_genome_map,
    genome_map_fingerprint,
)
from ..repositories.sylph_index import (
    SylphDatabaseNotFound,
    SylphDatabaseRemovalRefused,
    delete_sylph_database,
)
from ..route_class import DeclaredMethodsRoute
from ..runner import placement_settings_params
from ..shard_orchestration import (
    BUILD_SHARD_INDEX_ACTION_ID,
    expected_shard_index_types,
)
from ._helpers import (
    GENOME_MAP_HARD_CAP,
    REFERENCE_NOT_FOUND_DETAIL,
    require_reference_exists,
    require_servable_reference,
)

router = APIRouter(
    prefix=PATH_REFERENCE_PREFIX, tags=["reference"], route_class=DeclaredMethodsRoute
)


# Single source of truth lives in actions/reference.py (REFERENCE_RETURNING);
# aliased here so the existing in-file references read unchanged.
_REFERENCE_RETURNING = REFERENCE_RETURNING

# Backstop cap for the anonymous catalog list. The table is small (curated
# reference databases), so this never bites in practice; it bounds the
# worst-case payload and is caller-overridable via ?limit=.
_DEFAULT_LIST_LIMIT = 1000
_MAX_LIST_LIMIT = 5000


@router.post(PATH_REFERENCE_ROOT, status_code=201, responses=error_responses(409))
async def create_reference(
    body: ReferenceCreateRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceResponse:
    """Create a reference. Humans only — service-kind principals can only
    mint features and register files into existing references."""
    try:
        row = await pool.fetchrow(
            "INSERT INTO qiita.reference"
            "  (name, version, kind, is_host, created_by_idx)"
            " VALUES ($1, $2, $3, $4, $5)"
            f" RETURNING {_REFERENCE_RETURNING}",
            body.name,
            body.version,
            body.kind,
            body.is_host,
            user.principal_idx,
        )
    except asyncpg.UniqueViolationError:
        raise HTTPException(
            status_code=409,
            detail=f"Reference ({body.name!r}, {body.version!r}) already exists",
        )
    except asyncpg.PostgresError as exc:
        raise HTTPException(status_code=500, detail="Database error") from exc
    return ReferenceResponse(**dict(row))


@router.get(PATH_REFERENCE_ROOT)
async def list_references(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _principal: Principal = Depends(get_current_principal),
    kind: ReferenceKind | None = None,
    is_host: bool | None = None,
    status: ReferenceStatus | None = None,
    name: str | None = None,
    version: str | None = None,
    limit: int = Query(default=_DEFAULT_LIST_LIMIT, ge=1, le=_MAX_LIST_LIMIT),
) -> list[ReferenceResponse]:
    """Anonymous-OK list of references, optionally filtered by `kind`,
    `is_host`, `status`, `name` and `version` (exact match; a name and version
    together select at most one row, by the table's UNIQUE (name, version)).
    Ordered by reference_idx, bounded by `limit`
    (default 1000) so the anonymous endpoint can't be made to return an
    unbounded payload. Row-level visibility (e.g. hiding private references) is
    not yet implemented — same posture as the single-reference GET."""
    clauses: list[str] = []
    args: list[object] = []
    if kind is not None:
        args.append(kind)
        clauses.append(f"kind = ${len(args)}")
    if is_host is not None:
        args.append(is_host)
        clauses.append(f"is_host = ${len(args)}")
    if status is not None:
        args.append(str(status))
        clauses.append(f"status = ${len(args)}")
    if name is not None:
        args.append(name)
        clauses.append(f"name = ${len(args)}")
    if version is not None:
        args.append(version)
        clauses.append(f"version = ${len(args)}")
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    args.append(limit)
    rows = await pool.fetch(
        f"SELECT {_REFERENCE_RETURNING} FROM qiita.reference{where}"
        f" ORDER BY reference_idx LIMIT ${len(args)}",
        *args,
    )
    return [ReferenceResponse(**dict(r)) for r in rows]


@router.post(PATH_REFERENCE_INDEX_REMOVE, status_code=200, responses=error_responses(404, 409))
async def remove_reference_krepp_build(
    reference_idx: Annotated[int, Field(gt=0)],
    reference_index_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_DELETE)),
) -> ReferenceIndex:
    """Mark a registered or retired krepp build `removed` (`reference:delete`,
    system_admin). 404 when the row is not a krepp build of this reference; 409 when
    it is the active build or a ticket may still read it
    (`repositories.reference_index.remove_krepp_build`). The master is deleted by the
    operator afterwards; tickets fixed to the build keep it, and `/run` refuses them."""
    try:
        async with pool.acquire() as conn, conn.transaction():
            owner = await conn.fetchval(
                "SELECT reference_idx FROM qiita.reference_index WHERE reference_index_idx = $1",
                reference_index_idx,
            )
            if owner != reference_idx:
                raise KreppBuildNotFound(reference_index_idx)
            await remove_krepp_build(conn, reference_index_idx)
    except KreppBuildNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except KreppBuildTransitionRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    row = dict(
        await pool.fetchrow(
            "SELECT reference_index_idx, reference_idx, index_type, fs_path, params, created_at,"
            " shard_id, state FROM qiita.reference_index"
            " WHERE reference_index_idx = $1",
            reference_index_idx,
        )
    )
    row["params"] = json.loads(row["params"])
    return ReferenceIndex(**row)


@router.delete(PATH_REFERENCE_SYLPH_DATABASE_BY_IDX, responses=error_responses(404, 409, 502, 503))
async def delete_reference_sylph_database(
    request: Request,
    reference_idx: Annotated[int, Field(gt=0)],
    reference_index_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_DELETE)),
) -> SylphDatabaseDeleteResponse:
    """Delete a sylph database of the reference, row and file (`reference:delete`,
    system_admin). 404 when the reference has no sylph database of that
    reference_index_idx; 409 when it is the reference's current database or a ticket
    may still read it (`repositories.sylph_index.delete_sylph_database`).

    The orchestrator deletes the file while the row is held, and the row's delete takes
    effect at commit: a 502 (the file could not be deleted) rolls it back. 503, before
    anything is read, when no orchestrator is configured, since the file would be left
    behind with nothing naming it."""
    client = getattr(request.app.state, "compute_backend_client", None)
    if client is None:
        raise HTTPException(
            status_code=503,
            detail=(
                "no compute orchestrator is configured, and only it can delete the"
                " database file; nothing was removed"
            ),
        )
    try:
        async with pool.acquire() as conn, conn.transaction():
            removed = await delete_sylph_database(
                conn, reference_idx=reference_idx, reference_index_idx=reference_index_idx
            )
            build_ticket_idx = json.loads(removed["params"])[SYLPH_BUILD_TICKET_PARAM]
            try:
                await client.purge_sylph_database(reference_idx, build_ticket_idx)
            except httpx.HTTPError as exc:
                raise HTTPException(
                    status_code=502,
                    detail=(
                        f"the orchestrator could not delete sylph database"
                        f" {removed['fs_path']}; nothing was removed, retry: {exc}"
                    ),
                ) from exc
    except SylphDatabaseNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except SylphDatabaseRemovalRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return SylphDatabaseDeleteResponse(
        reference_idx=reference_idx,
        reference_index_idx=reference_index_idx,
        fs_path=removed["fs_path"],
    )


@router.get(PATH_REFERENCE_PLACEMENT_RUN_CURRENT, responses=error_responses(404, 502))
async def get_current_placement_runs(
    reference_idx: Annotated[int, Field(gt=0)],
    # The range `qiita_common.placement_constants.require_cap_fraction` checks.
    cap_fraction: Annotated[float, Query(gt=0, le=1)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> CurrentPlacementRuns:
    """The placement runs that are current on the reference's active krepp build, by
    the krepp that the control plane's staged miint links, at the cap fraction the
    query names (`qiita_common.models.CurrentPlacementRuns`; docs/auth.md has the
    scope): the active placements minted with those settings
    (`runner.placement_settings_params`), asked of the data plane for their runs that
    are current. 422 for a fraction outside (0, 1]; 404 when the reference has no
    active krepp build; 502 when the data plane cannot answer."""
    await require_reference_exists(pool, reference_idx)
    active = await active_krepp_build(pool, reference_idx)
    if active is None:
        raise HTTPException(
            status_code=404, detail=f"reference {reference_idx} has no active krepp build"
        )
    build = active["reference_index_idx"]
    krepp = await asyncio.to_thread(linked_krepp_version)
    settings = placement_settings_params(
        reference_index_idx=build, placer_version=krepp, cap_fraction=cap_fraction
    )
    placements = await processing_idxs_containing(pool, settings)
    runs = []
    if placements:
        try:
            runs = await current_placement_runs(
                processing_idxs=placements,
                signing_key=signing_key,
                data_plane_url=data_plane_url,
            )
        except (_flight.FlightError, DataPlaneRefused) as exc:
            raise HTTPException(
                status_code=502, detail=f"data plane current_placement_runs failed: {exc}"
            ) from exc
    return CurrentPlacementRuns(
        reference_idx=reference_idx,
        reference_index_idx=build,
        placer=settings["placer"],
        placer_version=krepp,
        cap_fraction=cap_fraction,
        processing_idxs=placements,
        runs=runs,
    )


@router.get(PATH_REFERENCE_INDEX, responses=error_responses(404))
async def get_reference_index(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> list[ReferenceIndex]:
    """List built search indexes (e.g. a rype `.ryxdi`) for a reference,
    newest first. 404 when the reference itself doesn't exist; an empty list
    when it exists but has no index built yet — the two are distinct.

    A sharded analysis index surfaces as one flat row per shard (each carrying
    its `shard_id`); grouping shards into "one logical index" is a later
    concern. An unsharded whole-reference index has `shard_id` null.

    `fs_path` is the on-disk index location a future host-filter compute job
    consumes (the runner injects it directly; this endpoint is for general
    visibility / admin). Scoped to reference:read — unlike the anonymous-OK
    reference metadata GETs — because fs_path exposes internal filesystem
    layout; reference:read is held by every human role and service account.

    A krepp build's `fs_path` is relative to the orchestrator's PATH_DERIVED
    (NODE_CACHED_INDEX_TYPES)."""
    await require_reference_exists(pool, reference_idx)
    rows = await pool.fetch(
        "SELECT reference_index_idx, reference_idx, index_type, fs_path, params, created_at,"
        " shard_id, state"
        " FROM qiita.reference_index WHERE reference_idx = $1"
        " ORDER BY created_at DESC, reference_index_idx DESC",
        reference_idx,
    )
    out: list[ReferenceIndex] = []
    for r in rows:
        d = dict(r)
        # params is JSONB — asyncpg returns it as a JSON string by default.
        if isinstance(d["params"], str):
            d["params"] = json.loads(d["params"])
        out.append(ReferenceIndex(**d))
    return out


@router.get(PATH_REFERENCE_SHARD_INDEX_STATUS, responses=error_responses(404))
async def get_reference_shard_index_status(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> ReferenceShardIndexStatus:
    """Progress of a sharded analysis reference's fan-out index build.

    Surfaces the count-based, fail-closed completion `finalize_shard` gates on,
    so a reference wedged in `indexing` on a permanently-failed shard is
    diagnosable: `expected_shards` is N (the planner's shard count), and
    `registered_shards` maps each expected `index_type` to how many of the N
    shards have registered a `reference_index` row — a type below N is
    incomplete, a type at N is done. `failed_shard_tickets` counts this
    reference's build-shard-index work tickets in `failed`; the operator
    redrives those to unwedge the build (each redriven ticket's finalize_shard
    re-counts and, as the last observer, flips `active`).

    404 when the reference itself doesn't exist. An unsharded reference — or one
    whose sharding fanned out zero shards — reads all-zero / empty (a valid
    "nothing sharded here" answer, not an error). Scoped to reference:read like
    the /index listing: it exposes build progress, not payload."""
    await require_reference_exists(pool, reference_idx)

    # N = the shards the planner assigned (COUNT(DISTINCT shard_id) over the
    # non-NULL membership rows — the same derivation finalize_shard uses; there
    # is no shard_count column). 0 for an unsharded reference.
    expected_shards = await count_reference_shards(pool, reference_idx)

    # Registered shard rows per index_type — the observed ground truth.
    rows = await pool.fetch(
        "SELECT index_type, count(DISTINCT shard_id) AS n FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND shard_id IS NOT NULL GROUP BY index_type",
        reference_idx,
    )
    registered_shards: dict[str, int] = {r["index_type"]: r["n"] for r in rows}

    # Seed every expected index_type (read from any one build-shard-index
    # ticket's copied context) at 0, so a type whose shards ALL failed to
    # register shows as `type: 0` rather than being silently absent. This is the
    # same expected set finalize_shard checks against N.
    ctx = await pool.fetchval(
        "SELECT action_context FROM qiita.work_ticket"
        " WHERE reference_idx = $1 AND action_id = $2"
        " ORDER BY work_ticket_idx DESC LIMIT 1",
        reference_idx,
        BUILD_SHARD_INDEX_ACTION_ID,
    )
    ctx_dict = json.loads(ctx) if isinstance(ctx, str) else ctx
    # A well-formed fan-out ticket always carries an object; guard the shape so a
    # malformed / JSON-`null` context degrades this diagnostic to observed-only
    # rather than 500ing (asyncpg hands JSON null back as the string "null", so
    # it survives the fetch and json.loads to Python None — caught here too).
    if isinstance(ctx_dict, dict):
        for index_type in expected_shard_index_types(ctx_dict):
            registered_shards.setdefault(index_type, 0)

    failed_shard_tickets = await pool.fetchval(
        "SELECT count(*) FROM qiita.work_ticket"
        " WHERE reference_idx = $1 AND action_id = $2 AND state = $3",
        reference_idx,
        BUILD_SHARD_INDEX_ACTION_ID,
        WorkTicketState.FAILED.value,
    )

    return ReferenceShardIndexStatus(
        reference_idx=reference_idx,
        expected_shards=expected_shards,
        registered_shards=registered_shards,
        failed_shard_tickets=failed_shard_tickets,
    )


@router.get(PATH_REFERENCE_GENOME_MEMBER, responses=error_responses(404))
async def get_reference_genome_members(
    reference_idx: Annotated[int, Field(gt=0)],
    genome_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> list[ReferenceGenomeMember]:
    """A genome's member features within one reference: feature_idx + the
    reference's accession, feature_idx-ordered. The inverse of
    export_member_genome, and the resolution step the genome-export CLI runs
    before a DoGet for the sequence bytes.

    Keyed on (reference_idx, genome_idx): the accession is per-(reference,
    feature) and a DoGet ticket is per-reference, so a bare-genome export would
    face N references with ambiguous accessions. A feature shared across genomes
    (a plasmid → one content-hash-global feature_idx) is returned for each of its
    genomes — the many-to-many payoff.

    404 when the (reference, genome) pair has no members: an unknown reference, an
    unknown genome, or a genome that belongs only to a different reference all
    resolve to zero rows, and an empty export is a caller error worth surfacing
    loudly (unlike the exclusion listing, where [] is a meaningful clean state)."""
    rows = await pool.fetch(
        "SELECT rm.feature_idx, rm.accession"
        " FROM qiita.reference_membership rm"
        " JOIN qiita.feature_genome fg USING (feature_idx)"
        " WHERE rm.reference_idx = $1 AND fg.genome_idx = $2"
        " ORDER BY rm.feature_idx",
        reference_idx,
        genome_idx,
    )
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No members for genome {genome_idx} in reference"
                f" {await reference_label(pool, reference_idx)}"
            ),
        )
    return [ReferenceGenomeMember.model_validate(dict(r)) for r in rows]


@router.get(PATH_REFERENCE_GENOME_MAP, responses=error_responses(404, 413))
async def get_reference_genome_map(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> GenomeMapResponse:
    """The whole reference's feature_idx → genome lookup: one entry per (feature,
    genome) pair with the genome's `source` / `source_id`, ordered by
    (feature_idx, genome_idx).

    This is a control-plane read rather than a Flight ticket because `genome_idx`
    and the genome's provenance exist only in Postgres — no lake table carries
    them, so there is nothing for the data plane to serve. Every downstream step
    of the client-side feature-table recipe rolls features up to genomes through
    it (per-genome length, breadth, the survivor join, the relabel).

    A feature shared across genomes contributes one entry per genome, so `count`
    counts PAIRS. Features with no genome are absent — the INNER JOIN matches
    export_member_genome, whose Parquet the compute side consumes; the two must
    not disagree about which features have genomes.

    404s an unknown reference, but an existing reference with no genome-bearing
    features is a 200 with `entries: []` — a 16S reference legitimately has none,
    so empty is a meaningful clean state (the exclusion-listing posture, not the
    genome-member one).

    413 — not a truncated 200 — above the hard cap, naming the real size. This is
    the one capped read here that refuses rather than truncating: a lookup table
    silently missing rows drops those features from the caller's roll-up,
    producing a WRONG feature table rather than a partial one. So a 200 is always
    the complete map, which is why the response carries no `truncated`."""
    await require_reference_exists(pool, reference_idx)
    # Over-fetch by one to detect the overflow; only the refusal path pays for
    # counting the true size, which is what tells a caller whether they are barely
    # over or hopelessly over.
    rows = await fetch_genome_map(pool, reference_idx, limit=GENOME_MAP_HARD_CAP + 1)
    if len(rows) > GENOME_MAP_HARD_CAP:
        total = await count_genome_map(pool, reference_idx)
        raise HTTPException(
            status_code=413,
            detail=(
                f"Genome map for reference {await reference_label(pool, reference_idx)} has"
                f" {total} entries,"
                f" over the {GENOME_MAP_HARD_CAP} maximum this endpoint serves."
            ),
        )
    return GenomeMapResponse(
        reference_idx=reference_idx,
        entries=[GenomeMapEntry.model_validate(dict(r)) for r in rows],
        count=len(rows),
    )


@router.post(PATH_REFERENCE_GENOME_MAP_DOGET, status_code=201, responses=error_responses(404))
async def create_reference_genome_map_ticket(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    _scope: Principal = Depends(require_any_scope(Scope.REFERENCE_READ, Scope.TICKET_DOGET)),
) -> ReferenceGenomeMapTicketResponse:
    """The same pairs as the JSON route above, with no cap: a DoGet ticket for the
    data plane's `reference_genome_map` surface, and the pair count and checksum
    Postgres holds for the reference (`genome_map_fingerprint`).

    The surface reads the lake's `feature_genome` mirror, which the control plane
    replaces from Postgres after each reference load (`sync_feature_genome`); a
    reader's check of the stream against them is `qiita_common.genome_map`.

    404s an unknown reference; a reference with no genome-bearing features signs a
    ticket for an empty stream, a count of 0 and a checksum of 0. Its own route rather
    than a table of `POST /{reference_idx}/ticket/doget`: that route's answer has no
    place for the count, and it refuses a reference that is not `active` or
    `indexing`, which this map, as the JSON route, does not. Its scopes are that
    route's, so a compute job (`ticket:doget`) can stream the map as a person
    (`reference:read`) can: `build_sylph_index` does."""
    await require_reference_exists(pool, reference_idx)
    pair_count, pair_checksum = await genome_map_fingerprint(pool, reference_idx)
    ticket_bytes = sign_ticket(
        table=REFERENCE_GENOME_MAP_TABLE,
        filter={"reference_idx": [reference_idx]},
        secret=signing_key,
    )
    return ReferenceGenomeMapTicketResponse(
        ticket=base64.b64encode(ticket_bytes).decode(),
        pair_count=pair_count,
        pair_checksum=str(pair_checksum),
    )


@router.get(PATH_REFERENCE_BY_IDX, responses=error_responses(404))
async def get_reference(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _principal: Principal = Depends(get_current_principal),
) -> ReferenceResponse:
    """Anonymous-OK. Returns the full ReferenceResponse including
    created_by_idx; row-level visibility (e.g., hiding private references'
    owner) is not yet implemented."""
    row = await pool.fetchrow(
        f"SELECT {_REFERENCE_RETURNING} FROM qiita.reference WHERE reference_idx = $1",
        reference_idx,
    )
    if row is None:
        raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
    return ReferenceResponse(**dict(row))


@router.patch(PATH_REFERENCE_STATUS, responses=error_responses(404, 409))
async def update_reference_status(
    reference_idx: Annotated[int, Field(gt=0)],
    body: ReferenceStatusUpdate,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceResponse:
    try:
        return await transition_reference_status(pool, reference_idx, body.status)
    except ReferenceNotFound:
        raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
    except IllegalStatusTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc))


def _require_exclusion_sync_dest(staging_root: Path | None) -> Path:
    """The shared-scratch Parquet the data plane reads to refresh its exclusion
    mirror. Requires PATH_SCRATCH (path_scratch_staging): the enforcement surface
    is the data plane's anti-join views, so a curation call that can't reach the
    shared scratch cannot take effect — fail loud (503) rather than silently
    updating Postgres only. Checked BEFORE any Postgres write so the mutation is
    fail-fast.

    The filename is fixed: `_sync_lake_mirror` (`actions/library.py`) admits one
    writer of it at a time."""
    if staging_root is None:
        raise HTTPException(
            status_code=503,
            detail=(
                "reference exclusion requires PATH_SCRATCH (the shared data-plane"
                " scratch) to be configured"
            ),
        )
    return staging_root / "reference_exclusion" / "reference_exclusion.parquet"


async def _sync_exclusion_to_lake(
    pool: asyncpg.Pool, dest: Path, signing_key: bytes, data_plane_url: str
) -> int:
    """Re-materialize the resolved blocklist into the data-plane mirror. A Flight
    failure is a 502, NOT a 500: the Postgres blocklist row was already written,
    so the state is degraded-but-consistent-on-retry — re-issuing the (idempotent)
    request re-runs the wholesale sync. How overlapping syncs are ordered is
    `_sync_lake_mirror`'s (`actions/library.py`)."""
    return await _mirror_sync_or_http_error(
        sync_reference_exclusion_data(
            pool=pool, dest=dest, signing_key=signing_key, data_plane_url=data_plane_url
        ),
        mirror="exclusion",
        done="blocklist updated in Postgres but ",
    )


async def _mirror_sync_or_http_error(sync: Awaitable[int], *, mirror: str, done: str) -> int:
    """`sync`'s loaded count, with its failures (`MIRROR_SYNC_FAILURES`) as statuses:
    503 when another sync held the serialization lock past its timeout (a concurrent
    call or a stuck post-load sync), 502 when the data plane failed, refused or
    answered no body. `done` says what the request already committed, or is empty.
    The replace is whole, so re-issuing the request retries the sync, except after a
    refusal, which a retry meets again."""
    try:
        return await sync
    except asyncpg.LockNotAvailableError as exc:
        raise HTTPException(
            status_code=503,
            detail=(
                f"{done}a concurrent {mirror} sync held the lock; re-issue the request"
                " to retry the sync"
            ),
        ) from exc
    except MirrorSyncRefused as exc:
        raise HTTPException(
            status_code=502,
            detail=(
                f"{done}the data plane refused the {mirror} sync, and re-issuing the"
                f" request is refused the same way until the cause it names is cleared:"
                f" {exc}"
            ),
        ) from exc
    except MIRROR_SYNC_FAILURES as exc:
        raise HTTPException(
            status_code=502,
            detail=(
                f"{done}the data-plane {mirror} sync failed; re-issue the request to"
                f" retry the sync: {exc}"
            ),
        ) from exc


@router.post(PATH_REFERENCE_EXCLUSION, status_code=201, responses=error_responses(404, 502, 503))
async def add_reference_exclusion(
    body: ReferenceExclusionCreateRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_EXCLUSION_WRITE)),
) -> ReferenceExclusionMutationResponse:
    """Block a bad genome_idx / feature_idx (system_admin, `reference:exclusion:write`).

    The block is GLOBAL — keyed on the id alone, no reference_idx — so future
    references that load the entity inherit it. Writes the Postgres blocklist row
    (idempotent: a re-block keeps the original reason and reports `changed=false`),
    then re-materializes the resolved exclusion set into the data plane's lake
    mirror so the anti-join views stop surfacing the entity immediately. No aligner
    index is rebuilt — exclusion is read-time only.

    Postgres-first then sync is retriable: on a data-plane failure (502) the block
    persists and re-POSTing re-runs the sync. NOTE the failure window is fail-OPEN:
    between the Postgres commit and a successful sync the entity is still visible in
    the anti-join views, so the block has NOT taken effect until a 201 returns — a
    502 means "not yet protected, retry", never "protected"."""
    dest = _require_exclusion_sync_dest(staging_root)
    target_kind = "genome" if body.genome_idx is not None else "feature"
    # Explicit existence check: the target columns are NOT foreign keys (a block
    # deliberately outlives its entity — see the migration), so there is no FK to
    # 404 an unknown idx. Non-atomic with the insert, which is fine — a target
    # deleted in the race just yields a block that re-attaches on re-ingest.
    if target_kind == "genome":
        exists = await pool.fetchval(
            "SELECT 1 FROM qiita.genome WHERE genome_idx = $1", body.genome_idx
        )
    else:
        exists = await pool.fetchval(
            "SELECT 1 FROM qiita.feature WHERE feature_idx = $1", body.feature_idx
        )
    if exists is None:
        raise HTTPException(status_code=404, detail=f"No such {target_kind} to block")
    changed = await add_exclusion(
        pool,
        reason=body.reason,
        excluded_by_idx=user.principal_idx,
        genome_idx=body.genome_idx,
        feature_idx=body.feature_idx,
    )
    synced = await _sync_exclusion_to_lake(pool, dest, signing_key, data_plane_url)
    return ReferenceExclusionMutationResponse(
        target_kind=target_kind,
        genome_idx=body.genome_idx,
        feature_idx=body.feature_idx,
        reason=body.reason,
        changed=changed,
        synced_feature_count=synced,
    )


@router.delete(PATH_REFERENCE_EXCLUSION, responses=error_responses(502, 503))
async def remove_reference_exclusion(
    genome_idx: Annotated[int | None, Query(gt=0)] = None,
    feature_idx: Annotated[int | None, Query(gt=0)] = None,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_EXCLUSION_WRITE)),
) -> ReferenceExclusionMutationResponse:
    """Unblock exactly one genome_idx / feature_idx (system_admin,
    `reference:exclusion:write`). The target rides as a query param
    (`?genome_idx=` or `?feature_idx=`). A SOFT delete: the block row is kept and
    stamped `unblocked_at`/`unblocked_by_idx` (the actor — hence the complete
    profile, symmetric with the add), preserving the curatorial record.
    Idempotent: unblocking something not actively blocked reports `changed=false`.
    Re-syncs the lake mirror so the entity is surfaced again. Retriable like the
    add (502 on data-plane failure); the failure window here is fail-CLOSED (the
    mirror over-excludes the entity until a successful re-sync), the safe
    direction."""
    if (genome_idx is None) == (feature_idx is None):
        raise HTTPException(
            status_code=422,
            detail="exactly one of genome_idx / feature_idx must be given",
        )
    dest = _require_exclusion_sync_dest(staging_root)
    target_kind = "genome" if genome_idx is not None else "feature"
    removed = await remove_exclusion(
        pool,
        unblocked_by_idx=user.principal_idx,
        genome_idx=genome_idx,
        feature_idx=feature_idx,
    )
    synced = await _sync_exclusion_to_lake(pool, dest, signing_key, data_plane_url)
    return ReferenceExclusionMutationResponse(
        target_kind=target_kind,
        genome_idx=genome_idx,
        feature_idx=feature_idx,
        changed=removed > 0,
        synced_feature_count=synced,
    )


@router.post(PATH_REFERENCE_EXCLUSION_SYNC, status_code=200, responses=error_responses(502, 503))
async def sync_reference_exclusion_mirror(
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_EXCLUSION_WRITE)),
) -> ReferenceExclusionSyncResponse:
    """Force-resync the data-plane exclusion mirror from the current Postgres
    blocklist (system_admin, `reference:exclusion:write`). Makes NO Postgres change
    — it re-resolves the committed blocklist and re-writes the DuckLake
    `reference_exclusion` mirror wholesale (idempotent, replay-safe), the same sync
    every mutation and reference-load runs.

    For operator recovery when the mirror has drifted from Postgres: a prior sync's
    502/503 was never retried, the DuckLake catalog was rebuilt, or a fresh data
    plane came up with an empty mirror. Unlike add/remove there is no complete-profile
    requirement (no actor is recorded — nothing is curated). A data-plane failure is
    a 502 / a concurrent-sync lock timeout a 503, both retriable, exactly as for the
    mutations (see `_sync_exclusion_to_lake`)."""
    dest = _require_exclusion_sync_dest(staging_root)
    synced = await _sync_exclusion_to_lake(pool, dest, signing_key, data_plane_url)
    return ReferenceExclusionSyncResponse(synced_feature_count=synced)


@router.post(
    PATH_REFERENCE_FEATURE_GENOME_SYNC, status_code=200, responses=error_responses(502, 503)
)
async def sync_feature_genome_mirror(
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    staging_root: Path | None = Depends(get_scratch_staging),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceFeatureGenomeSyncResponse:
    """Replace the data plane's `feature_genome` mirror with `qiita.feature_genome`
    (`reference:write`, the scope that loads a reference), making no Postgres change.
    Every reference load runs the same sync as its last step
    (`actions.library.sync_feature_genome`); this is the recovery when one failed, the
    DuckLake catalog was rebuilt, or Postgres links changed outside a load and that
    change's own sync failed (the WoL genome repair syncs after it commits). 503
    without PATH_SCRATCH, or when a concurrent sync held the lock; 502 when the data
    plane failed. Both can be re-issued: the replace is whole."""
    if staging_root is None:
        raise HTTPException(
            status_code=503,
            detail="the feature_genome sync requires PATH_SCRATCH to be configured",
        )
    synced = await _mirror_sync_or_http_error(
        sync_feature_genome_data(
            pool=pool,
            dest=feature_genome_sync_dest(staging_root),
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        ),
        mirror="feature_genome",
        done="",
    )
    return ReferenceFeatureGenomeSyncResponse(synced_row_count=synced)


@router.post(
    PATH_REFERENCE_PHYLOGENY_MINT_EDGE_ID, status_code=200, responses=error_responses(404, 409, 502)
)
async def mint_reference_phylogeny_edge_id(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferencePhylogenyEdgeIdMintResponse:
    """Give one reference's phylogeny rows the edge numbering a placement joins on
    (`reference:write` — wet_lab_admin or system_admin, the same scope that loads a
    reference in the first place).

    Why the column can be NULL and what depends on it: see "Edge numbering
    (`edge_id`)" in `docs/architecture/reference-data.md`.

    Makes NO Postgres change. Numbers the tree only when every one of its rows
    carries NULL, so a second call mints nothing and a tree that arrived with its
    own numbering is left alone. A partly numbered tree and a reference with no
    phylogeny rows are both 409s (each detail says why), so a `minted_rows: 0` that
    reaches the caller always means "already numbered" and never "there was no tree
    to number".

    Two different failures share the 502. A transport or data-plane error may be
    re-issued — whether the write committed first is not knowable from a timeout,
    but the second call re-reads the counts before writing, so it is safe either
    way. A reply this route cannot take at face value is the other — counts that
    describe no tree, or a body missing one of them — and there re-issuing is only
    safe when nothing was written; the detail says which."""
    await require_reference_exists(pool, reference_idx)
    try:
        result = ReferencePhylogenyEdgeIdMintResponse.model_validate(
            await mint_phylogeny_edge_id_data(
                reference_idx=reference_idx,
                signing_key=signing_key,
                data_plane_url=data_plane_url,
            )
        )
    except DataPlaneRefused as exc:
        raise HTTPException(
            status_code=502,
            detail=(
                "the data plane refused to mint edge_id for this reference, and"
                f" re-issuing the call is refused the same way: {exc}"
            ),
        ) from exc
    except (_flight.FlightError, RuntimeError) as exc:
        raise HTTPException(
            status_code=502,
            detail=(f"failed to mint edge_id for this reference; the call can be re-issued: {exc}"),
        ) from exc
    except ValidationError as exc:
        # Counts that cannot describe any tree. Unlike the transport arm above, this
        # one cannot promise a safe re-issue: a reply claiming more numbered rows
        # than the tree holds, or numbered-plus-minted over the total, may have
        # written some of them. Re-reading the counts is what settles it.
        raise HTTPException(
            status_code=502,
            detail=(
                f"the data plane reported counts that do not describe reference"
                f" {reference_idx}'s tree; do NOT re-issue before reading the"
                f" current counts, because rows may already have been written: {exc}"
            ),
        ) from exc
    if result.phylogeny_rows == 0:
        raise HTTPException(
            status_code=409,
            detail=(
                f"reference {reference_idx} has no phylogeny rows, so there is no"
                " edge numbering to mint"
            ),
        )
    if 0 < result.already_numbered_rows < result.phylogeny_rows:
        raise HTTPException(
            status_code=409,
            detail=(
                f"reference {reference_idx} already numbers"
                f" {result.already_numbered_rows} of {result.phylogeny_rows}"
                " phylogeny rows; minting the rest would leave two numberings in"
                " one column"
            ),
        )
    if result.already_numbered_rows == 0 and result.minted_rows != result.phylogeny_rows:
        # The data plane counted no numbered rows and then changed a different number
        # of them than it counted. One UPDATE in one transaction should make this
        # unreachable; it is checked rather than assumed because the alternative is
        # reporting a half-numbered tree as a completed mint.
        #
        # The two sub-cases need different advice: re-issuing after a PARTIAL write
        # dead-ends, because the second call sees `already_numbered > 0` and the
        # all-or-nothing gate above turns it into a 409 that no endpoint can clear.
        if result.minted_rows == 0:
            detail = (
                f"the data plane numbered none of reference {reference_idx}'s"
                f" {result.phylogeny_rows} phylogeny rows though all of them were"
                " unnumbered; nothing was written, so the request can be re-issued"
            )
        else:
            detail = (
                f"the data plane numbered {result.minted_rows} of reference"
                f" {reference_idx}'s {result.phylogeny_rows} phylogeny rows. The tree"
                " now carries a partial numbering, which this endpoint will refuse to"
                " complete — do NOT re-issue; the rows need repairing directly in the"
                " lake"
            )
        raise HTTPException(status_code=502, detail=detail)
    return result


@router.get(PATH_REFERENCE_EXCLUSION_BY_IDX, responses=error_responses(404))
async def list_reference_exclusions(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> list[ReferenceExclusionListItem]:
    """What the global blocklist filters from THIS reference, and why: one row per
    blocked feature that appears in the reference, with the exclusion reason,
    whether it was blocked directly or via its genome, the genome provenance
    (source, source_id), and the reference's own accession for the feature.

    404s an unknown reference (matching `get_reference_index` /
    `get_reference_shard_index_status`) so a typo'd idx is distinguishable from a
    genuinely clean reference — an existing reference with no blocked features
    yields `[]`."""
    await require_reference_exists(pool, reference_idx)
    rows = await list_for_reference(pool, reference_idx)
    return [ReferenceExclusionListItem.model_validate(dict(r)) for r in rows]


@router.delete(PATH_REFERENCE_BY_IDX, responses=error_responses(404, 409, 502))
async def delete_reference(
    reference_idx: Annotated[int, Field(gt=0)],
    request: Request,
    force: bool = False,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_DELETE)),
) -> ReferenceDeleteResponse:
    """Fully purge a reference — Postgres rows, DuckLake data, and on-disk
    indexes. system_admin only (`reference:delete`).

    Gating (409): `assert_reference_deletable` says what blocks the delete, and which
    blockers `force=true` overrides. `qiita.feature` rows are never deleted
    (`delete_reference_cascade` says why).

    Ordering is data-plane → orchestrator → Postgres, chosen so the operation
    is *retriable*: every step is idempotent and the `qiita.reference` row — the
    thing a retry keys off — is removed last. The data-plane delete is one
    DuckLake transaction (all-or-nothing), so a failure there leaves DuckLake
    membership fully intact and a retry recomputes the same orphan set. If the
    orchestrator or Postgres step fails, the reference row survives and
    re-issuing the DELETE re-runs every idempotent step. The one residual
    degraded state is a Postgres teardown that fails *after* the data is gone:
    the reference is then empty-but-listed until a retry completes the teardown
    (Postgres membership is still intact, so its orphan computation stays correct).
    Reclaiming DuckLake/disk bytes in that window is not yet automated.
    """
    # One transaction from the gate to the teardown, holding the reference row
    # (`hold`) while the data plane and the orchestrator remove its data, so that no
    # write the hold covers lands between the gate and the removal on a reference
    # whose data is gone. `assert_reference_deletable` says which writes `hold`
    # covers, and `routes._helpers.share_reference_row` what a waiting one gets. A
    # failure in either removal rolls the transaction back, leaving every Postgres row
    # for a retry.
    async with tx() as conn:
        try:
            await assert_reference_deletable(conn, reference_idx, force=force, hold=True)
        except ReferenceNotFound:
            raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
        except ReferenceDeleteBlocked as exc:
            raise HTTPException(status_code=409, detail=str(exc))

        # DuckLake data (idempotent, atomic delete-by-reference_idx in the data plane).
        try:
            await delete_reference_data(
                reference_idx=reference_idx,
                signing_key=signing_key,
                data_plane_url=data_plane_url,
            )
        except (_flight.FlightError, DataPlaneRefused) as exc:
            raise HTTPException(
                status_code=502,
                detail=f"data plane reference delete failed; nothing removed yet: {exc}",
            ) from exc

        # On-disk index artifacts (orchestrator-side; only it can reach
        # PATH_DERIVED). Skipped when no orchestrator is configured (CP-only/dev),
        # in which case there are no compute-built indexes to remove anyway. An
        # orchestrator transport/5xx error here surfaces as a 502 (not an unhandled
        # 500): DuckLake data is already gone, but the reference row still exists,
        # so the operator can re-run the idempotent DELETE to finish cleanup.
        artifacts_removed = False
        client = getattr(request.app.state, "compute_backend_client", None)
        if client is not None:
            try:
                purge = await client.purge_reference_artifacts(reference_idx)
            except httpx.HTTPError as exc:
                raise HTTPException(
                    status_code=502,
                    detail=(
                        "orchestrator on-disk artifact cleanup failed after DuckLake"
                        f" data was removed; re-run the delete to finish: {exc}"
                    ),
                ) from exc
            artifacts_removed = purge.removed

        # Re-gate before the cascade for what the hold does not hold out (a change to
        # an existing ticket's state, an alignment definition: `hold` says which).
        # force=True here because terminal tickets are still the cascade's to delete;
        # every other blocker aborts.
        try:
            await assert_reference_deletable(conn, reference_idx, force=True)
        except ReferenceDeleteBlocked as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{exc}. Its lake data and index files were already removed; the"
                    " reference stays listed until a delete succeeds"
                ),
            ) from exc
        counts = await delete_reference_cascade(conn, reference_idx)

    return ReferenceDeleteResponse(
        reference_idx=reference_idx,
        artifacts_removed=artifacts_removed,
        **counts,
    )


# Tables that can appear in a DoGet ticket, CP-side mirror of the data plane's
# ALLOWED_TABLES whitelist in flight_service/query.rs. Must stay in sync with it
# (test_cp_doget_allowlist_matches_the_rust_one_exactly parses the Rust const and
# fails on drift). Each non-reference entry below names the route that serves it.
# The bare `read` / `read_mask` TABLES are deliberately absent from both
# allowlists (privacy by construction — see the PRIVACY note on the Rust const
# for why the members-scoped `read_block` selector is not a hole).
_DOGET_ALLOWED_TABLES = frozenset(
    {
        REFERENCE_SEQUENCES_TABLE,
        "reference_sequence_chunks",
        # The exclusion-aware taxonomy VIEW, not the raw base table: taxonomy
        # reads go through the anti-join view so a curated exclusion can't be
        # bypassed (the read_masked-over-read model). Raw `reference_taxonomy` is
        # the register-files write target but is NOT Flight-readable.
        "reference_taxonomy_visible",
        "reference_phylogeny",
        "reference_placements",
        "reference_annotation",
        # One reference's genome map, signed by the genome-map ticket route.
        REFERENCE_GENOME_MAP_TABLE,
        READ_MASKED_TABLE,
        # The alignment sink's DoGet read-side (feature-table OGU consumer), as the
        # exclusion-aware VIEW (raw `alignment` is not Flight-readable). Like
        # read_masked it is served by its own route (routes/alignment.py), scoped
        # by alignment_idx + prep_sample_idx, so it is excluded from
        # _REFERENCE_DOGET_TABLES below.
        "alignment_visible",
        # Block-read selectors, served by routes/read.py and scoped by a block's
        # members. Named from the shared constants rather than re-spelled, so the
        # signer, the allowlist, and the scope rule cannot drift from each other.
        READ_BLOCK_TABLE,
        READ_MASKED_BLOCK_TABLE,
        # The assembly surfaces, served by routes/assembly.py and scoped to one
        # `(prep_sample_idx, processing_idx)` run. Named from the shared
        # constants for the same reason as the block-read pair above.
        ASSEMBLED_SEQUENCE_TABLE,
        ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
        # Per-subject assembly quality, signed for one run by the human assembly run
        # mint and the genome-map ticket route (routes/assembly.py), and in-process
        # by the feature-table resolver.
        BIN_QUALITY_TABLE,
        # One assembly run's membership rows, signed by the human assembly run mint
        # only, for one run.
        ASSEMBLY_MEMBERSHIP_TABLE,
        # One assembly run's genome map, signed only by the assembly genome-map
        # ticket route, for one run.
        ASSEMBLY_GENOME_MAP_TABLE,
        # The amplicon feature-table surfaces, served by routes/feature_table.py
        # and scoped to a cohort of (processing_idx, prep_sample_idx). The counts
        # go through the exclusion-aware VIEW (raw `amplicon_membership` is not
        # Flight-readable); the sequences resolve the cohort through that view. Both
        # are excluded from _REFERENCE_DOGET_TABLES below, like `alignment_visible`.
        AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
        AMPLICON_SEQUENCE_TABLE,
        # The sylph profiles, served by routes/feature_table.py and scoped to a cohort
        # as the amplicon counts are. Excluded from _REFERENCE_DOGET_TABLES below.
        SYLPH_PROFILE_TABLE,
        # The candidate placements of an assembly processing's subjects, served by the
        # assembly placement ticket route (`denovo_placement.placement_ticket`), which
        # scopes it to one placement and a cohort.
        PLACEMENT_GENOME_CANDIDATE_TABLE,
    }
)

# The subset the reference DoGet route below can sign. Each excluded table is
# reached through its own dedicated route, which enforces a scope the generic
# reference route cannot: `read_masked` via /read-masked/ticket/doget
# (prep_sample_idx + mask_idx), `alignment_visible` via /alignment/ticket/doget
# (alignment_idx + cohort), the block-read selectors via /read/ticket/doget
# (a block's members), and the assembly surfaces via /assembly/ticket/doget (one
# `(prep_sample_idx, processing_idx)` run — a reference_idx filter means nothing
# to a table keyed on sample-derived contigs). The reference route restricts itself
# to the reference_* tables whose membership it resolves — including
# `reference_taxonomy_visible`, so external taxonomy reads also go through the
# exclusion view.
#
# `bin_quality` is excluded for the reason the assembly surfaces are: its rows are
# keyed on one assembly run, and the routes that sign it over HTTP are the human
# assembly run mint (`ASSEMBLY_RUN_DOGET_TABLES`) and the run's genome-map ticket
# route, which both authorize that run's prep_sample first. The feature-table
# resolver signs it in-process (`runner/_feature_table.py`). Excluding it here keeps
# a reference-scoped ticket from naming it, which
# `test_doget_bin_quality_not_signable_via_reference_route` pins.
_REFERENCE_DOGET_TABLES = _DOGET_ALLOWED_TABLES - frozenset(
    {
        READ_MASKED_TABLE,
        "alignment_visible",
        READ_BLOCK_TABLE,
        READ_MASKED_BLOCK_TABLE,
        ASSEMBLED_SEQUENCE_TABLE,
        ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
        BIN_QUALITY_TABLE,
        ASSEMBLY_MEMBERSHIP_TABLE,
        ASSEMBLY_GENOME_MAP_TABLE,
        # Served by the feature-table route, cohort-scoped, not reference-scoped.
        AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
        AMPLICON_SEQUENCE_TABLE,
        SYLPH_PROFILE_TABLE,
        # Keyed on placement runs; signed by the assembly placement ticket route.
        PLACEMENT_GENOME_CANDIDATE_TABLE,
        # Signed by its own route, which answers the pair count beside the ticket.
        REFERENCE_GENOME_MAP_TABLE,
    }
)


@router.post(PATH_REFERENCE_DOGET, status_code=201, responses=error_responses(404, 409, 422))
async def create_doget_ticket(
    reference_idx: Annotated[int, Field(gt=0)],
    body: DoGetTicketRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    _scope: Principal = Depends(require_any_scope(Scope.REFERENCE_READ, Scope.TICKET_DOGET)),
) -> DoGetTicketResponse:
    """Sign a DoGet ticket scoped to a reference.

    The ticket always carries `reference_idx`; when the request body supplies
    a `feature_idx` subset, the ticket additionally scopes to those features
    (filter gains `"feature_idx":[...]`), so a shard builder streams only its
    own roster's sequences. Omitting `feature_idx` yields the whole-reference
    ticket the data plane resolves at query time via the DuckLake
    reference_membership table (JOIN for reference_sequences, direct WHERE for
    taxonomy/phylogeny).

    Status gate admits `active` AND `indexing`: a shard build streams
    mid-ingest (status `indexing`, post-`register-files`) and a re-index
    streams from an `active` reference. An `indexing` reference whose data is
    not yet in DuckLake simply yields an empty stream. `pending`/`loading`
    (pre-DuckLake) are 409; a missing reference is 404.

    Authorization accepts EITHER `reference:read` OR `ticket:doget` (any-of):
    reference sequences / taxonomy / phylogeny are public reference data (every
    table this route can sign is reference data), so minting a read ticket for
    them is a `reference:read` capability — held by every human role — which is
    what lets the `qiita reference export` user CLI pull a genome's sequences. The
    service-only `ticket:doget` is retained as an accepted scope so the compute
    service account (which holds `ticket:doget`, not `reference:read`) keeps
    minting the feature_idx-scoped build/OGU tickets it always has — the change is
    strictly additive, no principal loses access. Reader set: a whole-reference
    ticket (no `feature_idx`) now lets ANY authenticated human bulk-egress a
    reference's entire sequence set, uncapped — intentional, since reference data
    is public; a resource/bandwidth cap can come later if it proves necessary.
    Row-level visibility (private references) is not implemented, so that caveat
    now applies to every authenticated human, not only the service account.
    """
    if body.table not in _REFERENCE_DOGET_TABLES:
        raise HTTPException(
            status_code=422,
            detail=f"Unknown table {body.table!r}; allowed: {sorted(_REFERENCE_DOGET_TABLES)}",
        )

    status = await pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        reference_idx,
    )
    require_servable_reference(status)

    filter: dict[str, list[int]] = {"reference_idx": [reference_idx]}
    if body.feature_idx:
        filter["feature_idx"] = body.feature_idx

    # Checked before signing so that only a caller's bad projection is a 422.
    try:
        check_projection(body.table, body.columns)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    ticket_bytes = sign_ticket(
        table=body.table,
        filter=filter,
        columns=body.columns,
        secret=signing_key,
    )
    return DoGetTicketResponse(ticket=base64.b64encode(ticket_bytes).decode())
