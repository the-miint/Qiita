"""Assembly read routes: the DoGet tickets, the run's contig -> genome map, its
membership rows, the genome quality and placements of a cohort's subjects, and the
roster of runs a caller may export.

``POST /assembly/ticket/doget`` and
``POST /assembly/{prep_sample_idx}/{processing_idx}/ticket/doget`` both sign an
Ed25519 Flight DoGet ticket for the contig sequences ONE assembly run produced — a
``(prep_sample_idx, processing_idx)`` pair — on the data plane's
``assembled_sequence`` / ``assembled_sequence_chunks`` tables, with the same signed
filter; they differ in who may ask and how the run is authorized, the way
``/alignment``'s two mints do (``Scope.ASSEMBLY_DOGET`` carries the argument).

The human mint also signs ``bin_quality`` for the run: per-subject CheckM, which the
data plane's ``ALLOWED_TABLES`` entry carries the privacy argument for. The
service-account mint does not; the feature-table resolver signs that table
in-process instead.

``GET /assembly/{prep_sample_idx}/{processing_idx}/genome-map[/parquet]`` is not a ticket:
``genome_idx`` lives only in Postgres, so there is nothing for the data plane to
serve, and it is a control-plane read like its reference twin.
``GET .../membership[/parquet]`` is its sibling over every kind, and
``GET /assembly/{processing_idx}/prep-sample`` is the roster an export walks.

The pair itself is what rides the ticket. Neither lake table has a
``prep_sample_idx`` column — a contig is stored once, keyed by the
content-deduped ``feature_idx`` it shares with every other run that produced the
same bytes — but ``assembly_membership`` is a DuckLake table as well as a
Postgres one, so "this run's contigs" is a fact the data plane can resolve for
itself, as a semi join, exactly the way a ``reference_idx`` filter resolves
through ``reference_membership``. Both identifiers are CP-minted and signed; the
data plane treats them as the opaque integers it treats every other identifier
as.

What the data plane reads is therefore the DuckLake copy of the junction, which
is replace-keyed on this same pair — so a re-run's ticket names that re-run's
contigs. The Postgres copy upserts on the natural key and keeps
superseded rows (see ``DEPLOY_CHECKLIST.md``), which is why it is used below only
to answer "did this run assemble at all", never to bound what streams.
"""

import asyncio
import base64
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import Field
from qiita_common.api_paths import (
    PATH_ASSEMBLY_DOGET,
    PATH_ASSEMBLY_GENOME_MAP,
    PATH_ASSEMBLY_GENOME_MAP_PARQUET,
    PATH_ASSEMBLY_GENOME_QUALITY_PARQUET,
    PATH_ASSEMBLY_MEMBERSHIP,
    PATH_ASSEMBLY_MEMBERSHIP_PARQUET,
    PATH_ASSEMBLY_PLACEMENT_PARQUET,
    PATH_ASSEMBLY_PREFIX,
    PATH_ASSEMBLY_PREP_SAMPLE,
    PATH_ASSEMBLY_RUN_DOGET,
)
from qiita_common.assembly_constants import (
    ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    ASSEMBLED_SEQUENCE_TABLE,
    BIN_QUALITY_TABLE,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    AssemblyDoGetTicketRequest,
    AssemblyExportRosterResponse,
    AssemblyGenomeMapResponse,
    AssemblyMembershipEntry,
    AssemblyMembershipResponse,
    AssemblyPlacementRequest,
    AssemblyRunDoGetTicketRequest,
    DoGetTicketResponse,
    GenomeMapEntry,
    ProcessingPrepSample,
)
from qiita_common.parquet import PARQUET_MEDIA_TYPE, PARQUET_RESPONSES, parquet_body

from ..actions.library import assembly_genome_map_parquet, assembly_membership_parquet
from ..auth.guards import (
    COHORT_MIN_TIER,
    filter_prep_samples_caller_can_read,
    require_complete_profile,
    require_scope,
    require_service_with_scope,
)
from ..auth.principal import HumanUser, Principal, ServiceAccount
from ..auth.tickets import sign_ticket
from ..denovo_genome_quality import (
    BinQualityFetchError,
    fetch_denovo_genome_quality,
    genome_quality_parquet,
    unscored_genome_detail,
)
from ..denovo_placement import (
    PlacementFetchError,
    StalePlacementRuns,
    fetch_denovo_placement,
)
from ..deps import get_data_plane_url, get_db_pool, get_flight_signing_key
from ..repositories.assembly import (
    ASSEMBLY_SAMPLE_COMPLETED,
    ASSEMBLY_SAMPLE_NO_DATA,
    count_assembly_genome_map,
    count_assembly_membership,
    count_assembly_membership_without_genome,
    fetch_assembly_genome_map,
    fetch_assembly_membership,
    fetch_assembly_sample_state,
    fetch_assembly_sample_states,
)
from ..repositories.processing import fetch_processing_prep_samples
from ._helpers import (
    GATE_ROSTER_HARD_CAP,
    GENOME_MAP_HARD_CAP,
    PLACEMENT_HAS_NO_GATE,
    authorize_prep_sample_cohort,
    refuse_placement_processing,
    require_reference_exists,
)

ASSEMBLY_DOGET_TABLES = frozenset({ASSEMBLED_SEQUENCE_TABLE, ASSEMBLED_SEQUENCE_CHUNKS_TABLE})
# What the HUMAN mint signs: the two sequence surfaces plus the run's CheckM rows.
# `bin_quality` is not added to the service mint, whose one consumer (the
# feature-table resolver) signs it in-process for a whole cohort.
ASSEMBLY_RUN_DOGET_TABLES = ASSEMBLY_DOGET_TABLES | {BIN_QUALITY_TABLE}

# The membership read's JSON cap, sized to `GENOME_MAP_HARD_CAP`'s body budget
# (`routes/_helpers.py`) at this read's entry size: 187 bytes with a myloasm-style
# `raw_name`, measured over 250,000 entries. The Parquet sibling has no cap.
ASSEMBLY_MEMBERSHIP_HARD_CAP = 120_000

assembly_router = APIRouter(prefix=PATH_ASSEMBLY_PREFIX, tags=["assembly"])


@assembly_router.post(PATH_ASSEMBLY_DOGET, status_code=201)
async def create_assembly_doget_ticket(
    body: AssemblyDoGetTicketRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    # Rides the generic `ticket:doget` rather than a scope of its own. What that
    # reuse grants: the scope is on SERVICE_ACCOUNT_SCOPE_CEILING and on no human
    # role ceiling, so the principals that gain contig read-back are exactly the
    # service accounts already holding it, and a human PAT cannot carry it at
    # all. What it newly exposes: `assembled_sequence` is the first
    # sample-derived sequence surface that scope reaches — every other table it
    # opens is reference data or the derived per-read `alignment` slice. The
    # privacy-sensitive neighbors (Scope.READ_MASKED_DOGET, Scope.READ_DOGET)
    # are for READ surfaces; these bytes are assembled from the `read_masked`
    # pass-set, which is the assembly workflow's only read input.
    _sa: ServiceAccount = Depends(require_service_with_scope(Scope.TICKET_DOGET)),
) -> DoGetTicketResponse:
    """Sign a DoGet ticket scoped to one assembly run.

    Service-account-only (``ticket:doget``) — minted at job RUNTIME, like every
    other DoGet mint route (short TTL; a SLURM queue can outlive a submit-time
    ticket).

    The signed filter is the pair and nothing else. A caller cannot name a
    contig: ``extra="forbid"`` on the body leaves no field that reaches the
    filter, and the data plane refuses a ``feature_idx`` on these two tables
    outright, so neither end of the wire can widen or narrow a run.

    Refusals:

    * a table outside the two assembly surfaces → 422 (the reference / alignment
      / read surfaces each have their own route and their own scope rule);
    * a pair that never assembled → 404, never a ticket. An unknown
      ``prep_sample_idx``, an unknown ``processing_idx``, and a real pair that
      never assembled are one answer here: there are no contigs to stream.

    Authorization is scope-only at this layer, matching the reference /
    read_masked / alignment / read doget routes: any service account holding
    ``ticket:doget`` can request a ticket; row-level visibility is not enforced
    here.
    """
    return await _sign_assembly_ticket(
        pool,
        prep_sample_idx=body.prep_sample_idx,
        processing_idx=body.processing_idx,
        table=body.table,
        allowed_tables=ASSEMBLY_DOGET_TABLES,
        signing_key=signing_key,
    )


def _no_contigs_detail(prep_sample_idx: int, processing_idx: int) -> str:
    """The one wording for "this pair has no contigs", shared by every route that
    404s on it — an unknown prep_sample, an unknown processing_idx, and a real pair
    that never assembled are deliberately one answer."""
    return (
        f"no assembled contigs for prep_sample_idx={prep_sample_idx},"
        f" processing_idx={processing_idx}"
    )


async def _sign_assembly_ticket(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: int,
    processing_idx: int,
    table: str,
    allowed_tables: frozenset[str],
    signing_key: bytes,
) -> DoGetTicketResponse:
    """Sign the assembly DoGet ticket both mint routes return.

    Shared so the 404 on a run with no contigs and the signed filter's shape have
    one definition across the two mint routes — the same device
    `_sign_alignment_ticket` is. What they do not share is authorization, which is
    the whole difference between them, and the table set, which each route passes.
    """
    if table not in allowed_tables:
        raise HTTPException(
            status_code=422,
            detail=f"Unknown table {table!r}; allowed: {sorted(allowed_tables)}",
        )

    if not await _assembly_run_exists(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    ):
        raise HTTPException(
            status_code=404, detail=_no_contigs_detail(prep_sample_idx, processing_idx)
        )

    ticket_bytes = sign_ticket(
        table=table,
        filter={
            "prep_sample_idx": [prep_sample_idx],
            "processing_idx": [processing_idx],
        },
        secret=signing_key,
    )
    return DoGetTicketResponse(ticket=base64.b64encode(ticket_bytes).decode())


@assembly_router.post(PATH_ASSEMBLY_RUN_DOGET, status_code=201)
async def create_assembly_run_doget_ticket(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    body: AssemblyRunDoGetTicketRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.ASSEMBLY_DOGET)),
) -> DoGetTicketResponse:
    """Sign a DoGet ticket for an assembly run the CALLER names — the
    scientist-facing counterpart of the work-ticket mint above.

    Human-callable (``assembly:doget``, on every role ceiling and on no service
    ceiling — that scope carries why, and what it opens beyond the service
    route: ``bin_quality``, via ``ASSEMBLY_RUN_DOGET_TABLES``). The caller must hold
    ``Tier.VIEWER`` on every study the run's prep_sample is still linked to.

    **Access is checked BEFORE existence, which inverts the alignment mint's
    ladder.** There the 404 is about an ``alignment_definition`` — a global object
    whose existence discloses nothing about a caller's samples. Here the thing that
    may or may not exist is ``(this prep_sample, this run)``, so answering 404 first
    would tell an unauthorized caller whether a prep_sample they cannot read was
    assembled. The signed run is the authorization boundary either way: the data
    plane serves exactly the pair this ticket carries and knows nothing about
    studies or users.
    """
    await _authorize_assembly_run_read(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    return await _sign_assembly_ticket(
        pool,
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        table=body.table,
        allowed_tables=ASSEMBLY_RUN_DOGET_TABLES,
        signing_key=signing_key,
    )


async def _authorize_assembly_run_read(
    pool: asyncpg.Pool,
    *,
    caller: HumanUser,
    prep_sample_idx: int,
    processing_idx: int,
) -> None:
    """The two gates every human read of one run starts with: `Tier.VIEWER` on every
    study the prep_sample links to, then a ``'completed'`` gate row. Access first,
    for the disclosure reason `create_assembly_run_doget_ticket` gives."""
    await authorize_prep_sample_cohort(
        pool, caller=caller, prep_sample_idx=[prep_sample_idx], min_tier=COHORT_MIN_TIER
    )
    await _require_completed_assembly_run(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


async def _authorize_assembly_genome_map(
    pool: asyncpg.Pool,
    *,
    caller: HumanUser,
    prep_sample_idx: int,
    processing_idx: int,
) -> None:
    """Every gate the genome-map forms and the genome-quality route run, in the one
    order they run it.

    Shared rather than copied because the order carries a disclosure decision:
    access before completeness before mintedness, so a 422 naming this run's
    unminted rows never reaches a caller with no right to know the run exists. Two
    copies could drift into two different answers to that.

    Runs ahead of any body on both forms. Contigs whose membership carries no
    ``genome_idx`` are absent from the map, and the absence is invisible
    downstream — the genomes they belong to keep their other contigs, so their
    length denominators come back short and their breadth comes back high.
    """
    await _authorize_assembly_run_read(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    unminted = await count_assembly_membership_without_genome(
        pool, prep_sample_idx=[prep_sample_idx], processing_idx=processing_idx
    )
    if unminted:
        raise HTTPException(
            status_code=422,
            detail=(
                f"{unminted[prep_sample_idx]} membership row(s) of"
                f" prep_sample_idx={prep_sample_idx},"
                f" processing_idx={processing_idx} carry no genome_idx, so this map"
                " would silently omit their contigs and shorten their genomes'"
                " length denominators. An operator has to run the assembly-genome"
                " backfill on the host before this run can be used as a de novo arm"
                " — `qiita-admin` is host-side and reads DATABASE_URL, so it is not"
                " something this caller can run."
            ),
        )


@assembly_router.get(
    PATH_ASSEMBLY_GENOME_MAP_PARQUET,
    response_class=Response,
    responses=PARQUET_RESPONSES,
)
async def get_assembly_genome_map_parquet(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> Response:
    """The same map as the JSON route below, as Parquet, with no cap — the de novo
    twin of ``GET /reference/{idx}/genome-map/parquet``.

    Runs the identical gates through ``_authorize_assembly_genome_map``, so the
    422 on unminted memberships still fires and still fires before any body
    exists. A zero-row run is a 200 with a valid zero-row Parquet — a completed run
    whose contigs are all UNBINNED — and degrades to the reference arm rather than
    erroring. A run that produced no contig at all never reaches here: it closes at
    ``'no_data'``, which ``_require_completed_assembly_run`` answers 404."""
    await _authorize_assembly_genome_map(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    body = await assembly_genome_map_parquet(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    return Response(content=body, media_type=PARQUET_MEDIA_TYPE)


@assembly_router.get(
    PATH_ASSEMBLY_GENOME_QUALITY_PARQUET,
    response_class=Response,
    responses=PARQUET_RESPONSES,
)
async def get_assembly_genome_quality_parquet(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.ASSEMBLY_DOGET)),
) -> Response:
    """One assembly run's MAG and LCG genomes with their CheckM scores, as Parquet:
    `genome_idx` plus `BIN_QUALITY_SCORE_COLUMNS`, one row per genome: the rows
    `fetch_denovo_genome_quality` returns.

    ``assembly:doget``, the scope that opens ``bin_quality`` to a human through
    the run mint. Runs the genome map's gates (``_authorize_assembly_genome_map``)
    first, so a 404 and a 422 here mean what they mean there. 422 also when a
    genome has no usable score (`unscored_genome_detail`); 502 when the data plane
    read fails. `prep_sample_idx` is in the path and not in the rows, as on the map.
    """
    await _authorize_assembly_genome_map(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    try:
        quality = await fetch_denovo_genome_quality(
            pool,
            prep_sample_idx=[prep_sample_idx],
            processing_idx=processing_idx,
            data_plane_url=data_plane_url,
            signing_key=signing_key,
        )
    except BinQualityFetchError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if quality.unscored:
        raise HTTPException(
            status_code=422,
            detail=unscored_genome_detail(quality, processing_idx=processing_idx),
        )
    body = await asyncio.to_thread(genome_quality_parquet, quality.table)
    return Response(content=body, media_type=PARQUET_MEDIA_TYPE)


@assembly_router.post(
    PATH_ASSEMBLY_PLACEMENT_PARQUET,
    response_class=Response,
    responses=PARQUET_RESPONSES,
)
async def get_assembly_placement_parquet(
    processing_idx: Annotated[int, Field(gt=0)],
    body: AssemblyPlacementRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.ASSEMBLY_DOGET)),
) -> Response:
    """Where the MAGs and LCGs of assembly processing `processing_idx`'s cohort sit on
    the reference's tree, as Parquet (`denovo_placement.PLACEMENT_ANSWER_SCHEMA`), for
    a feature table's tree: `denovo_placement` says which placements and which rows.
    A subject with no row has no selected placement to insert.

    ``assembly:doget``, as the genome-quality route. `Tier.VIEWER` on every study the
    cohort links to, then a ``'completed'`` gate for each prep_sample (404 / 409 as on
    the genome map). 404 for an unknown reference. 422 when `processing_idx` is itself
    a placement. 409 when a run of the cohort was placed over an earlier membership of
    its assembly run; 502 when the data plane read fails."""
    await require_reference_exists(pool, body.reference_idx)
    await authorize_prep_sample_cohort(
        pool, caller=caller, prep_sample_idx=body.prep_sample_idx, min_tier=COHORT_MIN_TIER
    )
    await refuse_placement_processing(
        pool, processing_idx, why="name the assembly processing it placed"
    )
    states = await fetch_assembly_sample_states(
        pool, processing_idx=processing_idx, prep_sample_idx=body.prep_sample_idx
    )
    for prep_sample_idx in body.prep_sample_idx:
        _refuse_unless_completed(
            states.get(prep_sample_idx),
            prep_sample_idx=prep_sample_idx,
            processing_idx=processing_idx,
        )
    try:
        table = await fetch_denovo_placement(
            pool,
            assembly_processing_idx=processing_idx,
            prep_sample_idx=body.prep_sample_idx,
            reference_idx=body.reference_idx,
            data_plane_url=data_plane_url,
            signing_key=signing_key,
        )
    except StalePlacementRuns as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except PlacementFetchError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    body_bytes = await asyncio.to_thread(parquet_body, table)
    return Response(content=body_bytes, media_type=PARQUET_MEDIA_TYPE)


@assembly_router.get(PATH_ASSEMBLY_GENOME_MAP)
async def get_assembly_genome_map(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> AssemblyGenomeMapResponse:
    """One assembly run's contig → genome lookup: one entry per (feature, genome)
    pair with the genome's ``source`` / ``source_id``, ordered by (feature_idx,
    genome_idx).

    The de novo arm's twin of ``GET /reference/{idx}/genome-map``, and a
    control-plane read for the same reason: ``genome_idx`` and a genome's
    provenance exist only in Postgres. The client-side feature-table recipe rolls
    this run's contigs up to genomes through it — per-genome length, breadth, the
    survivor join, the relabel — exactly as it does the reference map.

    ``Scope.PREP_SAMPLE_READ`` rather than the DoGet scope beside it: this returns
    identifiers and provenance, no sequence and no ticket, so it sits with the
    other per-sample metadata reads. Access is still per-study and still checked
    first, for the reason the mint above gives.

    422 — not a short 200 — when any of the run's memberships carries no
    ``genome_idx``. Those contigs are simply absent from the map, and the absence
    is invisible downstream: the genomes they belong to keep their other contigs,
    so their length denominators come back short and their breadth comes back
    high. The refusal names the backfill that fixes it.

    413 above the hard cap, naming the real size, and no ``truncated`` field — a
    silently short lookup table yields a WRONG feature table rather than a partial
    one, which is the reference twin's reasoning unchanged.
    """
    await _authorize_assembly_genome_map(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )

    rows = await fetch_assembly_genome_map(
        pool,
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        limit=GENOME_MAP_HARD_CAP + 1,
    )
    if len(rows) > GENOME_MAP_HARD_CAP:
        total = await count_assembly_genome_map(
            pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
        )
        raise HTTPException(
            status_code=413,
            detail=(
                f"Genome map for prep_sample_idx={prep_sample_idx},"
                f" processing_idx={processing_idx} has {total} entries, over the"
                f" {GENOME_MAP_HARD_CAP} maximum this endpoint serves."
            ),
        )
    return AssemblyGenomeMapResponse(
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        entries=[GenomeMapEntry.model_validate(dict(r)) for r in rows],
        count=len(rows),
    )


@assembly_router.get(
    PATH_ASSEMBLY_MEMBERSHIP_PARQUET,
    response_class=Response,
    responses=PARQUET_RESPONSES,
)
async def get_assembly_membership_parquet(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> Response:
    """The same rows as the JSON route below, as Parquet, with no cap."""
    await _authorize_assembly_run_read(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    body = await assembly_membership_parquet(
        pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    return Response(content=body, media_type=PARQUET_MEDIA_TYPE)


@assembly_router.get(PATH_ASSEMBLY_MEMBERSHIP)
async def get_assembly_membership(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> AssemblyMembershipResponse:
    """One assembly run's membership rows — every kind, with the assembler's
    per-contig report.

    The genome map's gates minus its mintedness 422: these rows carry no
    ``genome_idx``, so an unminted row is not a gap in them. 413 above
    ``ASSEMBLY_MEMBERSHIP_HARD_CAP``, for the reason the genome map gives.
    """
    await _authorize_assembly_run_read(
        pool, caller=caller, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )
    rows = await fetch_assembly_membership(
        pool,
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        limit=ASSEMBLY_MEMBERSHIP_HARD_CAP + 1,
    )
    if len(rows) > ASSEMBLY_MEMBERSHIP_HARD_CAP:
        total = await count_assembly_membership(
            pool, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
        )
        raise HTTPException(
            status_code=413,
            detail=(
                f"membership of prep_sample_idx={prep_sample_idx},"
                f" processing_idx={processing_idx} has {total} rows, over the"
                f" {ASSEMBLY_MEMBERSHIP_HARD_CAP} maximum this endpoint serves; use"
                " .../membership/parquet."
            ),
        )
    return AssemblyMembershipResponse(
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        entries=[AssemblyMembershipEntry.model_validate(dict(r)) for r in rows],
        count=len(rows),
    )


@assembly_router.get(PATH_ASSEMBLY_PREP_SAMPLE)
async def list_assembly_export_roster(
    processing_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    sequenced_pool_idx: int | None = Query(
        default=None, gt=0, description="Only prep_samples on this sequenced_pool."
    ),
    study_idx: int | None = Query(
        default=None, gt=0, description="Only prep_samples linked to this study."
    ),
    prep_sample_idx: int | None = Query(default=None, gt=0, description="Only this prep_sample."),
) -> AssemblyExportRosterResponse:
    """The prep_samples gated under one run that the caller may read, each with its gate
    state and biosample accession — what `qiita assembly export` walks.

    **The read tier, where the /processing roster uses the submit tier.** That roster
    narrows a plain user to samples they hold ``Tier.ADMIN`` on, because it answers
    "may I submit against this"; an export only reads, and the reads it composes
    (membership, the run mint) admit ``Tier.VIEWER``. A roster at the higher tier
    would drop exactly the samples those reads would serve.

    Narrowed, not refused, for a pool or a study, as the pool discovery reads are:
    a listing carries no result, and a pool spans studies. A named
    ``prep_sample_idx`` is authorized all-or-nothing instead, ahead of any lookup,
    so a 403 rather than an empty list answers a sample the caller cannot read.

    404 when the run does not exist, 422 for a placement. 413 above the cap rather
    than a short list.
    """
    if prep_sample_idx is not None:
        await authorize_prep_sample_cohort(
            pool, caller=caller, prep_sample_idx=[prep_sample_idx], min_tier=COHORT_MIN_TIER
        )
    if await refuse_placement_processing(pool, processing_idx, why=PLACEMENT_HAS_NO_GATE) is None:
        raise HTTPException(status_code=404, detail=f"processing {processing_idx} not found")
    rows = await fetch_processing_prep_samples(
        pool,
        processing_idx,
        visible_to_principal_idx=None,
        sequenced_pool_idx=sequenced_pool_idx,
        study_idx=study_idx,
        prep_sample_idx=prep_sample_idx,
        limit=GATE_ROSTER_HARD_CAP + 1,
    )
    if len(rows) > GATE_ROSTER_HARD_CAP:
        raise HTTPException(
            status_code=413,
            detail=(
                f"processing {processing_idx} has more than {GATE_ROSTER_HARD_CAP}"
                " prep_samples under these filters; narrow with sequenced_pool_idx or study_idx"
            ),
        )
    access = await filter_prep_samples_caller_can_read(
        pool,
        caller=caller,
        prep_sample_idxs=[r["prep_sample_idx"] for r in rows],
        min_tier=COHORT_MIN_TIER,
    )
    readable = set(access.readable)
    samples = [
        ProcessingPrepSample.model_validate(dict(r))
        for r in rows
        if r["prep_sample_idx"] in readable
    ]
    return AssemblyExportRosterResponse(
        processing_idx=processing_idx, samples=samples, count=len(samples)
    )


async def _require_completed_assembly_run(
    pool: asyncpg.Pool, *, prep_sample_idx: int, processing_idx: int
) -> None:
    """Refuse unless this run's gate reads ``'completed'`` for this prep_sample.

    **Completion is the gate's value, never the presence of membership rows** — the
    schema says so on the column itself, because the assembly tail writes membership
    across several workflow entries, so a partial footprint is indistinguishable from
    a finished one. `_assembly_run_exists` answers a different question and is the
    right gate for the routes that only sign a run they can serve.

    The two human reads need the stronger one. They feed the client-side combined
    feature table, and its server-side counterpart refuses exactly these states at
    submit (`runner/_feature_table.py`'s arm gate): a ``'pending'`` run has not closed
    — still going, or ended without a terminal write, which
    `repositories.assembly.fetch_assembly_sample_state` documents — so its contigs are
    partial either way, and an ``'invalidated'`` one would carry withdrawn contigs into
    a published result. A client cannot re-derive either from a 404, which is
    deliberately three answers in one.

    ``'no_data'`` keeps the 404 the caller already handles as "no de novo arm for
    this prep_sample", so the graceful path is unchanged.
    """
    state = await fetch_assembly_sample_state(
        pool, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
    )
    _refuse_unless_completed(state, prep_sample_idx=prep_sample_idx, processing_idx=processing_idx)


def _refuse_unless_completed(
    state: str | None, *, prep_sample_idx: int, processing_idx: int
) -> None:
    """`_require_completed_assembly_run`'s refusal for a gate `state` already read
    (None: no row)."""
    if state == ASSEMBLY_SAMPLE_COMPLETED:
        return
    if state in (None, ASSEMBLY_SAMPLE_NO_DATA):
        raise HTTPException(
            status_code=404, detail=_no_contigs_detail(prep_sample_idx, processing_idx)
        )
    raise HTTPException(
        status_code=409,
        detail=(
            f"assembly run {processing_idx} for prep_sample_idx={prep_sample_idx} reads"
            f" {state!r} in qiita.assembly_sample, not 'completed', so its contigs are"
            " not to be consumed. 'pending' means the row never closed — the run is"
            " still going, or its ticket failed and nothing swept the gate; read the"
            " work_ticket to tell which. 'invalidated' was judged untrustworthy by a"
            " person."
        ),
    )


async def _assembly_run_exists(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: int,
    processing_idx: int,
) -> bool:
    """Whether this run linked any contig at all — the 404's only question.

    A diagnostic, not the read boundary: the data plane resolves which contigs
    stream from its own copy of the junction. The two copies can disagree on
    CONTENT after a re-run (Postgres keeps superseded rows, DuckLake replaces
    them), but not on existence in the direction this gate acts: the workflow
    runs ``write-assembly-membership`` before ``register-files``, so a run whose
    contigs are in the lake has rows here too, and the gate cannot refuse a run
    the data plane could serve.
    """
    return await pool.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.assembly_membership"
        " WHERE prep_sample_idx = $1 AND processing_idx = $2)",
        prep_sample_idx,
        processing_idx,
    )
