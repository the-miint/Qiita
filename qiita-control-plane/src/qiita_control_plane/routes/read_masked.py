"""Masked-read routes: mask_idx minting + reads + the masked-read DoGet ticket.

Two routers live here because they are the two halves of one feature:

* ``POST /mask-definition`` mints (idempotently, deduped on a canonical-config
  hash) the ``mask_idx`` that identifies a read-filtering config. Same config →
  same ``mask_idx`` fleet-wide.
* ``POST /read-masked/ticket/doget`` signs an Ed25519 DoGet ticket scoped to a
  single ``(prep_sample_idx, mask_idx)`` on the data plane's ``read_masked``
  macro — the only Flight-reachable read surface (raw ``read``/``read_mask`` are
  out of Flight by construction, so unmasked/human reads are unreachable).

Both are service-account-only, gated on ``Scope.READ_MASKED_DOGET``. Humans
never mint an arbitrary config or pull masked reads — the masked-read consumer path is
service-driven, and the lake retains privacy-sensitive (human/host) reads that
the ``read_masked`` macro excludes only via an unconditional ``reason='pass'``.

The one human mint is ``POST /mask-definition/{idx}/successor`` (system_admin): not a
config the caller writes, but the one a submission would now mint for an existing
mask after its host-filter profile was repointed.

**The three GETs are the human read surface, and are gated differently.** They
answer which masks exist, what config a mask encodes, and which samples are
masked under it — a ``mask_idx`` is required to submit ``long-read-assembly``,
whose audience includes a plain ``user``, so an admin-only discovery path would
put the workflow out of reach of its own audience. They carry filter metadata and
per-sample completion state, never read data, so they sit at
``Scope.PREP_SAMPLE_READ`` (held by every human role) at ``require_human``.

A caller below ``wet_lab_admin`` sees only samples they could submit against:
the same per-study policy the submission gate applies
(``_check_prep_sample_study_access`` — Tier.ADMIN on every non-retired linked
study), pushed into the query as a predicate so the narrowing happens in one
round trip. Narrowing also restricts *which masks* the list returns, so a
zero-tally row never reveals a mask whose samples were all filtered out.

**Mandatory-filter invariant — now defense in depth, and keep it that way.**
This route MUST inject a non-empty ``prep_sample_idx`` AND a ``mask_idx`` into
every signed ticket. Pydantic's ``gt=0`` on both fields makes an empty/zero
filter unrepresentable at the request layer; the route re-asserts non-empty
before signing.

Historically this was the *only* thing standing between a mis-signed ticket and
a fleet-wide read. It no longer is — the data plane's ``read_masked`` macro
forecloses that read on its own (see its comment in
``qiita-data-plane/src/ducklake.rs``). **Do not delete these checks on that
basis.** They fail a bad ticket at signing time rather than at DoGet time, which
is where a scoping bug should surface, and they keep the guarantee independent of
the data plane's query construction.
"""

import base64
import json
from collections.abc import Mapping
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import Field
from qiita_common.api_paths import (
    PATH_MASK_DEFINITION_BY_IDX,
    PATH_MASK_DEFINITION_PREFIX,
    PATH_MASK_DEFINITION_PREP_SAMPLE,
    PATH_MASK_DEFINITION_ROOT,
    PATH_MASK_DEFINITION_SAMPLE_STATUS,
    PATH_MASK_DEFINITION_STATUS,
    PATH_MASK_DEFINITION_SUCCESSOR,
    PATH_MASK_DEFINITION_SYNDNA_READ_COUNT,
    PATH_READ_MASKED_DOGET,
    PATH_READ_MASKED_PREFIX,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    AS_OF_SCOPE,
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    DecisionSetToken,
    DefinitionKind,
    DoGetTicketResponse,
    MaskDefinition,
    MaskDefinitionListResponse,
    MaskDefinitionMintRequest,
    MaskDefinitionStatus,
    MaskDefinitionStatusUpdate,
    MaskDefinitionSuccessorRequest,
    MaskDefinitionSummary,
    MaskPrepSample,
    MaskPrepSampleListResponse,
    MaskSampleStatusUpdate,
    MaskSampleStatusUpdateResponse,
    ReadMaskedDoGetTicketRequest,
    SampleResolution,
    SampleResolutionReason,
    SampleResolutionState,
    SyndnaInsert,
    SyndnaReadCountResponse,
    SyndnaReadCountSample,
)

from ..actions.reference import (
    MalformedReferenceSetting,
    NamedReferenceMissing,
    hold_named_references,
)
from ..auth.guards import (
    COHORT_MIN_TIER,
    require_caller_has_tier_on_all_studies,
    require_human,
    require_scope,
    require_service_with_scope,
    resource_not_found_detail,
)
from ..auth.principal import HumanUser, Principal, ServiceAccount
from ..auth.tickets import sign_ticket
from ..block_read import READ_MASKED_TABLE
from ..definition_resolver import resolve_exact, resolve_group
from ..definition_similarity import (
    EquivalenceRefused,
    refuse_deprecating_with_joining_equivalences,
)
from ..deps import (
    TxConnFactory,
    get_db_pool,
    get_flight_signing_key,
    get_snapshot_conn_factory,
    get_tx_conn_factory,
)
from ..error_responses import error_responses
from ..repositories.block import MASK_SAMPLE_COMPLETED, fetch_mask_sample_state
from ..repositories.exported_processing import mint_exported_mask_processing
from ..repositories.host_filter_profile import lock_host_filter_profile, profiles_naming_builds
from ..repositories.mask_definition import (
    MaskDefinitionDeprecated,
    MaskDefinitionNotFound,
    MaskHasLiveWork,
    fetch_mask_definition_by_idx,
    fetch_mask_prep_samples,
    list_mask_definitions,
    lock_active_mask,
    mint_mask_definition,
    refuse_deprecating_mask_with_live_work,
    set_mask_sample_states,
    transition_mask_definition_status,
)
from ..repositories.reference_derivation import get_derivation
from ..repositories.reference_handle import reference_label
from ..repositories.syndna_read_count import (
    fetch_mask_syndna_references,
    fetch_syndna_export_roster,
    fetch_syndna_inserts,
    fetch_syndna_read_counts,
)
from ..runner import MaskNotRebuildable, successor_mask_params
from ._helpers import (
    GATE_ROSTER_HARD_CAP,
    authorize_prep_sample_cohort,
    cap_rows,
    equivalence_refused_http,
    first_few,
    gate_roster_narrowing_idx,
    live_work_http,
    load_groups_as_of,
    mask_exact_read,
    require_filterable_host_reference,
    resolution_body,
    sees_resolution_tickets,
)

_MSG_MASK_NOT_FOUND = "Mask definition not found"

# Hard cap on the mask list, bounded by how many distinct read-filtering configs the
# fleet has minted. It returns `truncated` rather than paginating; a caller that hits
# it should narrow with a filter. The roster's cap is GATE_ROSTER_HARD_CAP.
_MASK_LIST_HARD_CAP = 1_000


mask_definition_router = APIRouter(prefix=PATH_MASK_DEFINITION_PREFIX, tags=["mask-definition"])
read_masked_router = APIRouter(prefix=PATH_READ_MASKED_PREFIX, tags=["read-masked"])


def _mask_record_fields(row: asyncpg.Record) -> dict:
    """Project a qiita.mask_definition asyncpg.Record onto the MaskDefinition
    fields, as a dict the list view extends with its tally.

    `params` is JSONB — asyncpg returns it as a JSON string by default, so
    parse it back to a dict for the wire model. Field access is by name so a
    future column add can't silently shift the projection.
    """
    params = row["params"]
    if isinstance(params, str):
        params = json.loads(params)
    return {
        "mask_idx": row["mask_idx"],
        "filter_workflow": row["filter_workflow"],
        "filter_version": row["filter_version"],
        "params": params,
        "created_at": row["created_at"],
        "status": row["status"],
        "deprecated_at": row["deprecated_at"],
        "deprecated_by_idx": row["deprecated_by_idx"],
        "deprecation_reason": row["deprecation_reason"],
        "superseded_by": row["superseded_by"],
    }


def _mask_record_to_response(row: asyncpg.Record) -> MaskDefinition:
    """The single-mask response: mint, and the by-idx read."""
    return MaskDefinition(**_mask_record_fields(row))


@mask_definition_router.post(
    PATH_MASK_DEFINITION_ROOT, status_code=201, responses=error_responses(400, 409)
)
async def mint_mask_definition_route(
    body: MaskDefinitionMintRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    sa: ServiceAccount = Depends(require_service_with_scope(Scope.READ_MASKED_DOGET)),
) -> MaskDefinition:
    """Mint (or return the existing) mask_idx for a read-filtering config.

    Idempotent: the same `params` (canonical-JSON hashed) always returns the
    same mask_idx, so a 201 may carry a pre-existing row. Caller must be a
    ServiceAccount holding `read_masked:doget`.

    Holds the references the params name (`hold_named_references`): one named by a
    value that is not a reference_idx is a 400, as this route's other bad parameters
    are, and one that does not exist a 409.

    Maps repository-layer exceptions to HTTP status:
      - asyncpg.ForeignKeyViolationError → 400 (unknown principal_idx; defense
        in depth — the principal is the authenticated service account).
      - asyncpg.InvalidParameterValueError (SQLSTATE 22023) → 400 (a non-32-byte
        hash; the repository helper always passes a 32-byte digest).
      - Any other asyncpg.PostgresError → 500 with a generic detail.
    """
    async with tx() as conn:
        try:
            await hold_named_references(conn, body.params)
            row = await mint_mask_definition(
                conn,
                filter_workflow=body.filter_workflow,
                filter_version=body.filter_version,
                params=body.params,
                principal_idx=sa.principal_idx,
            )
        except MalformedReferenceSetting as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except NamedReferenceMissing as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except MaskDefinitionDeprecated as exc:
            # The config is void: minting would put new data behind a filter we no
            # longer stand behind. 409 rather than 400 — the request is well-formed
            # and would have succeeded before the mask was deprecated.
            raise HTTPException(status_code=409, detail=exc.detail) from exc
        except asyncpg.ForeignKeyViolationError:
            raise HTTPException(status_code=400, detail="invalid principal for mask mint")
        except asyncpg.InvalidParameterValueError:
            raise HTTPException(status_code=400, detail="invalid mask-definition parameters")
        except asyncpg.PostgresError:
            raise HTTPException(status_code=500, detail="database error")

    return _mask_record_to_response(row)


@mask_definition_router.get(PATH_MASK_DEFINITION_ROOT)
async def list_mask_definitions_route(
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    sequenced_pool_idx: int | None = Query(
        default=None,
        gt=0,
        description="Only masks with at least one sample on this sequenced_pool.",
    ),
    prep_sample_idx: int | None = Query(
        default=None,
        gt=0,
        description="Only masks this prep_sample is masked under.",
    ),
    status: MaskDefinitionStatus | None = Query(
        default=None,
        description=(
            "Only masks with this config lifecycle status. Omitted, BOTH are"
            " listed — a deprecated mask stays discoverable so what filtered"
            " published data remains answerable."
        ),
    ),
) -> MaskDefinitionListResponse:
    """List read-filtering masks, newest first, each with its sample tally.

    The tally (`samples_completed` / `samples_pending`) is scoped to the same
    filters as the list and counts the same rows the roster read returns. A pool
    carrying several masks is separable from this one call: `params` distinguishes
    them by config (a non-null `host_rype_reference_idx` is the human-filtered
    one) and the tally says which is usable.

    Caller must be a HumanUser with `Scope.PREP_SAMPLE_READ`. Below
    wet_lab_admin the result narrows to masks over samples the caller has
    study-admin on.
    """
    rows, truncated = cap_rows(
        await list_mask_definitions(
            pool,
            sequenced_pool_idx=sequenced_pool_idx,
            prep_sample_idx=prep_sample_idx,
            status=status,
            visible_to_principal_idx=gate_roster_narrowing_idx(caller),
            limit=_MASK_LIST_HARD_CAP + 1,
        ),
        _MASK_LIST_HARD_CAP,
    )
    masks = [
        MaskDefinitionSummary(
            **_mask_record_fields(row),
            samples_completed=row["samples_completed"],
            samples_pending=row["samples_pending"],
            samples_invalidated=row["samples_invalidated"],
        )
        for row in rows
    ]
    return MaskDefinitionListResponse(
        masks=masks,
        count=len(masks),
        truncated=truncated,
        sequenced_pool_idx=sequenced_pool_idx,
        prep_sample_idx=prep_sample_idx,
    )


@mask_definition_router.get(PATH_MASK_DEFINITION_BY_IDX, responses=error_responses(404))
async def get_mask_definition_route(
    mask_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> MaskDefinition:
    """Read one mask's config. 404 if it does not exist.

    `params` is the config the mask was minted from — its host/spike-in reference
    idxs and resolved QC constants — so this is how a caller states what a mask
    filtered on without reading the orchestrator source. See the model docstring
    for what `params` does and does not cover.

    Unnarrowed: the row is one config blob with no sample in it, so there is no
    per-study set to narrow. The samples masked under it are the roster read,
    which does narrow.
    """
    row = await fetch_mask_definition_by_idx(pool, mask_idx)
    if row is None:
        raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
    return _mask_record_to_response(row)


@mask_definition_router.get(PATH_MASK_DEFINITION_PREP_SAMPLE, responses=error_responses(404))
async def list_mask_prep_samples_route(
    mask_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    sequenced_pool_idx: int | None = Query(
        default=None,
        gt=0,
        description="Only samples on this sequenced_pool.",
    ),
) -> MaskPrepSampleListResponse:
    """The samples masked under one mask, ascending by prep_sample_idx, each with
    its masking state. 404 if the mask does not exist.

    Reads the `mask_sample` gate row where one exists, and the sample's own
    per-sample masking ticket where it does not — which on that path means the
    ticket has not completed, a state the gate table cannot represent. `source`
    says which answered; `work_ticket_state` separates a running ticket from a
    failed one.

    Existence is checked before the roster read, so a typo'd mask_idx 404s rather
    than returning an empty roster. An empty roster on a real mask means no
    sample the caller may see is masked under it.

    Caller must be a HumanUser with `Scope.PREP_SAMPLE_READ`. Below
    wet_lab_admin the roster narrows to samples the caller has study-admin on.
    """
    if await fetch_mask_definition_by_idx(pool, mask_idx) is None:
        raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
    rows, truncated = cap_rows(
        await fetch_mask_prep_samples(
            pool,
            mask_idx,
            sequenced_pool_idx=sequenced_pool_idx,
            visible_to_principal_idx=gate_roster_narrowing_idx(caller),
            limit=GATE_ROSTER_HARD_CAP + 1,
        ),
        GATE_ROSTER_HARD_CAP,
    )
    samples = [MaskPrepSample.model_validate(dict(row)) for row in rows]
    return MaskPrepSampleListResponse(
        mask_idx=mask_idx,
        samples=samples,
        count=len(samples),
        truncated=truncated,
        sequenced_pool_idx=sequenced_pool_idx,
    )


@mask_definition_router.get(
    PATH_MASK_DEFINITION_SYNDNA_READ_COUNT,
    response_model=SyndnaReadCountResponse,
    responses=error_responses(404, 409, 413, 422),
)
async def get_syndna_read_count_route(
    mask_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    study_idx: int | None = Query(
        default=None, gt=0, description="prep_samples linked to this study."
    ),
    sequenced_pool_idx: int | None = Query(
        default=None, gt=0, description="prep_samples on this sequenced_pool."
    ),
    prep_sample_idx: list[int] | None = Query(
        default=None, description="These prep_samples (repeatable)."
    ),
    include_deprecated: bool = Query(
        default=False, description="Read a deprecated mask's own counts (refused without it)."
    ),
    as_of_event: DecisionSetToken | None = Query(
        default=None,
        description=(
            "Group the masks under this earlier decision set (a `decisions.decision_set`);"
            f" {AS_OF_SCOPE}."
        ),
    ),
) -> SyndnaReadCountResponse | JSONResponse:
    """The per-insert SynDNA read counts of the selected prep_samples across one
    mask's group — what `qiita mask syndna-read-count` writes as BIOM or Parquet.

    The filters intersect, and at least one is required. The selection is every
    non-retired prep_sample with a gate row under any member of the mask's group
    that matches them. Each is resolved across the group (`definition_resolver`):
    a `processed` prep_sample's counts are read under the member that it resolved
    to; an `incomplete` or `not_processed` one is left out of the table and listed
    in `left_out` with the reason, and so is a `processed` one with no stored counts,
    as `not_processed` / `no_syndna_counts` (the `definition_resolver` docstring says
    how a run reaches that state). A deprecated named mask is 409 unless
    `include_deprecated` (`deprecated_read`); with it, each prep_sample is resolved
    to that mask alone (`resolve_exact`), its counts are the mask's own, and the
    response is marked `deprecated`.

    **Authorization is all-or-nothing, never narrowed**, because the response is a
    table: every study that a selected prep_sample is linked to must admit the
    caller at ``Tier.VIEWER`` (403 otherwise; wet_lab_admin and above bypass). A named study and
    named prep_samples are authorized before any lookup, so a 403 rather than a 404
    or 409 answers a selector the caller cannot read (a study that does not exist
    selects nothing: 404, or 409 when prep_samples are also named). A pool-only
    selection is authorized on the prep_samples that it selects, so its 404 / 413 say
    whether the pool has any under the group.

    404 when the mask does not exist or nothing matches; 409 when no selected
    prep_sample is processed, when the masks that they resolved to ran without SynDNA
    or against different references (`syndna_reference_of_resolved`), or when no
    processed prep_sample has counts; 413 above the roster cap. Every
    read is one read-only snapshot, so neither a re-mask nor an output-equivalence verdict landing
    mid-request can mix two states into one table.

    After every refusal, each mask the counts came from gets its public handle
    (`samples[].mask_export_processing_id`, minted idempotently by
    `_mint_syndna_mask_handles`), so the written table can cite it; `left_out`'s
    biosample accessions are in `left_out_biosample_accession`.
    """
    if study_idx is None and sequenced_pool_idx is None and not prep_sample_idx:
        raise HTTPException(
            status_code=422,
            detail="name at least one of study_idx, sequenced_pool_idx, prep_sample_idx",
        )
    named = sorted(set(prep_sample_idx or []))
    async with snapshot() as conn:
        if study_idx is not None:
            await require_caller_has_tier_on_all_studies(
                conn, caller=caller, study_idxs=[study_idx], min_tier=COHORT_MIN_TIER
            )
        if named:
            await authorize_prep_sample_cohort(
                conn, caller=caller, prep_sample_idx=named, min_tier=COHORT_MIN_TIER
            )
        groups = await load_groups_as_of(conn, as_of_event)
        if (DefinitionKind.MASK, mask_idx) not in groups.definitions:
            raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
        mask = await fetch_mask_definition_by_idx(conn, mask_idx)
        exact = mask_exact_read(mask, include_deprecated=include_deprecated)
        group = [mask_idx] if exact else sorted(groups.group_of(DefinitionKind.MASK, mask_idx))
        references = await fetch_mask_syndna_references(conn, group)
        rows = await fetch_syndna_export_roster(
            conn,
            group,
            study_idx=study_idx,
            sequenced_pool_idx=sequenced_pool_idx,
            prep_sample_idxs=named or None,
            limit=GATE_ROSTER_HARD_CAP + 1,
        )
        if len(rows) > GATE_ROSTER_HARD_CAP:
            raise HTTPException(
                status_code=413,
                detail=(
                    f"more than {GATE_ROSTER_HARD_CAP} prep_samples under mask {mask_idx}'s"
                    " group match; narrow with study_idx, sequenced_pool_idx or prep_sample_idx"
                ),
            )
        unmasked = sorted(set(named) - {r["prep_sample_idx"] for r in rows})
        if unmasked:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"{len(unmasked)} named prep_sample(s) are not masked under mask"
                    f" {mask_idx} or a mask of its group, or do not match the other filters"
                    f" (e.g. {first_few(unmasked)})"
                ),
            )
        if not rows:
            filters = ", ".join(
                f"{name}={value}"
                for name, value in (
                    ("study_idx", study_idx),
                    ("sequenced_pool_idx", sequenced_pool_idx),
                )
                if value is not None
            )
            raise HTTPException(
                status_code=404,
                detail=f"no prep_sample is masked under mask {mask_idx}'s group with {filters}",
            )
        selected = [r["prep_sample_idx"] for r in rows]
        await authorize_prep_sample_cohort(
            conn, caller=caller, prep_sample_idx=selected, min_tier=COHORT_MIN_TIER
        )
        resolution = await (resolve_exact if exact else resolve_group)(
            conn,
            kind=DefinitionKind.MASK,
            definition_idx=mask_idx,
            prep_sample_idxs=selected,
            groups=groups,
        )
        left_out = [
            r for r in resolution.samples.values() if r.state is not SampleResolutionState.PROCESSED
        ]
        mask_by_sample = {
            ps: r.definition_idx
            for ps, r in resolution.samples.items()
            if r.state is SampleResolutionState.PROCESSED
        }
        if not mask_by_sample:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"none of the {len(selected)} selected prep_sample(s) is processed in"
                    f" mask {mask_idx}'s group: {_describe_left_out(left_out)}"
                ),
            )
        reference_idx = syndna_reference_of_resolved(references, mask_by_sample)
        inserts = await fetch_syndna_inserts(conn, reference_idx)
        stored = await fetch_syndna_read_counts(conn, mask_by_sample)
        # The refusal below names the reference to a caller who did not name it.
        reference_name = await reference_label(conn, reference_idx)

    order = {r["feature_idx"]: i for i, r in enumerate(inserts)}
    counts: dict[int, list[int | None]] = {ps: [None] * len(inserts) for ps in mask_by_sample}
    for c in stored:
        position = order.get(c["feature_idx"])
        if position is None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"stored counts for prep_sample {c['prep_sample_idx']} name feature"
                    f" {c['feature_idx']}, which is not in SynDNA reference {reference_name}"
                ),
            )
        counts[c["prep_sample_idx"]][position] = c["read_count"]
    uncounted = [ps for ps in sorted(mask_by_sample) if None in counts[ps]]
    for ps in uncounted:
        left_out.append(
            resolution.samples[ps].model_copy(
                update={
                    "state": SampleResolutionState.NOT_PROCESSED,
                    "reason": SampleResolutionReason.NO_SYNDNA_COUNTS,
                }
            )
        )
        del mask_by_sample[ps]
    left_out.sort(key=lambda r: r.prep_sample_idx)
    if not mask_by_sample:
        raise HTTPException(
            status_code=409,
            detail=(
                f"none of the {len(uncounted)} processed prep_sample(s) has SynDNA read counts"
                f" under the mask it resolves to (e.g. {first_few(uncounted)}). Either the masking"
                " ticket has not yet written them (retry once it completes, or ask an"
                " operator to redrive it if it failed), or the prep_sample was masked"
                " before counts were"
                " persisted (ask an operator to run `qiita-admin backfill"
                " syndna-read-count`)"
            ),
        )
    handles = await _mint_syndna_mask_handles(
        pool, sorted(set(mask_by_sample.values())), caller=caller, include_deprecated=exact
    )
    accession = {r["prep_sample_idx"]: r["biosample_accession"] for r in rows}
    response = SyndnaReadCountResponse(
        mask_idx=mask_idx,
        reference_idx=reference_idx,
        inserts=[SyndnaInsert.model_validate(dict(r)) for r in inserts],
        samples=[
            SyndnaReadCountSample.model_validate(
                {
                    **dict(r),
                    "mask_idx": mask_by_sample[r["prep_sample_idx"]],
                    "mask_export_processing_id": handles[mask_by_sample[r["prep_sample_idx"]]],
                    "read_counts": counts[r["prep_sample_idx"]],
                }
            )
            for r in rows
            if r["prep_sample_idx"] in mask_by_sample
        ],
        left_out=left_out,
        left_out_biosample_accession={
            r.prep_sample_idx: accession[r.prep_sample_idx] for r in left_out
        },
        deprecated=exact,
        deprecation_reason=mask["deprecation_reason"] if exact else None,
        decisions=resolution.decisions,
    )
    if sees_resolution_tickets(caller):
        return response
    return JSONResponse(
        {
            **response.model_dump(mode="json", exclude={"left_out"}),
            "left_out": [resolution_body(r, caller) for r in left_out],
        }
    )


async def _mint_syndna_mask_handles(
    pool: asyncpg.Pool, mask_idxs: list[int], *, caller: HumanUser, include_deprecated: bool
) -> dict[int, str]:
    """mask_idx -> its public handle (`QP<n>`), minted (idempotently) for each mask the
    counts came from, after every refusal, so a refused request mints nothing. Each mint
    is its own short transaction (`mint_exported_mask_processing`); a mask deprecated or
    deleted since the snapshot is a 409."""
    handles: dict[int, str] = {}
    for m in mask_idxs:
        try:
            row = await mint_exported_mask_processing(
                pool,
                mask_idx=m,
                created_by_idx=caller.principal_idx,
                include_deprecated=include_deprecated,
            )
        except (MaskDefinitionNotFound, MaskDefinitionDeprecated) as exc:
            raise HTTPException(
                status_code=409,
                detail=f"mask {m} changed while its counts were read; retry: {exc}",
            ) from exc
        handles[m] = row["export_processing_id"]
    return handles


def syndna_reference_of_resolved(
    references: Mapping[int, int | None], mask_by_sample: Mapping[int, int]
) -> int:
    """The one SynDNA reference of the masks that the prep_samples resolved to. 409 when
    they ran without SynDNA, or counted against different references. Masks that differ
    in SynDNA reference cannot be decided same or similar (`definition_similarity`), so the
    masks of one group share a reference and the different-references 409 is not
    reached; it keeps a table from mixing two references should a group hold two."""
    by_reference: dict[int | None, list[int]] = {}
    for m in sorted(set(mask_by_sample.values())):
        by_reference.setdefault(references[m], []).append(m)
    if len(by_reference) > 1:
        raise HTTPException(
            status_code=409,
            detail=(
                "selected prep_samples resolve to masks that count SynDNA against"
                " different references: "
                + ", ".join(
                    f"masks {masks}: {reference}" for reference, masks in by_reference.items()
                )
                + ". A table holds counts against one reference; narrow the selection"
            ),
        )
    (reference_idx,) = by_reference
    if reference_idx is None:
        raise HTTPException(
            status_code=409,
            detail=(
                f"masks {by_reference[None]}, which the selected prep_samples resolve to, ran"
                " without SynDNA; they counted nothing"
            ),
        )
    return reference_idx


def _describe_left_out(left_out: list[SampleResolution]) -> str:
    """`<state>/<reason>: N (e.g. [...])` per reason, for a refusal's detail."""
    by_reason: dict[str, list[int]] = {}
    for r in left_out:
        by_reason.setdefault(f"{r.state.value}/{r.reason.value}", []).append(r.prep_sample_idx)
    return "; ".join(
        f"{key}: {len(idxs)} (e.g. {first_few(idxs)})" for key, idxs in sorted(by_reason.items())
    )


@mask_definition_router.patch(PATH_MASK_DEFINITION_STATUS, responses=error_responses(404, 409, 422))
async def update_mask_definition_status_route(
    mask_idx: Annotated[int, Field(gt=0)],
    body: MaskDefinitionStatusUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.MASK_DEFINITION_LIFECYCLE)),
) -> MaskDefinition:
    """Deprecate a read-filtering CONFIG, or return it to active.

    Deprecating stops the mask being minted against, so no NEW data can be masked
    under it. It changes nothing about data already masked: the mask keeps its
    rows, its GET keeps answering, and the per-sample runs keep whatever state they
    held. Withdrawing individual runs is the sample-status route below; the two are
    different judgments.

    Deletion is the other tool and the wrong one here: `read_masked` is a
    query-time macro, so dropping read_mask removes the record of the filtering
    decision while leaving the raw reads Flight-reachable.

    Deprecating is refused (409, listing them) while any work ticket carrying the
    mask is unfinished, held ones included, and while the mask is a side of a
    joining output equivalence, `same` or `similar` (`definition_similarity`).
    Returning it to active is refused (409) when a reference its settings name has
    been deleted.

    system_admin only (`mask_definition:lifecycle`).
    """
    try:
        async with tx() as conn:
            if body.status is MaskDefinitionStatus.DEPRECATED:
                await refuse_deprecating_with_joining_equivalences(
                    conn, DefinitionKind.MASK, mask_idx
                )
                await refuse_deprecating_mask_with_live_work(conn, mask_idx)
            row = await transition_mask_definition_status(
                conn,
                mask_idx=mask_idx,
                status=body.status,
                reason=body.reason,
                superseded_by=body.superseded_by,
                principal_idx=caller.principal_idx,
            )
            if body.status is MaskDefinitionStatus.ACTIVE:
                await hold_named_references(conn, json.loads(row["params"]))
    except MaskDefinitionNotFound:
        raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
    except NamedReferenceMissing as exc:
        raise HTTPException(status_code=409, detail=f"{exc}; it cannot be set active") from exc
    except MalformedReferenceSetting as exc:
        raise HTTPException(status_code=409, detail=f"{exc}; it cannot be set active") from exc
    except MaskHasLiveWork as exc:
        raise live_work_http(exc) from exc
    except EquivalenceRefused as exc:
        raise equivalence_refused_http(exc) from exc
    except asyncpg.ForeignKeyViolationError as exc:
        raise HTTPException(
            status_code=422,
            detail=f"superseded_by names no mask_definition: {body.superseded_by}",
        ) from exc
    except asyncpg.CheckViolationError as exc:
        # Reachable for superseded_by = mask_idx, which the wire model cannot see
        # (it does not know the path parameter).
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _mask_record_to_response(row)


async def _refuse_unattributed_mask(
    conn: asyncpg.Connection,
    mask_idx: int,
    builds: tuple[int | None, int | None],
    host_filter_profile_idx: int,
) -> None:
    """409 unless the mask's builds tie it to this profile. A mask records its builds,
    not the profile it resolved them through, so it is attributed to the profile only
    when the profile was repointed off them and no other profile ever named them."""
    naming = await profiles_naming_builds(
        conn, rype_reference_idx=builds[0], minimap2_reference_idx=builds[1]
    )
    if host_filter_profile_idx not in naming:
        raise HTTPException(
            status_code=409,
            detail=(
                f"profile {host_filter_profile_idx} was never repointed away from mask"
                f" {mask_idx}'s builds {builds}, so a submission through it would not have"
                " minted this mask; name the host references instead if it was minted"
                " with explicit ones"
            ),
        )
    if others := sorted(naming - {host_filter_profile_idx}):
        raise HTTPException(
            status_code=409,
            detail=(
                f"mask {mask_idx}'s builds {builds} are or were also named by profile(s)"
                f" {others}, so it cannot be told which profile it was minted through"
            ),
        )


async def _refuse_unrelated_builds(
    conn: asyncpg.Connection,
    mask_idx: int,
    builds: tuple[int | None, int | None],
    successor_builds: tuple[int | None, int | None],
) -> None:
    """409 unless each stage of the explicit successor keeps the mask's own build or
    takes a reference derived from it, with the same stages present. The explicit form
    swaps a build for its cleaned derivation; without a profile to resolve through,
    this is what refuses a mistyped reference instead of minting a mask no submission
    would name."""
    stages = zip(
        (HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2),
        builds,
        successor_builds,
        strict=True,
    )
    for stage, old, new in stages:
        if (old is None) != (new is None):
            raise HTTPException(
                status_code=409,
                detail=(
                    f"mask {mask_idx} has {'no' if old is None else 'a'} {stage} stage,"
                    " and its successor must keep the same stages"
                ),
            )
        if old == new:
            continue
        derivation = await get_derivation(conn, new)
        if derivation is None or derivation["source_reference_idx"] != old:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"reference {new} is not derived from mask {mask_idx}'s {stage} build"
                    f" {old}; the successor takes the mask's own builds or ones derived"
                    " from them"
                ),
            )


@mask_definition_router.post(
    PATH_MASK_DEFINITION_SUCCESSOR, status_code=201, responses=error_responses(404, 409, 422)
)
async def mint_mask_successor_route(
    mask_idx: Annotated[int, Field(gt=0)],
    body: MaskDefinitionSuccessorRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.MASK_DEFINITION_LIFECYCLE)),
) -> MaskDefinition:
    """Mint (or return) the mask that a submission would now mint for this mask's
    config on other host builds: the same params, rebuilt by
    `runner.successor_mask_params`, with the builds that the body names as the host
    references. Nothing links the two masks; an output equivalence between them is the
    record of how they compare.

    The builds are a host-filter profile's current ones, for a mask minted through
    that profile before it was repointed, so that a later submission resolving
    through the profile lands on this mask; or two explicit host references, for a
    mask minted with explicit ones, so that a later submission naming the same
    references does; each of those keeps the mask's build in its stage or takes a
    reference derived from it. Either way each build must be able to filter, as for a
    repoint.

    `404` unknown mask; `422` unknown profile, or an unknown or non-host reference;
    `409` a deprecated mask, one that already names the builds, a build that is not
    active or lacks its stage's index, a mask whose builds the profile was never
    repointed away from or another profile also names (now or before), explicit
    builds that change the mask's stages or are not derived from its own, or one whose
    params a submission would no longer build. Gated by `mask_definition:lifecycle`;
    `auth/scopes.py` says why that scope."""
    async with tx() as conn:
        try:
            await lock_active_mask(conn, mask_idx)
        except MaskDefinitionNotFound:
            raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
        except MaskDefinitionDeprecated as exc:
            raise HTTPException(status_code=409, detail=exc.detail) from exc
        mask = dict(await fetch_mask_definition_by_idx(conn, mask_idx))
        if isinstance(mask["params"], str):
            mask["params"] = json.loads(mask["params"])
        builds = (
            mask["params"].get("host_rype_reference_idx"),
            mask["params"].get("host_minimap2_reference_idx"),
        )
        if body.host_filter_profile_idx is None:
            current = (body.host_rype_reference_idx, body.host_minimap2_reference_idx)
        else:
            profile = await lock_host_filter_profile(conn, body.host_filter_profile_idx)
            if profile is None:
                raise HTTPException(
                    status_code=422,
                    detail=resource_not_found_detail(
                        "host_filter_profile", body.host_filter_profile_idx
                    ),
                )
            current = (profile.rype_reference_idx, profile.minimap2_reference_idx)
        if builds == current:
            raise HTTPException(
                status_code=409, detail=f"mask {mask_idx} already names the builds {current}"
            )
        if body.host_filter_profile_idx is not None:
            await _refuse_unattributed_mask(conn, mask_idx, builds, profile.idx)
        await require_filterable_host_reference(conn, current[0], HOST_FILTER_INDEX_TYPE_RYPE)
        if current[1] is not None:
            await require_filterable_host_reference(
                conn, current[1], HOST_FILTER_INDEX_TYPE_MINIMAP2
            )
        if body.host_filter_profile_idx is None:
            await _refuse_unrelated_builds(conn, mask_idx, builds, current)
        try:
            params = successor_mask_params(
                mask, host_rype_reference_idx=current[0], host_minimap2_reference_idx=current[1]
            )
        except MaskNotRebuildable as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        try:
            row = await mint_mask_definition(
                conn,
                filter_workflow=params["filter_workflow"],
                filter_version=params["filter_version"],
                params=params,
                principal_idx=caller.principal_idx,
                adapter_hash_scheme=mask["adapter_hash_scheme"],
            )
        except MaskDefinitionDeprecated as exc:
            raise HTTPException(status_code=409, detail=exc.detail) from exc
    return _mask_record_to_response(row)


@mask_definition_router.patch(PATH_MASK_DEFINITION_SAMPLE_STATUS, responses=error_responses(404))
async def update_mask_sample_status_route(
    mask_idx: Annotated[int, Field(gt=0)],
    body: MaskSampleStatusUpdate,
    pool: asyncpg.Pool = Depends(get_db_pool),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    caller: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.MASK_DEFINITION_LIFECYCLE)),
) -> MaskSampleStatusUpdateResponse:
    """Withdraw (or restore) specific RUNS of one mask.

    A sound config can produce an untrustworthy run — the measured case being a
    job that OOM-escalated into a larger Arrow batch — so this is the granularity
    the judgment is actually made at. An invalidated `(mask, sample)` stops being
    consumable immediately: every masked-read consumer proceeds only on
    `'completed'`, so a third state is refused by construction rather than by a
    check each of them had to remember.

    Bulk, because the judgment is made per cohort. Idempotent, and the response
    separates what changed from what already held the state, what has no gate row
    under this mask, and what is still `'pending'` (left alone — the masking
    pipeline owns that value and would overwrite a withdrawal).

    system_admin only (`mask_definition:lifecycle`).
    """
    if await fetch_mask_definition_by_idx(pool, mask_idx) is None:
        raise HTTPException(status_code=404, detail=_MSG_MASK_NOT_FOUND)
    async with tx() as conn:
        outcome = await set_mask_sample_states(
            conn,
            mask_idx=mask_idx,
            prep_sample_idxs=body.prep_sample_idx,
            state=body.state,
            reason=body.reason,
            principal_idx=caller.principal_idx,
        )
    return MaskSampleStatusUpdateResponse(mask_idx=mask_idx, state=body.state, **outcome)


@read_masked_router.post(
    PATH_READ_MASKED_DOGET, status_code=201, responses=error_responses(409, 422)
)
async def create_read_masked_doget_ticket(
    body: ReadMaskedDoGetTicketRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    sa: ServiceAccount = Depends(require_service_with_scope(Scope.READ_MASKED_DOGET)),
) -> DoGetTicketResponse:
    """Sign a DoGet ticket scoped to (prep_sample_idx, mask_idx) on read_masked.

    Caller must be a ServiceAccount holding `read_masked:doget`. The ticket
    filters the data plane's read_masked macro to exactly one sample under
    exactly one mask config; the macro's unconditional `reason='pass'` excludes human/host
    reads by construction. An optional `columns` list narrows each row to those
    of the macro's columns; omitted, the ticket streams the full shape.

    Mandatory-filter invariant: both identifiers are required and positive
    (Pydantic gt=0), so the signed filter is always non-empty. The route
    re-asserts this before signing — an unfiltered read_masked ticket is never
    signed, which would otherwise dump every sample's pass reads fleet-wide.

    Completion gate (contract: see `fetch_mask_sample_state`): the sample must be
    'completed' under this `mask_idx`, else 409 — a 'pending' row (a covering block
    still in flight) or NO row (absence is not exempt) both mean the read_masked
    pass-set would be absent or partial, and a pull would silently truncate. This
    keeps the invariant uniform with the human export ticket route: EVERY path that
    mints a read_masked ticket requires 'completed'.
    """
    filter_ = {
        "prep_sample_idx": [body.prep_sample_idx],
        "mask_idx": [body.mask_idx],
    }
    # Defense in depth against the mandatory-filter invariant: never sign a
    # read_masked ticket whose filter (or any filter value list) is empty.
    if not filter_ or any(not v for v in filter_.values()):
        raise HTTPException(
            status_code=422,
            detail="read_masked ticket requires a non-empty prep_sample_idx and mask_idx filter",
        )

    async with pool.acquire() as conn:
        mask_state = await fetch_mask_sample_state(
            conn, mask_idx=body.mask_idx, prep_sample_idx=body.prep_sample_idx
        )
    if mask_state != MASK_SAMPLE_COMPLETED:
        raise HTTPException(
            status_code=409,
            detail={
                "reason": (
                    "the sample is not masked-complete under this mask_idx "
                    f"(mask_sample.state={mask_state!r}). Either no read-mask has "
                    "completed for this (prep_sample, mask_idx), a covering block is "
                    "still in flight, or the run was withdrawn as untrustworthy "
                    "('invalidated'). The read_masked pass-set would be absent, "
                    "partial, or unfit. Refusing to sign a ticket; a withdrawn run is not "
                    "retryable — re-mask under a corrected config."
                ),
                "prep_sample_idx": body.prep_sample_idx,
                "mask_idx": body.mask_idx,
                "mask_state": mask_state,
            },
        )

    try:
        ticket_bytes = sign_ticket(
            table=READ_MASKED_TABLE,
            filter=filter_,
            columns=body.columns,
            secret=signing_key,
        )
    except ValueError as exc:
        # An unknown or repeated projection column; the allowlist lives at the
        # signing boundary (`auth/tickets.py`).
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return DoGetTicketResponse(ticket=base64.b64encode(ticket_bytes).decode())
