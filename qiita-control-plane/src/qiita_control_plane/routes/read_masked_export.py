"""The masked-read export that a person drives (`qiita mask export`).

`GET /read-masked/export` resolves public names (a study's `QS`, biosamples' `QB`, a
run's `instrument_run_id`) to the prep_samples that the caller may read, and names each
one that it lists for export by its `QM`. `POST /read-masked/export/ticket` signs a `read_masked`
ticket for one `QM` (`sign_read_masked_ticket`); `Scope.READ_MASKED_EXPORT` carries why
that scope is a human one. Both read at `Tier.VIEWER` through the read rule.
"""

import re
from collections.abc import Mapping

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query
from qiita_common.api_paths import (
    PATH_READ_MASKED_EXPORT,
    PATH_READ_MASKED_EXPORT_TICKET,
    PATH_READ_MASKED_PREFIX,
)
from qiita_common.auth_constants import MAX_NAME_LENGTH, Scope
from qiita_common.models import (
    AS_OF_SCOPE,
    EXPORT_ACCESSION_PATTERN,
    EXPORT_ENTITY_ID,
    MASKED_READ_EXPORT_COLUMNS,
    BiosampleExportEntityId,
    DecisionSetToken,
    DefinitionKind,
    DoGetTicketResponse,
    MaskedReadExportLeftOut,
    MaskedReadExportRoster,
    MaskedReadExportRosterSample,
    MaskedReadExportTicketRequest,
    SampleResolutionReason,
    SampleResolutionState,
    StudyExportEntityId,
)

from ..auth.guards import (
    COHORT_MIN_TIER,
    filter_biosamples_caller_can_read,
    filter_prep_samples_caller_can_read,
    filter_studies_caller_can_read,
    keep_readable_prep_samples,
    require_complete_profile,
    require_scope,
)
from ..auth.principal import HumanUser, Principal
from ..definition_resolver import cohort_refusal, resolve_exact, resolve_group
from ..deps import TxConnFactory, get_db_pool, get_flight_signing_key, get_snapshot_conn_factory
from ..error_responses import error_responses
from ..repositories import IncompleteMintError
from ..repositories.biosample import fetch_biosample_idxs_by_natural_key, fetch_biosamples_by_idxs
from ..repositories.block import (
    MASK_SAMPLE_COMPLETED,
    MASK_SAMPLE_INVALIDATED,
    MASK_SAMPLE_PENDING,
    fetch_mask_sample_state,
)
from ..repositories.exported_identifier import (
    MaskSampleNotCompleteError,
    fetch_live_mask_export_pair,
    mint_exported_mask_identifiers,
)
from ..repositories.exported_processing import mint_exported_mask_processing
from ..repositories.mask_definition import (
    MaskDefinitionDeprecated,
    MaskDefinitionNotFound,
    fetch_mask_definition_by_idx,
)
from ..repositories.sequenced_sample import fetch_named_prep_samples
from ..repositories.sequencing_run import fetch_sequencing_run_idxs_by_instrument_run_id
from ..repositories.study import fetch_study_idxs_by_natural_key
from ..route_class import DeclaredMethodsRoute
from ._helpers import (
    GATE_ROSTER_HARD_CAP,
    MSG_MASK_NOT_FOUND,
    load_groups_as_of,
    mask_exact_read,
    sign_read_masked_ticket,
)

_EXPORT_ACCESSION = re.compile(EXPORT_ACCESSION_PATTERN)

# Export tickets are minted at the data plane's maximum ticket lifetime. The data
# plane checks expiry only when a DoGet starts, never mid-stream, so this bounds
# mint -> stream start (sub-second, as the client mints each ticket just before its
# stream), not the download: a multi-hour stream of one prep_sample is unaffected.
_EXPORT_TICKET_TTL_SECONDS = 3600

read_masked_export_router = APIRouter(
    prefix=PATH_READ_MASKED_PREFIX, tags=["read-masked"], route_class=DeclaredMethodsRoute
)


async def _select_readable(
    conn: asyncpg.Connection,
    *,
    caller: HumanUser,
    study_idx: int | None = None,
    biosample_idxs: list[int] | None = None,
    sequencing_run_idx: int | None = None,
) -> list[asyncpg.Record]:
    """The prep_samples that the names select (`fetch_named_prep_samples`) and that
    the caller may read (`keep_readable_prep_samples`). Read whole, so the cap
    (`_require_within_cap`) counts only what the caller may read, and a refusal says
    nothing about the prep_samples they cannot."""
    rows = await fetch_named_prep_samples(
        conn,
        study_idx=study_idx,
        biosample_idxs=biosample_idxs,
        sequencing_run_idx=sequencing_run_idx,
    )
    return await keep_readable_prep_samples(conn, caller=caller, rows=rows)


def _require_within_cap(rows: list[asyncpg.Record]) -> None:
    """413 above GATE_ROSTER_HARD_CAP rather than a short list, as the client writes
    one file set from the whole roster. `rows` are already narrowed to what the
    caller may read."""
    if len(rows) > GATE_ROSTER_HARD_CAP:
        raise HTTPException(
            status_code=413,
            detail=(
                f"more than {GATE_ROSTER_HARD_CAP} prep_samples match; name fewer, by"
                " study, biosample or run"
            ),
        )


async def _mint_export_handles(
    pool: asyncpg.Pool,
    resolved: Mapping[int, int],
    *,
    caller: HumanUser,
    include_deprecated: bool,
) -> tuple[dict[int, str], dict[int, str]]:
    """Mint (idempotently) the `QP` of each mask in `resolved` (prep_sample_idx ->
    the mask it resolved to) and the `QM` of each prep_sample under its mask, after
    the roster's refusals, all in one transaction: a handle is minted only when the
    roster that hands it out is answered. A mask deprecated or deleted, or a
    prep_sample's masking withdrawn, since the roster's snapshot is a 409 to retry,
    with nothing minted. The detail names the mask only, never a prep_sample.
    Returns `(QP by mask_idx, QM by prep_sample_idx)`."""
    by_mask: dict[int, list[int]] = {}
    for prep_sample_idx, mask_idx in resolved.items():
        by_mask.setdefault(mask_idx, []).append(prep_sample_idx)
    processing_ids: dict[int, str] = {}
    export_ids: dict[int, str] = {}
    async with pool.acquire() as conn, conn.transaction():
        for mask_idx, prep_sample_idxs in sorted(by_mask.items()):
            try:
                processing = await mint_exported_mask_processing(
                    conn,
                    mask_idx=mask_idx,
                    created_by_idx=caller.principal_idx,
                    include_deprecated=include_deprecated,
                )
                rows = await mint_exported_mask_identifiers(
                    conn,
                    mask_idx=mask_idx,
                    prep_sample_idxs=prep_sample_idxs,
                    created_by_idx=caller.principal_idx,
                    include_deprecated=include_deprecated,
                )
            except (
                MaskDefinitionNotFound,
                MaskDefinitionDeprecated,
                MaskSampleNotCompleteError,
                IncompleteMintError,
            ) as exc:
                # Raised inside the transaction, so it rolls back every mask's mints
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"mask {mask_idx}, or a prep_sample's masking under it, changed"
                        " while the selection was read; retry"
                    ),
                ) from exc
            processing_ids[mask_idx] = processing["export_processing_id"]
            export_ids.update({r["prep_sample_idx"]: r["export_id"] for r in rows})
    return processing_ids, export_ids


@read_masked_export_router.get(
    PATH_READ_MASKED_EXPORT,
    response_model=MaskedReadExportRoster,
    responses=error_responses(404, 409, 413, 422),
)
async def get_masked_read_export_roster(
    pool: asyncpg.Pool = Depends(get_db_pool),
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.READ_MASKED_EXPORT)),
    mask_idx: int = Query(gt=0),
    study: StudyExportEntityId | None = Query(
        default=None, description="prep_samples linked to this study (its QS handle)."
    ),
    biosample: list[BiosampleExportEntityId] | None = Query(
        default=None, description="prep_samples of these biosamples (QB handles; repeatable)."
    ),
    instrument_run_id: str | None = Query(
        default=None,
        min_length=1,
        max_length=MAX_NAME_LENGTH,
        description="prep_samples on every pool of this sequencing run.",
    ),
    include_deprecated: bool = Query(
        default=False,
        description=(
            "Resolve each prep_sample to this deprecated mask alone, not its group;"
            " without it, a deprecated mask is a 409."
        ),
    ),
    as_of_event: DecisionSetToken | None = Query(
        default=None,
        description=(
            "Group the masks under this earlier decision set (a `decisions.decision_set`);"
            f" {AS_OF_SCOPE}."
        ),
    ),
) -> MaskedReadExportRoster:
    """The roster of a masked-read export: the prep_samples that the caller's public
    names select and that the caller may read, each resolved across `mask_idx`'s
    group (`definition_resolver`). A processed prep_sample whose biosample accession
    can name its files (`EXPORT_ACCESSION_PATTERN`) is named by its `QM` under the
    member it resolved to and that member's `QP`, both minted here, after every
    refusal. The others are left out with the reason, a processed one with no such
    accession as `not_processed`, `no_usable_accession`, and nothing is minted for
    them. The caller then
    mints a DoGet ticket per `QM` (`create_masked_read_export_ticket`).

    **A roster read publishes handles.** It mints a `QP` for each mask of the group
    that a prep_sample in `samples` resolves to, and the `QM`s under it, all or none
    (`_mint_export_handles`); they are live public handles like any other, so from
    then on that mask's settings can no longer be edited (`definition_settings`,
    published handles). Requires `read_masked:export`, as its ticket does
    (`Scope.READ_MASKED_EXPORT` says why).

    **Names.** At least one of `study`, `biosample` (repeatable) and
    `instrument_run_id`; several select the prep_samples that match all of them. A run
    has no public handle of its own, and its pools have none, so the sequencer's run id
    names every pool on it.

    **Reads at `Tier.VIEWER`**, through the read rule (data-model.md, "Who reads a
    study's data"): a grant or a public default admits the caller. A name that is
    unknown, or that the caller cannot read, is in `missing`, and the two are not
    told apart, so the roster answers no question about what exists: a study the
    caller cannot read, a biosample they have no read path to (as
    `GET /biosample/{idx}`). A run has no read rule of its own, so it is in `missing`
    when it selects no prep_sample that they may read; a retired or ENA-flagged
    prep_sample is never selected (`ACTIVE_POOL_SAMPLE`, in `fetch_named_prep_samples`),
    so a run holding only those is in `missing` for every caller. A biosample that
    they may read is not in `missing` even
    when none of its prep_samples is readable: like a biosample with no prep_sample,
    it selects nothing, and saying so reveals nothing they could not read. Inside a
    selection, a prep_sample is kept only when the caller may read it
    (`filter_prep_samples_caller_can_read`); the rest are narrowed out,
    without a handle minted for them, as a discovery read narrows.

    404 for an unknown mask. 409 when the mask is deprecated, unless
    `include_deprecated`, which resolves each prep_sample to that mask alone; and when
    a mint finds the mask or a prep_sample's masking changed since the snapshot. 413
    when more than GATE_ROSTER_HARD_CAP prep_samples that the caller may read are
    selected. 422 without a name.

    One read-only snapshot for the names, the access checks and the resolution, so
    they see one state of the gates, tickets and output-equivalence verdicts.
    """
    if study is None and not biosample and instrument_run_id is None:
        raise HTTPException(
            status_code=422, detail="name at least one of study, biosample, instrument_run_id"
        )
    biosample_names = list(dict.fromkeys(biosample or []))
    missing: list[str] = []
    async with snapshot() as conn:
        groups = await load_groups_as_of(conn, as_of_event)
        if (DefinitionKind.MASK, mask_idx) not in groups.definitions:
            raise HTTPException(status_code=404, detail=MSG_MASK_NOT_FOUND)
        mask = await fetch_mask_definition_by_idx(conn, mask_idx)
        exact = mask_exact_read(mask, include_deprecated=include_deprecated)

        study_idx = None
        if study is not None:
            study_idxs = await fetch_study_idxs_by_natural_key(
                conn, values=[study], key=EXPORT_ENTITY_ID
            )
            study_idx = study_idxs.get(study)
            if study_idx is None or not await filter_studies_caller_can_read(
                conn, caller=caller, study_idxs=[study_idx], min_tier=COHORT_MIN_TIER
            ):
                missing.append(study)
        biosample_idxs = None
        if biosample_names:
            # Retired biosamples resolve to nothing, so they are missing too
            idx_by_name = await fetch_biosample_idxs_by_natural_key(
                conn, key=EXPORT_ENTITY_ID, values=biosample_names
            )
            rows = await fetch_biosamples_by_idxs(conn, list(idx_by_name.values()))
            access = await filter_biosamples_caller_can_read(
                conn,
                caller=caller,
                owner_by_biosample_idx={idx: row["owner_idx"] for idx, row in rows.items()},
            )
            idx_by_name = {name: idx for name, idx in idx_by_name.items() if idx in access.readable}
            missing.extend(n for n in biosample_names if n not in idx_by_name)
            biosample_idxs = sorted(idx_by_name.values())
        run_idx = None
        readable_on_run: list[asyncpg.Record] = []
        if instrument_run_id is not None:
            run_idxs = await fetch_sequencing_run_idxs_by_instrument_run_id(
                conn, values=[instrument_run_id]
            )
            run_idx = run_idxs.get(instrument_run_id)
            if run_idx is not None:
                readable_on_run = await _select_readable(
                    conn, caller=caller, sequencing_run_idx=run_idx
                )
            if not readable_on_run:
                missing.append(instrument_run_id)

        selected: list[asyncpg.Record] = []
        if not missing and study_idx is None and biosample_idxs is None:
            # The run is the only name, so its probe read the whole selection
            selected = readable_on_run
        elif not missing:
            selected = await _select_readable(
                conn,
                caller=caller,
                study_idx=study_idx,
                biosample_idxs=biosample_idxs,
                sequencing_run_idx=run_idx,
            )
        _require_within_cap(selected)
        resolution = await (resolve_exact if exact else resolve_group)(
            conn,
            kind=DefinitionKind.MASK,
            definition_idx=mask_idx,
            prep_sample_idxs=[r["prep_sample_idx"] for r in selected],
            groups=groups,
        )

    nameable = {
        r["prep_sample_idx"]
        for r in selected
        if r["biosample_accession"] is not None
        and _EXPORT_ACCESSION.fullmatch(r["biosample_accession"])
    }
    resolved = {
        ps: r.definition_idx
        for ps, r in resolution.samples.items()
        if r.state is SampleResolutionState.PROCESSED and ps in nameable
    }
    processing_ids, export_ids = await _mint_export_handles(
        pool, resolved, caller=caller, include_deprecated=exact
    )
    samples: list[MaskedReadExportRosterSample] = []
    left_out: list[MaskedReadExportLeftOut] = []
    for r in selected:
        ps = r["prep_sample_idx"]
        if ps in resolved:
            samples.append(
                MaskedReadExportRosterSample.model_validate(
                    {
                        **dict(r),
                        "export_id": export_ids[ps],
                        "export_processing_id": processing_ids[resolved[ps]],
                    }
                )
            )
        else:
            outcome = resolution.samples[ps]
            state, reason = outcome.state, outcome.reason
            if state is SampleResolutionState.PROCESSED:
                # Left out of `resolved` for its accession
                state = SampleResolutionState.NOT_PROCESSED
                reason = SampleResolutionReason.NO_USABLE_ACCESSION
            left_out.append(
                MaskedReadExportLeftOut.model_validate(
                    {**dict(r), "state": state, "reason": reason}
                )
            )
    return MaskedReadExportRoster(
        mask_idx=mask_idx,
        group=list(resolution.group),
        samples=samples,
        left_out=left_out,
        missing=missing,
        deprecated=exact,
        deprecation_reason=mask["deprecation_reason"] if exact else None,
        decisions=resolution.decisions,
    )


def _not_completed_reason(export_id: str, mask_idx: int, mask_state: str | None) -> str:
    """The 409 text for a `QM` whose `mask_sample` gate is not `completed`, one
    sentence per state the gate can hold; an unknown state is a defect, not a
    refusal."""
    if mask_state is None:
        return (
            f"{export_id} has no masked reads under mask {mask_idx}: its prep_sample has"
            " not been masked under it."
        )
    if mask_state == MASK_SAMPLE_PENDING:
        return (
            f"{export_id}'s masking under mask {mask_idx} has not finished; export it"
            " again once it has."
        )
    if mask_state == MASK_SAMPLE_INVALIDATED:
        return (
            f"{export_id}'s masking under mask {mask_idx} was withdrawn as untrustworthy,"
            " so its reads are not exported under that mask."
        )
    raise RuntimeError(f"mask_sample state {mask_state!r} has no export refusal")


@read_masked_export_router.post(
    PATH_READ_MASKED_EXPORT_TICKET, status_code=201, responses=error_responses(404, 409, 422)
)
async def create_masked_read_export_ticket(
    body: MaskedReadExportTicketRequest,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    signing_key: bytes = Depends(get_flight_signing_key),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.READ_MASKED_EXPORT)),
) -> DoGetTicketResponse:
    """Sign a DoGet ticket on `read_masked` for the processed prep_sample that a
    mask-kind `QM` names: one `(prep_sample_idx, mask_idx)` pair. The export client
    mints one per prep_sample, just before streaming it.

    **Access first, and a refusal of access is a 404.** A `QM` that names no pair the
    roster would select (`fetch_live_mask_export_pair`: unknown, retired, of another
    kind, or naming a retired or ENA-flagged prep_sample), and one naming a
    prep_sample the caller may not read at `Tier.VIEWER`
    (`filter_prep_samples_caller_can_read`), get the same answer, so the route tells
    nobody whether a `QM` exists, or whether a prep_sample they cannot read is masked
    or complete.

    Then: a deprecated mask is 409 unless `include_deprecated` (`deprecated_read`),
    and with it the prep_sample must resolve to the mask exactly. The `mask_sample`
    gate must be `completed` (contract: `fetch_mask_sample_state`), else 409: a pull
    would be absent, partial or unfit. The prep_sample must resolve to this mask in
    its group (`definition_resolver`), else 409 with the refusal code and the
    resolution, which names no prep_sample or work ticket. Signed by
    `sign_read_masked_ticket`, at `_EXPORT_TICKET_TTL_SECONDS`, narrowed to
    `MASKED_READ_EXPORT_COLUMNS`.
    """
    not_found = HTTPException(status_code=404, detail=f"{body.export_id} not found")
    async with snapshot() as conn:
        pair = await fetch_live_mask_export_pair(conn, body.export_id)
        if pair is None:
            raise not_found
        prep_sample_idx, mask_idx = pair
        access = await filter_prep_samples_caller_can_read(
            conn, caller=caller, prep_sample_idxs=[prep_sample_idx], min_tier=COHORT_MIN_TIER
        )
        if not access.readable:
            raise not_found
        mask = await fetch_mask_definition_by_idx(conn, mask_idx)
        exact = mask_exact_read(mask, include_deprecated=body.include_deprecated)
        mask_state = await fetch_mask_sample_state(
            conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx
        )
        if mask_state != MASK_SAMPLE_COMPLETED:
            raise HTTPException(
                status_code=409,
                detail={
                    "reason": _not_completed_reason(body.export_id, mask_idx, mask_state),
                    "export_id": body.export_id,
                    "mask_idx": mask_idx,
                    "mask_state": mask_state,
                },
            )
        resolution = await (resolve_exact if exact else resolve_group)(
            conn,
            kind=DefinitionKind.MASK,
            definition_idx=mask_idx,
            prep_sample_idxs=[prep_sample_idx],
            groups=await load_groups_as_of(conn, body.as_of_event),
        )
    resolved = resolution.samples[prep_sample_idx]
    refusal = cohort_refusal(resolved, mask_idx)
    if refusal is not None:
        raise HTTPException(
            status_code=409,
            detail={
                "detail": (
                    f"{body.export_id} does not resolve to mask {mask_idx}:"
                    f" {resolved.state.value}"
                    + (f" ({resolved.reason.value})" if resolved.reason else "")
                ),
                "reason": refusal.value,
                "export_id": body.export_id,
                "mask_idx": mask_idx,
                "resolution": resolved.public().model_dump(mode="json"),
            },
        )
    return sign_read_masked_ticket(
        prep_sample_idx=prep_sample_idx,
        mask_idx=mask_idx,
        signing_key=signing_key,
        columns=list(MASKED_READ_EXPORT_COLUMNS),
        ttl_seconds=_EXPORT_TICKET_TTL_SECONDS,
        decisions=resolution.decisions,
    )
