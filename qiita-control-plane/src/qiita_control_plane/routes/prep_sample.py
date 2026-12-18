"""Prep-sample routes.

A prep_sample row itself is created by the sequenced-sample composer
(its only subtype today), never by a POST here.
"""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from pydantic import Field
from qiita_common.api_paths import (
    PATH_PREP_SAMPLE_BULK_LINK_BY_STUDY,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT,
    PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    PATH_PREP_SAMPLE_PREFIX,
    PATH_PREP_SAMPLE_RETIRED,
    PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX,
    PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
    PATH_PREP_SAMPLE_STUDY_LIST,
    PATH_STUDY_PREFIX,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    PrepSampleBulkLinkRequest,
    PrepSampleBulkLinkResponse,
    PrepSampleGlobalFieldResponse,
    PrepSampleRetiredUpdate,
    PrepSampleStudyFieldCreateRequest,
    PrepSampleStudyFieldResponse,
    RequestItemProblem,
    SampleStudyFieldPatchRequest,
    StudyListResponse,
    TerminologyTermResponse,
    Tier,
)

from ..auth.guards import (
    METADATA_BYPASS_ROLE,
    caller_metadata_tiers,
    filter_studies_caller_can_read,
    require_complete_profile,
    require_human,
    require_role_at_least,
    require_scope,
    require_study_access,
    require_study_exists,
    resource_not_found_detail,
    resource_retired_detail,
)
from ..auth.principal import HumanUser, Principal, get_current_principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory, get_tx_conn_factory
from ..error_responses import error_responses, unprocessable_or
from ..repositories import fetch_entity_exists
from ..repositories._sample_helpers import (
    SampleEntityKind,
    fetch_active_studies_for_entity,
    fetch_entity_to_study_links_by_entity_idxs,
    fetch_global_fields,
    fetch_study_fields_for_study,
    insert_entity_to_study,
)
from ..repositories.biosample import fetch_biosample_handles
from ..repositories.prep_sample import (
    fetch_active_study_idxs_by_prep_sample_idx,
    fetch_prep_samples_for_study_link,
    set_prep_sample_retired,
)
from ..repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from ._helpers import (
    GLOBAL_FIELD_TERMS_RESPONSES,
    SAMPLE_STUDIES_HARD_CAP,
    build_study_list_response,
    create_and_map_study_field,
    detail_for_retired_link,
    etag_for_updated_at,
    map_global_field_row,
    map_study_field_row,
    patch_and_map_study_field,
    raise_all_or_nothing_failure,
    read_and_map_study_field,
    read_global_field_terms,
)

router = APIRouter(prefix=PATH_PREP_SAMPLE_PREFIX, tags=["prep-sample"])
study_scoped_router = APIRouter(prefix=PATH_STUDY_PREFIX, tags=["prep-sample"])
global_field_router = APIRouter(prefix=PATH_PREP_SAMPLE_GLOBAL_FIELD_PREFIX, tags=["prep-sample"])


@router.get(PATH_PREP_SAMPLE_STUDY_LIST, responses=error_responses(404))
async def list_studies_for_prep_sample(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _role: Principal = Depends(require_role_at_least(METADATA_BYPASS_ROLE)),
) -> StudyListResponse:
    """List the studies this prep_sample is actively linked to, ascending by
    study_idx, each with its export_entity_id, title, BioProject and ENA study
    accessions, and record_view.

    Caller must be a HumanUser with Scope.PREP_SAMPLE_READ and system_role at
    least METADATA_BYPASS_ROLE; 404 on a missing prep_sample. Retired
    prep_sample_to_study links are excluded. The accessions let an
    ENA-submission caller read the BioProject accession (the experiment
    study_ref) without a per-study GET. The `truncated` flag indicates the
    underlying set exceeded the hard cap.
    """
    # One snapshot, so the existence check and the study rows agree.
    async with snapshot() as conn:
        if not await fetch_entity_exists(conn, "prep_sample", prep_sample_idx):
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail(SampleEntityKind.PREP_SAMPLE, prep_sample_idx),
            )
        # Over-fetch by one so the cap can tell a full page from a cut one.
        rows = await fetch_active_studies_for_entity(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            entity_idx=prep_sample_idx,
            limit=SAMPLE_STUDIES_HARD_CAP + 1,
        )
    # The role gate admits only callers who read every study in full.
    return build_study_list_response(rows, caller_system_role=user.system_role, record_views=None)


@router.patch(PATH_PREP_SAMPLE_RETIRED, status_code=204, responses=error_responses(404, 409))
async def set_prep_sample_retired_route(
    prep_sample_idx: Annotated[int, Field(gt=0)],
    body: PrepSampleRetiredUpdate,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    actor: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
) -> None:
    """Operator disposition of a prep_sample: set or clear `retired`.

    Reversible (unlike the terminal principal retire) — a misclassified empty
    well must be recoverable, so `retired=false` un-retires. Retiring drops the
    sample out of a pool's completion rollup (the rollup already excludes retired
    rows); un-retiring returns it. Idempotent: re-issuing the same state is a
    no-op success.

    Caller must be a HumanUser with Scope.PREP_SAMPLE_WRITE and system_role at
    least wet_lab_admin — the write counterpart of the prep_sample read gate.
    404 if no such prep_sample. A 409 surfaces if the prep_sample is frozen by a
    publication lock (a published sample cannot be retired without unpublishing).
    """
    async with tx() as conn:
        try:
            exists = await set_prep_sample_retired(
                conn,
                prep_sample_idx=prep_sample_idx,
                retired=body.retired,
                retired_by_idx=actor.principal_idx,
                reason=body.reason,
            )
        except asyncpg.RaiseError as exc:
            # Publication-lock trigger (or another P0001 guard) rejected the
            # UPDATE — a published prep_sample is frozen against shape changes.
            # Return a stable message rather than the raw trigger text.
            raise HTTPException(
                status_code=409,
                detail=f"prep_sample {prep_sample_idx} is published and cannot be modified",
            ) from exc
        if not exists:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail(SampleEntityKind.PREP_SAMPLE, prep_sample_idx),
            )


# same-pattern-ok: FastAPI registers each route explicitly, so the decorator,
# path constant, scope, tier, spec, and model pair are the per-entity
# declaration; the shared body lives in create_and_map_study_field.
@study_scoped_router.post(
    PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY, status_code=201, responses=error_responses(409, 503)
)
async def create_prep_sample_field(
    study_idx: Annotated[int, Field(gt=0)],
    body: PrepSampleStudyFieldCreateRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> PrepSampleStudyFieldResponse:
    """Create a study-local prep_sample field definition (no metadata value).

    The caller must be a HumanUser with profile_complete=True, hold the
    prep_sample:write scope, and have `Tier.MEMBER` access (or higher) to the
    path's study — study owner, a MEMBER or ADMIN study_access row, or
    wet_lab_admin / system_admin (role bypass). `require_study_exists` composes
    alongside `require_study_access` so role-bypass callers still get 404 on a
    non-existent study_idx. A field of that name already on the study is a 409;
    the response body is the created field. Setting tier_override, or creating
    a field whose tier is above the caller's, is a 403
    (create_and_map_study_field).

    prep_sample_global_field_idx discriminates two mutually-exclusive modes.
    Purely-local (omitted): data_type is required, plus optional required /
    terminology_idx / tier_override / unique_in_study. Globally-linked (set):
    only display_name (+ optional description), every other attribute omitted;
    data_type / required / terminology_idx come back on the response resolved
    to the global field's values.

    unique_in_study makes the study's values through this field distinct and
    forbids a missing-value marker among them; the shapes that may carry it,
    and why, are stated by unique_in_study_rejection_reason. Anything it
    refuses is a 422.

    The response carries an `ETag` header derived from the new row's
    `updated_at`, so a caller that mints a field holds the value an edit's
    `If-Match` needs without a second round trip.
    """
    async with tx() as conn:
        created = await create_and_map_study_field(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            body=body,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
            response_model=PrepSampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(created.updated_at)
    return created


# same-pattern-ok: cross-entity twin of list_biosample_fields_in_study.
# The decorator, path constant, scope, tier, spec, and response model are
# the whole per-entity declaration, over a mapper that's already generic.
@study_scoped_router.get(PATH_PREP_SAMPLE_STUDY_FIELD_BY_STUDY)
async def list_prep_sample_fields_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> list[PrepSampleStudyFieldResponse]:
    """List the prep_sample field definitions on the path's study, by display_name.

    Caller must be a HumanUser holding Scope.PREP_SAMPLE_READ whom the study
    admits at viewer (wet_lab_admin and system_admin bypass tier).
    require_study_exists composes alongside require_study_access so an
    admin-bypass caller still gets 404 on a non-existent study rather than an
    empty list. Viewer tier suffices because this returns field definitions
    and no metadata values. Returns both globally-linked and purely-local fields;
    a linked field's data_type, required, and terminology_idx arrive resolved
    from its global field.
    """
    rows = await fetch_study_fields_for_study(
        pool, spec=PREP_SAMPLE_METADATA_SPEC, study_idx=study_idx
    )
    fields = [
        map_study_field_row(
            row, spec=PREP_SAMPLE_METADATA_SPEC, response_model=PrepSampleStudyFieldResponse
        )
        for row in rows
    ]
    return fields


# same-pattern-ok: cross-entity twin of get_biosample_field. The decorator,
# path constant, scope, tier, spec, and response model are the whole per-entity
# declaration, over a shared reader that carries the contract.
@study_scoped_router.get(PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX)
async def get_prep_sample_field(
    study_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    response: Response,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> PrepSampleStudyFieldResponse:
    """Return one study-local prep_sample field definition.

    Same access bar as the list route on this study: viewer tier suffices
    because this returns a field definition and no metadata value. A field
    absent, or belonging to another study, is a 404 either way.

    The response carries an `ETag` header derived from the row's `updated_at`,
    which is the value an edit's `If-Match` must carry; it is a quoted ISO 8601
    timestamp and is opaque by contract.
    """
    async with pool.acquire() as conn:
        field, updated_at = await read_and_map_study_field(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            study_field_idx=study_field_idx,
            response_model=PrepSampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(updated_at)
    return field


# same-pattern-ok: cross-entity twin of list_biosample_global_fields, and the
# study-free sibling of list_prep_sample_fields_in_study; same reason as that one —
# the gate and the spec/model pair are the declaration, over an already-generic read.
@global_field_router.get(PATH_PREP_SAMPLE_GLOBAL_FIELD_ROOT)
async def list_prep_sample_global_fields(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> list[PrepSampleGlobalFieldResponse]:
    """List the global prep_sample field registry, by internal_name.

    Caller must be a HumanUser holding Scope.PREP_SAMPLE_READ. The registry is
    global: a caller with no study grants at all still gets the full list, and
    only read scope is needed because a global field is a definition,
    carrying no metadata value and no study's data.
    """
    rows = await fetch_global_fields(pool, spec=PREP_SAMPLE_METADATA_SPEC)
    fields = [
        map_global_field_row(row, response_model=PrepSampleGlobalFieldResponse) for row in rows
    ]
    return fields


# same-pattern-ok: cross-entity twin of list_biosample_global_field_terms; the
# spec is the declaration, over the shared read_global_field_terms.
@global_field_router.get(PATH_PREP_SAMPLE_GLOBAL_FIELD_TERM, responses=GLOBAL_FIELD_TERMS_RESPONSES)
async def list_prep_sample_global_field_terms(
    internal_name: str,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    _principal: Principal = Depends(get_current_principal),
) -> list[TerminologyTermResponse]:
    """List the terms a global prep_sample field accepts.

    Anonymous-OK: terms are vocabulary, not study data.
    """
    return await read_global_field_terms(
        snapshot, spec=PREP_SAMPLE_METADATA_SPEC, internal_name=internal_name
    )


# same-pattern-ok: cross-entity twin of patch_biosample_field. The decorator, path
# constant, scope, spec, and response model are the whole per-entity
# declaration, over a shared helper that carries the contract.
@study_scoped_router.patch(
    PATH_PREP_SAMPLE_STUDY_FIELD_BY_IDX, responses=error_responses(409, 412, 428, 503)
)
async def patch_prep_sample_field(
    study_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    body: SampleStudyFieldPatchRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> PrepSampleStudyFieldResponse:
    """Edit a study-local prep_sample field definition.

    Same access bar as the create route on this study. If-Match is required;
    patch_and_map_study_field carries the rest of the contract, including which
    attributes only an admin on the study may change, which attributes a
    globally-linked field refuses, and what happens when a field's existing
    values cannot satisfy a uniqueness policy being switched on.

    The response carries an `ETag` header derived from the new row's
    `updated_at`, matching the create and read endpoints' contract.
    """
    async with tx() as conn:
        updated = await patch_and_map_study_field(
            conn,
            spec=PREP_SAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            study_field_idx=study_field_idx,
            body=body,
            if_match=if_match,
            tiers=await caller_metadata_tiers(conn, user),
            response_model=PrepSampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(updated.updated_at)
    return updated


# The one answer, below the bypass role, for a named prep_sample the caller may not
# link, whether it is missing, unlinked, or linked to a study they do not
# administer: telling those apart would tell any study admin which prep_sample idxs
# exist and where.
_NOT_SHAREABLE_DETAIL = "prep_sample {idx} does not exist, or you may not link it"


def _biosample_handle_suffix(handle: tuple[str | None, str | None] | None) -> str:
    """` (biosample QB<n>, biosample_accession <acc>)` for a prep_sample's
    biosample, as `fetch_biosample_handles` gives its accession and
    `export_entity_id`; each part only when it is set, and "" when neither is."""
    accession, export_entity_id = handle if handle is not None else (None, None)
    parts = []
    if export_entity_id is not None:
        parts.append(f"biosample {export_entity_id}")
    if accession is not None:
        parts.append(f"biosample_accession {accession}")
    suffix = f" ({', '.join(parts)})" if parts else ""
    return suffix


_POOL_NOT_SHAREABLE_DETAIL = (
    "sequenced_pool {idx} holds non-retired prep_samples you may not link: each is"
    " linked to a study you are not admin on, or to no study. Name the prep_samples to"
    " link instead, or ask a wet_lab_admin to link the pool"
)


@study_scoped_router.post(
    PATH_PREP_SAMPLE_BULK_LINK_BY_STUDY,
    status_code=201,
    responses=error_responses(403, 404)
    | {422: unprocessable_or("prep_samples could not be linked; detail is an AllOrNothingFailure")},
)
async def link_prep_samples_bulk(
    study_idx: Annotated[int, Field(gt=0)],
    body: PrepSampleBulkLinkRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> PrepSampleBulkLinkResponse:
    """Link existing prep_samples into the path's study, all or nothing.

    **Who may link.** A link opens the prep_sample, and everything processed from
    it, to every reader of the study (`filter_prep_samples_caller_can_read`). So a
    caller may link only a prep_sample they could already share: `admin` on the
    path's study and on every study the prep_sample is linked to. A prep_sample with
    no active link has no study whose admin could share it. wet_lab_admin and above
    may link any prep_sample.

    `prep_sample_idx` names each prep_sample. One the caller may not link gets the
    same 422 message whether it exists or not, so the route tells nobody which idxs
    exist or where they are linked. A shareable one that is retired, or whose
    biosample has no active link to the study (link it first with `biosample
    bulk-link`), is a 422 too; every problem is listed and nothing is linked. A
    refusal of a prep_sample the caller may link names its biosample's
    `export_entity_id`, and its accession when it has one.

    `sequenced_pool_idx` takes the pool's non-retired prep_samples whose biosample
    is linked to the study, and lists the rest under `not_in_study`. If the caller
    may not link every non-retired prep_sample on the pool, the request is a 403
    that says so without naming or counting them, and nothing is linked: every
    non-retired prep_sample on the pool is linked or listed, and a study admin
    learns no more than that such prep_samples exist. 404 on an unknown pool.

    Either way, a prep_sample whose biosample is in the study and whose link to the
    study is retired is a 422. 201 when
    any link was created; 200 when every prep_sample was already linked.
    """
    async with tx() as conn:
        if body.sequenced_pool_idx is not None and not await fetch_entity_exists(
            conn, "sequenced_pool", body.sequenced_pool_idx
        ):
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("sequenced_pool", body.sequenced_pool_idx),
            )
        candidates = await fetch_prep_samples_for_study_link(
            conn,
            study_idx=study_idx,
            prep_sample_idxs=body.prep_sample_idx,
            sequenced_pool_idx=body.sequenced_pool_idx,
        )

        # Keep the prep_samples the caller may share
        links = await fetch_active_study_idxs_by_prep_sample_idx(
            conn, [c.prep_sample_idx for c in candidates]
        )
        bypasses = user.has_role_at_least(METADATA_BYPASS_ROLE)
        if bypasses:
            shareable = {c.prep_sample_idx: c for c in candidates}
        else:
            admin_studies = await filter_studies_caller_can_read(
                conn,
                caller=user,
                study_idxs={s for studies in links.values() for s in studies},
                min_tier=Tier.ADMIN,
                bypass_role=METADATA_BYPASS_ROLE,
            )
            shareable = {
                c.prep_sample_idx: c
                for c in candidates
                if c.prep_sample_idx in links and admin_studies.issuperset(links[c.prep_sample_idx])
            }

        if body.sequenced_pool_idx is not None and len(shareable) < len(candidates):
            raise HTTPException(
                status_code=403,
                detail=_POOL_NOT_SHAREABLE_DETAIL.format(idx=body.sequenced_pool_idx),
            )

        # Sort the selected prep_samples into those to link and those that cannot be
        problem_by_idx: dict[int, str] = {}
        not_in_study: list[int] = []
        to_link: list[int] = []
        if body.prep_sample_idx is not None:
            for prep_sample_idx in body.prep_sample_idx:
                candidate = shareable.get(prep_sample_idx)
                if candidate is None:
                    problem_by_idx[prep_sample_idx] = (
                        resource_not_found_detail(SampleEntityKind.PREP_SAMPLE, prep_sample_idx)
                        if bypasses
                        else _NOT_SHAREABLE_DETAIL.format(idx=prep_sample_idx)
                    )
                elif candidate.retired:
                    problem_by_idx[prep_sample_idx] = resource_retired_detail(
                        SampleEntityKind.PREP_SAMPLE, prep_sample_idx
                    )
                elif not candidate.biosample_linked:
                    problem_by_idx[prep_sample_idx] = (
                        f"prep_sample {prep_sample_idx}'s biosample is not linked to study"
                        f" {study_idx}; link the biosample first"
                    )
                else:
                    to_link.append(prep_sample_idx)
        else:
            for prep_sample_idx, candidate in sorted(shareable.items()):
                if candidate.biosample_linked:
                    to_link.append(prep_sample_idx)
                else:
                    not_in_study.append(prep_sample_idx)

        # Insert each link, unless the request is already refused; a pair already
        # linked is skipped
        linked: list[int] = []
        if not problem_by_idx:
            for prep_sample_idx in sorted(to_link):
                created_at = await insert_entity_to_study(
                    conn,
                    spec=PREP_SAMPLE_METADATA_SPEC,
                    entity_idx=prep_sample_idx,
                    study_idx=study_idx,
                    created_by_idx=user.principal_idx,
                    on_conflict="ignore",
                )
                if created_at is not None:
                    linked.append(prep_sample_idx)

        # Of those not linked just now, one whose existing link is retired is refused
        linked_set = set(linked)
        not_linked_now = sorted(i for i in to_link if i not in linked_set)
        existing_links = await fetch_entity_to_study_links_by_entity_idxs(
            conn, spec=PREP_SAMPLE_METADATA_SPEC, study_idx=study_idx, entity_idxs=not_linked_now
        )
        for prep_sample_idx in not_linked_now:
            existing_link = existing_links.get(prep_sample_idx)
            if existing_link is not None and existing_link["retired"]:
                problem_by_idx[prep_sample_idx] = detail_for_retired_link(
                    subject=f"prep_sample {prep_sample_idx}", study_idx=study_idx
                )

        if problem_by_idx:
            selected = body.prep_sample_idx if body.prep_sample_idx is not None else to_link
            # A prep_sample the caller may link is named by its biosample's handles
            # too; one they may not link is not, since that would say which
            # biosample stands behind an idx they cannot see
            linkable_problem_idxs = [i for i in problem_by_idx if i in shareable]
            handles = await fetch_biosample_handles(conn, linkable_problem_idxs)
            problems = [
                RequestItemProblem(
                    item_id=str(i),
                    message=problem_by_idx[i] + _biosample_handle_suffix(handles.get(i)),
                )
                for i in selected
                if i in problem_by_idx
            ]
            raise_all_or_nothing_failure(
                problems, item_count=len(selected), outcome="prep_samples could not be linked"
            )

    if not linked:
        response.status_code = 200
    link_response = PrepSampleBulkLinkResponse(
        linked=linked, already_linked=not_linked_now, not_in_study=not_in_study
    )
    return link_response
