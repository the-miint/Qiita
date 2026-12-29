"""Host contig flags: curate contigs of a host reference as not-host.

POST /reference/{idx}/host-contig-flag and POST .../host-contig-flag/unflag flag and
soft-unflag (`reference:exclusion:write`; `auth/scopes.py` says why that scope). A
flag names its contig by accession, feature_idx or its own sequence; only the last
can mask regions of the contig (`HostContigSequence` says why). GET lists them
(`reference:read`). What a flag does and does not change is stated on the
qiita.host_contig_flag migration.
"""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from pydantic import Field
from qiita_common.api_paths import (
    PATH_REFERENCE_HOST_CONTIG_FLAG,
    PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG,
    PATH_REFERENCE_PREFIX,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    HostContigFlag,
    HostContigFlagCreateRequest,
    HostContigFlagMutationResponse,
    HostContigTargets,
)

from ..auth.guards import require_complete_profile, require_scope
from ..auth.principal import HumanUser, Principal
from ..deps import get_db_pool
from ..error_responses import error_responses
from ..repositories.host_contig_flag import (
    AmbiguousAccession,
    MaskConflict,
    UnresolvedContig,
    flag_contigs,
    flag_model,
    flag_sequences,
    list_host_contig_flags,
    resolve_member_features,
    resolve_member_sequences,
    unflag_contigs,
)
from ..route_class import DeclaredMethodsRoute
from ._helpers import lock_active_host_reference, require_reference_exists

router = APIRouter(
    prefix=PATH_REFERENCE_PREFIX, tags=["reference"], route_class=DeclaredMethodsRoute
)

# Why an accession can be absent is on HostContigTargets; this is the
# curator-facing form every unresolved-accession 422 carries.
_COLLAPSED_ACCESSION_HINT = (
    "a header is absent when its contig is byte-identical to another and was kept"
    " under the other's lexicographically smaller header; name that member by its"
    " accession or by feature_idxs"
)


async def _resolve(
    conn: asyncpg.Connection,
    reference_idx: int,
    *,
    accessions: list[str] | None,
    feature_idxs: list[int] | None,
) -> list[int]:
    """Resolve targets to members, mapping resolution failures to HTTP errors."""
    try:
        return await resolve_member_features(
            conn, reference_idx, accessions=accessions, feature_idxs=feature_idxs
        )
    except UnresolvedContig as exc:
        detail = f"not members of reference {reference_idx}: {exc.missing}"
        if accessions is not None:
            detail = f"{detail}; {_COLLAPSED_ACCESSION_HINT}"
        raise HTTPException(status_code=422, detail=detail) from exc
    except AmbiguousAccession as exc:
        raise HTTPException(
            status_code=409,
            detail=(
                f"accessions held by more than one member of reference {reference_idx}:"
                f" {exc.accessions}; flag by feature_idxs instead"
            ),
        ) from exc


def _response(
    reference_idx: int, targets: list[int], changed: list[asyncpg.Record]
) -> HostContigFlagMutationResponse:
    changed_idxs = {r["feature_idx"] for r in changed}
    return HostContigFlagMutationResponse(
        reference_idx=reference_idx,
        changed=[flag_model(r) for r in changed],
        unchanged_feature_idxs=[i for i in targets if i not in changed_idxs],
    )


@router.post(PATH_REFERENCE_HOST_CONTIG_FLAG, status_code=201, responses=error_responses(404, 409))
async def flag_host_contig(
    reference_idx: Annotated[int, Field(gt=0)],
    body: HostContigFlagCreateRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_EXCLUSION_WRITE)),
) -> HostContigFlagMutationResponse:
    """Flag contigs of an active host reference as not-host. All-or-nothing: every
    target must resolve to exactly one member or nothing is flagged. A contig
    already actively flagged keeps its original flag and is reported unchanged,
    unless the request asks for other mask intervals (409)."""
    async with pool.acquire() as conn, conn.transaction():
        await lock_active_host_reference(conn, reference_idx, action="have contigs flagged")
        try:
            if body.sequences is not None:
                by_name = await _resolve_sequences(conn, reference_idx, body)
                targets = sorted(by_name.values())
                created = await flag_sequences(
                    conn,
                    reference_idx=reference_idx,
                    sequences=body.sequences,
                    feature_idxs=by_name,
                    reason=body.reason,
                    flagged_by_idx=user.principal_idx,
                )
            else:
                targets = await _resolve(
                    conn, reference_idx, accessions=body.accessions, feature_idxs=body.feature_idxs
                )
                created = await flag_contigs(
                    conn,
                    reference_idx=reference_idx,
                    feature_idxs=targets,
                    reason=body.reason,
                    flagged_by_idx=user.principal_idx,
                )
        except MaskConflict as exc:
            if body.sequences is not None:
                detail = (
                    f"already flagged on reference {reference_idx} with other mask"
                    " intervals, or with the same ones counted on the other strand"
                    f" (contigs: {exc.targets})"
                )
            else:
                detail = (
                    f"masked by their active flag on reference {reference_idx}"
                    f" (feature_idxs: {exc.targets}), so they cannot be flagged to be left out"
                )
            raise HTTPException(
                status_code=409,
                detail=f"{detail}; unflag them first to change how they are flagged",
            ) from exc
    return _response(reference_idx, targets, created)


async def _resolve_sequences(
    conn: asyncpg.Connection, reference_idx: int, body: HostContigFlagCreateRequest
) -> dict[str, int]:
    """`{contig_name: feature_idx}` for contigs named by their sequence; 422 naming
    every one no member of the reference holds."""
    try:
        return await resolve_member_sequences(conn, reference_idx, body.sequences)
    except UnresolvedContig as exc:
        raise HTTPException(
            status_code=422,
            detail=(
                f"no member of reference {reference_idx} has the sequence of: {exc.missing};"
                " check that the FASTA is the one the reference was loaded from"
            ),
        ) from exc


@router.post(PATH_REFERENCE_HOST_CONTIG_FLAG_UNFLAG, responses=error_responses(404, 409))
async def unflag_host_contig(
    reference_idx: Annotated[int, Field(gt=0)],
    body: HostContigTargets,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_EXCLUSION_WRITE)),
) -> HostContigFlagMutationResponse:
    """Soft-unflag contigs. All-or-nothing like the flag; a contig with no active
    flag is reported unchanged."""
    async with pool.acquire() as conn, conn.transaction():
        await lock_active_host_reference(conn, reference_idx, action="have contigs unflagged")
        targets = await _resolve(
            conn, reference_idx, accessions=body.accessions, feature_idxs=body.feature_idxs
        )
        unflagged = await unflag_contigs(
            conn,
            reference_idx=reference_idx,
            feature_idxs=targets,
            unflagged_by_idx=user.principal_idx,
        )
    return _response(reference_idx, targets, unflagged)


@router.get(PATH_REFERENCE_HOST_CONTIG_FLAG, responses=error_responses(404))
async def list_host_contig_flag(
    reference_idx: Annotated[int, Field(gt=0)],
    include_unflagged: bool = False,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> list[HostContigFlag]:
    """The reference's active flags, or its whole flag history with
    `include_unflagged`. 404s an unknown reference, so a typo is distinguishable
    from a reference with nothing flagged."""
    await require_reference_exists(pool, reference_idx)
    rows = await list_host_contig_flags(pool, reference_idx, include_unflagged=include_unflagged)
    return [flag_model(r) for r in rows]
