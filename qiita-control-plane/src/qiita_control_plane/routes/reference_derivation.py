"""Deriving a host reference from another, minus the source's active host contig flags.

POST /reference/{source_idx}/derive (`reference:write`) creates the derived
reference in `pending`, its qiita.reference_derivation row and the snapshot of the
flags it excludes, in one transaction; the host-reference-derive workflow then fills
it in. The derivation row is what admits the derived reference's `pending → loading`
edge (`transition_reference_status`), so it must exist before that workflow runs.
GET /reference/{idx}/derivation (`reference:read`) reads where a reference came from
and what it excluded.
"""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from pydantic import Field
from qiita_common.api_paths import (
    PATH_REFERENCE_DERIVATION,
    PATH_REFERENCE_DERIVE,
    PATH_REFERENCE_PREFIX,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    HostContigFlag,
    ReferenceDerivation,
    ReferenceDeriveRequest,
    ReferenceStatus,
)

from ..auth.guards import require_complete_profile, require_scope
from ..auth.principal import HumanUser, Principal
from ..deps import get_db_pool
from ..repositories.reference_derivation import (
    NoActiveHostContigFlag,
    ReferenceNameTaken,
    create_derived_reference,
    get_derivation,
    list_derivation_snapshot,
)
from ._helpers import REFERENCE_NOT_FOUND_DETAIL

router = APIRouter(prefix=PATH_REFERENCE_PREFIX, tags=["reference"])


async def _derivation(db: asyncpg.Connection | asyncpg.Pool, reference_idx: int):
    derivation = await get_derivation(db, reference_idx)
    if derivation is None:
        return None
    excluded = await list_derivation_snapshot(db, reference_idx)
    return ReferenceDerivation(
        **dict(derivation),
        excluded=[HostContigFlag.model_validate(dict(r)) for r in excluded],
    )


@router.post(PATH_REFERENCE_DERIVE, status_code=201)
async def derive_reference(
    reference_idx: Annotated[int, Field(gt=0)],
    body: ReferenceDeriveRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceDerivation:
    """Create a host reference derived from active host reference `reference_idx`,
    excluding its active flags. Refuses a source with no active flag."""
    try:
        async with pool.acquire() as conn, conn.transaction():
            # FOR SHARE: the delete gate's FOR UPDATE waits, and a delete started
            # first makes this wait and then find no row.
            source = await conn.fetchrow(
                "SELECT is_host, status FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
                reference_idx,
            )
            if source is None:
                raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
            if not source["is_host"]:
                raise HTTPException(
                    status_code=422,
                    detail=f"reference {reference_idx} is not a host reference",
                )
            if source["status"] != ReferenceStatus.ACTIVE:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"reference {reference_idx} is {source['status']!r};"
                        " only an active host reference is derived from"
                    ),
                )
            derived_idx = await create_derived_reference(
                conn,
                source_reference_idx=reference_idx,
                name=body.name,
                version=body.version,
                created_by_idx=user.principal_idx,
            )
            derivation = await _derivation(conn, derived_idx)
    except (ReferenceNameTaken, NoActiveHostContigFlag) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return derivation


@router.get(PATH_REFERENCE_DERIVATION)
async def get_reference_derivation(
    reference_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> ReferenceDerivation:
    """Where `reference_idx` was derived from and the flags it excluded. 404s a
    reference that was not derived, as well as an unknown one."""
    derivation = await _derivation(pool, reference_idx)
    if derivation is None:
        raise HTTPException(status_code=404, detail=f"reference {reference_idx} has no derivation")
    return derivation
