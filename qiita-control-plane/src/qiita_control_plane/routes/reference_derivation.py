"""Deriving a host reference from another, minus the source's active host contig flags.

POST /reference/{source_idx}/derive (`reference:write`) creates the derived
reference in `pending`, its qiita.reference_derivation row and the snapshot of the
flags it excludes, in one transaction; the host-reference-derive workflow then fills
it in, starting from the `pending → loading` edge that `transition_reference_status`
admits only for a derived reference.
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
from qiita_common.models import ReferenceDerivation, ReferenceDeriveRequest

from ..auth.guards import require_complete_profile, require_scope
from ..auth.principal import HumanUser, Principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory
from ..error_responses import error_responses
from ..repositories.host_contig_flag import flag_model
from ..repositories.reference_derivation import (
    DerivationKeepsNothing,
    NoActiveHostContigFlag,
    ReferenceNameTaken,
    create_derived_reference,
    get_derivation,
    list_derivation_snapshot,
)
from ._helpers import lock_active_host_reference

router = APIRouter(prefix=PATH_REFERENCE_PREFIX, tags=["reference"])


async def _derivation(conn: asyncpg.Connection, reference_idx: int):
    """The derivation and its snapshot, read in the caller's transaction so a delete
    committing between the two reads cannot pair a derivation with no snapshot."""
    derivation = await get_derivation(conn, reference_idx)
    if derivation is None:
        return None
    excluded = await list_derivation_snapshot(conn, reference_idx)
    return ReferenceDerivation.model_validate(
        {
            **dict(derivation),
            "excluded": [flag_model(r) for r in excluded],
        }
    )


@router.post(PATH_REFERENCE_DERIVE, status_code=201, responses=error_responses(404, 409))
async def derive_reference(
    reference_idx: Annotated[int, Field(gt=0)],
    body: ReferenceDeriveRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceDerivation:
    """Create a host reference derived from active host reference `reference_idx`,
    excluding its active flags. Refuses a source with no active flag, or one whose
    every member is flagged."""
    try:
        async with pool.acquire() as conn, conn.transaction():
            await lock_active_host_reference(conn, reference_idx, action="be derived from")
            derived_idx = await create_derived_reference(
                conn,
                source_reference_idx=reference_idx,
                name=body.name,
                version=body.version,
                created_by_idx=user.principal_idx,
            )
            derivation = await _derivation(conn, derived_idx)
    except (ReferenceNameTaken, NoActiveHostContigFlag, DerivationKeepsNothing) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return derivation


@router.get(PATH_REFERENCE_DERIVATION, responses=error_responses(404))
async def get_reference_derivation(
    reference_idx: Annotated[int, Field(gt=0)],
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> ReferenceDerivation:
    """Where `reference_idx` was derived from and the flags it excluded. 404s a
    reference that was not derived, as well as an unknown one."""
    async with snapshot() as conn:
        derivation = await _derivation(conn, reference_idx)
    if derivation is None:
        raise HTTPException(status_code=404, detail=f"reference {reference_idx} has no derivation")
    return derivation
