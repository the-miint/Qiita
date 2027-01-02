"""Deriving a reference from another.

POST /reference/{source_idx}/derive (`reference:write`) creates a host reference
derived from an active host reference, minus its active host contig flags; POST
/reference/{source_idx}/derive-genome-subset (`reference:write`) creates one holding
only the named genomes of an active reference that is not a host reference. Each
creates the derived reference in `pending`, its qiita.reference_derivation row and its
snapshot (the flags it excludes, or the genomes it keeps) in one transaction; a workflow
then fills it in (host-reference-derive, reference-genome-subset-derive), starting from
the `pending → loading` edge that `transition_reference_status` admits only for a
derived reference.
GET /reference/{idx}/derivation (`reference:read`) reads where a reference came from
and what its snapshot holds.
"""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from pydantic import Field
from qiita_common.api_paths import (
    PATH_REFERENCE_DERIVATION,
    PATH_REFERENCE_DERIVE,
    PATH_REFERENCE_DERIVE_GENOME_SUBSET,
    PATH_REFERENCE_PREFIX,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import (
    GENOME_SUBSET,
    ReferenceDerivation,
    ReferenceDeriveRequest,
    ReferenceGenomeSubsetDeriveRequest,
    ReferenceStatus,
)

from ..auth.guards import require_complete_profile, require_scope
from ..auth.principal import HumanUser, Principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory
from ..error_responses import error_responses
from ..repositories.host_contig_flag import flag_model
from ..repositories.reference_derivation import (
    DerivationKeepsNothing,
    NoActiveHostContigFlag,
    ReferenceNameTaken,
    SubsetKeepsEverything,
    UnknownGenomes,
    count_derivation_genomes,
    create_derived_reference,
    create_genome_subset_derived_reference,
    get_derivation,
    list_derivation_snapshot,
)
from ..repositories.reference_handle import reference_label
from ..route_class import DeclaredMethodsRoute
from ._helpers import REFERENCE_NOT_FOUND_DETAIL, lock_active_host_reference, share_reference_row

router = APIRouter(
    prefix=PATH_REFERENCE_PREFIX, tags=["reference"], route_class=DeclaredMethodsRoute
)


async def _derivation(conn: asyncpg.Connection, reference_idx: int):
    """The derivation and its snapshot, read in the caller's transaction so a delete
    committing between the two reads cannot pair a derivation with no snapshot."""
    derivation = await get_derivation(conn, reference_idx)
    if derivation is None:
        return None
    if derivation["method"] == GENOME_SUBSET:
        return ReferenceDerivation.model_validate(
            {
                **dict(derivation),
                "excluded": [],
                "kept_genome_count": await count_derivation_genomes(conn, reference_idx),
            }
        )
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


@router.post(
    PATH_REFERENCE_DERIVE_GENOME_SUBSET, status_code=201, responses=error_responses(404, 409, 422)
)
async def derive_genome_subset_reference(
    reference_idx: Annotated[int, Field(gt=0)],
    body: ReferenceGenomeSubsetDeriveRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_WRITE)),
) -> ReferenceDerivation:
    """Create a reference derived from active reference `reference_idx` that holds only
    the genomes the body names. Refuses (404) an unknown source, (422) a host reference,
    whose derivation is `/derive`, (409) a source that is not active, (422), listing
    them, names that are not genomes the source holds whole, and (422) genomes that hold
    every member of the source."""
    try:
        async with pool.acquire() as conn, conn.transaction():
            ref = await share_reference_row(conn, reference_idx, "is_host, status")
            if ref is None:
                raise HTTPException(status_code=404, detail=REFERENCE_NOT_FOUND_DETAIL)
            if ref["is_host"]:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        f"reference {reference_idx} is a host reference; a host reference"
                        " is derived by excluding contigs (POST .../derive)"
                    ),
                )
            if ref["status"] != ReferenceStatus.ACTIVE:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"reference {reference_idx} is {ref['status']!r}; only an active"
                        " reference can be derived from"
                    ),
                )
            derived_idx = await create_genome_subset_derived_reference(
                conn,
                source_reference_idx=reference_idx,
                name=body.name,
                version=body.version,
                genome_source=body.genome_source,
                genome_source_ids=body.genome_source_ids,
                created_by_idx=user.principal_idx,
            )
            derivation = await _derivation(conn, derived_idx)
    except ReferenceNameTaken as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (UnknownGenomes, SubsetKeepsEverything) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return derivation


@router.get(PATH_REFERENCE_DERIVATION, responses=error_responses(404))
async def get_reference_derivation(
    reference_idx: Annotated[int, Field(gt=0)],
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
) -> ReferenceDerivation:
    """Where `reference_idx` was derived from and what its snapshot holds. 404s a
    reference that was not derived, as well as an unknown one."""
    async with snapshot() as conn:
        derivation = await _derivation(conn, reference_idx)
        if derivation is None:
            raise HTTPException(
                status_code=404,
                detail=f"reference {await reference_label(conn, reference_idx)} has no derivation",
            )
    return derivation
