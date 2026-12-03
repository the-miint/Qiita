"""Host-filter profile catalog, and its repoint after a host-DB rebuild.

`qiita.host_filter_profile` says which host taxa we can deplete, and against which
reference build, on a given platform. The list is the menu. The pool roster says
what each prep_sample *would* get (`SequencedSampleListItem.host_filter`); this
says what is *available*, which is what makes an operator override well-defined:
you cannot sensibly force a prep_sample onto a host profile without first being
able to see which profiles exist.

Profiles are created out-of-band by the operator, because the reference idxs that
they name exist only on a live deploy. Repointing one is a route rather than a SQL
UPDATE so that it is checked and recorded: the new builds must be able to filter,
and the change lands in `qiita.host_filter_profile_change` with who and why.
"""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from pydantic import Field
from qiita_common.api_paths import (
    PATH_HOST_FILTER_PROFILE_BY_IDX,
    PATH_HOST_FILTER_PROFILE_CHANGE,
    PATH_HOST_FILTER_PROFILE_PREFIX,
    PATH_HOST_FILTER_PROFILE_ROOT,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    HostFilterProfile,
    HostFilterProfileChange,
    HostFilterProfileRepointRequest,
    HostFilterProfileRepointResponse,
    Platform,
)

from ..auth.guards import (
    require_complete_profile,
    require_host_filter_profile_exists,
    require_human,
    require_role_at_least,
    require_scope,
    resource_not_found_detail,
)
from ..auth.principal import HumanUser, Principal
from ..deps import TxConnFactory, get_db_pool, get_tx_conn_factory
from ..repositories.host_filter_profile import (
    list_host_filter_profile_changes,
    list_host_filter_profiles,
    lock_host_filter_profile,
    repoint_host_filter_profile,
)
from ..runner import _resolve_reference_index_path

router = APIRouter(prefix=PATH_HOST_FILTER_PROFILE_PREFIX, tags=["host-filter-profile"])


@router.get(PATH_HOST_FILTER_PROFILE_ROOT)
async def list_host_filter_profile(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    platform: Platform | None = None,
) -> list[HostFilterProfile]:
    """List host-filter profiles, optionally narrowed to one `platform`.

    The scope is `reference:read` rather than a new one: a profile names no
    biosample or prep_sample, only which reference builds deplete which host, so it is reference
    config. But `reference:read` is held by every human role and service account,
    so it discriminates nothing on its own — the effective gate is the
    wet_lab_admin role, which is deliberately STRICTER than the reference reads
    this route's rows point at (those are anonymous-OK). The asymmetry is
    intentional: which organism we deplete, for which study's biosamples, is closer
    to biosample policy than to reference metadata, and the audience that acts on it
    is the one that submits read masks. It is not the roster's gate, which pairs
    the same role with `prep_sample:read`.

    Unbounded by design, unlike the reference list: the table holds one row per
    (host, platform) pair, so it is inherently small — there is no pagination
    footgun to guard against here.
    """
    return await list_host_filter_profiles(pool, platform=platform)


async def _require_filterable(
    conn: asyncpg.Connection, reference_idx: int, index_type: str
) -> None:
    """Refuse a build that could not filter as a host: the reference must be a host
    reference, active, with that stage's whole-reference index built. The last two are
    the submit-time check, `_resolve_reference_index_path`, which the block planner
    also applies. Submit does not look at `is_host`, so this is what keeps a non-host
    reference (a spike-in minimap2 build, say) out of a profile."""
    # FOR SHARE conflicts with the reference delete gate's FOR UPDATE, so a delete
    # cannot run between this check and the profile write.
    is_host = await conn.fetchval(
        "SELECT is_host FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
        reference_idx,
    )
    if is_host is None:
        raise HTTPException(
            status_code=422, detail=resource_not_found_detail("reference", reference_idx)
        )
    if not is_host:
        raise HTTPException(
            status_code=422, detail=f"reference {reference_idx} is not a host reference"
        )
    try:
        await _resolve_reference_index_path(conn, reference_idx, index_type)
    except ValueError as exc:
        # A non-active reference, or one with no such index built.
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.patch(PATH_HOST_FILTER_PROFILE_BY_IDX)
async def repoint_host_filter_profile_route(
    host_filter_profile_idx: Annotated[int, Field(gt=0)],
    body: HostFilterProfileRepointRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.MASK_DEFINITION_LIFECYCLE)),
) -> HostFilterProfileRepointResponse:
    """Point a profile at new reference builds, recording who and why.

    Every later submission for that host and platform resolves to the new builds and
    so mints a new mask; masks already minted keep naming the old builds. That is
    why the gate is `mask_definition:lifecycle` (system_admin), the scope that
    deprecates masks, and not the profile list's.

    An omitted `minimap2_reference_idx` keeps the profile's second stage and `null`
    drops it. A request naming the builds that the profile already points at
    changes nothing and returns `change: null`. Both builds that the profile ends up
    naming are checked, a kept one included. `404` unknown profile, `422` unknown or
    non-host reference, `409` a build that is not active or lacks its stage's index."""
    async with tx() as conn:
        current = await lock_host_filter_profile(conn, host_filter_profile_idx)
        if current is None:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("host_filter_profile", host_filter_profile_idx),
            )
        # Keeping the second stage is decided here, under the row lock, so a caller
        # never sends back a build that it read earlier and another repoint has since
        # changed.
        minimap2_reference_idx = (
            body.minimap2_reference_idx
            if "minimap2_reference_idx" in body.model_fields_set
            else current.minimap2_reference_idx
        )
        await _require_filterable(conn, body.rype_reference_idx, HOST_FILTER_INDEX_TYPE_RYPE)
        if minimap2_reference_idx is not None:
            await _require_filterable(conn, minimap2_reference_idx, HOST_FILTER_INDEX_TYPE_MINIMAP2)
        profile, change = await repoint_host_filter_profile(
            conn,
            current=current,
            rype_reference_idx=body.rype_reference_idx,
            minimap2_reference_idx=minimap2_reference_idx,
            reason=body.reason,
            changed_by_idx=user.principal_idx,
        )
    return HostFilterProfileRepointResponse(profile=profile, change=change)


@router.get(PATH_HOST_FILTER_PROFILE_CHANGE)
async def list_host_filter_profile_change(
    host_filter_profile_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.REFERENCE_READ)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _exists: None = Depends(require_host_filter_profile_exists),
) -> list[HostFilterProfileChange]:
    """A profile's repoints, in the order they were applied. Gated as the profile
    list is: the history is where the list's current row came from."""
    return await list_host_filter_profile_changes(pool, host_filter_profile_idx)
