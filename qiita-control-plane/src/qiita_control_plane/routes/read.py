"""Block-read DoGet ticket route.

``POST /read/ticket/doget`` signs an Ed25519 DoGet ticket scoped to ONE block's
``(prep_sample_idx, sequence_idx sub-range)`` members, so a block-scoped compute
job (read-mask-block's ``qc`` / ``host_filter``, align's ``align_sharded``)
STREAMS its reads from the data plane instead of reading a Parquet the control
plane materialized onto shared scratch at submit time.

Service-account-only, gated on its OWN ``Scope.READ_DOGET`` — deliberately not
the generic ``ticket:doget`` the sibling ``POST /alignment/ticket/doget`` uses
(``Scope.TICKET_DOGET`` enumerates what that one covers). This route signs
tickets for RAW ``read`` rows, which is a strict superset of the
``read_masked`` surface that already has its own privacy-sensitive scope. Reusing
``ticket:doget`` would have let any account minting reference tickets pull raw
human/host reads. Like its siblings the ticket is minted at RUNTIME (short TTL; a
SLURM queue can outlive a submit-time ticket).

Also serves the sequenced_pool-scoped ``amplicon`` workflow, which streams the
whole pool the same way — members are the pool's full per-sample ranges
(``fetch_pool_members``, no tiling) instead of a block's tiled map.

The body carries only ``work_ticket_idx``. Everything that scopes the ticket is
read CP-side:

* the members, from ``qiita.block_member`` (block) or the pool's
  ``qiita.sequence_range`` rows (sequenced_pool) — that list has no business
  riding a request body; and
* the selector (raw ``read_block`` vs mask-scoped ``read_masked_block``), from
  the ticket's ``action_context`` via the shared
  ``block_read.resolve_block_read_scope``.

**Privacy.** ``read_block`` streams RAW reads, which may contain host/human
sequence — the surface ``read_masked`` exists to exclude. So the scoping here is
load-bearing, not decorative, and it is enforced at three independent boundaries:
this route signs only for a block- or pool-scoped work ticket with a non-empty
member set, ``sign_ticket`` refuses an empty or wrong-table selector, and the data
plane refuses an unscoped block read again on the serving side.
"""

import base64
import json

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from qiita_common.api_paths import PATH_READ_DOGET, PATH_READ_PREFIX
from qiita_common.auth_constants import Scope
from qiita_common.models import DoGetTicketResponse, ReadDoGetTicketRequest, ScopeTargetKind

from ..auth.guards import require_service_with_scope
from ..auth.principal import ServiceAccount
from ..auth.tickets import sign_ticket
from ..block_read import resolve_block_read_scope
from ..deps import get_db_pool, get_flight_signing_key
from ..error_responses import error_responses
from ..repositories.block import fetch_block_members
from ..repositories.sequenced_sample import fetch_pool_members
from ..route_class import DeclaredMethodsRoute

read_router = APIRouter(prefix=PATH_READ_PREFIX, tags=["read"], route_class=DeclaredMethodsRoute)


@read_router.post(PATH_READ_DOGET, status_code=201, responses=error_responses(404, 422))
async def create_read_doget_ticket(
    body: ReadDoGetTicketRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    _sa: ServiceAccount = Depends(require_service_with_scope(Scope.READ_DOGET)),
) -> DoGetTicketResponse:
    """Sign a read DoGet ticket for a block- or pool-scoped work ticket.

    Fail loud at every step — a bad scope here would stream the wrong reads, and
    for the raw selector those reads are human-containing:

    * unknown ``work_ticket_idx`` → 404;
    * a ticket that is neither BLOCK- nor SEQUENCED_POOL-scoped → 422. A block
      streams its tiled sub-ranges; a pool streams the whole pool;
    * an ``action_context`` whose alignment intent disagrees with the
      ``work_ticket.alignment_idx`` column → 422 (an alignment_definition row
      removed mid-flight; see ``resolve_block_read_scope``);
    * a block or pool with no members → 422 (a planning bug, or a pool with no
      ingested reads — never a license to read unscoped).

    Authorization is scope-only at this layer, matching the reference /
    read_masked / alignment doget routes: any service account holding
    ``read:doget`` can request a ticket; row-level visibility is not enforced
    here.
    """
    row = await pool.fetchrow(
        "SELECT scope_target_kind, block_idx, sequenced_pool_idx, alignment_idx, mask_idx,"
        " action_context"
        "  FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        body.work_ticket_idx,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="work ticket not found")

    kind = row["scope_target_kind"]
    if kind not in (ScopeTargetKind.BLOCK.value, ScopeTargetKind.SEQUENCED_POOL.value):
        raise HTTPException(
            status_code=422,
            detail=(f"work ticket {body.work_ticket_idx} is {kind!r}-scoped, not block or pool"),
        )

    # asyncpg hands JSONB back as str under the default codec (or a dict if one
    # is registered) — accept both, mirroring routes/alignment.py.
    raw = row["action_context"]
    ctx = json.loads(raw) if isinstance(raw, str) else raw
    if ctx is None:
        ctx = {}
    if not isinstance(ctx, dict):
        raise HTTPException(status_code=422, detail="work ticket action_context is not an object")

    try:
        table, filter_ = resolve_block_read_scope(
            action_context=ctx,
            ticket_alignment_idx=row["alignment_idx"],
            ticket_mask_idx=row["mask_idx"],
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    # a block uses its tiled members; a pool uses full per-sample ranges.
    if kind == ScopeTargetKind.BLOCK.value:
        raw_members = await fetch_block_members(pool, row["block_idx"])
        scope_label = f"block {row['block_idx']}"
    else:
        raw_members = await fetch_pool_members(pool, row["sequenced_pool_idx"])
        scope_label = f"sequenced_pool {row['sequenced_pool_idx']}"
    members = [
        {"prep_sample_idx": prep_sample_idx, "sequence_idx_start": lo, "sequence_idx_stop": hi}
        for (prep_sample_idx, lo, hi) in raw_members
    ]
    if not members:
        raise HTTPException(
            status_code=422,
            detail=f"{scope_label} has no members; refusing an unscoped ticket",
        )

    ticket_bytes = sign_ticket(table=table, filter=filter_, members=members, secret=signing_key)
    return DoGetTicketResponse(ticket=base64.b64encode(ticket_bytes).decode())
