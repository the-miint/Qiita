"""Runner pre-loop resolution for the sylph-profile workflow, and the two
qiita.sylph_sample gate writes the runner owns (the third is the terminal
`finalize-sylph-sample` action).

A sylph-profile ticket profiles one prep_sample's masked reads against a reference's
sylph database. Before the step loop the runner checks the mask, fixes the database,
and the processing mint (`runner._processing`) then hashes both into the run's
identity, so a rebuilt database is a new run rather than an overwrite of the old
one's rows.
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
from qiita_common.api_paths import LibraryPrimitive
from qiita_common.models import INDEX_BUILD_TICKET_PARAM, INDEX_TYPE_SYLPH
from qiita_common.sylph_constants import (
    SYLPH_INDEX_PATH_BINDING,
    SYLPH_MASK_IDX_BINDING,
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from ..repositories.reference_handle import reference_label
from ..repositories.reference_index import current_index_by_build_ticket
from ..repositories.sylph import close_sylph_sample_no_data, create_sylph_sample_pending
from ._base import _log, _workflow_declares_action
from ._mask import _consume_mask
from ._reference import (
    _coerce_positive_idx,
    _require_active_reference_for_submission,
    _schema_integer,
)
from ._upload import _submission_bad_input


def _workflow_profiles_sylph(steps: list[Any]) -> bool:
    """True iff some entry is the `finalize-sylph-sample` action: the runner's signal
    that the workflow profiles with sylph, so a workflow gets the sylph handling
    exactly when it declares the closing gate write."""
    return _workflow_declares_action(steps, LibraryPrimitive.FINALIZE_SYLPH_SAMPLE)


def _params(row: asyncpg.Record) -> dict[str, Any]:
    params = row["params"]
    return json.loads(params) if isinstance(params, str) else params


async def _fixed_reference_index_idx(pool: asyncpg.Pool, work_ticket_idx: int) -> int | None:
    """The sylph database a previous dispatch of this ticket fixed it to: the
    `sylph_reference_index_idx` of the processing the ticket recorded, or None before
    the first mint. Not `work_ticket.reference_index_idx`: that column holds a krepp
    build for its lifecycle (`repositories.reference_index`), and a non-NULL value
    there reads as a placement in progress for the prep_sample."""
    params = await pool.fetchval(
        "SELECT p.params FROM qiita.work_ticket wt"
        " JOIN qiita.processing p ON p.processing_idx = wt.processing_idx"
        " WHERE wt.work_ticket_idx = $1",
        work_ticket_idx,
    )
    if params is None:
        return None
    params = json.loads(params) if isinstance(params, str) else params
    if SYLPH_REFERENCE_INDEX_IDX_BINDING not in params:
        raise RuntimeError(
            f"work ticket {work_ticket_idx} records a processing whose params name no"
            f" {SYLPH_REFERENCE_INDEX_IDX_BINDING}, so the database it was fixed to is"
            " unknown"
        )
    return params[SYLPH_REFERENCE_INDEX_IDX_BINDING]


async def _resolve_sylph_database(
    pool: asyncpg.Pool, *, reference_idx: int, fixed_reference_index_idx: int | None
) -> asyncpg.Record:
    """The sylph database row to profile against: the one the ticket is fixed to, or on
    its first dispatch the reference's current one (`current_index_by_build_ticket`). Refused
    as bad input when the reference is not active, has no sylph database, or the
    database was built at a `k` other than `SYLPH_PROFILE_K` or a `c` below
    `SYLPH_PROFILE_C`."""
    await _require_active_reference_for_submission(
        pool, reference_idx, purpose="to profile against its sylph database"
    )
    if fixed_reference_index_idx is None:
        row = await current_index_by_build_ticket(pool, reference_idx, INDEX_TYPE_SYLPH)
        if row is None:
            raise _submission_bad_input(
                f"reference {await reference_label(pool, reference_idx)} has no sylph"
                " database; build one with the build-sylph-index workflow"
            )
        if INDEX_BUILD_TICKET_PARAM not in _params(row):
            # The failure reason can reach a `user`; the operator finds the row here.
            _log.error(
                "sylph database reference_index_idx=%s records no %s",
                row["reference_index_idx"],
                INDEX_BUILD_TICKET_PARAM,
            )
            raise RuntimeError(
                f"a sylph database of reference {await reference_label(pool, reference_idx)}"
                f" records no {INDEX_BUILD_TICKET_PARAM}, so which of the reference's"
                " databases is current cannot be told"
            )
    else:
        # `FOR SHARE` waits out a removal of the row that has begun
        # (`repositories.sylph_index.delete_sylph_database` holds it `FOR UPDATE` while
        # the orchestrator deletes the file), so the path is not read from a row whose
        # file is being deleted: once that removal commits there is no row to find.
        async with pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                "SELECT reference_index_idx, reference_idx, fs_path, params"
                " FROM qiita.reference_index WHERE reference_index_idx = $1 AND index_type = $2"
                " FOR SHARE",
                fixed_reference_index_idx,
                INDEX_TYPE_SYLPH,
            )
        if row is None:
            raise _submission_bad_input(
                "the sylph database this ticket was fixed to no longer exists"
            )
        if row["reference_idx"] != reference_idx:
            raise _submission_bad_input(
                "the ticket is fixed to a sylph database of"
                f" reference {await reference_label(pool, row['reference_idx'])}, but its"
                f" context names reference {await reference_label(pool, reference_idx)}"
            )
    params = _params(row)
    k, c = params.get(SYLPH_PARAM_K), params.get(SYLPH_PARAM_C)
    if k != SYLPH_PROFILE_K or type(c) is not int or c < SYLPH_PROFILE_C:
        # The reason names the reference, which may hold several databases; the
        # operator finds the row here.
        _log.warning(
            "sylph database reference_index_idx=%s was built at k=%r, c=%r",
            row["reference_index_idx"],
            k,
            c,
        )
        raise _submission_bad_input(
            "the sylph database this ticket uses, of reference"
            f" {await reference_label(pool, row['reference_idx'])}, was built at"
            f" k={k!r}, c={c!r};"
            f" sylph_profile sketches reads at k={SYLPH_PROFILE_K}, c={SYLPH_PROFILE_C} and"
            " needs a database built at that k and at that c or above"
        )
    return row


async def _resolve_sylph_profile(
    pool: asyncpg.Pool,
    *,
    work_ticket_idx: int,
    prep_sample_idx: int,
    bound: dict[str, Any],
) -> dict[str, Any]:
    """Check the ticket's mask and fix its sylph database; return the database's path
    and row, and the mask and reference as ints (an integral float read as its int, so
    the processing hash sees one value), bound for the job and the processing mint.

    The mask is checked and recorded on the ticket by `_consume_mask`. The
    database is the reference's current one on the first dispatch, and on every later one
    the one the ticket's processing recorded, so a database built between a ticket's
    dispatches does not change the run it belongs to."""
    reference_idx = _coerce_positive_idx(
        _schema_integer(bound.get(SYLPH_REFERENCE_IDX_BINDING)), SYLPH_REFERENCE_IDX_BINDING
    )
    mask_idx = await _consume_mask(
        pool,
        work_ticket_idx=work_ticket_idx,
        prep_sample_idx=prep_sample_idx,
        bound=bound,
        binding=SYLPH_MASK_IDX_BINDING,
        purpose="which of the prep_sample's reads are profiled",
    )
    row = await _resolve_sylph_database(
        pool,
        reference_idx=reference_idx,
        fixed_reference_index_idx=await _fixed_reference_index_idx(pool, work_ticket_idx),
    )
    return {
        SYLPH_MASK_IDX_BINDING: mask_idx,
        SYLPH_REFERENCE_IDX_BINDING: reference_idx,
        SYLPH_INDEX_PATH_BINDING: row["fs_path"],
        SYLPH_REFERENCE_INDEX_IDX_BINDING: row["reference_index_idx"],
    }


async def _create_sylph_gate_pending(
    pool: asyncpg.Pool, *, processing_idx: int, prep_sample_idx: int
) -> None:
    """Materialize this run's sylph_sample row at 'pending', right after the
    processing mint gives it its key."""
    async with pool.acquire() as conn, conn.transaction():
        await create_sylph_sample_pending(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )


async def _record_sylph_gate_no_data(
    pool: asyncpg.Pool, *, processing_idx: int, prep_sample_idx: int
) -> None:
    """Close this run's sylph_sample row at 'no_data', from the StepNoData handler:
    the job raised it, so `finalize-sylph-sample` will not run and nothing else moves
    the 'pending' row. A 'completed' row stays (`close_sylph_sample_no_data`)."""
    async with pool.acquire() as conn, conn.transaction():
        standing = await close_sylph_sample_no_data(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )
    if standing is not None:
        _log.warning(
            "sylph_sample gate (processing %d, prep_sample %d) stays %r, so this"
            " run's 'no_data' is not written",
            processing_idx,
            prep_sample_idx,
            standing,
        )
