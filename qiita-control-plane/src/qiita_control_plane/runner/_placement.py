"""The krepp build a placement ticket is fixed to, resolved before the step loop.

A workflow whose steps thread `PLACEMENT_BUILD_PATH_BINDING` places on the active
krepp build of the reference its context names (`PLACEMENT_REFERENCE_IDX_BINDING`).
The first dispatch fixes the ticket to that build (`work_ticket.reference_index_idx`);
every later dispatch (a resume, a `/run` redrive) reads the build back, so a ticket's
steps all read one build even when another is activated in between. A ticket fixed to
a build that has since been retired still runs on it; `/run` refuses one whose build
was removed (`repositories.reference_index.removed_build_of_ticket`).
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
from qiita_common.actions import WorkflowStep
from qiita_common.krepp import (
    PLACEMENT_BUILD_IDX_BINDING,
    PLACEMENT_BUILD_PATH_BINDING,
    PLACEMENT_BUILD_SUMS_SHA256_BINDING,
    PLACEMENT_REFERENCE_IDX_BINDING,
    SHA256SUMS_SHA256_PARAM,
)
from qiita_common.models import ReferenceIndexState

from ..repositories.reference_index import (
    KREPP_BUILD_COLUMNS,
    active_krepp_build,
    unfinished_tickets_fixed_to_a_build,
)
from ._upload import _submission_bad_input


def _workflow_places(steps: list[Any]) -> bool:
    """Whether some step threads the build's path, the runner's signal to fix the
    ticket to a build before the loop."""
    return any(
        PLACEMENT_BUILD_PATH_BINDING in entry.params.values()
        for entry in steps
        if isinstance(entry, WorkflowStep)
    )


async def _resolve_placement_build(
    pool: asyncpg.Pool, *, work_ticket_idx: int, prep_sample_idx: int, bound: dict[str, Any]
) -> dict[str, str]:
    """Fix the ticket to its reference's active krepp build, or read the build it is
    fixed to, and return the three placement bindings.

    Refused while another unfinished ticket of the prep_sample is fixed to a build: two
    tickets placing one run at once would write the same rows. The check and the write
    run under a `FOR NO KEY UPDATE` lock on the prep_sample's row, so of two tickets
    dispatched together the second sees the first's build; the lock does not block a
    row that references the prep_sample from being written meanwhile. The write holds
    the build row `FOR SHARE`, re-reads under it that the build is active, and commits
    the ticket's column before releasing it, as `repositories.reference_index` requires
    of a writer of that column."""
    if bound.get(PLACEMENT_REFERENCE_IDX_BINDING) is None:
        raise _submission_bad_input(
            f"a placement workflow requires {PLACEMENT_REFERENCE_IDX_BINDING!r} in"
            " action_context: it names the reference whose krepp build places the contigs"
        )
    reference_idx = int(bound[PLACEMENT_REFERENCE_IDX_BINDING])
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT 1 FROM qiita.prep_sample WHERE idx = $1 FOR NO KEY UPDATE", prep_sample_idx
        )
        others = await unfinished_tickets_fixed_to_a_build(
            conn, prep_sample_idx=prep_sample_idx, other_than=work_ticket_idx
        )
        if others:
            raise _submission_bad_input(
                f"prep_sample {prep_sample_idx} is being placed by unfinished work ticket(s)"
                f" {others}; run this one again once they finish"
            )
        fixed = await conn.fetchval(
            "SELECT reference_index_idx FROM qiita.work_ticket"
            " WHERE work_ticket_idx = $1 FOR UPDATE",
            work_ticket_idx,
        )
        if fixed is None:
            row = await active_krepp_build(conn, reference_idx, for_share=True)
            if row is None:
                raise _submission_bad_input(
                    f"reference {reference_idx} has no active krepp build to place on"
                    " (docs/runbooks/krepp-index.md)"
                )
            await conn.execute(
                "UPDATE qiita.work_ticket SET reference_index_idx = $1 WHERE work_ticket_idx = $2",
                row["reference_index_idx"],
                work_ticket_idx,
            )
        else:
            row = await conn.fetchrow(
                f"SELECT {KREPP_BUILD_COLUMNS}"
                " FROM qiita.reference_index WHERE reference_index_idx = $1 FOR SHARE",
                fixed,
            )
            if row["reference_idx"] != reference_idx:
                raise _submission_bad_input(
                    f"work ticket {work_ticket_idx} is fixed to krepp build {fixed} of"
                    f" reference {row['reference_idx']}, but its context names reference"
                    f" {reference_idx}"
                )
            if row["state"] == ReferenceIndexState.REMOVED:
                raise _submission_bad_input(
                    f"work ticket {work_ticket_idx} is fixed to krepp build {fixed}, which"
                    " was removed; submit the work again"
                )
    params = json.loads(row["params"])
    return {
        PLACEMENT_BUILD_IDX_BINDING: str(row["reference_index_idx"]),
        PLACEMENT_BUILD_PATH_BINDING: row["fs_path"],
        PLACEMENT_BUILD_SUMS_SHA256_BINDING: params[SHA256SUMS_SHA256_PARAM],
    }
