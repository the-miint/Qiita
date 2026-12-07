"""A placement ticket's build, placer version and processing, resolved before the step
loop.

A workflow whose steps thread `PLACEMENT_BUILD_PATH_BINDING` places on the active
krepp build of the reference its context names (`PLACEMENT_REFERENCE_IDX_BINDING`).
The first dispatch fixes the ticket to that build (`work_ticket.reference_index_idx`);
every later dispatch (a resume, a `/run` redrive) reads the build back, so a ticket's
steps all read one build even when another is activated in between. A ticket fixed to
a build that has since been retired still runs on it; `/run` refuses one whose build
was removed (`repositories.reference_index.removed_build_of_ticket`).

The placer version is the krepp the control plane's staged miint links
(`miint.linked_krepp_version` says why that is the jobs' krepp); each step that loads
krepp refuses another.

The placement is then a `qiita.processing` row of its own, minted on every dispatch
from `placement_processing_params`, and the settings the steps apply are bound from
the params it minted (`qiita_common.placement_constants.PLACEMENT_SETTING_BINDINGS`).
A dispatch after one of them changed mints another processing and binds the new
values, which the steps' checks refuse to mix with the earlier steps' outputs.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import asyncpg
from qiita_common.actions import WorkflowStep, context_schema_default
from qiita_common.krepp import (
    PLACEMENT_BUILD_IDX_BINDING,
    PLACEMENT_BUILD_PATH_BINDING,
    PLACEMENT_BUILD_SUMS_SHA256_BINDING,
    PLACEMENT_REFERENCE_IDX_BINDING,
    SHA256SUMS_SHA256_PARAM,
)
from qiita_common.models import ReferenceIndexState
from qiita_common.placement_constants import (
    CAP_FRACTION_BINDING,
    JEST_POST_ALPHA,
    JEST_POST_ALPHA_BINDING,
    JEST_PRE_ALPHA,
    JEST_PRE_ALPHA_BINDING,
    JEST_VERSION,
    JEST_VERSION_BINDING,
    NJOIN_GAP_BASES,
    NJOIN_GAP_BASES_BINDING,
    PLACEMENT_PROCESSING_IDX_BINDING,
    PLACEMENT_PROCESSING_VERSION,
    PLACEMENT_PROCESSING_WORKFLOW,
    PLACEMENT_SETTING_BINDINGS,
    PLACER_KREPP,
    PLACER_SETTINGS,
    PLACER_VERSION_BINDING,
    require_cap_fraction,
)

from ..miint import linked_krepp_version
from ..repositories.reference_index import (
    KREPP_BUILD_COLUMNS,
    active_krepp_build,
    unfinished_tickets_fixed_to_a_build,
)
from ._processing import _mint_processing_row
from ._reconstruct import _assembly_processing_idx
from ._upload import _submission_bad_input

# The params key that holds a placement's cap fraction.
CAP_FRACTION_PARAM = "cap_fraction"


def placement_settings_params(
    *, reference_index_idx: int, placer_version: str, cap_fraction: float
) -> dict[str, Any]:
    """The placement processing params that do not name the assembly processing: what
    every placement made with these settings shares."""
    return {
        **placement_settings_params_at_any_cap_fraction(
            reference_index_idx=reference_index_idx, placer_version=placer_version
        ),
        CAP_FRACTION_PARAM: require_cap_fraction(cap_fraction),
    }


def placement_settings_params_at_any_cap_fraction(
    *, reference_index_idx: int, placer_version: str
) -> dict[str, Any]:
    """`placement_settings_params` without the cap fraction: what every placement made
    with these settings shares, at any cap fraction."""
    return {
        "workflow": PLACEMENT_PROCESSING_WORKFLOW,
        "version": PLACEMENT_PROCESSING_VERSION,
        "reference_index_idx": reference_index_idx,
        "placer": PLACER_KREPP,
        PLACER_VERSION_BINDING: placer_version,
        "placer_settings": dict(PLACER_SETTINGS),
        JEST_VERSION_BINDING: JEST_VERSION,
        JEST_PRE_ALPHA_BINDING: JEST_PRE_ALPHA,
        JEST_POST_ALPHA_BINDING: JEST_POST_ALPHA,
        NJOIN_GAP_BASES_BINDING: NJOIN_GAP_BASES,
    }


def placement_processing_params(
    *,
    assembly_processing_idx: int,
    reference_index_idx: int,
    placer_version: str,
    cap_fraction: float,
) -> dict[str, Any]:
    """The canonical params a placement's processing_idx hashes, the one list of
    what they hold: the assembly processing it places, and the settings
    `placement_settings_params` lists, which are the build (`reference_index_idx`),
    the placer, its version and the settings it is called with, the cap fraction, the
    JEST version and alphas, and the N between the joined contigs of a MAG.

    Their `workflow` is the fixed `PLACEMENT_PROCESSING_WORKFLOW`, not the action
    that ran the placement. Not in them: the JEST null, a file of the build that the
    build's sealed SHA256SUMS pins (`reference_index_idx` names it); and the placer's
    batching arguments (`jobs/_placement.PLACE_KREPP_BATCH_SETTINGS` in the
    orchestrator)."""
    return {
        **placement_settings_params(
            reference_index_idx=reference_index_idx,
            placer_version=placer_version,
            cap_fraction=cap_fraction,
        ),
        "assembly_processing_idx": assembly_processing_idx,
    }


def _workflow_places(steps: list[Any]) -> bool:
    """Whether some step threads the build's path, the runner's signal to fix the
    ticket to a build before the loop."""
    return any(
        PLACEMENT_BUILD_PATH_BINDING in entry.params.values()
        for entry in steps
        if isinstance(entry, WorkflowStep)
    )


def _resolve_cap_fraction(bound: dict[str, Any], context_schema: dict[str, Any]) -> float:
    """The ticket's cap fraction: its context's, else the workflow's declared default.
    Refused unless it is a number in (0, 1] (`require_cap_fraction`); the submit gate
    checks the same range from the schema, and this check also covers a stored ticket
    run again after its workflow changed."""
    raw = bound.get(CAP_FRACTION_BINDING)
    if raw is None:
        raw = context_schema_default(context_schema, CAP_FRACTION_BINDING)
    if raw is None:
        raise _submission_bad_input(
            f"a placement workflow needs {CAP_FRACTION_BINDING!r} in action_context or a"
            " default for it in its context_schema"
        )
    try:
        return require_cap_fraction(raw)
    except (TypeError, ValueError) as exc:
        raise _submission_bad_input(str(exc)) from exc


async def _resolve_placement_build(
    pool: asyncpg.Pool, *, work_ticket_idx: int, prep_sample_idx: int, bound: dict[str, Any]
) -> dict[str, str]:
    """Fix the ticket to its reference's active krepp build, or read the build it is
    fixed to, and return the three build bindings and the placer version.

    Refused while another unfinished ticket of the prep_sample is fixed to a build: two
    tickets placing one run at once would write the same rows. The check and the write
    run under a lock on the prep_sample's row, so of two tickets dispatched together
    the second sees the first's build. The write holds
    the build row `FOR SHARE`, re-reads under it that the build is active, and commits
    the ticket's column before releasing it, as `repositories.reference_index` requires
    of a writer of that column. Also binds the placer version."""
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
        PLACER_VERSION_BINDING: await asyncio.to_thread(linked_krepp_version),
    }


async def _mint_placement_processing(pool: asyncpg.Pool, bound: dict[str, Any]) -> dict[str, Any]:
    """Mint (or resolve) the placement's processing from `bound` (the assembly
    processing, and what `_resolve_placement_build` and `_resolve_cap_fraction` bound)
    and return its binding and the settings the steps apply, read from the params
    minted. Not recorded on the ticket: `work_ticket.processing_idx` holds the
    assembly processing of a long-read-assembly ticket."""
    params = placement_processing_params(
        assembly_processing_idx=_assembly_processing_idx(bound),
        reference_index_idx=int(bound[PLACEMENT_BUILD_IDX_BINDING]),
        placer_version=bound[PLACER_VERSION_BINDING],
        cap_fraction=bound[CAP_FRACTION_BINDING],
    )
    row = await _mint_processing_row(
        pool,
        workflow=PLACEMENT_PROCESSING_WORKFLOW,
        version=PLACEMENT_PROCESSING_VERSION,
        params=params,
    )
    return {
        PLACEMENT_PROCESSING_IDX_BINDING: row["processing_idx"],
        **{binding: params[binding] for binding in PLACEMENT_SETTING_BINDINGS},
    }
