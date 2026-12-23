"""Runner processing identity (processing_idx) minting, and the two
qiita.assembly_sample gate writes the runner owns (the gate is keyed on the
processing_idx minted here; the third write is the terminal
`finalize-assembly-sample` library action).

A processing_idx is minted before the step loop (like mask_idx) from the run's
canonical params — the workflow + version + the inputs and knobs that change the
RESULT: for assembly the mask_idx that selects WHICH reads are assembled and the
assembler; for amplicon the trim, sortmerna_reference_idx, and orient_primer (plus
the primer only when orienting); for a sylph profile the mask, the reference, its
database row and the profile settings. Same params -> same processing_idx (idempotent
re-run); different params -> a
distinct id, so a re-run's bins never collide with a prior run's, and assembling a
DIFFERENT mask's pass-set is a distinct identity rather than a false duplicate that
disallow-without-delete would wrongly block.
"""

from __future__ import annotations

from typing import Any

import asyncpg
from qiita_common.actions import (
    PROCESSING_IDX_BINDING,
    action_threads_processing_idx,
)
from qiita_common.amplicon_constants import (
    ORIENT_PRIMER_BINDING,
    SORTMERNA_REFERENCE_IDX_BINDING,
    TRIM_BINDING,
)
from qiita_common.api_paths import LibraryPrimitive
from qiita_common.hashing import canonical_params_hash
from qiita_common.sylph_constants import (
    SYLPH_MASK_IDX_BINDING,
    SYLPH_PROFILE_SETTINGS,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_INDEX_IDX_BINDING,
)

from ..actions.reference import NamedReferenceMissing, hold_named_references
from ..repositories.alignment_definition import list_pool_prep_sample_idxs
from ..repositories.amplicon import (
    close_amplicon_samples,
    create_amplicon_samples_pending,
)
from ..repositories.assembly import (
    create_assembly_sample_pending,
    upsert_assembly_sample_no_data,
)
from ..repositories.definition_hold import MintHoldExhausted, mint_and_hold
from ..repositories.processing import ProcessingDeprecated, mint_processing
from ..repositories.sequenced_sample import fetch_pool_prep_sample_idxs
from ._base import _log, _workflow_declares_action
from ._mask import MASK_IDX_BINDING
from ._record import fail_exhausted_hold, record_minted
from ._upload import _submission_bad_input

# action_context key naming the step-1 assembler. Its default is single-sourced
# from the action's context_schema (see `_mint_processing_idx`), never hardcoded
# here — a re-declared literal would let the hash pick a different assembler than
# the container runs.
ASSEMBLER_BINDING = "assembler"


def _workflow_needs_processing(steps: list[Any]) -> bool:
    """The runner's signal to mint the processing identity before the step loop.

    Reads `qiita_common.actions.action_threads_processing_idx`, which owns the
    rule and which the load-time validator on ActionDefinition reads too. Named
    here to sit beside the runner's other pre-loop signals (`_workflow_needs_mask`,
    `_workflow_writes_assembly_gate`).
    """
    return action_threads_processing_idx(steps)


def _build_processing_params(
    action_id: str,
    action_version: str,
    bound: dict[str, Any],
    *,
    assembler_default: str | None = None,
    profiles_sylph: bool = False,
) -> dict[str, Any]:
    """The canonical params a processing_idx hashes — the SINGLE source of truth
    for the run's identity shape. RESULT-AFFECTING inputs only (non-result params
    like threads/mem never enter the hash). Each candidate is entered only when the
    workflow binds it (None dropped), so assembly hashes {mask_idx, assembler} and
    amplicon hashes {trim, primer, orient_primer, sortmerna_reference_idx} without
    polluting each other:

      - mask_idx: WHICH masked pass-set is assembled. This is the gating input
        predicate — assembling mask A vs mask B for the same sample+assembler must
        be two DISTINCT identities, not a false duplicate. Read from `bound`, where
        it arrives either from action_context (assembly, bound and checked non-NULL
        before the masked-reads resolver runs) or from the read-mask minting branch
        — so the mint this feeds has to stay after both.
      - assembler: the step-1 assembler, defaulting to the action's context_schema
        default when the submitter omits it (so omitted-vs-explicit-default
        collapse to one identity). `assembler_default` is passed by the caller
        straight off `context_schema`, so the default literal lives in ONE place.

    As more result-affecting params are parameterized (min-contig-length, DAS_Tool
    threshold, LCG cutoff, `residue_split._MIN_RESIDUE_LENGTH_BP`) they are added
    here, and every processing_idx re-hashes fleet-wide.

    The container images are NOT in here. `version` is the workflow YAML's, so two
    runs of the same version are one identity even when the images between them
    changed — an edited entrypoint or def rebuilds the SIF (`HASH_INPUTS`, see
    docs/container-images.md) without any of this moving. A fix that lives in an
    image therefore does not reach runs that already exist; correcting those takes a
    new workflow version, which re-hashes them as a distinct run.

    Keying identity on the SIF build hash instead would re-mint on rebuilds that
    change no output — a comment or a pinned-version bump is enough — orphaning the
    artifacts stored against the old processing_idx. The granularity is also
    per-image, so editing one tool's def would re-mint runs whose assembly is
    byte-identical.

    sortmerna_reference_idx is the stable reference_idx, not the materialized path."""
    candidates: dict[str, Any] = {
        "mask_idx": bound.get(MASK_IDX_BINDING),
        "assembler": bound.get(ASSEMBLER_BINDING) or assembler_default,
    }
    # amplicon knobs, gated on `trim` (amplicon-required, assembly never binds it) so
    # they never enter an assembly identity. orient_primer's default (off) is applied
    # here, and primer is hashed ONLY when orienting — otherwise it's a no-op knob
    # (`_set_session_vars` ignores it) and an omitted-vs-explicit primer must not
    # split the identity. The SortMeRNA index is not here: it is a cache of the
    # reference, and the output is the same with it as with the reference's FASTA.
    if bound.get(TRIM_BINDING) is not None:
        orient = bool(bound.get(ORIENT_PRIMER_BINDING))
        candidates[TRIM_BINDING] = bound.get(TRIM_BINDING)
        candidates[SORTMERNA_REFERENCE_IDX_BINDING] = bound.get(SORTMERNA_REFERENCE_IDX_BINDING)
        candidates[ORIENT_PRIMER_BINDING] = orient
        if orient:
            candidates["primer"] = bound.get("primer")
    # sylph knobs, for a workflow that profiles with sylph (`profiles_sylph`, from
    # `runner._sylph._workflow_profiles_sylph`) rather than whenever the keys are bound,
    # since another workflow's action_context may carry them: the mask whose pass-set is
    # profiled, the reference and the database row the sylph resolver bound (so a
    # rebuilt database is a new run), and the profile settings the job passes
    # (`SYLPH_PROFILE_SETTINGS`).
    if profiles_sylph:
        candidates[SYLPH_MASK_IDX_BINDING] = bound.get(SYLPH_MASK_IDX_BINDING)
        candidates[SYLPH_REFERENCE_IDX_BINDING] = bound.get(SYLPH_REFERENCE_IDX_BINDING)
        candidates[SYLPH_REFERENCE_INDEX_IDX_BINDING] = bound[SYLPH_REFERENCE_INDEX_IDX_BINDING]
        candidates.update(SYLPH_PROFILE_SETTINGS)
    params: dict[str, Any] = {"workflow": action_id, "version": action_version}
    params.update({k: v for k, v in candidates.items() if v is not None})
    return params


async def _mint_processing_idx(
    pool: asyncpg.Pool,
    *,
    action_id: str,
    action_version: str,
    bound: dict[str, Any],
    assembler_default: str | None = None,
    profiles_sylph: bool = False,
    work_ticket_idx: int | None = None,
) -> dict[str, Any]:
    """Mint (or resolve) the processing_idx for this run's params and bind it.

    Run before the step loop when `_workflow_needs_processing`.
    `mint_processing` hashes the canonical params (canonical JSON) and upserts on
    it, so the same params resolve to the same processing_idx fleet-wide — unless
    the row it resolves to has been deprecated, which is refused as bad submission
    input. That is the guard that stops a run built from a pass-set judged unsound
    from assembling further samples: the params are the identity, so a re-submit
    under the same ones IS the deprecated run.

    Also binds the RESOLVED assembler back into `bound`, so the native step that
    writes run_config.json (and thus the container that assembles) runs exactly the
    assembler the identity hashed. Without this, an omitted assembler would hash the
    context_schema default while the container fell back to the native job's own
    Inputs default — a silent hash≠reality drift the moment those two defaults
    diverge.

    With `work_ticket_idx`, the same transaction records the processing on the ticket
    (`work_ticket.processing_idx`), holding the processing row `FOR SHARE` from the
    mint through that write (the hold: `repositories.definition_hold`), and refuses a
    ticket that already records another processing (the refusal: `runner._record`)."""
    params = _build_processing_params(
        action_id,
        action_version,
        bound,
        assembler_default=assembler_default,
        profiles_sylph=profiles_sylph,
    )
    row = await _mint_processing_row(
        pool,
        workflow=action_id,
        version=action_version,
        params=params,
        work_ticket_idx=work_ticket_idx,
    )
    bindings: dict[str, Any] = {PROCESSING_IDX_BINDING: row["processing_idx"]}
    # absent for non-assembly workflows; only bind when it was hashed.
    if params.get("assembler") is not None:
        bindings[ASSEMBLER_BINDING] = params["assembler"]
    return bindings


async def _mint_processing_row(
    pool: asyncpg.Pool,
    *,
    workflow: str,
    version: str,
    params: dict[str, Any],
    work_ticket_idx: int | None = None,
) -> asyncpg.Record:
    """Mint (or resolve) the qiita.processing row for `params` (`_mint_and_hold`), and
    with `work_ticket_idx` record it on the ticket in the same transaction, as
    `_mint_processing_idx` says. A deprecated row, or a reference that the params name and
    that no longer exists, is refused as bad submission input."""
    try:
        async with pool.acquire() as conn, conn.transaction():
            await hold_named_references(conn, params)
            row = await _mint_and_hold(conn, workflow=workflow, version=version, params=params)
            if work_ticket_idx is not None:
                await record_minted(
                    conn,
                    work_ticket_idx=work_ticket_idx,
                    column="processing_idx",
                    definition_idx=row["processing_idx"],
                )
    except MintHoldExhausted as exc:
        raise fail_exhausted_hold(exc) from exc
    except ProcessingDeprecated as exc:
        # The ticket named a run config that cannot be minted against, which is bad
        # input rather than a fault to retry. Left unhandled it reaches
        # run_workflow's catch-all and is recorded as UNKNOWN_PERMANENT, which tells
        # the operator nothing. Same shape as the mask twin in `_mask.py`.
        raise _submission_bad_input(exc.detail) from exc
    except NamedReferenceMissing as exc:
        raise _submission_bad_input(str(exc)) from exc
    return row


async def _mint_and_hold(
    conn: asyncpg.Connection, *, workflow: str, version: str, params: dict[str, Any]
) -> asyncpg.Record:
    """`mint_processing` under `repositories.definition_hold.mint_and_hold`: the
    minted row is held `FOR SHARE` for the caller's transaction, re-minted when an
    edit moved it."""

    async def held_params_hash(row: asyncpg.Record) -> bytes:
        return await conn.fetchval(
            "SELECT params_hash FROM qiita.processing WHERE processing_idx = $1 FOR SHARE",
            row["processing_idx"],
        )

    return await mint_and_hold(
        conn,
        mint=lambda: mint_processing(conn, workflow=workflow, version=version, params=params),
        held_params_hash=held_params_hash,
        params_hash=canonical_params_hash(params),
        what=f"processing for {workflow} {version}",
    )


def _workflow_writes_assembly_gate(steps: list[Any]) -> bool:
    """True iff some entry is the `finalize-assembly-sample` action.

    The signal for both of the runner's own qiita.assembly_sample writes: the
    'pending' row after the processing_idx mint, and the 'no_data' row in the
    StepNoData handler. Keying on the terminal action's presence rather than on
    the action_id means a workflow gets the runner's two writes exactly when it
    declares the third.
    """
    return _workflow_declares_action(steps, LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE)


async def _create_assembly_gate_pending(
    pool: asyncpg.Pool,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> None:
    """Materialize this run's assembly_sample gate row at 'pending'.

    Run immediately after the processing_idx mint, which is the earliest point
    the gate's key exists: the identity is a hash of the run's params, so there
    is nothing to key on at HTTP submit. Idempotent; what it does to a row a
    previous run left closed is stated on
    `repositories.assembly.create_assembly_sample_pending`.
    """
    async with pool.acquire() as conn, conn.transaction():
        await create_assembly_sample_pending(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )


def _workflow_writes_amplicon_gate(steps: list[Any]) -> bool:
    """True iff some entry is the `finalize-amplicon-sample` action — the signal
    for the runner's 'pending' write of the pool's qiita.amplicon_sample rows, so
    a workflow gets that write exactly when it declares the closing one."""
    return _workflow_declares_action(steps, LibraryPrimitive.FINALIZE_AMPLICON_SAMPLE)


async def _create_amplicon_gate_pending(
    pool: asyncpg.Pool, *, processing_idx: int, sequenced_pool_idx: int
) -> None:
    """Materialize this run's amplicon_sample rows at 'pending' for the pool's
    population (`list_pool_prep_sample_idxs`, the set the pool's other rollups
    count), right after the processing_idx mint gives the rows their key."""
    async with pool.acquire() as conn, conn.transaction():
        population = await list_pool_prep_sample_idxs(conn, sequenced_pool_idx)
        await create_amplicon_samples_pending(
            conn, processing_idx=processing_idx, prep_sample_idxs=population
        )


async def _record_assembly_gate_no_data(
    pool: asyncpg.Pool,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> None:
    """Close this run's assembly_sample gate at 'no_data'.

    Run from the StepNoData handler. assembly_hash raises StepNoData when the
    sample produced no contig of any kind, which abandons the remaining entries —
    including `finalize-assembly-sample` — so without this write the row would sit
    at 'pending' for a run that has ended and will never move again.

    The write's guard leaves a standing 'completed' or 'invalidated' row alone
    (reasoning on `repositories.assembly.upsert_assembly_sample_no_data`); this
    logs which one held when that happens.
    """
    async with pool.acquire() as conn, conn.transaction():
        standing = await upsert_assembly_sample_no_data(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )
    if standing is not None:
        _log.warning(
            "assembly_sample gate (processing %d, prep_sample %d) stays %r, so this"
            " run's 'no_data' is not written",
            processing_idx,
            prep_sample_idx,
            standing,
        )


async def _record_amplicon_gate_no_data(
    pool: asyncpg.Pool, *, processing_idx: int, sequenced_pool_idx: int
) -> None:
    """Close this run's amplicon_sample gate at 'no_data' for the whole pool.

    Run from the StepNoData handler: amplicon_deblur raises StepNoData when the pool
    produced no ASV for any sample, abandoning the remaining entries — including
    `finalize-amplicon-sample` — so without this write every 'pending' row sits for a
    run that has ended and will never move again. Nothing counted, so the pool's
    pending rows all go 'no_data'. Scoped to the pool's raw sequenced_samples rather
    than `list_pool_prep_sample_idxs`, which drops a sample retired mid-run and would
    leave its 'pending' row behind."""
    async with pool.acquire() as conn, conn.transaction():
        await close_amplicon_samples(
            conn,
            processing_idx=processing_idx,
            prep_sample_idxs=await fetch_pool_prep_sample_idxs(conn, sequenced_pool_idx),
            completed_prep_sample_idxs=[],
        )
