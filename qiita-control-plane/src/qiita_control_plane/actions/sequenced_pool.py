"""Sequenced-pool hard-delete: gating precheck + FK-ordered cascade.

A sequenced_pool is the bcl-convert "preparation" — one sample sheet's worth
of samples. Removing it tears down the pool row plus every sequenced_sample /
prep_sample under it, their metadata, study links, and any pool-/sample-scoped
work tickets, in one transaction. Mirrors actions/reference.py (the established
hard-delete-cascade pattern), down to the in-flight-vs-terminal work-ticket
gating and the re-gate-inside-the-teardown-transaction contract.

Two things this delete deliberately does NOT touch:
  * biosample rows — a biosample is a physical sample shared across studies and
    not owned by any single prep, so the cascade stops at prep_sample.
  * the parent sequencing_run — a run may hold other pools.
"""

from __future__ import annotations

import logging
from pathlib import Path

import asyncpg
from qiita_common.actions import AMPLICON_SAMPLE_TABLE, ASSEMBLY_SAMPLE_TABLE, SYLPH_SAMPLE_TABLE
from qiita_common.api_paths import compute_read_source_path, compute_reads_staging_path
from qiita_common.models import (
    NON_TERMINAL_WORK_TICKET_STATES,
    TERMINAL_WORK_TICKET_STATES,
    WorkTicketState,
)
from qiita_common.parquet import remove_parquet_source

from ..repositories.sequenced_sample import fetch_pool_prep_sample_idxs

logger = logging.getLogger(__name__)

# Work-ticket states that block a pool delete. In-flight states block
# unconditionally (a running job is reading/writing the pool's data); terminal
# states block only without `force` (a completed test run is exactly what an
# admin purging a mis-pooled preparation wants gone).
#
# Between them these cover EVERY state, which is the point: a state in neither
# arm is invisible to the gate, and since the cascade below is state-blind, the
# delete would proceed unforced and purge its tickets anyway.
#
# NO_DATA belongs on the terminal side even though it mints no result. What the
# force gate protects is the ticket row — the record that this pool WAS processed
# and came back empty — not an artifact. FAILED mints no result either and has
# always blocked, so "has a result to lose" was never the criterion; "is terminal"
# is. The consequence is deliberate: an all-blank plate (no_data is the expected
# outcome for an empty well) needs an explicit `force` to delete.
#
# Not to be confused with _PREFLIGHT_EDIT_BLOCKING_STATES below, where excluding
# no_data IS deliberate.
_WORK_TICKET_IN_FLIGHT_STATES = NON_TERMINAL_WORK_TICKET_STATES
_WORK_TICKET_TERMINAL_STATES = TERMINAL_WORK_TICKET_STATES

# Work-ticket states that block a run-preflight EDIT (distinct from the delete
# gating above). The preflight — notably its lane assignment — feeds bcl-convert
# demultiplexing, so editing it once a job has consumed or is consuming it would
# silently diverge the stored preflight from what was actually processed.
# In-flight states (a job is actively reading the pool / its samples) and
# 'completed' (a result already exists) both block; 'failed', 'no_data', and
# not-yet-submitted deliberately do NOT — a failed run is exactly the recovery
# case the edit exists to serve (a stale preflight may be why it failed), so
# edit-then-retry must be allowed. Note this differs from delete gating, where
# 'failed' blocks unless forced.
#
# Derived (in-flight + COMPLETED) rather than spelled out, so it tracks the enum;
# the deliberate exclusions are the other two terminal states, no_data and failed.
_PREFLIGHT_EDIT_BLOCKING_STATES = (
    *NON_TERMINAL_WORK_TICKET_STATES,
    WorkTicketState.COMPLETED.value,
)


# Ends a delete refusal that force=true would override. The study delete strips it
# from a pool's refusal it quotes, and appends it once to its own.
FORCE_DELETE_HINT = "; re-issue with force=true to delete anyway"


class SequencedPoolNotFound(Exception):
    """Raised when the sequenced_pool_idx doesn't exist."""


class PreflightNotEditable(Exception):
    """Raised when a sequenced_pool's run preflight cannot be edited because the
    run has already been processed — an in-flight or completed work ticket
    references the pool or one of its samples. `blocking` is the count of such
    tickets, surfaced in the route's 409 detail."""

    def __init__(self, *, sequenced_pool_idx: int, blocking: int) -> None:
        self.sequenced_pool_idx = sequenced_pool_idx
        self.blocking = blocking
        super().__init__(
            f"Sequenced pool {sequenced_pool_idx} preflight cannot be edited: "
            f"{blocking} in-flight/completed work ticket(s) "
            f"({'/'.join(_PREFLIGHT_EDIT_BLOCKING_STATES)}) reference it or its "
            "samples; the run has been processed. A failed or unsubmitted run is "
            "still editable — delete any completed result first if a correction "
            "to an already-processed run is truly required."
        )


class SequencedPoolDeleteBlocked(Exception):
    """Raised when a sequenced_pool cannot be deleted.

    `in_flight` work tickets always block. `terminal` work tickets, `published`
    prep_samples (linked into a study with is_published=true), and `ena`
    sequenced_samples (carrying an ENA experiment/run accession) each block only
    when the caller did not pass force=True — they are destructive overrides an
    admin must opt into explicitly.

    `promoted_genomes` also always blocks, and force does NOT override it because
    force cannot fix it: the cascade's genome delete skips a genome a reference
    claims through `feature_genome`, so `genome.prep_sample_idx`'s RESTRICT would
    then abort the prep_sample delete — after the pool's DuckLake rows are already
    purged, which the Postgres rollback does not restore. Refusing here is the only
    point at which that costs nothing."""

    def __init__(
        self,
        *,
        sequenced_pool_idx: int,
        in_flight: int,
        terminal: int,
        published: int,
        ena: int,
        promoted_genomes: int = 0,
    ) -> None:
        self.sequenced_pool_idx = sequenced_pool_idx
        self.in_flight = in_flight
        self.terminal = terminal
        self.published = published
        self.ena = ena
        self.promoted_genomes = promoted_genomes
        if in_flight:
            reason = (
                f"{in_flight} in-flight work ticket(s) "
                f"({'/'.join(_WORK_TICKET_IN_FLIGHT_STATES)}) reference it; "
                "wait for them to finish or cancel them"
            )
        elif promoted_genomes:
            reason = (
                f"{promoted_genomes} qiita-origin genome(s) from these prep_samples are "
                "also claimed by a reference (qiita.feature_genome). This delete will not "
                "drop a reference's claim, and the prep_sample delete would fail partway "
                "if it proceeded, so the pool cannot be deleted while that reference "
                "stands — deleting the reference is the only thing that releases the "
                "claim. force=true does not override this"
            )
        else:
            parts: list[str] = []
            if terminal:
                parts.append(
                    f"{terminal} terminal work ticket(s) "
                    f"({'/'.join(_WORK_TICKET_TERMINAL_STATES)}) reference it"
                )
            if published:
                parts.append(f"{published} prep_sample(s) are published into a study")
            if ena:
                parts.append(f"{ena} sequenced_sample(s) carry an ENA experiment/run accession")
            reason = "; ".join(parts) + FORCE_DELETE_HINT
        super().__init__(f"Sequenced pool {sequenced_pool_idx} cannot be deleted: {reason}")


def _rowcount(status: str) -> int:
    """Parse the affected-row count out of an asyncpg command tag
    (e.g. 'DELETE 5' → 5). Returns 0 for an unparseable tag rather than
    raising — the count is informational, not a control signal."""
    try:
        return int(status.rsplit(" ", 1)[1])
    except IndexError, ValueError:
        return 0


async def _pool_work_ticket_state_counts(
    conn: asyncpg.Pool | asyncpg.Connection, sequenced_pool_idx: int
) -> tuple[list[int], dict[str, int]]:
    """Existence check + per-state work_ticket tally for a sequenced_pool.

    Returns ``(prep_sample_idxs, counts)``: the pool's sequenced_samples'
    prep_sample idxs, and a {state: row_count} map over every work_ticket scoped to
    the pool OR any of those prep_samples. Raises SequencedPoolNotFound if the pool
    doesn't exist. asyncpg returns the PG enum `state` as a plain str, so the keys
    compare directly against the state-name tuples the callers sum over.

    Shared by `assert_sequenced_pool_deletable` and `assert_pool_preflight_editable`
    so the pool→prep_sample→work_ticket existence-and-tally lives in one place; each
    gate keeps only its own threshold (grouped counts summed in Python — no
    enum-array binding)."""
    exists = await conn.fetchval(
        "SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", sequenced_pool_idx
    )
    if exists is None:
        raise SequencedPoolNotFound(sequenced_pool_idx)

    prep_sample_idxs = await fetch_pool_prep_sample_idxs(conn, sequenced_pool_idx)
    rows = await conn.fetch(
        "SELECT state, count(*) AS n FROM qiita.work_ticket"
        " WHERE sequenced_pool_idx = $1 OR prep_sample_idx = ANY($2::bigint[])"
        " GROUP BY state",
        sequenced_pool_idx,
        prep_sample_idxs,
    )
    return prep_sample_idxs, {r["state"]: r["n"] for r in rows}


async def assert_sequenced_pool_deletable(
    conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
    *,
    force: bool,
) -> list[int]:
    """Existence + gating precheck for a sequenced_pool delete.

    Returns the pool's prep_sample idxs on success (the same set the cascade
    tears down). Raises SequencedPoolNotFound if the pool doesn't exist, or
    SequencedPoolDeleteBlocked if work tickets / publication / ENA state / a
    reference's claim on an assembly genome block it. In-flight tickets and a
    reference-claimed genome always block; terminal tickets, published
    prep_samples, and ENA-submitted samples block unless force. Run this *before*
    any destructive step so a blocked delete touches nothing."""
    prep_sample_idxs, counts = await _pool_work_ticket_state_counts(conn, sequenced_pool_idx)
    in_flight = sum(counts.get(s, 0) for s in _WORK_TICKET_IN_FLIGHT_STATES)
    terminal = sum(counts.get(s, 0) for s in _WORK_TICKET_TERMINAL_STATES)

    published = await conn.fetchval(
        "SELECT count(*) FROM qiita.prep_sample_to_study"
        " WHERE prep_sample_idx = ANY($1::bigint[]) AND is_published = true",
        prep_sample_idxs,
    )
    # ENA-submitted samples: a non-null experiment or run accession means the
    # data is in the public archive. ENA-submitted is independent of published
    # (separate columns by design), so the published check above does not cover
    # this — gate it on its own. Keyed on the sequenced_sample subtype (where the
    # accession columns live) rather than the prep_sample set above; the two are
    # the same set here (sequenced_sample↔prep_sample is 1:1 and pool-exclusive).
    ena = await conn.fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample"
        " WHERE sequenced_pool_idx = $1"
        "   AND (ena_experiment_accession IS NOT NULL OR ena_run_accession IS NOT NULL)",
        sequenced_pool_idx,
    )

    # A qiita-origin genome a reference also claims: the cascade's genome delete
    # skips it (that skip is deliberate — the reference's claim is not ours to
    # drop), so RESTRICT would abort the prep_sample delete after the DuckLake
    # purge. Counted here, where refusing is free.
    #
    # Only `feature_genome` is checked. An `assembly_membership` row from ANOTHER
    # prep_sample pointing at this genome would survive the pool-scoped detach and
    # break the delete the same way — but it cannot exist: the genome's source_id
    # hashes its own prep_sample_idx, so no other prep_sample resolves to it.
    promoted_genomes = await conn.fetchval(
        "SELECT count(*) FROM qiita.genome g"
        " WHERE g.prep_sample_idx = ANY($1::bigint[])"
        "   AND EXISTS ("
        "     SELECT 1 FROM qiita.feature_genome fg WHERE fg.genome_idx = g.genome_idx"
        "   )",
        prep_sample_idxs,
    )

    if promoted_genomes or in_flight or (not force and (terminal or published or ena)):
        raise SequencedPoolDeleteBlocked(
            sequenced_pool_idx=sequenced_pool_idx,
            in_flight=in_flight,
            terminal=terminal,
            published=published,
            ena=ena,
            promoted_genomes=promoted_genomes,
        )
    return prep_sample_idxs


async def assert_pool_preflight_editable(
    conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> None:
    """Gate a run-preflight edit on the pool not having been processed.

    Raises SequencedPoolNotFound if the pool doesn't exist, or PreflightNotEditable
    if any work ticket in an in-flight or completed state references the pool or one
    of its sequenced_samples' prep_samples. failed / no_data / not-submitted samples
    do not block — a failed run is the recovery case the edit exists to serve.

    Shares the existence + state-tally query with `assert_sequenced_pool_deletable`
    via `_pool_work_ticket_state_counts`; only the blocking-state threshold differs.
    Run it inside the mutating transaction so a stale precheck cannot let a job that
    has since gone in-flight slip under the edit. Note this re-check re-validates
    against committed state but, under READ COMMITTED, does not by itself serialize
    against a submission committing concurrently mid-edit (see the route docstring)."""
    _prep_sample_idxs, counts = await _pool_work_ticket_state_counts(conn, sequenced_pool_idx)
    blocking = sum(counts.get(s, 0) for s in _PREFLIGHT_EDIT_BLOCKING_STATES)
    if blocking:
        raise PreflightNotEditable(sequenced_pool_idx=sequenced_pool_idx, blocking=blocking)


async def invalidate_completed_steps_for_sequenced_pool(
    conn: asyncpg.Connection,
    *,
    sequenced_pool_idx: int,
) -> int:
    """Drop the COMPLETED work_ticket_step rows of the pool's tickets after a
    run-preflight edit, returning the number deleted.

    The complement of `assert_pool_preflight_editable`: once the gate has let an
    edit through and the blob is rewritten, any samplesheet a prior
    `bcl_convert_prep` already produced is stale (it was built from the pre-edit
    lanes). Its COMPLETED progress row must go — otherwise a
    `POST /work-ticket/{idx}/run` redrive would fast-forward prep, rebuilding its
    output from the persisted workspace manifest, and re-feed the wrong lanes to
    bcl-convert. Dropping the completed rows forces the redrive to re-run from
    prep against the corrected blob.

    Scoped to pool-scoped tickets: `bcl_convert_prep` is the sole consumer of the
    preflight blob, so per-prep_sample tickets for other workflows are correctly
    left untouched. Safe to run unconditionally — the edit gate guarantees no pool
    ticket is in-flight or completed here, so every completed step row belongs to a
    failed/no_data ticket with no live job. Non-completed rows are left for the
    /run redrive's own reset. Must run inside the caller's transaction, alongside
    the blob write, so edit + invalidation commit atomically."""
    return _rowcount(
        await conn.execute(
            "DELETE FROM qiita.work_ticket_step"
            " WHERE state = 'completed'"
            "   AND work_ticket_idx IN ("
            "       SELECT work_ticket_idx FROM qiita.work_ticket"
            "        WHERE sequenced_pool_idx = $1)",
            sequenced_pool_idx,
        )
    )


async def delete_sequenced_pool_cascade(
    conn: asyncpg.Connection,
    sequenced_pool_idx: int,
) -> dict[str, int]:
    """Tear down every Postgres row owned by a sequenced_pool, in FK-dependency
    order, ending with the `qiita.sequenced_pool` row itself. Must run inside
    the caller's transaction; the caller must have already gated via
    `assert_sequenced_pool_deletable`.

    A prep_sample-referencing FK in the subtree is ON DELETE RESTRICT, and its rows
    are cleared before prep_sample, unless they die with the prep_sample (ON DELETE
    CASCADE, as `sequence_range`'s and `assembly_membership`'s do) or are retired by
    it (ON DELETE SET NULL: the published-handle tables below).
    Order:
      work_ticket (pool- and sample-scoped; → work_ticket_step CASCADEs) →
      prep_sample_metadata → prep_sample_field_exception → prep_sample_to_study →
      sequenced_sample (breaks the composite FK to prep_sample) →
      block cover-map: the block-scoped work_tickets (block tickets carry NULL
        pool/sample idxs — a CHECK — so the pool-/sample-scoped work_ticket delete
        above cannot reach them) then the blocks themselves (→ block_member
        CASCADEs; a block is planned per (pool, mask/alignment), so every block
        covering one of this pool's samples is this pool's) →
      mask_sample + alignment_sample + assembly_sample + amplicon_sample +
        sylph_sample (per-(mask/alignment/assembly/amplicon/sylph, prep_sample)
        completion gates) →
      assembly_membership.genome_idx detach + the assembly genomes it pointed at →
      prep_sample (→ sequence_range and assembly_membership CASCADE) →
      sequenced_pool.

    `qiita.genome` is cleared here, for its assembly-origin rows. Each prep_sample's
    assembled subjects mint a qiita-origin genome
    (`repositories.assembly.assembly_genome_source_id`), whose `prep_sample_idx` is
    ON DELETE RESTRICT, so an assembled pool is undeletable without this step. The
    detach-then-delete order is forced in both directions:
    `assembly_membership.genome_idx` has a bare FK (NO ACTION), so the genome delete
    is blocked while rows point at it; and `genome.prep_sample_idx` RESTRICTs, so the
    prep_sample delete is blocked while the genome exists. `assembly_membership`
    itself needs no delete — its `prep_sample_idx` CASCADEs with the prep_sample.

    The genome delete is scoped `NOT EXISTS (... feature_genome ...)`: a reference
    load may declare qiita-source genomes (`_validate_genome_map` accepts them), and
    such a genome carries a `prep_sample_idx` too, so it falls inside this predicate
    while a reference's `feature_genome` rows still point at it. Dropping the
    reference's claim is not this delete's call. `assert_sequenced_pool_deletable`
    refuses such a pool up front, so the skip here never leaves the prep_sample
    delete to raise mid-cascade.

    `qiita.exported_feature.genome_idx` is ON DELETE SET NULL with a BEFORE UPDATE
    trigger that force-retires the row, so deleting an assembly genome retires any
    published `QF<n>` handle naming it. `qiita.reference_exclusion.genome_idx` has no
    FK at all, so a curator's block on a deleted assembly genome survives pointing at
    an identity that never returns — `genome_idx` is GENERATED ALWAYS AS IDENTITY, and
    a re-assembly mints a fresh one.

    `qiita.exported_identifier.prep_sample_idx` (a published `QM<n>` handle naming
    the prep_sample under a mask or an alignment) and
    `qiita.exported_prep_sample.prep_sample_idx` (the prep_sample's own `QL<n>`) are
    ON DELETE SET NULL as well: a BEFORE DELETE trigger on prep_sample writes the
    biosample's accession and public handle onto each row, and a retire trigger
    retires it when the FK action nulls the column, so the handle keeps resolving,
    as retired.

    Returns the per-table delete counts for the caller's response. The derived
    deletes are not surfaced — gate rows, the block cover map, the assembly
    genome_idx detach and the genome delete itself: internal cleanup, not primary
    counts."""
    prep_sample_idxs = await fetch_pool_prep_sample_idxs(conn, sequenced_pool_idx)

    work_ticket_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.work_ticket"
            " WHERE sequenced_pool_idx = $1 OR prep_sample_idx = ANY($2::bigint[])",
            sequenced_pool_idx,
            prep_sample_idxs,
        )
    )
    metadata_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.prep_sample_metadata WHERE prep_sample_idx = ANY($1::bigint[])",
            prep_sample_idxs,
        )
    )
    field_exception_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.prep_sample_field_exception"
            " WHERE prep_sample_idx = ANY($1::bigint[])",
            prep_sample_idxs,
        )
    )
    study_link_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.prep_sample_to_study WHERE prep_sample_idx = ANY($1::bigint[])",
            prep_sample_idxs,
        )
    )
    sequenced_sample_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.sequenced_sample WHERE sequenced_pool_idx = $1",
            sequenced_pool_idx,
        )
    )
    # Bulk-block cover-map. block_member.prep_sample_idx is ON DELETE RESTRICT, and
    # the block-scoped work_tickets that own the blocks carry NULL pool/sample idxs
    # (work_ticket_scope_target_consistent CHECK), so the pool-/sample-scoped
    # work_ticket delete above cannot reach them. Tear the blocks down here: their
    # work_tickets first (work_ticket.block_idx is NO ACTION, so it must precede the
    # block delete; this CASCADEs work_ticket_step), then the blocks (→ block_member
    # CASCADEs; block.work_ticket_idx is SET NULL). A block is planned per
    # (pool, mask/alignment), so every block covering one of this pool's samples is
    # this pool's — deleting them whole is correct.
    block_idxs = [
        r["block_idx"]
        for r in await conn.fetch(
            "SELECT DISTINCT block_idx FROM qiita.block_member"
            " WHERE prep_sample_idx = ANY($1::bigint[])",
            prep_sample_idxs,
        )
    ]
    if block_idxs:
        await conn.execute(
            "DELETE FROM qiita.work_ticket WHERE block_idx = ANY($1::bigint[])",
            block_idxs,
        )
        await conn.execute(
            "DELETE FROM qiita.block WHERE block_idx = ANY($1::bigint[])",
            block_idxs,
        )
    # Per-(mask/alignment/assembly/amplicon, prep_sample) completion gates. Each
    # prep_sample_idx FK is ON DELETE RESTRICT, so any live gate row would block
    # the prep_sample delete below — an unhandled ForeignKeyViolationError out of a
    # force-delete that has already purged the pool's DuckLake rows, which the
    # Postgres rollback does not restore. Clear them here (after sequenced_sample,
    # before prep_sample). A new gate table of this shape belongs in this list.
    await conn.execute(
        "DELETE FROM qiita.mask_sample WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    await conn.execute(
        "DELETE FROM qiita.alignment_sample WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    await conn.execute(
        f"DELETE FROM {ASSEMBLY_SAMPLE_TABLE} WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    await conn.execute(
        f"DELETE FROM {AMPLICON_SAMPLE_TABLE} WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    await conn.execute(
        f"DELETE FROM {SYLPH_SAMPLE_TABLE} WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    # Detach before deleting the genomes: the FK is NO ACTION, so a genome with a
    # live assembly_membership row cannot be deleted. The membership rows themselves
    # CASCADE with prep_sample below.
    await conn.execute(
        "UPDATE qiita.assembly_membership SET genome_idx = NULL"
        " WHERE prep_sample_idx = ANY($1::bigint[])",
        prep_sample_idxs,
    )
    # Scoped to genomes no reference claims — see the NOT EXISTS rationale above.
    await conn.execute(
        "DELETE FROM qiita.genome g"
        " WHERE g.prep_sample_idx = ANY($1::bigint[])"
        "   AND NOT EXISTS ("
        "     SELECT 1 FROM qiita.feature_genome fg WHERE fg.genome_idx = g.genome_idx"
        "   )",
        prep_sample_idxs,
    )
    prep_sample_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.prep_sample WHERE idx = ANY($1::bigint[])",
            prep_sample_idxs,
        )
    )
    await conn.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", sequenced_pool_idx)

    return {
        "sequenced_sample_deleted": sequenced_sample_deleted,
        "prep_sample_deleted": prep_sample_deleted,
        "metadata_deleted": metadata_deleted,
        "field_exception_deleted": field_exception_deleted,
        "study_link_deleted": study_link_deleted,
        "work_ticket_deleted": work_ticket_deleted,
    }


def reap_staged_reads(staging_root: Path | None, prep_sample_idxs: list[int]) -> int:
    """Best-effort removal of the durable staged read copies a deleted pool's
    prep_samples produced, returning the number of copies removed.

    A read-storage job writes each prep_sample's reads once to
    `{staging_root}/reads/{prep_sample_idx}/read.parquet`, a directory of parts; a
    copy written before reads were stored as parts is one file. That path is the
    stable, prep_sample-addressable input the repeatable read-mask workflow binds. When
    the pool is purged those copies are orphaned alongside the DuckLake rows, so we
    remove them here. An ENA import also keeps a record of where a copy's reads
    came from beside it (`compute_read_source_path`); we unlink that too, then drop
    the now-empty per-prep_sample directory.

    Best-effort by design — a missing file is success (idempotent: a retry, or a
    pool whose reads never landed, removes nothing) and a per-prep_sample filesystem
    error is logged and skipped rather than raised: the Postgres + DuckLake
    teardown is the authoritative delete; leaking a stale Parquet must never fail
    it. No-op when `staging_root` is None (CP-only/dev, no shared scratch)."""
    if staging_root is None:
        return 0
    reaped = 0
    for prep_sample_idx in prep_sample_idxs:
        path = compute_reads_staging_path(staging_root, prep_sample_idx)
        try:
            try:
                remove_parquet_source(path)
                reaped += 1
            except FileNotFoundError:
                pass  # already gone — idempotent
            compute_read_source_path(staging_root, prep_sample_idx).unlink(missing_ok=True)
            # Drop the now-empty `{prep_sample_idx}/` dir; ignore if it still
            # holds other artifacts or was never created.
            parent = path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError as exc:
            logger.warning(
                "reap_staged_reads: could not remove %s for prep_sample %d: %s",
                path,
                prep_sample_idx,
                exc,
            )
    return reaped
