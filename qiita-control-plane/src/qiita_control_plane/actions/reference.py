"""Reference-row mutations callable from both routes and the runner.

The runner (in-process) and the PATCH /reference/{idx}/status route share
this transition logic so the validation matrix and TOCTOU-safe UPDATE
have one home.
"""

from __future__ import annotations

import asyncpg
from qiita_common.api_paths import URL_ALIGNMENT_DEFINITION_STATUS
from qiita_common.models import (
    INDEX_TYPE_KREPP,
    NON_TERMINAL_WORK_TICKET_STATES,
    TERMINAL_WORK_TICKET_STATES,
    VALID_STATUS_TRANSITIONS,
    ReferenceIndexState,
    ReferenceResponse,
    ReferenceStatus,
)
from qiita_common.qc_metrics import MARKER_REFERENCE_IDX_KEYS

from ..repositories import row_lock_clause

# Column projection backing every ReferenceResponse. Imported by
# routes/reference.py too, so the two callers can't drift (they previously
# kept hand-synced copies).
REFERENCE_RETURNING = (
    "reference_idx, name, version, kind, status, is_host, created_by_idx, created_at"
)


class ReferenceNotFound(Exception):
    """Raised when the reference_idx doesn't exist."""


# Work-ticket states that block a reference delete. In-flight states block
# unconditionally (a running job is reading/writing the reference's data);
# terminal states block only without `force` (a completed test run is exactly
# what an admin purging a test reference wants gone).
#
# Between them these cover EVERY state, which is the point: a state in neither
# arm is invisible to the gate, and since the cascade below is state-blind, the
# delete would proceed unforced and purge its tickets anyway.
_WORK_TICKET_IN_FLIGHT_STATES = NON_TERMINAL_WORK_TICKET_STATES
_WORK_TICKET_TERMINAL_STATES = TERMINAL_WORK_TICKET_STATES


class ReferenceDeleteBlocked(Exception):
    """Raised when a reference cannot be deleted. `alignment_definitions` and
    `genome_derivations`, `krepp_builds` (krepp builds not yet removed) and
    `data_type_metrics` block unconditionally (even with force); `in_flight` work
    tickets always block; `terminal` work tickets block only when the caller did not
    pass force=True."""

    def __init__(
        self,
        *,
        reference_idx: int,
        in_flight: int,
        terminal: int,
        alignment_definitions: int = 0,
        genome_derivations: int = 0,
        krepp_builds: int = 0,
        data_type_metrics: int = 0,
    ) -> None:
        self.reference_idx = reference_idx
        self.in_flight = in_flight
        self.terminal = terminal
        self.alignment_definitions = alignment_definitions
        self.genome_derivations = genome_derivations
        self.krepp_builds = krepp_builds
        self.data_type_metrics = data_type_metrics
        # Alignment definitions, genome derivations and krepp builds all block even with
        # force; alignment definitions are the one the operator most needs to act on, so
        # they are reported first when present. The DuckLake
        # `alignment` rows are keyed on `feature_idx`, which this delete would
        # orphan-GC, and no route deletes a completed alignment's rows, so a
        # reference that has been aligned against is kept.
        if alignment_definitions:
            reason = (
                f"{alignment_definitions} alignment definition(s) align against it; "
                "their DuckLake `alignment` rows are keyed on this reference's features "
                "and no route deletes a completed alignment's rows, so a reference "
                "that has been aligned against cannot be deleted, with or without "
                "force. Deprecating the alignment "
                f"(PATCH {URL_ALIGNMENT_DEFINITION_STATUS}) does not change that"
            )
        elif genome_derivations:
            # The COMMENT on qiita.genome_derivation.asserted_by_reference_idx says why
            # a derivation holds its reference.
            reason = (
                f"it asserts {genome_derivations} genome derivation(s) "
                "(qiita.genome_derivation), so it cannot be deleted, with or without force"
            )
        elif krepp_builds:
            reason = (
                f"{krepp_builds} krepp build(s) of it are not removed; the delete would "
                "take the master copy under PATH_DERIVED with it, and Qiita cannot rebuild "
                "a krepp index. Force does not override this; remove each build first "
                "(`qiita-admin krepp-index remove`)"
            )
        elif data_type_metrics:
            reason = (
                f"{data_type_metrics} data_type QC metric(s) record it as a marker reference; "
                "they are kept with their check, so it cannot be deleted, with or without force"
            )
        elif in_flight:
            reason = (
                f"{in_flight} in-flight work ticket(s) "
                f"({'/'.join(_WORK_TICKET_IN_FLIGHT_STATES)}) reference it; "
                "wait for them to finish or cancel them"
            )
        else:
            reason = (
                f"{terminal} terminal work ticket(s) "
                f"({'/'.join(_WORK_TICKET_TERMINAL_STATES)}) reference it; "
                "re-issue with force=true to delete them too"
            )
        super().__init__(f"Reference {reference_idx} cannot be deleted: {reason}")


def _rowcount(status: str) -> int:
    """Parse the affected-row count out of an asyncpg command tag
    (e.g. 'DELETE 5' → 5). Returns 0 for an unparseable tag rather than
    raising — the count is informational, not a control signal."""
    try:
        return int(status.rsplit(" ", 1)[1])
    except IndexError, ValueError:
        return 0


async def assert_reference_deletable(
    conn: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    *,
    force: bool,
    hold: bool = False,
) -> str:
    """Existence + gating precheck for a reference delete.

    Returns the reference's current status on success. Raises
    ReferenceNotFound if it doesn't exist, or ReferenceDeleteBlocked if work
    tickets reference it (by `reference_idx` or an `action_context` marker key:
    in-flight always; terminal unless force), or if any alignment definition aligns
    against it, it asserts any genome derivation or a data_type metric names it (all
    always, even with force). Run this
    *before* any destructive step so a blocked delete touches nothing.

    `hold=True` locks the reference row until the caller's transaction ends, which must
    be a READ COMMITTED one (under REPEATABLE READ the counts after the wait would not
    see what the wait was for). An INSERT of a row whose foreign key names the reference
    (a work ticket, a genome derivation) takes a key-share lock on it: one that has not
    committed yet makes this wait and then count its row, and one that starts later
    waits for the delete. A write that leaves no such lock is not held out: a change to
    an existing ticket's state, or an alignment definition, whose reference is JSON."""
    lock = row_lock_clause(conn, "update" if hold else None)
    status = await conn.fetchval(
        f"SELECT status FROM qiita.reference WHERE reference_idx = $1{lock}", reference_idx
    )
    if status is None:
        raise ReferenceNotFound(reference_idx)
    rows = await conn.fetch(
        "SELECT state, count(*) AS n FROM qiita.work_ticket"
        " WHERE reference_idx = $1 GROUP BY state",
        reference_idx,
    )
    counts = {r["state"]: r["n"] for r in rows}
    in_flight = sum(counts.get(s, 0) for s in _WORK_TICKET_IN_FLIGHT_STATES)
    # prep_sample-scoped verify-data-type tickets carry their marker references only in
    # action_context, so work_ticket.reference_idx is NULL for them.
    in_flight += await conn.fetchval(
        "SELECT count(*) FROM qiita.work_ticket WHERE state = ANY($2::qiita.work_ticket_state[])"
        " AND EXISTS (SELECT 1 FROM jsonb_each_text(action_context) c"
        "  WHERE c.key = ANY($3::text[]) AND c.value = $1::text)",
        str(reference_idx),
        list(_WORK_TICKET_IN_FLIGHT_STATES),
        list(MARKER_REFERENCE_IDX_KEYS.values()),
    )
    terminal = sum(counts.get(s, 0) for s in _WORK_TICKET_TERMINAL_STATES)
    # Align-block work tickets are block-scoped and leave work_ticket.reference_idx
    # NULL, so the gate above cannot see them — the reference↔alignment link lives
    # only in alignment_definition.params (JSON `reference_idx`, an int; there is no
    # FK). Gate on that row directly: it is the durable record that an alignment was
    # built against this reference, and it outlives the (transient) work tickets.
    # This blocks EVEN WITH force: ReferenceDeleteBlocked says why.
    alignment_definitions = await conn.fetchval(
        "SELECT count(*) FROM qiita.alignment_definition"
        " WHERE (params->>'reference_idx')::bigint = $1",
        reference_idx,
    )
    genome_derivations = await conn.fetchval(
        "SELECT count(*) FROM qiita.genome_derivation WHERE asserted_by_reference_idx = $1",
        reference_idx,
    )
    # Tickets fixed to a krepp build (work_ticket.reference_index_idx) are not
    # scoped to the reference, so the reference_idx gate above cannot see them; a
    # build is removed only once none of them runs on it
    # (repositories.reference_index.remove_krepp_build), so "every build removed"
    # covers them. Blocks even with force.
    krepp_builds = await conn.fetchval(
        "SELECT count(*) FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND state <> $3",
        reference_idx,
        INDEX_TYPE_KREPP,
        ReferenceIndexState.REMOVED.value,
    )
    # The metric table's FKs would refuse the delete too, but only after the data plane's
    # data is gone.
    data_type_metrics = await conn.fetchval(
        "SELECT count(*) FROM qiita.prep_sample_data_type_metric"
        " WHERE $1 IN (marker_16s_reference_idx, marker_18s_reference_idx,"
        "              marker_23s_28s_reference_idx, marker_5s_5_8s_reference_idx)",
        reference_idx,
    )
    if (
        alignment_definitions
        or genome_derivations
        or krepp_builds
        or data_type_metrics
        or in_flight
        or (terminal and not force)
    ):
        raise ReferenceDeleteBlocked(
            reference_idx=reference_idx,
            in_flight=in_flight,
            terminal=terminal,
            alignment_definitions=alignment_definitions,
            genome_derivations=genome_derivations,
            krepp_builds=krepp_builds,
            data_type_metrics=data_type_metrics,
        )
    return status


async def delete_reference_cascade(
    conn: asyncpg.Connection,
    reference_idx: int,
) -> dict[str, int]:
    """Tear down every Postgres row owned by a reference, in FK-dependency
    order, ending with the `qiita.reference` row itself. Must run inside the
    caller's transaction; the caller must have already gated via
    `assert_reference_deletable`.

    The schema uses ON DELETE RESTRICT throughout (no cascades), so order is
    explicit: work_ticket (→ work_ticket_step CASCADEs) → reference_index →
    reference_membership → annotation_to_term → reference_annotation → orphan
    annotation_term → orphan feature_genome/feature → orphan genome → reference.
    Features, genomes and terms are deleted only when *orphaned* — claimed by
    nothing that outlives this delete — so a shared one survives. A feature has one
    claim from outside the reference graph: `qiita.assembly_membership`, which keeps
    an assembled contig's feature whatever happens to the reference.

    Returns the per-table delete counts for the caller's response."""
    # Orphan features: this reference's features that nothing else claims.
    #
    # A reference claims a feature in TWO ways, and both count: as a member
    # (reference_membership — a whole sequence, indexed and aligned against) or as
    # an annotated interval (reference_annotation — a SynDNA insert on its plasmid,
    # minted its own feature_idx but deliberately kept OUT of membership). Reading
    # only membership here would leave every annotated feature_idx behind forever,
    # referenced by nothing; reading only membership on the *right* side of the
    # EXCEPT would delete a feature another reference still annotates.
    #
    # reference_annotation.parent_feature_idx is a third FK on qiita.feature and is on
    # neither side, resting on an ingest invariant rather than a constraint: the parent
    # is resolved from the same reference's own feature map (mint_annotation_features),
    # so a parent always carries that reference's membership row and the right side
    # covers it there.
    #
    # assembly_membership is a claim from OUTSIDE the reference graph, and appears on
    # the RIGHT side only. An assembled contig is minted through the same mint-features
    # path and the same canonical hash as a reference sequence, so a contig whose bytes
    # match a reference sequence collapses to one feature_idx. The FK declares no
    # ON DELETE action, so deleting a feature an assembly still claims raises
    # ForeignKeyViolationError and aborts the whole cascade. It is absent from the LEFT
    # side because an assembly claim carries no reference_idx — this reference does not
    # own it and deleting this reference does not release it.
    #
    # Computed before the DELETEs below (the EXCEPT needs this reference's rows
    # present). The two reference-claim terms MUST match the data-plane orphan
    # computation in qiita-data-plane's crate::flight_service::lake_edit::delete_reference —
    # the two stores GC the same features independently, so a change to either query must
    # change the other or sequences/features desync across stores. The assembly term is
    # deliberately Postgres-only: an assembly's contig bytes land in
    # qiita_lake.assembled_sequence(_chunks) once its assembly_load step has run, so
    # dropping the qiita_lake.reference_sequences copy of a feature no reference claims
    # leaves the assembly's own copy resolvable, keyed by the qiita.feature row this
    # query retains.
    #
    # The assembly term is scoped to `claimed` rather than reading the table whole:
    # unlike the other two it has no reference_idx to filter on, and assembly_membership
    # grows per (prep_sample x run x contig). The IN keeps it on an index-only scan of
    # assembly_membership(feature_idx), so the cost tracks the size of THIS reference,
    # not of every assembly ever loaded. Measured on Postgres 17.10, 1M
    # assembly_membership rows and 50k members in the deleted reference: 158 ms scoped
    # against 844 ms reading the table whole.
    orphan_features = [
        r["feature_idx"]
        for r in await conn.fetch(
            "WITH claimed AS ("
            "  SELECT feature_idx FROM qiita.reference_membership WHERE reference_idx = $1"
            "  UNION"
            "  SELECT feature_idx FROM qiita.reference_annotation WHERE reference_idx = $1)"
            "  SELECT feature_idx FROM claimed"
            " EXCEPT"
            " ( SELECT feature_idx FROM qiita.reference_membership WHERE reference_idx <> $1"
            "  UNION"
            "  SELECT feature_idx FROM qiita.reference_annotation WHERE reference_idx <> $1"
            "  UNION"
            "  SELECT am.feature_idx FROM qiita.assembly_membership am"
            "   WHERE am.feature_idx IN (SELECT feature_idx FROM claimed))",
            reference_idx,
        )
    ]

    work_ticket_deleted = _rowcount(
        await conn.execute("DELETE FROM qiita.work_ticket WHERE reference_idx = $1", reference_idx)
    )
    index_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", reference_idx
        )
    )
    membership_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
        )
    )
    # The terms THIS reference cites. Captured BEFORE the junction rows go, because the
    # junction is the only thing that records the citation — after the delete below there
    # is no way back from a reference to the terms it used to name.
    cited_terms = [
        r["annotation_term_idx"]
        for r in await conn.fetch(
            "SELECT DISTINCT l.annotation_term_idx FROM qiita.annotation_to_term l"
            " JOIN qiita.reference_annotation ra ON ra.annotation_idx = l.annotation_idx"
            " WHERE ra.reference_idx = $1",
            reference_idx,
        )
    ]

    # Must precede the reference_annotation delete: annotation_to_term FKs
    # annotation_idx with ON DELETE RESTRICT.
    annotation_term_link_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.annotation_to_term l"
            " USING qiita.reference_annotation ra"
            " WHERE l.annotation_idx = ra.annotation_idx AND ra.reference_idx = $1",
            reference_idx,
        )
    )
    # Must precede the qiita.feature delete below: reference_annotation FKs BOTH
    # feature_idx and parent_feature_idx with ON DELETE RESTRICT, so an orphan
    # feature that is still claimed by one of these rows cannot be removed.
    annotation_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.reference_annotation WHERE reference_idx = $1", reference_idx
        )
    )
    # Orphan terms: a term is GLOBAL (deduplicated on (system, system_id) across every
    # reference), so it goes only once NO annotation anywhere still cites it — the same
    # orphan rule qiita.feature and qiita.genome get.
    #
    # Scoped to the terms THIS reference cited (captured before the junction delete
    # above), not a whole-table sweep: an unscoped DELETE would make the returned count
    # unattributable to this reference, and would quietly become this endpoint's
    # responsibility to GC terms leaked by some other path.
    annotation_term_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.annotation_term t"
            " WHERE t.annotation_term_idx = ANY($1::bigint[])"
            "   AND NOT EXISTS ("
            "     SELECT 1 FROM qiita.annotation_to_term l"
            "     WHERE l.annotation_term_idx = t.annotation_term_idx)",
            cited_terms,
        )
    )

    if orphan_features:
        # Capture the genomes these features mapped to before deleting the
        # junction rows, so we can GC any genome left with no features.
        candidate_genomes = [
            r["genome_idx"]
            for r in await conn.fetch(
                "SELECT DISTINCT genome_idx FROM qiita.feature_genome"
                " WHERE feature_idx = ANY($1::bigint[])",
                orphan_features,
            )
        ]
        await conn.execute(
            "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])",
            orphan_features,
        )
        await conn.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
            orphan_features,
        )
        if candidate_genomes:
            await conn.execute(
                "DELETE FROM qiita.genome g WHERE g.genome_idx = ANY($1::bigint[])"
                " AND NOT EXISTS ("
                "   SELECT 1 FROM qiita.feature_genome fg WHERE fg.genome_idx = g.genome_idx"
                ")",
                candidate_genomes,
            )

    await conn.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)

    return {
        "membership_deleted": membership_deleted,
        "annotation_deleted": annotation_deleted,
        "annotation_term_link_deleted": annotation_term_link_deleted,
        "annotation_term_deleted": annotation_term_deleted,
        "index_deleted": index_deleted,
        "work_ticket_deleted": work_ticket_deleted,
        "orphan_feature_count": len(orphan_features),
    }


class IllegalStatusTransition(Exception):
    """Raised when the current status can't transition to the target."""

    def __init__(self, *, current: str | None, target: ReferenceStatus) -> None:
        super().__init__(f"Cannot transition from {current!r} to {target!r}")
        self.current = current
        self.target = target


async def transition_reference_status(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    target: ReferenceStatus,
) -> ReferenceResponse:
    """Atomically transition a reference's status, validated against
    qiita_common.models.VALID_STATUS_TRANSITIONS.

    Raises ReferenceNotFound if the row doesn't exist; IllegalStatusTransition
    if no source status maps to `target`, or if the row is in a state that
    cannot reach `target`.
    """
    valid_sources = [
        str(src) for src, targets in VALID_STATUS_TRANSITIONS.items() if target in targets
    ]
    if not valid_sources:
        raise IllegalStatusTransition(current=None, target=target)

    row = await pool.fetchrow(
        "UPDATE qiita.reference SET status = $1"
        " WHERE reference_idx = $2 AND status = ANY($3::text[])"
        f" RETURNING {REFERENCE_RETURNING}",
        str(target),
        reference_idx,
        valid_sources,
    )
    if row is not None:
        return ReferenceResponse(**dict(row))

    current = await pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        reference_idx,
    )
    if current is None:
        raise ReferenceNotFound(reference_idx)
    raise IllegalStatusTransition(current=current, target=target)
