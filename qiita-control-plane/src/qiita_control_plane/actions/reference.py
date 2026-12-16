"""Reference-row mutations callable from both routes and the runner.

The runner (in-process) and the PATCH /reference/{idx}/status route share
this transition logic so the validation matrix and TOCTOU-safe UPDATE
have one home.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import asyncpg
from qiita_common.api_paths import (
    URL_ALIGNMENT_DEFINITION_STATUS,
    URL_MASK_DEFINITION_STATUS,
    URL_PROCESSING_STATUS,
)
from qiita_common.models import (
    INDEX_TYPE_KREPP,
    NON_TERMINAL_WORK_TICKET_STATES,
    TERMINAL_WORK_TICKET_STATES,
    VALID_STATUS_TRANSITIONS,
    MaskDefinitionStatus,
    ProcessingStatus,
    ReferenceIndexState,
    ReferenceResponse,
    ReferenceStatus,
)
from qiita_common.sylph_constants import SYLPH_REFERENCE_IDX_BINDING

from ..definition_similarity import (
    is_definition_ref,
    mask_syndna_setting,
)
from ..repositories import require_transaction, row_lock_clause
from ..repositories.mask_definition import RESOLVED_SYNDNA_KEY, SYNDNA_REFERENCE_IDX_KEY

# Column projection backing every ReferenceResponse. Imported by
# routes/reference.py too, so the two callers can't drift (they previously
# kept hand-synced copies).
REFERENCE_RETURNING = (
    "reference_idx, name, version, kind, status, is_host, created_by_idx, created_at"
)


class ReferenceNotFound(Exception):
    """Raised when the reference_idx doesn't exist."""


# A run's or a read mask's settings (`qiita.processing.params`,
# `qiita.mask_definition.params`) name a reference by a top-level key ending here
# (`sortmerna_reference_idx`, `host_rype_reference_idx`), or, for a mask, under
# `resolved_syndna`. A suffix rather than a list of keys, so a reference setting a
# workflow adds is gated without a change here.
_REFERENCE_SETTING_SUFFIX = "reference_idx"


def _names_reference_sql(value_text: str) -> str:
    """A SQL predicate: true when `value_text` reads as a number equal to `$1`, NULL when it
    does not read as one. It counts every spelling `::bigint` accepts ("17", " 17", "+17",
    "0x11", "1_7"), as the readers' casts do (`SYNDNA_REFERENCE_SQL`, the host-key reads in
    `repositories/sequencing_run.py`), and any equal number (17.0, "1.7e1"), which is more
    than those resolve. The sylph readers, which read a ticket's `action_context`, cast
    nothing: they take a JSON number with a whole value (17, 17.0). A value of any other
    shape, or one too long for `numeric`, is skipped rather than a cast error for every
    delete. `pg_input_is_valid`, and `numeric`'s non-decimal spellings, need Postgres 16 or
    later."""
    return (
        f"CASE WHEN pg_input_is_valid({value_text}, 'numeric')"
        f" THEN ({value_text})::numeric = $1::bigint END"
    )


_SETTING_NAMES_REFERENCE_SQL = (
    "EXISTS (SELECT 1 FROM jsonb_each(params) s WHERE right(s.key, length($2)) = $2"
    f" AND {_names_reference_sql("s.value #>> '{}'")})"
)
_NAMES_SYNDNA_REFERENCE_SQL = _names_reference_sql(
    f"params->'{RESOLVED_SYNDNA_KEY}'->>'{SYNDNA_REFERENCE_IDX_KEY}'"
)


class NamedReferenceMissing(ValueError):
    """Settings being minted, returned to active or edited name references that do not exist."""

    def __init__(self, reference_idxs: list[int]) -> None:
        self.reference_idxs = reference_idxs
        super().__init__(f"the settings name references {reference_idxs}, which do not exist")


class MalformedReferenceSetting(ValueError):
    """Settings name a reference by something other than a reference_idx."""

    def __init__(self, malformed: Mapping[str | tuple[str, str], Any]) -> None:
        self.malformed = {_setting_name(k): v for k, v in malformed.items()}
        super().__init__(
            "the settings name references by values that are not reference_idxs: "
            + ", ".join(f"{k}={v!r}" for k, v in sorted(self.malformed.items()))
        )


def _setting_name(key: str | tuple[str, str]) -> str:
    """A `named_reference_settings` key as text. A path reads `resolved_syndna["reference_idx"]`,
    which no top-level key's name can equal."""
    if isinstance(key, tuple):
        head, leaf = key
        return f'{head}["{leaf}"]'
    return key


def named_reference_settings(params: Mapping[str, Any]) -> dict[str | tuple[str, str], Any]:
    """Each setting of a run's, mask's or alignment's settings that names a reference, by
    key, with its value as stored, whatever its shape. A top-level key set to None names
    no reference and is left out. A mask's SynDNA reference is keyed as
    `mask_syndna_setting` gives it."""
    named: dict[str | tuple[str, str], Any] = {
        k: v for k, v in params.items() if k.endswith(_REFERENCE_SETTING_SUFFIX) and v is not None
    }
    syndna = mask_syndna_setting(params)
    if syndna is not None:
        key, value = syndna
        named[key] = value
    return named


async def hold_named_references(
    conn: asyncpg.Connection,
    params: Mapping[str, Any],
    *,
    already_named: Mapping[str, Any] | None = None,
) -> None:
    """Key-share lock each reference that `params` names, for the caller's transaction, so a
    reference delete waits for the write and then counts it (`assert_reference_deletable`).
    Raises `MalformedReferenceSetting` for a value that is not a reference_idx, and
    `NamedReferenceMissing` for a reference already deleted, unless `already_named` (the
    settings being replaced) names it under the same key: an edit is refused only for what
    it adds. `already_named` is read as stored, so a malformed value there is ignored."""
    require_transaction(conn)
    named = named_reference_settings(params)
    malformed = {
        k: v for k, v in named.items() if not is_definition_ref(v) or k == RESOLVED_SYNDNA_KEY
    }
    if malformed:
        raise MalformedReferenceSetting(malformed)
    if not named:
        return
    held = await conn.fetch(
        "SELECT reference_idx FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])"
        " ORDER BY reference_idx FOR KEY SHARE",
        sorted(set(named.values())),
    )
    found = {r["reference_idx"] for r in held}
    before = named_reference_settings(already_named) if already_named is not None else {}
    missing = {v for k, v in named.items() if v not in found and before.get(k) != v}
    if missing:
        raise NamedReferenceMissing(sorted(missing))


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
    """Raised when a reference cannot be deleted. `alignment_definitions`,
    `genome_derivations`, `derived_references`, `host_filter_profiles`,
    `krepp_builds` (krepp builds not yet removed), `sylph_profiles`, `processing_runs`,
    `read_masks` and `syndna_masks` block unconditionally (even with force); `in_flight`
    work tickets always block;
    `terminal` work tickets block only when the caller did not pass force=True."""

    def __init__(
        self,
        *,
        reference_idx: int,
        in_flight: int,
        terminal: int,
        alignment_definitions: int = 0,
        genome_derivations: int = 0,
        derived_references: int = 0,
        host_filter_profiles: int = 0,
        krepp_builds: int = 0,
        sylph_profiles: int = 0,
        processing_runs: int = 0,
        read_masks: int = 0,
        syndna_masks: int = 0,
    ) -> None:
        self.reference_idx = reference_idx
        self.in_flight = in_flight
        self.terminal = terminal
        self.alignment_definitions = alignment_definitions
        self.genome_derivations = genome_derivations
        self.derived_references = derived_references
        self.host_filter_profiles = host_filter_profiles
        self.krepp_builds = krepp_builds
        self.sylph_profiles = sylph_profiles
        self.processing_runs = processing_runs
        self.read_masks = read_masks
        self.syndna_masks = syndna_masks
        # Alignment definitions are the blocker the operator most needs to act on, so
        # they are reported first when present. The DuckLake `alignment` rows are keyed
        # on `feature_idx`, whose sequences this delete purges, and no route deletes a
        # completed alignment's rows, so a reference that has been aligned against is
        # kept.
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
        elif derived_references:
            reason = (
                f"{derived_references} reference(s) derived from it name it as their"
                " source, and their derivation snapshots refer to it; delete those"
                " first. Force does not override this"
            )
        elif host_filter_profiles:
            reason = (
                f"{host_filter_profiles} host-filter profile(s) name it or have named it;"
                " a profile's change history is kept, so the reference is too. Force"
                " does not override this"
            )
        elif krepp_builds:
            reason = (
                f"{krepp_builds} krepp build(s) of it are not removed; the delete would "
                "take the master copy under PATH_DERIVED with it, and Qiita cannot rebuild "
                "a krepp index. Force does not override this; remove each build first "
                "(`qiita-admin krepp-index remove`)"
            )
        elif sylph_profiles:
            # Ahead of processing_runs, which also counts a sylph run: that reason says
            # deprecating a run lifts its block, which is not so for a sylph run.
            reason = (
                f"{sylph_profiles} sylph profile run(s) name it; their DuckLake"
                " `sylph_profile` rows are keyed on its genomes, which this delete removes"
                " when no other reference holds them, so a reference a sylph run names"
                " cannot be deleted, with or without force"
            )
        elif processing_runs or read_masks or syndna_masks:
            parts = []
            if processing_runs or read_masks:
                parts.append(
                    f"{processing_runs} processing run(s) and {read_masks} read mask(s) name"
                    " it in their settings. An active run or mask stops blocking once"
                    f" deprecated (PATCH {URL_PROCESSING_STATUS} /"
                    f" {URL_MASK_DEFINITION_STATUS}), and a deprecated run once its tickets"
                    " finish"
                )
            if syndna_masks:
                parts.append(
                    f"{syndna_masks} read mask(s) name it as their SynDNA reference, which"
                    " blocks whatever the mask's status"
                )
            reason = ". ".join(parts) + ". Force does not override this"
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
    """Existence + work-ticket gating precheck for a reference delete.

    Returns the reference's current status on success. Raises
    ReferenceNotFound if it doesn't exist, or ReferenceDeleteBlocked if work
    tickets reference it (in-flight always; terminal unless force), if any
    alignment definition aligns against it, if it asserts any genome derivation, if
    any reference was derived from it, if a host-filter profile or profile change
    names it, if a krepp build of it is not removed, if a sylph profile run's params name
    it, or if an active processing run or read mask or a deprecated run with an
    unfinished ticket names it in its settings, or any mask names it as its SynDNA
    reference (all always, even with force). Run this *before* any destructive step so a
    blocked delete touches nothing.

    `hold=True` locks the reference row until the caller's transaction ends, which must be a
    READ COMMITTED one (under REPEATABLE READ the counts after the wait would not see what
    the wait was for). An INSERT of a row whose foreign key names the reference (a work
    ticket, a genome derivation) takes a key-share lock on it, as a run or mask mint, a return
    to active or a settings edit of any definition does on each reference that its settings name
    (`hold_named_references`): one that has not committed yet makes this wait and then count
    its row, and one that starts later waits for the delete. So does a write that reads the
    reference through `routes._helpers.share_reference_row` first (a contig flag or unflag,
    a derive, a profile repoint). A write that leaves no such lock is not held out: a change
    to an existing ticket's state, or an alignment definition's mint, whose reference is
    JSON."""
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
    derived_references = await conn.fetchval(
        "SELECT count(*) FROM qiita.reference_derivation WHERE source_reference_idx = $1",
        reference_idx,
    )
    # A profile names its builds, and a profile change names both sides of a repoint,
    # by RESTRICT foreign key. Counted here (the profiles that name it now or did
    # once) so that the delete is refused before any data is removed, not at the
    # final reference DELETE. Blocks even with force.
    host_filter_profiles = await conn.fetchval(
        "SELECT count(*) FROM ("
        "  SELECT idx FROM qiita.host_filter_profile"
        "  WHERE $1 IN (rype_reference_idx, minimap2_reference_idx)"
        "  UNION"
        "  SELECT host_filter_profile_idx FROM qiita.host_filter_profile_change"
        "  WHERE $1 IN (previous_rype_reference_idx, previous_minimap2_reference_idx,"
        "               rype_reference_idx, minimap2_reference_idx)"
        ") p",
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
    # A sylph-profile ticket is prep_sample-scoped, so the reference_idx gate above
    # cannot see it; the processing params name the reference, as an alignment
    # definition's do. Blocks even with force, for the same reason. The processing-run count
    # below also counts a sylph run (its key ends in `reference_idx`) that is active, or
    # deprecated with an unfinished ticket.
    sylph_profiles = await conn.fetchval(
        f"SELECT count(*) FROM qiita.processing WHERE {_names_reference_sql('params->>$2')}",
        reference_idx,
        SYLPH_REFERENCE_IDX_BINDING,
    )
    # A deprecated run counts while a ticket of it is unfinished: an amplicon ticket
    # leaves work_ticket.reference_idx NULL, so the ticket gate above cannot see it.
    processing_runs = await conn.fetchval(
        "SELECT count(*) FROM qiita.processing p"
        f" WHERE {_SETTING_NAMES_REFERENCE_SQL}"
        "   AND (p.status = $3 OR EXISTS (SELECT 1 FROM qiita.work_ticket wt"
        "        WHERE wt.processing_idx = p.processing_idx AND wt.state::text = ANY($4::text[])))",
        reference_idx,
        _REFERENCE_SETTING_SUFFIX,
        ProcessingStatus.ACTIVE.value,
        list(_WORK_TICKET_IN_FLIGHT_STATES),
    )
    # A mask's SynDNA reference counts whatever the mask's status: the syndna export
    # reads a deprecated mask's inserts from it. A mask naming it both ways counts once,
    # as a SynDNA mask.
    mask_counts = await conn.fetchrow(
        "SELECT"
        f"  count(*) FILTER (WHERE {_NAMES_SYNDNA_REFERENCE_SQL}) AS syndna,"
        f"  count(*) FILTER (WHERE ({_NAMES_SYNDNA_REFERENCE_SQL}) IS NOT TRUE"
        f"                     AND {_SETTING_NAMES_REFERENCE_SQL} AND status = $3) AS other"
        " FROM qiita.mask_definition",
        reference_idx,
        _REFERENCE_SETTING_SUFFIX,
        MaskDefinitionStatus.ACTIVE.value,
    )
    read_masks, syndna_masks = mask_counts["other"], mask_counts["syndna"]
    if (
        alignment_definitions
        or sylph_profiles
        or genome_derivations
        or derived_references
        or host_filter_profiles
        or krepp_builds
        or processing_runs
        or read_masks
        or syndna_masks
        or in_flight
        or (terminal and not force)
    ):
        raise ReferenceDeleteBlocked(
            reference_idx=reference_idx,
            in_flight=in_flight,
            terminal=terminal,
            alignment_definitions=alignment_definitions,
            genome_derivations=genome_derivations,
            derived_references=derived_references,
            host_filter_profiles=host_filter_profiles,
            krepp_builds=krepp_builds,
            sylph_profiles=sylph_profiles,
            processing_runs=processing_runs,
            read_masks=read_masks,
            syndna_masks=syndna_masks,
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
    derivation snapshot → reference_derivation → host_contig_flag_mask_interval →
    host_contig_flag → reference_membership → annotation_to_term →
    reference_annotation → orphan annotation_term → orphan feature_genome →
    orphan genome → reference.

    `qiita.feature` rows are never deleted. The table is the global sequence-hash
    registry, and Postgres does not see every claim on a feature: an amplicon ASV
    byte-identical to a reference sequence shares its `feature_idx`, and its use is
    recorded only in the lake's `amplicon_membership`. Deleting the row would retire
    the ASV's published handle (`exported_feature` is ON DELETE SET NULL) and let a
    re-mint of the hash disagree with the lake.

    Genome links and terms are deleted only when *orphaned* — claimed by nothing
    that outlives this delete — so a shared one survives. A feature has one claim
    Postgres sees from outside the reference graph: `qiita.assembly_membership`.

    Returns the per-table delete counts for the caller's response."""
    # Orphan features: this reference's features that no other reference or assembly claims.
    #
    # A reference claims a feature in TWO ways, and both count: as a member
    # (reference_membership — a whole sequence, indexed and aligned against) or as
    # an annotated interval (reference_annotation — a SynDNA insert on its plasmid,
    # minted its own feature_idx but deliberately kept OUT of membership). Reading
    # only membership on either side would make this set disagree with the lake purge,
    # which reads both, and release the genome links of the wrong features.
    #
    # reference_annotation.parent_feature_idx is on neither side, resting on an ingest
    # invariant rather than a constraint: the parent is resolved from the same
    # reference's own feature map (mint_annotation_features), so a parent always
    # carries that reference's membership row and the membership terms cover it.
    #
    # assembly_membership is a claim from OUTSIDE the reference graph, and appears on
    # the RIGHT side only. An assembled contig is minted through the same mint-features
    # path and the same canonical hash as a reference sequence, so a contig whose bytes
    # match a reference sequence collapses to one feature_idx. A reference built from
    # an assembly's bins links that contig to the bin's qiita-origin genome, which
    # assembly_membership.genome_idx names too (FK, no ON DELETE action): releasing
    # the link would let the genome GC below delete that genome and abort the whole
    # cascade. It is absent from the LEFT side because an assembly claim carries no
    # reference_idx — this reference does not own it and deleting this reference does
    # not release it.
    #
    # Computed before the DELETEs below (the EXCEPT needs this reference's rows
    # present). The two reference-claim terms MUST match the data-plane orphan
    # computation in qiita-data-plane's crate::flight_service::lake_edit::delete_reference,
    # which purges these features' reference sequences from the lake: a change to either
    # query must change the other. The assembly term is deliberately Postgres-only: an
    # assembly's contig bytes land in qiita_lake.assembled_sequence(_chunks) once its
    # assembly_load step has run, so dropping the qiita_lake.reference_sequences copy of a
    # feature no reference claims leaves the assembly's own copy resolvable.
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
    # This reference's own provenance, if it was derived: the snapshot rows name the
    # derivation row. A reference derived FROM this one is refused by the gate.
    await conn.execute(
        "DELETE FROM qiita.reference_derivation_to_host_contig_flag WHERE reference_idx = $1",
        reference_idx,
    )
    await conn.execute(
        "DELETE FROM qiita.reference_derivation_to_genome WHERE reference_idx = $1",
        reference_idx,
    )
    await conn.execute(
        "DELETE FROM qiita.reference_derivation WHERE reference_idx = $1", reference_idx
    )
    # Must precede the membership delete: a flag's composite FK names a member. A
    # flag that a derivation snapshotted is held by that derivation, which the gate
    # refuses. A flag's mask intervals name the flag, so they go first.
    await conn.execute(
        "DELETE FROM qiita.host_contig_flag_mask_interval i USING qiita.host_contig_flag f"
        " WHERE i.host_contig_flag_idx = f.host_contig_flag_idx AND f.reference_idx = $1",
        reference_idx,
    )
    host_contig_flag_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.host_contig_flag WHERE reference_idx = $1", reference_idx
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
    annotation_deleted = _rowcount(
        await conn.execute(
            "DELETE FROM qiita.reference_annotation WHERE reference_idx = $1", reference_idx
        )
    )
    # Orphan terms: a term is GLOBAL (deduplicated on (system, system_id) across every
    # reference), so it goes only once NO annotation anywhere still cites it — the same
    # orphan rule qiita.genome gets.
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
        "host_contig_flag_deleted": host_contig_flag_deleted,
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

    sql = (
        "UPDATE qiita.reference SET status = $1"
        " WHERE reference_idx = $2 AND status = ANY($3::text[])"
    )
    args: list[object] = [str(target), reference_idx, valid_sources]
    if target in (ReferenceStatus.LOADING, ReferenceStatus.HASHING):
        # A reference leaves `pending` one of two ways, and its reference_derivation
        # row says which: a derived one goes straight to `loading` (its membership
        # is copied from an already-minted source), any other hashes and mints
        # first. Each edge needs the matching answer, so neither ingest can run on
        # a reference that belongs to the other.
        derived = "EXISTS" if target == ReferenceStatus.LOADING else "NOT EXISTS"
        sql += (
            f" AND (status <> $4 OR {derived} ("
            "   SELECT 1 FROM qiita.reference_derivation d WHERE d.reference_idx = $2))"
        )
        args.append(str(ReferenceStatus.PENDING))
    row = await pool.fetchrow(f"{sql} RETURNING {REFERENCE_RETURNING}", *args)
    if row is not None:
        return ReferenceResponse(**dict(row))

    current = await pool.fetchval(
        "SELECT status FROM qiita.reference WHERE reference_idx = $1",
        reference_idx,
    )
    if current is None:
        raise ReferenceNotFound(reference_idx)
    raise IllegalStatusTransition(current=current, target=target)
