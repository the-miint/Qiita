"""Study hard-delete: gating precheck + FK-ordered cascade.

A study delete removes, in one Postgres transaction, every sequenced_pool holding
a prep_sample of the study's biosamples (each through
`actions.sequenced_pool.delete_sequenced_pool_cascade`, the pool delete's own
teardown), every biosample linked to the study, and the study's own rows. The
route purges the pools' DuckLake reads before that transaction, as the pool
delete does, and reaps their staged read copies after it commits.

It deletes only what belongs to this study alone. A biosample linked to another
study as well, or a pool holding a prep_sample of a biosample that is not this
study's, refuses the delete rather than being unlinked or split: the delete has no
way to leave the other study whole.

The parent `sequencing_run` of each purged pool stays, as the pool delete leaves
it: a run may hold other pools.
"""

from __future__ import annotations

from dataclasses import dataclass

import asyncpg
from qiita_common.models import NON_TERMINAL_WORK_TICKET_STATES, TERMINAL_WORK_TICKET_STATES
from qiita_common.models.ena_import import BatchItemState

from ..auth.db import rows_affected
from .sequenced_pool import (
    FORCE_DELETE_HINT,
    SequencedPoolDeleteBlocked,
    assert_sequenced_pool_deletable,
    delete_sequenced_pool_cascade,
)

# ENA import item states in which the import may still write into the study it
# names. `downloading` is not among them: its writes into the study are done, and
# the download tickets it waits on are the pools' work tickets, which the pool
# gate counts.
_ENA_IMPORT_ITEM_RUNNING_STATES = (
    BatchItemState.PENDING.value,
    BatchItemState.RESOLVING.value,
    BatchItemState.REGISTERED.value,
)


class StudyNotFound(Exception):
    """Raised when the study_idx doesn't exist."""


class StudyDeleteBlocked(Exception):
    """Raised when a study cannot be deleted; the message says why.

    `forceable` is True only when every reason is one force=true overrides;
    `assert_study_deletable` says which those are."""

    def __init__(self, study_idx: int, reasons: list[str], *, forceable: bool) -> None:
        self.study_idx = study_idx
        self.reasons = reasons
        self.forceable = forceable
        tail = FORCE_DELETE_HINT if forceable else ""
        super().__init__(f"Study {study_idx} cannot be deleted: {'; '.join(reasons)}{tail}")


@dataclass(frozen=True)
class StudyDeletePlan:
    """What a study delete removes, as the gate read it."""

    sequenced_pool_idxs: list[int]
    prep_sample_idxs: list[int]
    biosample_idxs: list[int]


async def assert_study_deletable(
    conn: asyncpg.Pool | asyncpg.Connection,
    study_idx: int,
    *,
    force: bool,
) -> StudyDeletePlan:
    """Existence + gating precheck for a study delete.

    Returns the plan on success. Raises StudyNotFound, or StudyDeleteBlocked
    naming every reason found. Always refused, force or not:
      * a biosample of the study is also linked to another study;
      * a sequenced pool of the study holds a prep_sample whose biosample is not
        linked to this study;
      * a prep_sample of the study's biosamples is in no sequenced pool (only the
        pool purge removes a prep_sample and its reads);
      * a child study names it as its parent;
      * the study or one of its biosamples has a recorded submission attempt
        (`last_submission_at`). Qiita's submission subsystem records one; on a
        biosample a wet_lab_admin's PATCH can write it too. An accession with no
        recorded attempt was submitted outside Qiita (the column comment on
        qiita.biosample);
      * an ENA import naming it, by study_idx or by accession, is still running;
      * an in-flight work ticket on the study, and each pool's unconditional
        blocks (`assert_sequenced_pool_deletable`).
    Refused unless force: terminal work tickets on the study, an accession on
    the study or a biosample (or an ena_experiment row of one), and each pool's
    soft blocks.

    Run it before any destructive step, and again inside the teardown
    transaction with force=True."""
    study = await conn.fetchrow(
        "SELECT ena_study_accession, bioproject_accession, last_submission_at"
        " FROM qiita.study WHERE idx = $1",
        study_idx,
    )
    if study is None:
        raise StudyNotFound(study_idx)

    hard: list[str] = []
    soft: list[str] = []

    # Retired links included: a retired link is still the study's record of the
    # biosample, and its FK RESTRICTs the study delete. Each list in the plan is
    # sorted, so the route's comparison of the precheck's plan with the
    # re-gate's compares sets.
    biosample_idxs = [
        r["biosample_idx"]
        for r in await conn.fetch(
            "SELECT biosample_idx FROM qiita.biosample_to_study"
            " WHERE study_idx = $1 ORDER BY biosample_idx",
            study_idx,
        )
    ]
    shared = await conn.fetchval(
        "SELECT count(DISTINCT biosample_idx) FROM qiita.biosample_to_study"
        " WHERE biosample_idx = ANY($1::bigint[]) AND study_idx <> $2",
        biosample_idxs,
        study_idx,
    )
    if shared:
        hard.append(f"{shared} of its biosample(s) are also linked to another study")

    prep_rows = await conn.fetch(
        "SELECT ps.idx AS prep_sample_idx, ss.sequenced_pool_idx"
        "  FROM qiita.prep_sample ps"
        "  LEFT JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = ps.idx"
        " WHERE ps.biosample_idx = ANY($1::bigint[])"
        " ORDER BY ps.idx",
        biosample_idxs,
    )
    unpooled = sum(1 for r in prep_rows if r["sequenced_pool_idx"] is None)
    if unpooled:
        hard.append(f"{unpooled} prep_sample(s) of its biosamples are in no sequenced pool")
    pool_idxs = sorted({r["sequenced_pool_idx"] for r in prep_rows} - {None})

    # A pool also holding prep_samples of other biosamples cannot be purged
    # without deleting them too.
    foreign_in_pools = await conn.fetchval(
        "SELECT count(*) FROM qiita.sequenced_sample ss"
        "  JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.sequenced_pool_idx = ANY($1::bigint[])"
        "   AND ps.biosample_idx <> ALL($2::bigint[])",
        pool_idxs,
        biosample_idxs,
    )
    if foreign_in_pools:
        hard.append(
            f"its sequenced pool(s) {pool_idxs} hold {foreign_in_pools} prep_sample(s)"
            " of biosamples not linked to this study"
        )

    children = await conn.fetchval(
        "SELECT count(*) FROM qiita.study WHERE parent_study_idx = $1", study_idx
    )
    if children:
        hard.append(f"{children} child study(ies) name it as their parent")

    submitted_biosamples = await conn.fetchval(
        "SELECT count(*) FROM qiita.biosample"
        " WHERE idx = ANY($1::bigint[]) AND last_submission_at IS NOT NULL",
        biosample_idxs,
    )
    if study["last_submission_at"] is not None:
        hard.append("it has a recorded submission attempt")
    if submitted_biosamples:
        hard.append(
            f"{submitted_biosamples} of its biosample(s) have a recorded submission attempt"
        )

    running_imports = await conn.fetchval(
        "SELECT count(*) FROM qiita.ena_import_batch_item"
        " WHERE state = ANY($2::text[])"
        "   AND (study_idx = $1 OR ena_study_accession IN ($3, $4))",
        study_idx,
        list(_ENA_IMPORT_ITEM_RUNNING_STATES),
        study["bioproject_accession"],
        study["ena_study_accession"],
    )
    if running_imports:
        hard.append(f"{running_imports} ENA import item(s) naming it are still running")

    # Only a study_prep ticket carries study_idx (work_ticket_scope_target_consistent),
    # so none of these is a pool's or a prep_sample's ticket, which the pool gate counts.
    ticket_rows = await conn.fetch(
        "SELECT state, count(*) AS n FROM qiita.work_ticket WHERE study_idx = $1 GROUP BY state",
        study_idx,
    )
    ticket_counts = {r["state"]: r["n"] for r in ticket_rows}
    in_flight = sum(ticket_counts.get(s, 0) for s in NON_TERMINAL_WORK_TICKET_STATES)
    terminal = sum(ticket_counts.get(s, 0) for s in TERMINAL_WORK_TICKET_STATES)
    if in_flight:
        hard.append(f"{in_flight} in-flight work ticket(s) reference it")
    if terminal:
        soft.append(f"{terminal} terminal work ticket(s) reference it")

    study_accessions = [
        a for a in (study["bioproject_accession"], study["ena_study_accession"]) if a
    ]
    if study_accessions:
        soft.append(f"it carries accession {', '.join(study_accessions)}")
    accessioned_biosamples = await conn.fetchval(
        "SELECT count(*) FROM qiita.biosample b"
        " WHERE b.idx = ANY($1::bigint[])"
        "   AND (b.biosample_accession IS NOT NULL OR b.ena_sample_accession IS NOT NULL"
        "        OR EXISTS (SELECT 1 FROM qiita.ena_experiment e WHERE e.biosample_idx = b.idx))",
        biosample_idxs,
    )
    if accessioned_biosamples:
        soft.append(f"{accessioned_biosamples} of its biosample(s) carry an ENA accession")

    for pool_idx in pool_idxs:
        try:
            await assert_sequenced_pool_deletable(conn, pool_idx, force=force)
        except SequencedPoolDeleteBlocked as exc:
            # The pool gate raises a soft block only without force.
            reason = str(exc).removesuffix(FORCE_DELETE_HINT)
            (hard if exc.in_flight or exc.promoted_genomes else soft).append(reason)

    if hard or (soft and not force):
        raise StudyDeleteBlocked(study_idx, hard + soft, forceable=not hard)

    return StudyDeletePlan(
        sequenced_pool_idxs=pool_idxs,
        prep_sample_idxs=[r["prep_sample_idx"] for r in prep_rows],
        biosample_idxs=biosample_idxs,
    )


async def delete_study_cascade(
    conn: asyncpg.Connection,
    study_idx: int,
    plan: StudyDeletePlan,
) -> dict[str, object]:
    """Tear down every Postgres row the plan names, in FK-dependency order, ending
    with the `qiita.study` row. Must run inside the caller's transaction, after
    `assert_study_deletable` has produced `plan` in that same transaction.

    Every FK into study and biosample is ON DELETE RESTRICT, except
    study.parent_study_idx (SET NULL, and the gate refuses a study with children),
    so each referencing row is deleted first. Order:
      each pool (`delete_sequenced_pool_cascade`: its tickets, prep_samples and
        their links, metadata and gates; the prep_sample delete retires every
        QM<n> naming one, recording the biosample's QB<n>, so it runs while the
        biosamples and their handles still exist) →
      study-scoped work_tickets (→ work_ticket_step CASCADEs) →
      biosample_metadata → biosample_field_exception → ena_experiment →
      biosample_to_study → the biosamples' exported_entity rows → biosample →
      biosample_study_field → prep_sample_study_field → study_access →
      study_tag_to_study → ENA import items detached → the study's
      exported_entity row → study.

    The QS<n> and QB<n> handles are deleted with their entities, as the migration
    that deleted the empty studies that failed ENA imports had left did with theirs:
    exported_entity keeps no retired rows. The handles are returned so the caller can report
    them.

    An ENA import item naming the study loses its study_idx and study_created and
    is marked failed, with the reason appended, as that migration did for failed
    items. A `downloading` item is marked failed too: the pool purge deleted the
    download tickets its status rolls up, and a rollup over missing tickets reads
    as downloading for ever."""
    pool_counts = {"prep_sample_deleted": 0, "work_ticket_deleted": 0}
    for pool_idx in plan.sequenced_pool_idxs:
        counts = await delete_sequenced_pool_cascade(conn, pool_idx)
        pool_counts["prep_sample_deleted"] += counts["prep_sample_deleted"]
        pool_counts["work_ticket_deleted"] += counts["work_ticket_deleted"]

    study_ticket_deleted = rows_affected(
        await conn.execute("DELETE FROM qiita.work_ticket WHERE study_idx = $1", study_idx)
    )

    biosample_idxs = plan.biosample_idxs
    for table in ("biosample_metadata", "biosample_field_exception", "ena_experiment"):
        await conn.execute(
            f"DELETE FROM qiita.{table} WHERE biosample_idx = ANY($1::bigint[])",
            biosample_idxs,
        )
    await conn.execute("DELETE FROM qiita.biosample_to_study WHERE study_idx = $1", study_idx)
    biosample_handles = [
        r["export_entity_id"]
        for r in await conn.fetch(
            "DELETE FROM qiita.exported_entity WHERE biosample_idx = ANY($1::bigint[])"
            " RETURNING export_entity_id, biosample_idx",
            biosample_idxs,
        )
    ]
    biosample_deleted = rows_affected(
        await conn.execute(
            "DELETE FROM qiita.biosample WHERE idx = ANY($1::bigint[])", biosample_idxs
        )
    )

    for table in (
        "biosample_study_field",
        "prep_sample_study_field",
        "study_access",
        "study_tag_to_study",
    ):
        await conn.execute(f"DELETE FROM qiita.{table} WHERE study_idx = $1", study_idx)
    ena_import_item_detached = rows_affected(
        await conn.execute(
            "UPDATE qiita.ena_import_batch_item"
            "   SET study_idx = NULL,"
            "       study_created = false,"
            "       state = $2,"
            "       failure_reason = concat_ws('; ', failure_reason,"
            "                                  format('study %s it named was deleted', $1::bigint))"
            " WHERE study_idx = $1",
            study_idx,
            BatchItemState.FAILED.value,
        )
    )
    study_handle = await conn.fetchval(
        "DELETE FROM qiita.exported_entity WHERE study_idx = $1 RETURNING export_entity_id",
        study_idx,
    )
    await conn.execute("DELETE FROM qiita.study WHERE idx = $1", study_idx)

    return {
        "export_entity_id": study_handle,
        "sequenced_pool_idxs": plan.sequenced_pool_idxs,
        "prep_sample_deleted": pool_counts["prep_sample_deleted"],
        "biosample_deleted": biosample_deleted,
        "biosample_export_entity_ids": sorted(biosample_handles, key=lambda h: int(h[2:])),
        "work_ticket_deleted": pool_counts["work_ticket_deleted"] + study_ticket_deleted,
        "ena_import_item_detached": ena_import_item_detached,
    }
