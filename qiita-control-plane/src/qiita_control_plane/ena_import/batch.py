"""Batch multi-study ENA import driver.

`create_ena_import_batch` INSERTs one `qiita.ena_import_batch` row plus one
`pending` `ena_import_batch_item` per study accession and one for all run
accessions, and returns immediately (the route responds 202).
`schedule_ena_import_batch` fires ONE background task on this module's own
tracked set `app.state.running_ena_import_batches` (mirroring
`dispatch.py`'s `running_dispatches`; separate because this task drives
`register_ena_study` + `submit_work_ticket_core` directly, not a
`ComputeBackendClient` workflow run).

The task (`_run_batch`) processes every item under the process-wide bound
`db.ENA_IMPORT_STUDY_CONCURRENCY`. The run-list item is first split into one item per study
(`_expand_run_list_item`). Each study item (`_process_one_study`): resolve
(blocking calls under `asyncio.to_thread`) -> `_reconcile_held_run_availability`
-> `register_ena_study` -> one `download-ena-study` ticket per pool holding
the item's runs, reused when one already covers its runs there and otherwise
submitted in-process through `submit_work_ticket_core` with the BATCH's
submitting principal (so the ticket's audience gate is enforced against a
real principal). One item's failure marks only that item `failed`.

`reconcile_inflight_batches` (from `main.py` lifespan startup) re-drives every
item still `pending`/`resolving`/`registered` after a CP restart --
`register_ena_study` is idempotent and the submit loop reuses any covering
download ticket, so re-driving is safe even if a prior resolve or ticket-submit
partially ran.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import asyncpg
from fastapi import FastAPI, HTTPException, status
from pydantic import TypeAdapter
from qiita_common.insdc_accession import InsdcAccessionKind, validate_import_accession
from qiita_common.models import Tier, WorkTicketState
from qiita_common.models.ena import EnaStatus
from qiita_common.models.ena_import import (
    BatchImportItem,
    BatchImportStatus,
    BatchItemState,
    DownloadSource,
    EnaRunImportOutcome,
    IntegrityCheck,
)
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

from ..auth.guards import METADATA_BYPASS_ROLE, caller_metadata_tiers, tier_at_least
from ..auth.principal import (
    HumanUser,
    PrincipalUnusableError,
    hold_active_principal,
    load_human_user,
)
from ..db import ENA_IMPORT_STUDY_CONCURRENCY
from ..repositories.ena_import_batch import (
    FailedDownload,
    append_ena_import_batch_item_download_ticket,
    ena_import_batch_exists,
    ena_import_created_study,
    fetch_ena_import_batch_items,
    fetch_failed_downloads,
    fetch_inflight_ena_import_batch_items,
    fetch_reads_sources,
    fetch_runs_needing_download,
    fetch_work_ticket_states_for_idxs,
    insert_ena_import_batch,
    insert_ena_import_batch_item,
    split_run_list_item,
    update_ena_import_batch_item_registered,
    update_ena_import_batch_item_run_outcomes,
    update_ena_import_batch_item_state,
    update_ena_import_batch_item_study_created,
)
from ..repositories.sequenced_sample import (
    fetch_held_ena_run_accessions_for_study,
    fetch_non_terminal_work_tickets_for_sequenced_sample,
    fetch_sequenced_pool_idxs_for_sequenced_samples,
    update_sequenced_sample_ena_status,
)
from ..repositories.study import (
    fetch_study_idx_by_either_ena_accession,
    get_or_create_study_by_ena_accessions,
    lock_study_accession,
)
from .availability import EnaAvailabilityClient
from .miint_resolver import MiintEnaResolver, call_with_ena_retry
from .registration import (
    RESUBMITTABLE_DOWNLOAD_TICKET_STATES,
    EnaRunRegistrationOutcome,
    EnaRunRegistrationStatus,
    EnaStudyRegistrationResult,
    exception_reason,
    fetch_download_pool_states,
    fetch_pool_download_ticket,
    register_ena_study,
)
from .resolver import EnaAccessionNotFoundError
from .submit import build_download_ena_study_ticket

_log = logging.getLogger(__name__)

# Failed runs a `completed_partial` item's failure_reason lists before "and N more".
_LISTED_FAILED_RUNS = 20

_OUTCOMES = TypeAdapter(list[EnaRunImportOutcome])


# `db.ENA_IMPORT_STUDY_CONCURRENCY` is the process-wide bound on concurrent
# resolve+register, shared by every in-flight batch. Each permit holds at most one
# pool connection, so this must stay well below db.get_pool's max_size or the batch
# driver alone can starve every other caller of a connection. It is also the cap on
# this driver's ENA Portal request rate: miint paces each call to about 3 requests a
# second, per call and not per process
# (https://the-miint.github.io/duckdb-miint/insdc_ena/#reading), and a permit makes
# one miint call at a time, so the driver sends at most about
# 3 * ENA_IMPORT_STUDY_CONCURRENCY a second. The dispatch each item's submit fires
# runs outside this permit, under dispatch's own process-wide cap — see
# dispatch.dispatch_cap_fits_pool.
def build_ena_import_study_semaphore() -> asyncio.Semaphore:
    """The process-wide permit pool `schedule_ena_import_batch` binds every batch to."""
    return asyncio.Semaphore(ENA_IMPORT_STUDY_CONCURRENCY)


# Terminal-success work-ticket states: an item's download is `done` only when
# every one of its tickets is explicitly one of these. Anything else (running,
# unrecognized, or a missing row) must not read as success.
_TERMINAL_SUCCESS_STATES = frozenset(
    {WorkTicketState.COMPLETED.value, WorkTicketState.NO_DATA.value}
)
_TERMINAL_UNSUCCESSFUL_STATES = frozenset(
    {WorkTicketState.FAILED.value, WorkTicketState.CANCELLED.value}
)

# A run counts toward "this study registered something downloadable" only in
# these states.
_SUCCESSFUL_RUN_REGISTRATION_STATUSES = frozenset(
    {
        EnaRunRegistrationStatus.REGISTERED,
        EnaRunRegistrationStatus.SKIPPED_ALREADY_PRESENT,
    }
)


@dataclass(frozen=True)
class BatchImportItemHandle:
    """One item's identity within its batch; thinner than the `BatchImportItem` wire shape."""

    idx: int
    batch_idx: int
    ena_study_accession: str | None
    requested_run_accessions: list[str] | None = None


async def create_ena_import_batch(
    pool: asyncpg.Pool,
    *,
    accessions: list[str],
    principal: HumanUser,
) -> tuple[int, list[BatchImportItemHandle]]:
    """INSERT the batch row + one `pending` item per study, plus one ungrouped item
    carrying every run accession, synchronously.

    Validates every accession's shape up front (fail-loud, before any write) so
    a batch with one garbage accession never partially lands. Returns the batch
    idx and item handles, studies in submitted order then the run-list item; the
    route fires the background task next.
    """
    # De-duplicate, order-preserving: a repeated accession in one request would
    # otherwise fan out concurrent items registering the same study.
    validated = [validate_import_accession(a) for a in accessions]
    studies = list(dict.fromkeys(a for kind, a in validated if kind is InsdcAccessionKind.STUDY))
    runs = list(dict.fromkeys(a for kind, a in validated if kind is InsdcAccessionKind.RUN))

    async with pool.acquire() as conn, conn.transaction():
        await hold_active_principal(conn, principal.principal_idx)
        batch_idx = await insert_ena_import_batch(
            conn, submitted_by_principal_idx=principal.principal_idx
        )
        items = [
            BatchImportItemHandle(
                idx=await insert_ena_import_batch_item(
                    conn, batch_idx=batch_idx, ena_study_accession=accession
                ),
                batch_idx=batch_idx,
                ena_study_accession=accession,
            )
            for accession in studies
        ]
        if runs:
            items.append(
                BatchImportItemHandle(
                    idx=await insert_ena_import_batch_item(
                        conn, batch_idx=batch_idx, requested_run_accessions=runs
                    ),
                    batch_idx=batch_idx,
                    ena_study_accession=None,
                    requested_run_accessions=runs,
                )
            )
    return batch_idx, items


async def _set_item_state(
    pool: asyncpg.Pool, item_idx: int, state: BatchItemState, *, failure_reason: str | None = None
) -> None:
    async with pool.acquire() as conn:
        await update_ena_import_batch_item_state(
            conn, item_idx=item_idx, state=state.value, failure_reason=failure_reason
        )


def _ena_run_outcomes(outcomes: list[EnaRunRegistrationOutcome]) -> list[dict[str, Any]]:
    """Per-run outcomes for the item's `ena_run_outcomes` JSONB column."""
    return [
        {
            "run_accession": o.run_accession,
            "status": o.status.value,
            "failure_reason": o.failure_reason,
            "metadata_warnings": o.harmonization.warnings if o.harmonization else [],
        }
        for o in outcomes
    ]


async def _study_created_by_an_import(pool: asyncpg.Pool, study_idx: int) -> bool:
    """Whether some batch item created *study_idx*.

    An import may only add to a study an import created. A study Qiita created
    natively and later deposited carries a `bioproject_accession` too, so the
    accession lookup alone would match it and merge foreign ENA samples into
    curated data. Note a batch deleted after its import (CASCADE) takes this
    record with it, and a later re-import of that accession is then refused.
    """
    return await ena_import_created_study(pool, study_idx)


async def _set_item_registered(
    pool: asyncpg.Pool,
    item_idx: int,
    *,
    study_idx: int,
    ena_run_outcomes: list[dict[str, Any]],
) -> None:
    async with pool.acquire() as conn:
        await update_ena_import_batch_item_registered(
            conn,
            item_idx=item_idx,
            study_idx=study_idx,
            ena_run_outcomes=ena_run_outcomes,
        )


async def _append_item_download_ticket(pool: asyncpg.Pool, item_idx: int, ticket_idx: int) -> None:
    """Append one submitted download-ticket idx to the item's array the moment
    it is submitted, so a crash mid-loop leaves the tickets already sent
    recorded (nothing orphaned)."""
    async with pool.acquire() as conn:
        await append_ena_import_batch_item_download_ticket(
            conn, item_idx=item_idx, ticket_idx=ticket_idx
        )


async def _mark_item_downloading(pool: asyncpg.Pool, item_idx: int) -> None:
    """Flip a fully-submitted item to `downloading`. Its ticket idxs are already
    persisted by `_append_item_download_ticket` as each was submitted, so this
    only advances the state."""
    async with pool.acquire() as conn:
        await update_ena_import_batch_item_state(
            conn, item_idx=item_idx, state=BatchItemState.DOWNLOADING.value
        )


async def _log_non_terminal_tickets_for_flagged_run(
    pool: asyncpg.Pool,
    *,
    ena_run_accession: str,
    prep_sample_idx: int,
    sequenced_pool_idx: int | None,
) -> None:
    """Log (never cancel) every non-terminal work_ticket touching a run this
    call just flagged, so an operator can act through
    `POST /work-ticket/cancel` -- the flag alone does not stop work already
    in flight against the run (see `ena_import.batch` module docstring)."""
    tickets = await fetch_non_terminal_work_tickets_for_sequenced_sample(
        pool, prep_sample_idx=prep_sample_idx, sequenced_pool_idx=sequenced_pool_idx
    )
    for t in tickets:
        _log.warning(
            "ena run %s flagged unavailable with work_ticket %d (action=%s, state=%s) still"
            " non-terminal; not auto-cancelled -- cancel via POST /work-ticket/cancel"
            " {sequenced_pool_idx=%s}",
            ena_run_accession,
            t["work_ticket_idx"],
            t["action_id"],
            t["state"],
            sequenced_pool_idx,
        )


async def _reconcile_held_run_availability(
    pool: asyncpg.Pool,
    *,
    study_idx: int,
    portal_run_accessions: frozenset[str],
    only_runs: frozenset[str] | None = None,
) -> list[EnaRunRegistrationOutcome]:
    """Re-check every run this study already holds that the Portal's fresh
    response no longer names as public (`portal_run_accessions`), and clear the
    flag on any held run it does.

    The Portal `/search` endpoint never reports a non-public run at all (see
    `qiita_common.models.ena`), so a held run missing from a fresh response is
    a CANDIDATE -- it may be suppressed, withdrawn, or simply not retrievable
    -- and the Browser API (`EnaAvailabilityClient`) is the only source that
    says which. Every candidate is looked up before any write: if the client
    raises (an HTTP error, an unrecognized status, or an unparseable
    body), this function raises too and writes nothing, so the
    caller's failed item leaves every flag exactly as it found them. Once
    every lookup succeeds, every set/clear lands in one transaction.

    Returns one `EnaRunRegistrationOutcome` (`FLAGGED_UNAVAILABLE`) per run
    newly flagged or re-confirmed unavailable -- not per run merely checked or
    cleared, so a report distinguishes "still fine" from "flagged".

    `only_runs` limits the check to those held runs.
    """
    held = await fetch_held_ena_run_accessions_for_study(pool, study_idx=study_idx)
    if only_runs is not None:
        held = [r for r in held if r["ena_run_accession"] in only_runs]
    candidates = [r for r in held if r["ena_run_accession"] not in portal_run_accessions]
    reappeared = [
        r
        for r in held
        if r["ena_run_accession"] in portal_run_accessions and r["ena_status"] is not None
    ]
    if not candidates and not reappeared:
        return []

    new_status_by_accession: dict[str, str | None] = {}
    if candidates:
        async with EnaAvailabilityClient() as client:
            new_status_by_accession = await client.check_runs(
                [row["ena_run_accession"] for row in candidates]
            )

    outcomes: list[EnaRunRegistrationOutcome] = []
    async with pool.acquire() as conn, conn.transaction():
        for row in candidates:
            new_status = new_status_by_accession[row["ena_run_accession"]]
            await update_sequenced_sample_ena_status(
                conn, ena_run_accession=row["ena_run_accession"], ena_status=new_status
            )
            if new_status is not None:
                outcomes.append(
                    EnaRunRegistrationOutcome(
                        run_accession=row["ena_run_accession"],
                        status=EnaRunRegistrationStatus.FLAGGED_UNAVAILABLE,
                        failure_reason=new_status,
                    )
                )
        for row in reappeared:
            await update_sequenced_sample_ena_status(
                conn, ena_run_accession=row["ena_run_accession"], ena_status=None
            )

    # Logged after commit, outside the write transaction: a cancel decision is
    # the operator's, not blocking on it here.
    for row in candidates:
        if new_status_by_accession[row["ena_run_accession"]] is not None:
            await _log_non_terminal_tickets_for_flagged_run(
                pool,
                ena_run_accession=row["ena_run_accession"],
                prep_sample_idx=row["prep_sample_idx"],
                sequenced_pool_idx=row["sequenced_pool_idx"],
            )
    return outcomes


async def _reconcile_and_record(
    pool: asyncpg.Pool,
    item: BatchImportItemHandle,
    *,
    study_idx: int,
    portal_run_accessions: frozenset[str],
    only_runs: frozenset[str] | None = None,
) -> list[EnaRunRegistrationOutcome]:
    """`_reconcile_held_run_availability`, then record its outcomes on the item
    at once: the flags are already committed, so the item must show them even
    if a later step fails it."""
    flagged = await _reconcile_held_run_availability(
        pool, study_idx=study_idx, portal_run_accessions=portal_run_accessions, only_runs=only_runs
    )
    async with pool.acquire() as conn:
        await update_ena_import_batch_item_run_outcomes(
            conn,
            item_idx=item.idx,
            study_idx=study_idx,
            ena_run_outcomes=_ena_run_outcomes(flagged),
        )
    return flagged


# How many run accessions a grouped failure reason names before eliding the rest.
_RUN_FAILURE_EXAMPLES = 3


def _summarize_run_failures(outcomes: Iterable[EnaRunRegistrationOutcome]) -> str:
    """One clause per distinct failure reason, in first-seen order, naming how many
    runs hit it and the first few of them: a study whose runs share one bad value
    reports it once, not once per run. Every run's own reason stays on `ena_run_outcomes`."""
    by_reason: dict[str | None, list[str]] = {}
    for outcome in outcomes:
        # an empty reason and an absent one read the same, so they group together
        by_reason.setdefault(outcome.failure_reason or None, []).append(outcome.run_accession)
    clauses = []
    for reason, accessions in by_reason.items():
        named = ", ".join(accessions[:_RUN_FAILURE_EXAMPLES])
        if len(accessions) > _RUN_FAILURE_EXAMPLES:
            named += ", …"
        count = f"{len(accessions)} run{'s' if len(accessions) != 1 else ''}"
        clauses.append(f"{count} ({named}): {reason or 'no reason recorded'}")
    return "; ".join(clauses)


async def _fail_after_held_run_check(
    pool: asyncpg.Pool,
    item: BatchImportItemHandle,
    failure_reason: str,
    *,
    portal_run_accessions: frozenset[str],
) -> None:
    """Fail an item with nothing new to register: the study is absent, not
    public, or has no public runs. The Portal drops non-public runs, so "every
    run suppressed" arrives as one of these; an import-created study's held
    runs are re-checked first, and the failure names any flagged."""
    # A run-list item read only its own runs, so there is nothing to re-check.
    if item.requested_run_accessions is not None:
        await _set_item_state(pool, item.idx, BatchItemState.FAILED, failure_reason=failure_reason)
        return
    study_idx = await fetch_study_idx_by_either_ena_accession(pool, item.ena_study_accession)
    if study_idx is not None and await _study_created_by_an_import(pool, study_idx):
        flagged = await _reconcile_and_record(
            pool, item, study_idx=study_idx, portal_run_accessions=portal_run_accessions
        )
        if flagged:
            reasons = _summarize_run_failures(flagged)
            failure_reason = f"{failure_reason} (held runs re-checked: {reasons})"
    await _set_item_state(pool, item.idx, BatchItemState.FAILED, failure_reason=failure_reason)


_ROLLED_BACK = "the import-created study was rolled back"


def _nothing_to_download_reason(
    result: EnaStudyRegistrationResult, *, study_created: bool
) -> str | None:
    """Why a registration left nothing to download, or None when something is."""
    if not result.created_pools:
        if study_created:
            return f"no run mapped to a downloadable pool; {_ROLLED_BACK}"
        return (
            "study registered but no run mapped to a downloadable pool"
            " (no download tickets created)"
        )
    if not any(o.status in _SUCCESSFUL_RUN_REGISTRATION_STATUSES for o in result.ena_runs):
        reasons = _summarize_run_failures(
            o for o in result.ena_runs if o.status not in _SUCCESSFUL_RUN_REGISTRATION_STATUSES
        )
        if study_created:
            return f"every run failed to register ({reasons}); {_ROLLED_BACK}"
        return f"study registered but every run failed to register ({reasons})"
    return None


class _FirstImportRegisteredNothing(Exception):
    """Raised inside the creating transaction so the study it made rolls back."""

    def __init__(self, reason: str, result: EnaStudyRegistrationResult) -> None:
        super().__init__(reason)
        self.reason = reason
        self.result = result


async def _process_one_study(
    app: FastAPI,
    pool: asyncpg.Pool,
    *,
    item: BatchImportItemHandle,
    principal: HumanUser,
) -> None:
    """Resolve + register ONE study, then submit one download-ena-study ticket
    per pool it created. Never raises -- every failure mode is caught and
    recorded as this item's `failed` state, so one bad accession can't affect
    any sibling or the batch. Blocking resolver calls run under
    `asyncio.to_thread` so they don't stall the shared event loop.
    """
    # Set while the item is inside the transaction that creates its study: a
    # failure there rolls the study back, and the item's reason says so.
    creating_study = False
    try:
        await _set_item_state(pool, item.idx, BatchItemState.RESOLVING)
        resolver = MiintEnaResolver()
        try:
            study_header = await call_with_ena_retry(
                resolver.resolve_study_header, item.ena_study_accession
            )
        except EnaAccessionNotFoundError as exc:
            await _fail_after_held_run_check(
                pool, item, str(exc), portal_run_accessions=frozenset()
            )
            return
        requested = item.requested_run_accessions
        try:
            if requested is None:
                ena_runs = await call_with_ena_retry(
                    resolver.resolve_ena_runs, item.ena_study_accession
                )
            else:
                # Re-resolved rather than handed down from expansion: a restart re-drives
                # a split item from its row alone.
                ena_runs = await call_with_ena_retry(resolver.resolve_runs, requested)
            no_runs_reason = None
        except EnaAccessionNotFoundError as exc:
            ena_runs, no_runs_reason = [], str(exc)
        public_run_accessions = frozenset(
            run.run_accession for run in ena_runs if run.status is EnaStatus.PUBLIC
        )

        if study_header.status is not EnaStatus.PUBLIC:
            await _fail_after_held_run_check(
                pool,
                item,
                f"study {item.ena_study_accession} is {study_header.status.value}",
                portal_run_accessions=public_run_accessions,
            )
            return
        if requested is not None and (
            unresolved := [r for r in requested if r not in public_run_accessions]
        ):
            await _set_item_state(
                pool,
                item.idx,
                BatchItemState.FAILED,
                failure_reason=_unresolved_runs_reason(unresolved),
            )
            return
        if not public_run_accessions:
            reasons = "; ".join(f"{run.run_accession} is {run.status.value}" for run in ena_runs)
            await _fail_after_held_run_check(
                pool,
                item,
                no_runs_reason or f"no public runs: {reasons}",
                portal_run_accessions=public_run_accessions,
            )
            return
        if requested is None:
            sample_attributes = await call_with_ena_retry(
                resolver.resolve_sample_attributes, item.ena_study_accession
            )
        else:
            sample_attributes = await call_with_ena_retry(
                resolver.resolve_sample_attributes_for_samples,
                sorted({run.sample_accession for run in ena_runs}),
            )

        # A creating item registers in the same transaction, so a failure leaves no
        # study. Until it commits, nothing may write this item's row through the
        # pool: the study_created stamp holds the row lock.
        try:
            async with pool.acquire() as conn, conn.transaction():
                await lock_study_accession(conn, bioproject_accession=study_header.study_accession)
                study_row, study_created = await get_or_create_study_by_ena_accessions(
                    conn,
                    bioproject_accession=study_header.study_accession,
                    ena_study_accession=study_header.secondary_study_accession,
                    owner_idx=principal.principal_idx,
                    created_by_idx=principal.principal_idx,
                    # study.title is NOT NULL but ENA's study_title is optional; a
                    # title is cosmetic, not identity, so fall back to the accession.
                    title=study_header.study_title or study_header.study_accession,
                )
                study_idx = study_row["idx"]
                if study_created:
                    creating_study = True
                    await update_ena_import_batch_item_study_created(
                        conn, item_idx=item.idx, study_idx=study_idx
                    )
                    result = await register_ena_study(
                        conn,
                        study_idx=study_idx,
                        study_header=study_header,
                        ena_runs=ena_runs,
                        sample_attributes=sample_attributes,
                        owner_idx=principal.principal_idx,
                        caller_idx=principal.principal_idx,
                        tiers=await caller_metadata_tiers(conn, principal),
                    )
                    if (
                        reason := _nothing_to_download_reason(result, study_created=True)
                    ) is not None:
                        raise _FirstImportRegisteredNothing(reason, result)
            creating_study = False
        except _FirstImportRegisteredNothing as exc:
            async with pool.acquire() as conn:
                await update_ena_import_batch_item_run_outcomes(
                    conn,
                    item_idx=item.idx,
                    study_idx=None,
                    ena_run_outcomes=_ena_run_outcomes(exc.result.ena_runs),
                )
            await _set_item_state(pool, item.idx, BatchItemState.FAILED, failure_reason=exc.reason)
            return

        flagged: list[EnaRunRegistrationOutcome] = []
        if not study_created:
            if not await _study_created_by_an_import(pool, study_idx):
                await _set_item_state(
                    pool,
                    item.idx,
                    BatchItemState.FAILED,
                    failure_reason=(
                        f"{item.ena_study_accession} maps to existing study {study_idx}, which"
                        " was not created by an ENA import; importing into it would merge ENA"
                        " samples into a natively-created study"
                    ),
                )
                return

            # The role that admitted the submission may have been revoked since,
            # most often before a re-drive at startup. A submitter who no longer
            # holds admin on the study is refused here, with a reason that an
            # operator can read, before anything is written.
            tiers = await caller_metadata_tiers(pool, principal)
            held = tiers.tier_on(study_idx)
            if not tier_at_least(held, Tier.ADMIN):
                await _set_item_state(
                    pool,
                    item.idx,
                    BatchItemState.FAILED,
                    failure_reason=(
                        f"the submitter holds {held.value!r} on study {study_idx}; an ENA import"
                        f" needs {Tier.ADMIN.value!r} there or the {METADATA_BYPASS_ROLE.value}"
                        " role"
                    ),
                )
                return

            # A re-import: runs this study already holds that the Portal's fresh
            # response above no longer names are candidates for the ENA
            # availability flag; a held run the Portal DOES still return has any
            # existing flag cleared. Runs before register_ena_study so a Browser
            # API failure here fails the item before anything new is written --
            # held runs are rows Qiita already has, so this does not depend on
            # register_ena_study having run. Disjoint from register_ena_study's
            # outcomes below (which only cover runs the Portal returned), so the
            # two lists concatenate with no overlap. A run-list item's runs all resolved
            # public, so it only clears flags.
            flagged = await _reconcile_and_record(
                pool,
                item,
                study_idx=study_idx,
                portal_run_accessions=public_run_accessions,
                only_runs=None if requested is None else public_run_accessions,
            )
            result = await register_ena_study(
                pool,
                study_idx=study_idx,
                study_header=study_header,
                ena_runs=ena_runs,
                sample_attributes=sample_attributes,
                owner_idx=principal.principal_idx,
                caller_idx=principal.principal_idx,
                tiers=tiers,
            )
        await _set_item_registered(
            pool,
            item.idx,
            study_idx=result.study_idx,
            ena_run_outcomes=_ena_run_outcomes(flagged) + _ena_run_outcomes(result.ena_runs),
        )

        if (reason := _nothing_to_download_reason(result, study_created=False)) is not None:
            await _set_item_state(pool, item.idx, BatchItemState.FAILED, failure_reason=reason)
            return

        # Local import (narrow, deliberately unusual direction): reuse the exact
        # same audience/scope/disallow-without-delete gate a real
        # `POST /work-ticket` goes through, not a parallel copy.
        from ..work_ticket_submit import submit_work_ticket_core

        # Each idx is persisted as it lands so a crash mid-loop orphans nothing.
        sample_idxs = [
            o.sequenced_sample_idx for o in result.ena_runs if o.sequenced_sample_idx is not None
        ]
        own_pool_idxs = None
        if requested is not None:
            own_pool_idxs = await fetch_sequenced_pool_idxs_for_sequenced_samples(pool, sample_idxs)
        any_ticket = False
        any_skipped = False
        for sequencing_run_idx in dict.fromkeys(p.sequencing_run_idx for p in result.created_pools):
            # One snapshot, so a ticket completing between the two reads cannot show
            # its runs as still needed.
            async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read"):
                pool_states = await fetch_download_pool_states(conn, sequencing_run_idx)
                needed_by_pool = await fetch_runs_needing_download(
                    conn, sequenced_sample_idxs=sample_idxs
                )
            for pool_state in pool_states:
                pool_idx = pool_state["sequenced_pool_idx"]
                if not pool_state["has_sequenced_sample"]:
                    continue
                if own_pool_idxs is not None and pool_idx not in own_pool_idxs:
                    continue
                needed = needed_by_pool.get(pool_idx, [])
                if _reusable_download_ticket(pool_state, needed, sequenced_pool_idx=pool_idx):
                    ticket_idx = pool_state["work_ticket_idx"]
                elif not needed:
                    any_skipped = True
                    continue
                else:
                    # A forced ticket may only fetch runs with no reads, or it would
                    # store a completed download's runs twice.
                    forced = pool_state["has_completed_ticket"]
                    body = build_download_ena_study_ticket(
                        sequenced_pool_idx=pool_idx,
                        sequencing_run_idx=sequencing_run_idx,
                        ena_study_accession=study_header.study_accession,
                        run_concurrency=app.state.settings.ena_download_run_concurrency,
                        ena_run_accessions=needed if forced or requested is not None else None,
                        force=forced,
                    )
                    try:
                        response = await submit_work_ticket_core(
                            app=app, principal=principal, body=body
                        )
                        ticket_idx = response.work_ticket_idx
                    except HTTPException as exc:
                        if exc.status_code != status.HTTP_409_CONFLICT:
                            raise
                        # A concurrent batch submitted this pool's ticket after our read.
                        latest = await fetch_pool_download_ticket(pool, sequenced_pool_idx=pool_idx)
                        if latest is None or not _reusable_download_ticket(
                            latest, needed, sequenced_pool_idx=pool_idx
                        ):
                            raise
                        ticket_idx = latest["work_ticket_idx"]
                await _append_item_download_ticket(pool, item.idx, ticket_idx)
                any_ticket = True

        if not any_ticket:
            await _set_item_state(
                pool,
                item.idx,
                BatchItemState.FAILED,
                failure_reason=(
                    "nothing to download: every run this import names has stored reads, a permanent"
                    " download failure, or is retired or ENA-flagged"
                    if any_skipped
                    else "study registered but no pool holds an active sequenced_sample"
                ),
            )
            return
        await _mark_item_downloading(pool, item.idx)
    except Exception as exc:  # noqa: BLE001 -- per-study isolation: one
        # accession's failure must never abort siblings; recorded on this item,
        # visible via GET /ena-import-batch/{idx}, never swallowed silently.
        _log.warning(
            "ena_import_batch item %d (%s) failed: %s",
            item.idx,
            item.ena_study_accession,
            exc,
        )
        reason = exception_reason(exc)
        if creating_study:
            reason = f"{reason}; {_ROLLED_BACK}"
        await _set_item_state(pool, item.idx, BatchItemState.FAILED, failure_reason=reason)


def _unresolved_runs_reason(unresolved: list[str]) -> str:
    return f"run(s) unavailable at ENA: {', '.join(unresolved)}"


async def _expand_run_list_item(
    pool: asyncpg.Pool, item: BatchImportItemHandle
) -> tuple[list[BatchImportItemHandle], list[str]]:
    """Resolve an ungrouped run-list item and split it into one item per study.

    Returns the per-study items to process, and the whole-study accessions that absorbed
    every listed run (then there are no items). Never raises.
    """
    requested = item.requested_run_accessions
    try:
        await _set_item_state(pool, item.idx, BatchItemState.RESOLVING)
        try:
            ena_runs = await call_with_ena_retry(MiintEnaResolver().resolve_runs, requested)
        except EnaAccessionNotFoundError:
            ena_runs = []
        study_by_run = {
            r.run_accession: r.study_accession for r in ena_runs if r.status is EnaStatus.PUBLIC
        }
        if unresolved := [r for r in requested if r not in study_by_run]:
            await _set_item_state(
                pool,
                item.idx,
                BatchItemState.FAILED,
                failure_reason=_unresolved_runs_reason(unresolved),
            )
            return [], []

        runs_by_study: dict[str, list[str]] = {}
        for run in requested:
            runs_by_study.setdefault(study_by_run[run], []).append(run)
        # A whole-study item of the same accession already imports these runs, and the
        # batch allows one item per accession.
        whole_studies = {
            row["ena_study_accession"]
            for row in await fetch_ena_import_batch_items(pool, item.batch_idx)
            if row["requested_run_accessions"] is None
        }
        groups = [(s, r) for s, r in runs_by_study.items() if s not in whole_studies]
        if not groups:
            return [], list(runs_by_study)
        async with pool.acquire() as conn, conn.transaction():
            idxs = await split_run_list_item(conn, item_idx=item.idx, groups=groups)
        if idxs is None:
            return [], []
        return [
            BatchImportItemHandle(
                idx=idx,
                batch_idx=item.batch_idx,
                ena_study_accession=study,
                requested_run_accessions=runs,
            )
            for idx, (study, runs) in zip(idxs, groups, strict=True)
        ], []
    except Exception as exc:  # noqa: BLE001 -- item isolation.
        _log.warning("ena_import_batch run-list item %d failed: %s", item.idx, exc)
        await _set_item_state(
            pool, item.idx, BatchItemState.FAILED, failure_reason=exception_reason(exc)
        )
        return [], []


async def _follow_absorbing_items(
    pool: asyncpg.Pool, item: BatchImportItemHandle, accessions: list[str]
) -> None:
    """Give a wholly absorbed run-list item its absorbing items' download tickets, so it
    rolls up with them. Never raises."""
    try:
        rows = [
            r
            for r in await fetch_ena_import_batch_items(pool, item.batch_idx)
            if r["requested_run_accessions"] is None and r["ena_study_accession"] in accessions
        ]
        if failed := [
            r["ena_study_accession"] for r in rows if r["state"] != BatchItemState.DOWNLOADING.value
        ]:
            await _set_item_state(
                pool,
                item.idx,
                BatchItemState.FAILED,
                failure_reason=(
                    "every requested run belongs to a study this batch imports whole,"
                    f" which failed: {', '.join(failed)}"
                ),
            )
            return
        for row in rows:
            for ticket_idx in row["download_work_ticket_idxs"]:
                await _append_item_download_ticket(pool, item.idx, ticket_idx)
        await _mark_item_downloading(pool, item.idx)
    except Exception as exc:  # noqa: BLE001 -- item isolation.
        _log.warning("ena_import_batch absorbed run-list item %d failed: %s", item.idx, exc)
        await _set_item_state(
            pool, item.idx, BatchItemState.FAILED, failure_reason=exception_reason(exc)
        )


_LIVE_DOWNLOAD_STATES = frozenset(
    {
        WorkTicketState.PENDING.value,
        WorkTicketState.QUEUED.value,
        WorkTicketState.PROCESSING.value,
    }
)


def _reusable_download_ticket(
    ticket: Mapping[str, Any], needed: list[str], *, sequenced_pool_idx: int
) -> bool:
    """Whether the pool's latest download ticket already downloads, or has downloaded,
    every run in `needed`. Raises when a live ticket is restricted to other runs, since
    a new one cannot be submitted beside it."""
    state = ticket["work_ticket_state"]
    if state == WorkTicketState.NO_DATA.value:
        return True
    if state == WorkTicketState.COMPLETED.value:
        return not needed
    if state is None or state in RESUBMITTABLE_DOWNLOAD_TICKET_STATES:
        return False
    if state not in _LIVE_DOWNLOAD_STATES:
        raise ValueError(f"unknown download ticket state {state!r}")
    restriction = ticket[ENA_RUN_ACCESSIONS_KEY]
    if restriction is None or set(needed) <= set(restriction):
        return True
    raise RuntimeError(
        f"sequenced_pool {sequenced_pool_idx} is held by download ticket "
        f"{ticket['work_ticket_idx']}, restricted to other runs; re-import once it ends"
    )


async def _run_batch(
    app: FastAPI,
    pool: asyncpg.Pool,
    *,
    items: list[BatchImportItemHandle],
    principal: HumanUser,
    semaphore: asyncio.Semaphore,
) -> None:
    """Process every item against the process-wide `semaphore`. Never raises --
    each item's own try/except absorbs its failure."""

    async def _bounded(item: BatchImportItemHandle) -> None:
        if item.ena_study_accession is None:
            # The permit is released before the children are awaited: they need their own.
            async with semaphore:
                children, absorbing = await _expand_run_list_item(pool, item)
            if absorbing:
                await asyncio.gather(*[whole[a] for a in absorbing if a in whole])
                await _follow_absorbing_items(pool, item, absorbing)
            await asyncio.gather(*[_bounded(child) for child in children])
            return
        async with semaphore:
            await _process_one_study(
                app,
                pool,
                item=item,
                principal=principal,
            )

    whole = {
        item.ena_study_accession: asyncio.ensure_future(_bounded(item))
        for item in items
        if item.requested_run_accessions is None
    }
    await asyncio.gather(
        *whole.values(),
        *[_bounded(item) for item in items if item.requested_run_accessions is not None],
    )


def schedule_ena_import_batch(
    app: FastAPI,
    *,
    items: list[BatchImportItemHandle],
    principal: HumanUser,
) -> asyncio.Task:
    """Fire-and-forget the batch's resolve+register+submit background task on
    this module's own tracked set (see module docstring for why it's separate
    from `dispatch.py`'s).

    Reads `app.state.ena_import_study_semaphore` synchronously, before the task
    is created, so a missing semaphore raises here rather than inside the task.
    """
    semaphore = app.state.ena_import_study_semaphore
    task = asyncio.create_task(
        _run_batch(
            app,
            app.state.pool,
            items=items,
            principal=principal,
            semaphore=semaphore,
        ),
        name="ena_import_batch",
    )
    app.state.running_ena_import_batches.add(task)
    task.add_done_callback(app.state.running_ena_import_batches.discard)
    return task


async def reconcile_inflight_batches(app: FastAPI) -> int:
    """Re-drive every batch item still `pending`/`resolving`/`registered` at startup.

    Mirrors `dispatch.reconcile_inflight_tickets`: a CP restart (or a
    drain-cancellation) leaves any non-terminal item with no live owner.
    `registered` is included because the `registered` -> `downloading` window
    still owes its download-ticket submissions -- a crash there would otherwise
    strand the item forever. Re-driving is safe: `register_ena_study` is
    idempotent, and the submit loop reuses any download ticket a prior run
    already created rather than re-submitting. Items are grouped by batch so each
    shares one task, same as a fresh submission, all bound by the same
    process-wide semaphore. Returns the count scheduled, for logging.
    """
    pool = app.state.pool
    rows = await fetch_inflight_ena_import_batch_items(pool)
    if not rows:
        return 0

    by_batch: dict[int, list[asyncpg.Record]] = {}
    for row in rows:
        by_batch.setdefault(row["batch_idx"], []).append(row)

    total = 0
    for batch_idx, batch_rows in by_batch.items():
        principal_idx = batch_rows[0]["submitted_by_principal_idx"]
        try:
            # Inside the guard: an unresolvable principal must fail only this
            # batch, not raise out of the lifespan reconcile and keep the whole
            # control plane down -- the same per-accession isolation this module
            # promises everywhere else.
            principal = await load_human_user(pool, principal_idx)
        except PrincipalUnusableError as exc:
            _log.warning("cannot re-drive ena_import_batch %d: %s", batch_idx, exc)
            for r in batch_rows:
                await _set_item_state(
                    pool,
                    r["idx"],
                    BatchItemState.FAILED,
                    failure_reason=f"not re-driven, submitting principal unusable: {exc.detail}",
                )
            continue
        items = [
            BatchImportItemHandle(
                idx=r["idx"],
                batch_idx=batch_idx,
                ena_study_accession=r["ena_study_accession"],
                requested_run_accessions=r["requested_run_accessions"],
            )
            for r in batch_rows
        ]
        _log.warning(
            "re-driving %d in-flight ena_import_batch_item row(s) for batch %d at startup",
            len(items),
            batch_idx,
        )
        schedule_ena_import_batch(
            app,
            items=items,
            principal=principal,
        )
        total += len(items)
    return total


async def fetch_batch_status(pool: asyncpg.Pool, *, batch_idx: int) -> BatchImportStatus | None:
    """Read a batch's current, rolled-up per-item status. Returns None if
    `batch_idx` names no row.

    A `downloading` item's `download_work_ticket_idxs`' `work_ticket.state` are
    rolled up ON DEMAND (never persisted back -- a pure read): any ticket failed or
    cancelled -> `failed` (naming the ticket(s); the batch itself is never failed);
    any non-terminal -> stays `downloading`; all terminal-success -> `done`, or
    `completed_partial` when one of the item's runs has a recorded download failure
    and no stored reads. Every other persisted state passes through unchanged.
    """
    if not await ena_import_batch_exists(pool, batch_idx):
        return None

    item_rows = await fetch_ena_import_batch_items(pool, batch_idx)

    all_ticket_idxs = sorted({idx for row in item_rows for idx in row["download_work_ticket_idxs"]})
    ticket_states: dict[int, str] = {}
    if all_ticket_idxs:
        ticket_rows = await fetch_work_ticket_states_for_idxs(pool, all_ticket_idxs)
        ticket_states = {r["work_ticket_idx"]: r["state"] for r in ticket_rows}

    # ena_run_outcomes is a JSONB column; asyncpg has no default jsonb codec, so
    # it comes back as a JSON string. Empty ('[]') until register_ena_study ran.
    outcomes = [_OUTCOMES.validate_json(row["ena_run_outcomes"]) for row in item_rows]
    runs_of_interest = [
        row["requested_run_accessions"]
        if row["requested_run_accessions"] is not None
        else [o.run_accession for o in item_outcomes]
        for row, item_outcomes in zip(item_rows, outcomes, strict=True)
    ]
    run_accessions = sorted({run for runs in runs_of_interest for run in runs})
    failed_downloads = await fetch_failed_downloads(pool, run_accessions=run_accessions)
    reads_sources = await fetch_reads_sources(pool, run_accessions=run_accessions)

    items: list[BatchImportItem] = []
    for row, ena_runs, interest in zip(item_rows, outcomes, runs_of_interest, strict=True):
        state = BatchItemState(row["state"])
        failure_reason = row["failure_reason"]
        ticket_idxs = list(row["download_work_ticket_idxs"])
        if state == BatchItemState.DOWNLOADING and ticket_idxs:
            states = [ticket_states.get(idx) for idx in ticket_idxs]
            unsuccessful = [
                f"{idx} ({s})"
                for idx, s in zip(ticket_idxs, states, strict=True)
                if s in _TERMINAL_UNSUCCESSFUL_STATES
            ]
            if unsuccessful:
                state = BatchItemState.FAILED
                failure_reason = f"download work_ticket(s) did not complete: {unsuccessful}"
            elif all(s in _TERMINAL_SUCCESS_STATES for s in states):
                state = BatchItemState.DONE
                failed = [run for run in interest if run in failed_downloads]
                if failed:
                    state = BatchItemState.COMPLETED_PARTIAL
                    failure_reason = _failed_runs_reason(failed, failed_downloads)
                    ena_runs = [_with_download_failure(o, failed_downloads) for o in ena_runs]
            else:
                # Any ticket not explicitly terminal-success -- still running, an
                # unrecognized state, or a missing work_ticket row (state None) --
                # must not read as success.
                state = BatchItemState.DOWNLOADING
        ena_runs = [_with_reads_source(o, reads_sources) for o in ena_runs]
        items.append(
            BatchImportItem(
                idx=row["idx"],
                ena_study_accession=row["ena_study_accession"],
                requested_run_accessions=row["requested_run_accessions"],
                state=state,
                study_idx=row["study_idx"],
                failure_reason=failure_reason,
                download_work_ticket_idxs=ticket_idxs,
                ena_runs=ena_runs,
            )
        )
    return BatchImportStatus(ena_import_batch_idx=batch_idx, items=items)


def _failed_runs_reason(failed: list[str], failed_downloads: dict[str, FailedDownload]) -> str:
    listed = [
        f"{run} ({failed_downloads[run].failure_type.value})"
        for run in failed[:_LISTED_FAILED_RUNS]
    ]
    if len(failed) > _LISTED_FAILED_RUNS:
        listed.append(f"and {len(failed) - _LISTED_FAILED_RUNS} more")
    return ", ".join(listed)


def _with_reads_source(
    outcome: EnaRunImportOutcome,
    reads_sources: dict[str, tuple[DownloadSource, IntegrityCheck]],
) -> EnaRunImportOutcome:
    if outcome.run_accession not in reads_sources:
        return outcome
    source, check = reads_sources[outcome.run_accession]
    return outcome.model_copy(update={"reads_source": source, "download_integrity_check": check})


def _with_download_failure(
    outcome: EnaRunImportOutcome, failed_downloads: dict[str, FailedDownload]
) -> EnaRunImportOutcome:
    if outcome.run_accession not in failed_downloads:
        return outcome
    failed = failed_downloads[outcome.run_accession]
    return outcome.model_copy(
        update={
            "status": EnaRunRegistrationStatus.DOWNLOAD_FAILED.value,
            "failure_reason": failed.reason,
            "failure_type": failed.failure_type,
        }
    )
