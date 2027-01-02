"""The two writes that put a finished work ticket back to PENDING for another run.

Both run inside the caller's transaction, after the caller's own checks, and neither
dispatches: the caller dispatches after commit.
"""

from __future__ import annotations

import asyncpg
from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.auth_constants import SystemRole
from qiita_common.models import StepProgressState, WorkTicketState

from .auth.principal import Principal
from .repositories import READ_COMMITTED, require_transaction, transaction_isolation
from .work_ticket_cancel import REAP_IN_FLIGHT

# A reset from these states deletes the ticket's dismissal of its FAILED state; a
# reset from any other state deletes no dismissal. The rule is in `ticket_dismissal`.
_DISMISSAL_CLEARED_FROM = frozenset({WorkTicketState.FAILED.value, WorkTicketState.CANCELLED.value})
_CLEARED_DISMISSAL_STATE = WorkTicketState.FAILED.value


def sees_reap_note(principal: Principal) -> bool:
    """Whether `principal` is shown a failed reap's note: a system_admin only. The
    note is the orchestrator client's exception text, which can name the orchestrator's
    address and the SLURM error; `reap_pending_since` shows every caller who may read
    the ticket that a reap is pending."""
    return principal.has_role(SystemRole.SYSTEM_ADMIN)


class ReapPending(Exception):
    """A cancel's reap of the ticket's SLURM jobs has not succeeded: it is running, was
    interrupted, or failed (`work_ticket.reap_pending_since`, `reap_note`). A job it has
    not reached may still be running under the ticket, so the ticket is not redriven
    until a cancel reaps without error."""

    # The `reason` code of the 409 every redrive route answers it with.
    REASON = "reap_pending"

    def __init__(self, work_ticket_idx: int, pending_since: object, note: str) -> None:
        self.work_ticket_idx = work_ticket_idx
        self.pending_since = pending_since
        self.note = note
        super().__init__(self.message(with_note=False))

    def message(self, *, with_note: bool) -> str:
        """The refusal text. A failed reap's note (the orchestrator client's error) is
        included only when `with_note` (`sees_reap_note`)."""
        idx, since = self.work_ticket_idx, self.pending_since
        if self.note == REAP_IN_FLIGHT:
            what = (
                f"the reap of its SLURM jobs by a cancel started at {since} has not"
                " finished: it is running, or the cancel was interrupted"
            )
        else:
            what = f"the reap of its SLURM jobs by a cancel started at {since} failed"
            if with_note:
                what += f": {self.note}"
        return (
            f"work_ticket {idx}: {what}. It is not redriven until a reap"
            f" succeeds; reap it with `qiita-admin ticket cancel {idx}`"
            f" (POST /work-ticket/cancel with work_ticket_idxs [{idx}])"
        )


async def reset_ticket_to_pending(
    conn: asyncpg.Connection, *, work_ticket_idx: int, from_state: str
) -> bool:
    """Set the ticket PENDING and clear what its last outcome left on it: the failure
    columns, the notification mark, `started_at`, and from FAILED or CANCELLED the
    dismissal of its FAILED state. Guarded on `from_state`, so a ticket that changed
    state since the caller read it is left alone: returns False then, True when the
    row was updated. Raises `ReapPending` while a cancel's reap of the ticket has not
    succeeded, so every redrive path refuses it, and RuntimeError outside a READ
    COMMITTED transaction."""
    require_transaction(conn)
    # READ COMMITTED gives each statement its own snapshot, so the dismissal DELETE
    # below sees a dismissal that committed while the UPDATE waited for the ticket's
    # row lock (`ticket_dismissal.dismiss_work_ticket` takes it). Under REPEATABLE
    # READ the DELETE would read the transaction's first snapshot and leave that
    # dismissal in place.
    isolation = await transaction_isolation(conn)
    if isolation != READ_COMMITTED:
        raise RuntimeError(
            f"reset_ticket_to_pending needs a READ COMMITTED transaction; this one is {isolation!r}"
        )
    updated = await conn.fetchval(
        "UPDATE qiita.work_ticket"
        " SET state = $1::qiita.work_ticket_state,"
        "     retry_count = 0,"
        "     failure_type = NULL,"
        "     failure_stage = NULL,"
        "     failure_step_name = NULL,"
        "     failure_reason = NULL,"
        # The last outcome may already have been notified; the next run's own
        # terminal state must be notified too.
        "     notified_at = NULL,"
        "     notify_attempts = 0,"
        # The caller dispatches the ticket itself, so it is no longer held: the
        # pump must not release it a second time, and abandon-plan must see it as
        # running (`actions/align_abandon.py`).
        "     dispatch_held = false,"
        # The next claim starts a new run's clock.
        "     started_at = NULL"
        " WHERE work_ticket_idx = $2"
        "   AND state = $3::qiita.work_ticket_state"
        "   AND reap_pending_since IS NULL"
        " RETURNING work_ticket_idx",
        WorkTicketState.PENDING.value,
        work_ticket_idx,
        from_state,
    )
    if updated is not None:
        # Its own statement, after the UPDATE, for the snapshot the isolation check
        # above explains. Run from every state, so each redrive path runs the same
        # statements (`actions/align_rerun._MAX_STATEMENTS`).
        await conn.execute(
            "DELETE FROM qiita.work_ticket_dismissal"
            " WHERE work_ticket_idx = $1 AND dismissed_state = $2::qiita.work_ticket_state"
            "   AND $3::boolean",
            work_ticket_idx,
            _CLEARED_DISMISSAL_STATE,
            from_state in _DISMISSAL_CLEARED_FROM,
        )
        return True
    # Read only on refusal, so a redrive that goes through runs three statements here.
    reap = await conn.fetchrow(
        "SELECT reap_pending_since, reap_note FROM qiita.work_ticket WHERE work_ticket_idx = $1",
        work_ticket_idx,
    )
    if reap is not None and reap["reap_pending_since"] is not None:
        raise ReapPending(work_ticket_idx, reap["reap_pending_since"], reap["reap_note"])
    return False


def redrive_keeps_completed_steps(action_id: str) -> bool:
    """Whether a redrive of a ticket running `action_id` keeps its `completed` progress
    rows, so the runner skips the steps that finished. Every action does except
    download-ena-study: its roster is read again on dispatch, so a kept completed
    ingest would be stale."""
    return action_id != DOWNLOAD_ENA_STUDY_ACTION_ID


async def drop_dead_step_rows(
    conn: asyncpg.Connection, *, work_ticket_idx: int, action_id: str, after_cancel: bool
) -> int:
    """Delete the progress rows a redrive of a ticket running `action_id` must not
    keep, and return how many went.

    `completed` survives where `redrive_keeps_completed_steps(action_id)` says so,
    and the runner then fast-forwards finished entries; otherwise it goes too. Of
    the rest, the question is whether the row still names a job worth adopting —
    `_adopt_or_submit` re-attaches by the persisted `slurm_job_id`, and the runner
    may only adopt a LIVE attempt.

      * `failed` — always dropped. Re-using that attempt number would collide
        (record_submitted rejects anything but submitting→, and record_failed
        refuses failed→failed), wedging the redrive on the dead row. Dropped, the
        runner re-enters the entry, finds the orphaned on-disk attempt dir and
        advances past it to a fresh one (it can neither reuse the stale read-only
        output nor delete the SLURM-job-owned dir — see `_attempt_is_unowned`).
      * in-flight WITH a job id — kept when redriving a FAILED ticket. A FAILED
        ticket CAN have a live job: when a step OOM-kills, the runner escalates and
        submits attempt N+1, so a ticket that then fails leaves that attempt live
        with a real id. Dropping it would strand the job outright — the CP forgets
        the id, nothing polls it, and no later redrive can reclaim it.
      * in-flight WITHOUT a job id (a `submitting` write-ahead row) — dropped. Its
        only handle is the deterministic `job_name`, and the find-by-name orphan
        closer that would use it runs solely on a startup resume; a redrive is a
        fresh dispatch, so a kept row would fall through to a fresh
        submit writing into the same attempt dir a possibly-live orphan is already
        using. Dropping it restores the advance-to-a-fresh-dir guard.

    `after_cancel` is the carve-out: cancel is terminal-flip-then-scancel, and the
    runner's abort path stops without recording the step row terminal — so a
    cancelled ticket keeps an in-flight row naming a job the reap already killed.
    Adopting it would re-attach to a dead job, so a post-cancel redrive drops every
    non-completed row."""
    require_transaction(conn)
    status = await conn.execute(
        "DELETE FROM qiita.work_ticket_step"
        " WHERE work_ticket_idx = $1"
        "   AND CASE WHEN state = $2 THEN NOT $5::boolean"
        "            ELSE $3::boolean OR state = $4 OR slurm_job_id IS NULL END",
        work_ticket_idx,
        StepProgressState.COMPLETED.value,
        after_cancel,
        StepProgressState.FAILED.value,
        redrive_keeps_completed_steps(action_id),
    )
    return int(status.split()[-1])
