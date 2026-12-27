"""What the Home and ticket pages show for a work ticket, decided from the API's
answers: the state's icon, word and color; the failure wording by case; whether
the rerun and dismiss buttons show; the refresh rate; the `qiita` commands under
each view; and the page messages for `/run`'s and `/dismiss`'s refusals.

Labels use the CLI's words (en-US), with US spelling: the state `cancelled` is
labeled "Canceled", while a command keeps the wire value (`--state cancelled`).
"""

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, assert_never

from markupsafe import Markup
from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.backend_failure import FailureKind
from qiita_common.models import FailureType, WorkTicketState
from qiita_common.models.reference import ReferenceHandle
from qiita_common.models.work_ticket import (
    RUN_APPLICABLE_WORK_TICKET_STATES,
    TERMINAL_WORK_TICKET_STATES,
    WORK_TICKET_LIST_MAX_LIMIT,
    StepProgressState,
    WorkTicket,
)

from ..reference_handle_walk import LOOKUP_FAILED_LABEL, names_a_reference
from ..ticket_dismissal import is_dismissable
from .api_client import ApiAnswer
from .i18n import page_text

# The ticket refresh (`static/pages/ticket_refresh.js`): every FAST_REFRESH_INTERVAL
# during FAST_REFRESH_WINDOW after the ticket started running (`started_at`), then
# every SLOW_REFRESH_INTERVAL. A ticket that has not started (no `started_at`,
# including one claimed before the column existed) refreshes at the slow rate.
FAST_REFRESH_INTERVAL = timedelta(seconds=5)
SLOW_REFRESH_INTERVAL = timedelta(minutes=1)
FAST_REFRESH_WINDOW = timedelta(minutes=1)

# The CLI word for every list's page size: the pages read `GET /work-ticket` with the
# largest `limit` it accepts, and the printed command says so.
LIST_LIMIT = WORK_TICKET_LIST_MAX_LIMIT


@dataclass(frozen=True)
class Badge:
    """A status shown as icon, word and color (WCAG 1.4.1): `css` names the color
    class, `icon` is hidden from screen readers, `label` is the word."""

    css: str
    icon: str
    label: Markup


def state_label(state: WorkTicketState) -> Markup:
    match state:
        case WorkTicketState.PENDING:
            return page_text("Pending")
        case WorkTicketState.QUEUED:
            return page_text("Queued")
        case WorkTicketState.PROCESSING:
            return page_text("Processing")
        case WorkTicketState.COMPLETED:
            return page_text("Completed")
        case WorkTicketState.NO_DATA:
            return page_text("No data")
        case WorkTicketState.FAILED:
            return page_text("Failed")
        case WorkTicketState.CANCELLED:
            return page_text("Canceled")
    assert_never(state)


def _state_icon(state: WorkTicketState) -> str:
    match state:
        case WorkTicketState.PENDING:
            return "○"
        case WorkTicketState.QUEUED:
            return "◔"
        case WorkTicketState.PROCESSING:
            return "◑"
        case WorkTicketState.COMPLETED:
            return "✓"
        case WorkTicketState.NO_DATA:
            return "∅"
        case WorkTicketState.FAILED:
            return "✕"
        case WorkTicketState.CANCELLED:
            return "⊘"
    assert_never(state)


def state_badge(state: WorkTicketState) -> Badge:
    return Badge(css=f"s-{state.value}", icon=_state_icon(state), label=state_label(state))


def step_state_badge(state: StepProgressState) -> Badge:
    """A step attempt's state, in the colors of the ticket state it resembles."""
    match state:
        case StepProgressState.SUBMITTING:
            return Badge(css="s-queued", icon="◔", label=page_text("Submitting"))
        case StepProgressState.SUBMITTED:
            return Badge(css="s-queued", icon="◔", label=page_text("Submitted"))
        case StepProgressState.RUNNING:
            return Badge(css="s-processing", icon="◑", label=page_text("Running"))
        case StepProgressState.COMPLETED:
            return Badge(css="s-completed", icon="✓", label=page_text("Completed"))
        case StepProgressState.FAILED:
            return Badge(css="s-failed", icon="✕", label=page_text("Failed"))
    assert_never(state)


def failure_type_label(failure_type: FailureType) -> Markup:
    match failure_type:
        case FailureType.RETRIABLE:
            return page_text("Retriable")
        case FailureType.PERMANENT:
            return page_text("Permanent")
    assert_never(failure_type)


def is_terminal(state: WorkTicketState) -> bool:
    return state.value in TERMINAL_WORK_TICKET_STATES


# ---------- failure wording ----------


class FailureCase(StrEnum):
    """Which next step the page names for a FAILED ticket."""

    # Held for a rerun: a transient error, not retried automatically after it.
    RETRIABLE = "retriable"
    # Permanent after the automatic retries ran out on transient errors.
    RETRIES_EXHAUSTED = "retries_exhausted"
    # Permanent after a step's memory or walltime escalation reached the action's
    # ceiling.
    RESOURCE_CEILING_EXHAUSTED = "resource_ceiling_exhausted"
    # Every other permanent failure.
    PERMANENT = "permanent"


# The ticket row stores no failure kind, so the case is read from the start of the
# reason, which the runner stores as its failure builder wrote it: a
# `retries_exhausted` reason starts with the kind, and a
# `resource_ceiling_exhausted` reason with this wording around the event, the
# resource word and the ceiling. Both are matched at the start only: a permanent
# reason that quotes either wording later on (a tool's stderr, say) is another case.
_RETRIES_EXHAUSTED_PREFIX = f"{FailureKind.RETRIES_EXHAUSTED.value} ("
_RESOURCE_CEILING_REASON = re.compile(
    r"step [^;]+ at the action (\w+) ceiling \([^)]*\); \1 escalation exhausted, not"
    r" retrying\. Raise the action \1 ceiling or shrink the input\. Original: "
)


def failure_case(ticket: WorkTicket) -> FailureCase | None:
    """The case of a FAILED ticket; None for any other state."""
    if ticket.state is not WorkTicketState.FAILED:
        return None
    if ticket.failure_type is FailureType.RETRIABLE:
        return FailureCase.RETRIABLE
    reason = ticket.failure_reason or ""
    if reason.startswith(_RETRIES_EXHAUSTED_PREFIX):
        return FailureCase.RETRIES_EXHAUSTED
    if _RESOURCE_CEILING_REASON.match(reason):
        return FailureCase.RESOURCE_CEILING_EXHAUSTED
    return FailureCase.PERMANENT


@dataclass(frozen=True)
class FailureGuidance:
    text: Markup
    # Whether the page gives the help address: the cause is not the user's to fix.
    help_address: bool


# Permanent step-failure kinds whose cause is the submitter's to fix: a bad input.
# Every other kind (a nonzero exit, a contract violation, an unknown permanent
# failure, a kind this list does not know) gets the help address.
_USER_FIXABLE_KINDS = frozenset({FailureKind.BAD_INPUT.value})


def failure_guidance(case: FailureCase, failed_kind: str | None) -> FailureGuidance:
    """Our wording of the next step, shown above the server's reason.
    `failed_kind` is the `failure_kind` of the failed step's last attempt, None for
    a failure with no failed step (the submission stage)."""
    match case:
        case FailureCase.RETRIABLE:
            return FailureGuidance(
                page_text(
                    "A transient error stopped this ticket, and it was not retried"
                    " automatically after this failure. It is held for a rerun, which may"
                    " clear it."
                ),
                help_address=False,
            )
        case FailureCase.RETRIES_EXHAUSTED:
            return FailureGuidance(
                page_text(
                    "This ticket failed on transient errors until its automatic retries ran"
                    " out. Rerun it once the cause is fixed."
                ),
                help_address=True,
            )
        case FailureCase.RESOURCE_CEILING_EXHAUSTED:
            return FailureGuidance(
                page_text(
                    "A step ran out of memory or time at the most this workflow allows."
                    " Rerunning as is will repeat this failure. An operator can raise the"
                    " limit, or the work can be submitted again with a smaller input."
                ),
                help_address=True,
            )
        case FailureCase.PERMANENT:
            return FailureGuidance(
                page_text(
                    "Rerunning as is will repeat this failure. Fixing the cause may need a"
                    " change to the input or an operator."
                ),
                help_address=failed_kind not in _USER_FIXABLE_KINDS,
            )
    assert_never(case)


# ---------- rerun and dismiss ----------


class RerunBlock(StrEnum):
    """Why the rerun button is hidden on a ticket whose state `/run` accepts."""

    # A cancel's reap of the ticket's jobs has not succeeded; `/run` refuses.
    REAP_PENDING = "reap_pending"
    # The ticket's action version is not in `GET /action`: no longer enabled, or not
    # open to the caller (the page does not say which).
    ACTION_UNAVAILABLE = "action_unavailable"


@dataclass(frozen=True)
class RerunOffer:
    # Whether the ticket's state is one `/run` accepts.
    applicable: bool
    # Why the button is hidden though the state is applicable; None when it shows.
    blocked: RerunBlock | None

    @property
    def shown(self) -> bool:
        return self.applicable and self.blocked is None


def rerun_applicable(ticket: WorkTicket) -> bool:
    """Whether `/run` accepts the ticket's state (`RUN_APPLICABLE_WORK_TICKET_STATES`)."""
    return ticket.state.value in RUN_APPLICABLE_WORK_TICKET_STATES


def rerun_offer(ticket: WorkTicket, runnable: frozenset[tuple[str, str]] | None) -> RerunOffer:
    """Whether the rerun button shows, to a viewer who can read the ticket (its
    originator or a wet_lab_admin+, the callers `/run` admits). `runnable` holds the
    `(action_id, action_version)` pairs of `GET /action`, or None when that list was
    not read (the state is not applicable, or the read failed): the button then
    shows on an applicable state, and `/run`'s own answer decides."""
    if not rerun_applicable(ticket):
        return RerunOffer(applicable=False, blocked=None)
    if ticket.reap_pending_since is not None:
        return RerunOffer(applicable=True, blocked=RerunBlock.REAP_PENDING)
    if runnable is not None and (ticket.action_id, ticket.action_version) not in runnable:
        return RerunOffer(applicable=True, blocked=RerunBlock.ACTION_UNAVAILABLE)
    return RerunOffer(applicable=True, blocked=None)


def rerun_block_text(block: RerunBlock) -> Markup:
    match block:
        case RerunBlock.REAP_PENDING:
            return page_text("This ticket cannot be rerun until an operator finishes canceling it.")
        case RerunBlock.ACTION_UNAVAILABLE:
            return page_text(
                "This ticket cannot be rerun from here: its workflow version is not"
                " available to you."
            )
    assert_never(block)


def _rerun_keeps_completed_steps(action_id: str) -> bool:
    """Whether a rerun keeps the steps that completed. `/run` keeps their progress
    rows (`ticket_redrive.drop_dead_step_rows`), so the runner skips them, except
    for a download-ena-study ticket, whose completed rows it deletes
    (`routes/work_ticket.py`, `run_work_ticket`)."""
    return action_id != DOWNLOAD_ENA_STUDY_ACTION_ID


def rerun_confirmation_text(ticket: WorkTicket) -> list[Markup]:
    """What a rerun does to `ticket`, said before it runs."""
    state = ticket.state
    match state:
        case WorkTicketState.FAILED:
            return [
                page_text(
                    "Rerunning starts this ticket again. Steps that already completed are"
                    " not run again."
                )
                if _rerun_keeps_completed_steps(ticket.action_id)
                else page_text(
                    "Rerunning starts this ticket again. Every step runs again, including"
                    " the steps that already completed."
                ),
                page_text(
                    "The failure reason and the logs of every failed attempt will no longer"
                    " be shown, including failed attempts of steps that later completed."
                ),
            ]
        case WorkTicketState.CANCELLED:
            return [
                page_text(
                    "An operator canceled this ticket. Rerunning it undoes that cancel and"
                    " starts the ticket again."
                ),
                page_text("The logs of the canceled attempt will no longer be shown."),
            ]
        case WorkTicketState.PENDING:
            # `/run` hands the ticket to `dispatch.schedule_dispatch`, which can still
            # hold it until the data plane is ready and a dispatch slot is free.
            return [
                page_text(
                    "This ticket is waiting to start. Rerunning it hands it to the server"
                    " without waiting for its turn among the tickets submitted with it. It"
                    " may still wait until the server has room to run it."
                ),
            ]
        case (
            WorkTicketState.QUEUED
            | WorkTicketState.PROCESSING
            | WorkTicketState.COMPLETED
            | WorkTicketState.NO_DATA
        ):
            raise ValueError(f"a ticket in {state.value!r} cannot be rerun")
    assert_never(state)


def rerun_not_applicable_text() -> Markup:
    """Said on the rerun page of a ticket whose state `/run` does not accept. It
    names the states of `RUN_APPLICABLE_WORK_TICKET_STATES`, and a test fails when
    that set changes."""
    return page_text("Only failed, canceled and pending tickets can be rerun.")


def dismiss_offered(ticket: WorkTicket, viewer_principal_idx: int) -> bool:
    """Whether the dismiss button shows: to the ticket's originator, on a ticket the
    dismiss route accepts (`ticket_dismissal.is_dismissable`). The ticket read does
    not say whether it was already dismissed; dismissing it again replaces the
    record."""
    return ticket.originator_principal_idx == viewer_principal_idx and is_dismissable(
        ticket.state.value,
        ticket.failure_type.value if ticket.failure_type is not None else None,
        ticket.follow_on_error,
    )


# ---------- refresh ----------


def refresh_delay_seconds(ticket: WorkTicket, now: datetime) -> int | None:
    """Seconds until the ticket's status block is read again; None at a terminal
    state, where the refresh stops."""
    if is_terminal(ticket.state):
        return None
    started = ticket.started_at
    if started is not None and now - started < FAST_REFRESH_WINDOW:
        return int(FAST_REFRESH_INTERVAL.total_seconds())
    return int(SLOW_REFRESH_INTERVAL.total_seconds())


# ---------- targets and contexts ----------


@dataclass(frozen=True)
class TargetPart:
    key: str
    # An identifier or a reference's `name version`, shown as code; or, for a
    # reference no row holds or whose lookup failed, a translated label (`label`).
    value: str | Markup
    label: bool = False


def missing_reference_label() -> Markup:
    """The page's words for a reference no row holds: in en-US, the CLI's
    `MISSING_REFERENCE_LABEL`."""
    return page_text("(no such reference)")


def lookup_failed_label() -> Markup:
    """The page's words for a reference whose name could not be looked up: in en-US,
    `reference_handle_walk.LOOKUP_FAILED_LABEL`."""
    return page_text("(could not look up the reference's name)")


def _reference_part(key: str, handle: Any) -> TargetPart:
    if handle is None:
        return TargetPart(key=key, value=missing_reference_label(), label=True)
    if handle == LOOKUP_FAILED_LABEL:
        return TargetPart(key=key, value=lookup_failed_label(), label=True)
    return TargetPart(
        key=key, value=ReferenceHandle(name=handle["name"], version=handle["version"]).label()
    )


def target_parts(scope_target: dict[str, Any]) -> tuple[str, list[TargetPart]]:
    """A scope target as the CLI prints it, after its reference was named
    (`reference_name.with_reference_names`): its kind, and each other field with its
    value. A reference field holds the reference's name and version, or the page's
    label for the CLI's other two answers (no reference holds the id, the lookup
    failed)."""
    kind = str(scope_target["kind"])
    parts = []
    for key, value in scope_target.items():
        if key == "kind":
            continue
        if names_a_reference(key):
            parts.append(_reference_part(key, value))
        else:
            parts.append(TargetPart(key=key, value=str(value)))
    return kind, parts


def _translate_lookup_failures(body: Any) -> Any:
    """`body` with each reference field that holds `LOOKUP_FAILED_LABEL` holding the
    page's label as plain text instead."""
    if isinstance(body, list):
        return [_translate_lookup_failures(item) for item in body]
    if not isinstance(body, dict):
        return body
    return {
        key: (
            lookup_failed_label().striptags()
            if names_a_reference(key) and value == LOOKUP_FAILED_LABEL
            else _translate_lookup_failures(value)
        )
        for key, value in body.items()
    }


def context_json(context: Any) -> str:
    """An action context, its references named, as the CLI prints JSON; a failed
    lookup's label is in the page's language."""
    return json.dumps(
        _translate_lookup_failures(context), indent=2, ensure_ascii=False, sort_keys=False
    )


# ---------- commands ----------


def _limit_flag() -> str:
    return f"--limit {LIST_LIMIT}"


def ticket_list_command(state: WorkTicketState | None) -> str:
    state_flag = f" --state {state.value}" if state is not None else ""
    return f"qiita ticket list{state_flag} {_limit_flag()}"


SUMMARY_COMMAND = "qiita ticket summary"
NEEDS_ATTENTION_COMMANDS = (
    f"qiita ticket list --state failed --failure-type retriable --dismissed no {_limit_flag()}",
    f"qiita ticket list --follow-on-error {_limit_flag()}",
)
RUNNING_NOW_COMMAND = f"qiita ticket list --active {_limit_flag()}"


def ticket_run_command(work_ticket_idx: int) -> str:
    return f"qiita ticket run {work_ticket_idx}"


def ticket_commands(
    work_ticket_idx: int,
    *,
    log_step_index: int | None,
    rerun: bool,
    dismiss: bool,
) -> list[str]:
    """The commands under a ticket's page: its status and steps, the log tail the
    page shows (0-based step index), and the rerun and dismiss the page offers."""
    commands = [f"qiita ticket status {work_ticket_idx}", f"qiita ticket steps {work_ticket_idx}"]
    if log_step_index is not None:
        commands.append(f"qiita ticket logs {work_ticket_idx} --step-index {log_step_index}")
    if rerun:
        commands.append(ticket_run_command(work_ticket_idx))
    if dismiss:
        commands.append(f"qiita ticket dismiss {work_ticket_idx}")
    return commands


# ---------- refusals ----------


@dataclass(frozen=True)
class Refusal:
    """A page message for an API refusal: our wording, and the server's text shown
    untranslated beside it (None when it sent none)."""

    message: Markup
    server_text: str | None


def _detail(answer: ApiAnswer) -> Any:
    return answer.body.get("detail") if isinstance(answer.body, dict) else None


def _server_text(answer: ApiAnswer) -> str | None:
    """The server's reason in every form `/run` and `/dismiss` send: a string
    `detail`; an object's `reason`, with its inner `detail` (the reap message) and
    its `refused` (a string or an object, shown as JSON) after it."""
    detail = _detail(answer)
    if isinstance(detail, str):
        return detail
    if not isinstance(detail, dict):
        return None
    parts = [str(detail["reason"])] if "reason" in detail else []
    inner = detail.get("detail")
    if isinstance(inner, str):
        parts.append(inner)
    refused = detail.get("refused")
    if isinstance(refused, str):
        parts.append(refused)
    elif refused is not None:
        parts.append(json.dumps(refused, indent=2, ensure_ascii=False))
    missing = detail.get("missing_scopes")
    if isinstance(missing, list):
        parts.append(", ".join(str(scope) for scope in missing))
    return "\n".join(parts) if parts else None


def _reason(answer: ApiAnswer) -> object:
    detail = _detail(answer)
    return detail.get("reason") if isinstance(detail, dict) else None


def rerun_refusal(answer: ApiAnswer) -> Refusal:
    """The page message for a refused `POST /work-ticket/{idx}/run`."""
    server_text = _server_text(answer)
    detail = _detail(answer)
    status = answer.status_code
    if status == 404:
        message = page_text("This ticket does not exist, or you cannot see it.")
    elif status == 403 and isinstance(detail, dict) and "missing_scopes" in detail:
        message = page_text("Your sign-in does not carry every permission this workflow needs.")
    elif status == 403:
        message = page_text("You are not allowed to rerun this ticket.")
    elif status == 409 and _reason(answer) == "reap_pending":
        message = rerun_block_text(RerunBlock.REAP_PENDING)
    elif status == 409 and isinstance(detail, dict) and "current_state" in detail:
        message = page_text(
            "This ticket cannot be rerun in its current state. Its page shows that state."
        )
    elif status == 409:
        message = page_text("The server refused to rerun this ticket.")
    elif status == 410:
        message = page_text("This workflow version is no longer available.")
    elif status == 422:
        message = page_text(
            "The ticket's stored request no longer passes the checks a new submission"
            " must pass, so it cannot be rerun as it is."
        )
    elif status == 503:
        message = page_text("Rerunning is not available right now. Try again later.")
    else:
        message = page_text(
            "The server answered with status %(status)s and did not rerun this ticket.",
            status=status,
        )
    return Refusal(message=message, server_text=server_text)


def dismiss_refusal(answer: ApiAnswer) -> Refusal:
    """The page message for a refused `POST /work-ticket/{idx}/dismiss`."""
    server_text = _server_text(answer)
    status = answer.status_code
    if status == 404:
        message = page_text("This ticket does not exist, or you cannot see it.")
    elif status == 403:
        message = page_text("Only the person who submitted this ticket can dismiss it.")
    elif status == 409:
        message = page_text(
            "This ticket cannot be dismissed in its current state. Its page shows that state."
        )
    else:
        message = page_text(
            "The server answered with status %(status)s and did not dismiss this ticket.",
            status=status,
        )
    return Refusal(message=message, server_text=server_text)
