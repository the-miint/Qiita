"""`pages.ticket_view`: state labels, the failure case, the rerun and dismiss
rules, the refresh rate and the refusal messages, without a request."""

from datetime import UTC, datetime, timedelta

import pytest
from qiita_common.actions import DOWNLOAD_ENA_STUDY_ACTION_ID
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import FailureType, WorkTicketState
from qiita_common.models.reference import MISSING_REFERENCE_LABEL
from qiita_common.models.user import UiLanguage
from qiita_common.models.work_ticket import (
    RUN_APPLICABLE_WORK_TICKET_STATES,
    TERMINAL_WORK_TICKET_STATES,
    WorkTicket,
    WorkTicketFailureStage,
)

from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.i18n import page_language
from qiita_control_plane.pages.ticket_view import (
    FAST_REFRESH_INTERVAL,
    FAST_REFRESH_WINDOW,
    SLOW_REFRESH_INTERVAL,
    FailureCase,
    RerunBlock,
    context_json,
    dismiss_offered,
    dismiss_refusal,
    failure_case,
    failure_guidance,
    lookup_failed_label,
    missing_reference_label,
    refresh_delay_seconds,
    rerun_confirmation_text,
    rerun_not_applicable_text,
    rerun_offer,
    rerun_refusal,
    state_label,
    target_parts,
)
from qiita_control_plane.reference_handle_walk import LOOKUP_FAILED_LABEL
from qiita_control_plane.runner._dispatch import (
    _ceiling_exhausted_failure,
    _retries_exhausted_failure,
    _terminal_attempts_exhausted_failure,
)
from qiita_control_plane.ticket_redrive import redrive_keeps_completed_steps

from .ticket_fixtures import ACTION, ORIGINATOR, ticket_body

_NOW = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)


def _ticket(**overrides) -> WorkTicket:
    return WorkTicket.model_validate(ticket_body(**overrides))


@pytest.fixture(autouse=True)
def _en_us():
    with page_language(UiLanguage.EN_US):
        yield


@pytest.mark.parametrize(
    ("state", "label"),
    [
        (WorkTicketState.PENDING, "Pending"),
        (WorkTicketState.QUEUED, "Queued"),
        (WorkTicketState.PROCESSING, "Processing"),
        (WorkTicketState.COMPLETED, "Completed"),
        (WorkTicketState.NO_DATA, "No data"),
        (WorkTicketState.FAILED, "Failed"),
        (WorkTicketState.CANCELLED, "Canceled"),
    ],
)
def test_state_labels_are_the_cli_words_with_us_spelling(state, label):
    assert str(state_label(state)) == label


# ---------- failure case ----------

_CAUSE = BackendFailure(
    kind=FailureKind.OOM_KILLED,
    stage=WorkTicketFailureStage.STEP_RUN,
    step_name="align",
    reason="killed by the OOM killer",
)


def _failed(failure_type: FailureType, reason: str) -> WorkTicket:
    return _ticket(
        state="failed",
        failure_type=failure_type.value,
        failure_stage="step_run",
        failure_step_name="align",
        failure_reason=reason,
    )


@pytest.mark.parametrize(
    ("ticket", "case"),
    [
        (_failed(FailureType.RETRIABLE, "slurmrestd unreachable"), FailureCase.RETRIABLE),
        (
            _failed(
                FailureType.PERMANENT,
                _retries_exhausted_failure(_CAUSE, retry_count=3, max_retries=3).reason,
            ),
            FailureCase.RETRIES_EXHAUSTED,
        ),
        (
            _failed(
                FailureType.PERMANENT,
                _terminal_attempts_exhausted_failure(
                    type("Entry", (), {"name": "align"})(), retry_count=3, max_retries=3
                ).reason,
            ),
            FailureCase.RETRIES_EXHAUSTED,
        ),
        (
            _failed(
                FailureType.PERMANENT,
                _ceiling_exhausted_failure(
                    _CAUSE, event="OOM-killed", axis="memory", ceiling="32 GB"
                ).reason,
            ),
            FailureCase.RESOURCE_CEILING_EXHAUSTED,
        ),
        (
            _failed(
                FailureType.PERMANENT,
                _ceiling_exhausted_failure(
                    _CAUSE, event="timed out", axis="walltime", ceiling="4:00:00"
                ).reason,
            ),
            FailureCase.RESOURCE_CEILING_EXHAUSTED,
        ),
        (_failed(FailureType.PERMANENT, "exit code 2"), FailureCase.PERMANENT),
        # Either runner wording quoted after the start of another permanent reason
        # (a tool's stderr) is not that case.
        (
            _failed(
                FailureType.PERMANENT,
                "exit code 1; stderr: "
                + _ceiling_exhausted_failure(
                    _CAUSE, event="OOM-killed", axis="memory", ceiling="32 GB"
                ).reason,
            ),
            FailureCase.PERMANENT,
        ),
        (
            _failed(
                FailureType.PERMANENT,
                "exit code 1; stderr: "
                + _retries_exhausted_failure(_CAUSE, retry_count=3, max_retries=3).reason,
            ),
            FailureCase.PERMANENT,
        ),
        (_ticket(state="completed"), None),
    ],
)
def test_the_failure_case_reads_the_type_and_the_runners_reason(ticket, case):
    assert failure_case(ticket) is case


@pytest.mark.parametrize(
    ("case", "kind", "help_address"),
    [
        (FailureCase.RETRIABLE, None, False),
        (FailureCase.RETRIES_EXHAUSTED, "node_fail", True),
        (FailureCase.RESOURCE_CEILING_EXHAUSTED, "oom_killed", True),
        (FailureCase.PERMANENT, "bad_input", False),
        (FailureCase.PERMANENT, "exit_nonzero", True),
        (FailureCase.PERMANENT, "contract_violation", True),
        (FailureCase.PERMANENT, "unknown_permanent", True),
        (FailureCase.PERMANENT, "a-kind-no-one-wrote-yet", True),
        (FailureCase.PERMANENT, None, True),
    ],
)
def test_the_help_address_is_given_where_the_user_cannot_fix_the_cause(case, kind, help_address):
    assert failure_guidance(case, kind).help_address is help_address


# ---------- rerun ----------

_RUNNABLE = frozenset({ACTION})


@pytest.mark.parametrize("state", list(WorkTicketState))
def test_rerun_shows_on_every_state_run_accepts_and_no_other(state):
    extra = {"failure_type": "retriable", "failure_reason": "x"} if state == "failed" else {}
    offer = rerun_offer(_ticket(state=state.value, **extra), _RUNNABLE)
    assert offer.shown is (state.value in RUN_APPLICABLE_WORK_TICKET_STATES)


def test_rerun_is_hidden_with_its_reason_while_a_cancels_reap_is_pending():
    ticket = _ticket(state="cancelled", reap_pending_since=_NOW.isoformat())
    offer = rerun_offer(ticket, _RUNNABLE)
    assert (offer.applicable, offer.blocked, offer.shown) == (True, RerunBlock.REAP_PENDING, False)


def test_rerun_is_hidden_when_the_action_version_is_not_in_get_action():
    offer = rerun_offer(_ticket(state="pending"), frozenset({(ACTION[0], "other-version")}))
    assert (offer.blocked, offer.shown) == (RerunBlock.ACTION_UNAVAILABLE, False)


def test_rerun_shows_when_get_action_could_not_be_read():
    assert rerun_offer(_ticket(state="pending"), None).shown


def _confirmation(**overrides) -> str:
    return " ".join(str(p) for p in rerun_confirmation_text(_ticket(**overrides)))


@pytest.mark.parametrize("state", sorted(RUN_APPLICABLE_WORK_TICKET_STATES))
def test_every_runnable_state_has_confirmation_text(state):
    extra = {"failure_type": "retriable", "failure_reason": "x"} if state == "failed" else {}
    assert _confirmation(state=state, **extra)


def test_the_cancel_confirmation_says_it_undoes_the_operators_cancel():
    text = _confirmation(state="cancelled")
    assert "undoes that cancel" in text and "canceled attempt" in text


@pytest.mark.parametrize(
    ("action_id", "phrase"),
    [
        (ACTION[0], "Steps that already completed are not run again."),
        (DOWNLOAD_ENA_STUDY_ACTION_ID, "Every step runs again"),
    ],
)
def test_the_failed_confirmation_says_whether_completed_steps_run_again(action_id, phrase):
    text = _confirmation(
        state="failed", failure_type="permanent", failure_reason="x", action_id=action_id
    )
    assert phrase in text


@pytest.mark.parametrize("action_id", [ACTION[0], DOWNLOAD_ENA_STUDY_ACTION_ID])
def test_the_failed_confirmation_follows_the_predicate_run_deletes_by(action_id):
    """The page says what `/run` does to the completed steps: its text follows
    `ticket_redrive.redrive_keeps_completed_steps`, by which the route deletes them."""
    text = _confirmation(
        state="failed", failure_type="permanent", failure_reason="x", action_id=action_id
    )
    keeps = redrive_keeps_completed_steps(action_id)
    assert keeps is (action_id != DOWNLOAD_ENA_STUDY_ACTION_ID)
    assert ("Steps that already completed are not run again." in text) is keeps
    assert ("Every step runs again" in text) is not keeps


def test_the_pending_confirmation_does_not_promise_an_immediate_start():
    text = _confirmation(state="pending")
    assert "without waiting for its turn" in text and "may still wait" in text
    assert "starts it now" not in text
    assert "lets it start" in text and "hands it to the server" not in text


def test_the_not_applicable_text_names_the_states_run_accepts():
    """The sentence names failed, canceled and pending; a change to the set `/run`
    accepts fails here until the sentence follows it."""
    assert RUN_APPLICABLE_WORK_TICKET_STATES == {
        WorkTicketState.FAILED.value,
        WorkTicketState.CANCELLED.value,
        WorkTicketState.PENDING.value,
    }
    assert str(rerun_not_applicable_text()) == (
        "Only failed, canceled and pending tickets can be rerun."
    )


# ---------- dismiss ----------


@pytest.mark.parametrize(
    ("overrides", "viewer", "offered"),
    [
        ({"state": "failed", "failure_type": "retriable", "failure_reason": "x"}, ORIGINATOR, True),
        (
            {"state": "failed", "failure_type": "permanent", "failure_reason": "x"},
            ORIGINATOR,
            False,
        ),
        ({"state": "completed", "follow_on_error": "refused"}, ORIGINATOR, True),
        ({"state": "completed"}, ORIGINATOR, False),
        ({"state": "failed", "failure_type": "retriable", "failure_reason": "x"}, 999, False),
    ],
)
def test_dismiss_is_offered_to_the_originator_on_a_dismissable_ticket(overrides, viewer, offered):
    assert dismiss_offered(_ticket(**overrides), viewer) is offered


# ---------- refresh ----------


@pytest.mark.parametrize(
    ("state", "started_ago", "expected"),
    [
        ("processing", timedelta(seconds=10), int(FAST_REFRESH_INTERVAL.total_seconds())),
        ("processing", FAST_REFRESH_WINDOW + timedelta(seconds=1), 60),
        ("processing", None, int(SLOW_REFRESH_INTERVAL.total_seconds())),
        ("pending", None, 60),
        ("queued", timedelta(seconds=30), 5),
    ],
)
def test_the_refresh_is_fast_in_the_first_minute_after_the_ticket_started(
    state, started_ago, expected
):
    started_at = (_NOW - started_ago).isoformat() if started_ago is not None else None
    assert refresh_delay_seconds(_ticket(state=state, started_at=started_at), _NOW) == expected


@pytest.mark.parametrize("state", TERMINAL_WORK_TICKET_STATES)
def test_the_refresh_stops_at_a_terminal_state(state):
    extra = {"failure_type": "permanent", "failure_reason": "x"} if state == "failed" else {}
    ticket = _ticket(state=state, started_at=_NOW.isoformat(), **extra)
    assert refresh_delay_seconds(ticket, _NOW) is None


# ---------- targets ----------


@pytest.mark.parametrize(
    ("value", "shown", "label"),
    [
        ({"name": "silva", "version": "138"}, "silva 138", False),
        (None, MISSING_REFERENCE_LABEL, True),
        (LOOKUP_FAILED_LABEL, LOOKUP_FAILED_LABEL, True),
        # Any other text is shown as it is, as the CLI's `handle_label` shows it.
        ("held by the walk", "held by the walk", False),
    ],
)
def test_a_reference_target_is_named_with_the_clis_three_answers(value, shown, label):
    kind, parts = target_parts({"kind": "reference", "reference": value})
    assert kind == "reference"
    assert [(p.key, str(p.value), p.label) for p in parts] == [("reference", shown, label)]


def test_the_page_labels_are_the_clis_words_in_en_us():
    assert str(missing_reference_label()) == MISSING_REFERENCE_LABEL
    assert str(lookup_failed_label()) == LOOKUP_FAILED_LABEL


def test_a_failed_lookup_in_a_context_is_labeled_in_the_page_language():
    context = {"host_reference": LOOKUP_FAILED_LABEL, "other_reference": None, "note": "x"}
    with page_language(UiLanguage.ES_MX):
        shown = context_json(context)
        label = lookup_failed_label().striptags()
    assert label != LOOKUP_FAILED_LABEL
    assert f'"host_reference": "{label}"' in shown
    assert '"other_reference": null' in shown


def test_other_targets_show_their_idx_as_the_cli_does():
    kind, parts = target_parts({"kind": "prep_sample", "prep_sample_idx": 42})
    assert (kind, [(p.key, p.value) for p in parts]) == ("prep_sample", [("prep_sample_idx", "42")])


# ---------- refusals ----------


def _answer(status: int, detail: object) -> ApiAnswer:
    return ApiAnswer(status_code=status, body={"detail": detail})


@pytest.mark.parametrize(
    ("answer", "message", "server_parts"),
    [
        (_answer(404, "work_ticket 5 not found"), "does not exist", ["work_ticket 5 not found"]),
        (
            _answer(403, {"reason": "missing required action scopes", "missing_scopes": ["a:b"]}),
            "permission",
            ["missing required action scopes", "a:b"],
        ),
        (_answer(403, "system_role user not in audience"), "not allowed", ["not in audience"]),
        (
            _answer(409, {"reason": "reap_pending", "detail": "the reap of job 7 has not run"}),
            "finishes canceling",
            ["reap_pending", "the reap of job 7 has not run"],
        ),
        (
            _answer(409, {"reason": "work_ticket is in 'completed'", "current_state": "completed"}),
            "current state",
            ["work_ticket is in 'completed'"],
        ),
        (_answer(409, "action a/1 no longer enabled"), "refused", ["no longer enabled"]),
        (_answer(410, "gone"), "no longer available", ["gone"]),
        (
            _answer(422, {"reason": "refused", "refused": {"field": "bad"}}),
            "stored request",
            ["refused", '"field": "bad"'],
        ),
        (
            _answer(422, {"reason": "refused", "refused": "no such pool"}),
            "stored",
            ["no such pool"],
        ),
        (_answer(503, "compute backend unavailable"), "not available right now", ["compute"]),
        (ApiAnswer(status_code=502, body=None), "502", []),
    ],
)
def test_each_run_refusal_has_a_message_and_keeps_the_servers_reason(answer, message, server_parts):
    refusal = rerun_refusal(answer)
    assert message in str(refusal.message)
    for part in server_parts:
        assert part in (refusal.server_text or "")
    if not server_parts:
        assert refusal.server_text is None


@pytest.mark.parametrize(
    ("status", "message"),
    [(404, "does not exist"), (403, "Only the person"), (409, "current state"), (500, "500")],
)
def test_each_dismiss_refusal_has_a_message(status, message):
    assert message in str(dismiss_refusal(_answer(status, "server says no")).message)
