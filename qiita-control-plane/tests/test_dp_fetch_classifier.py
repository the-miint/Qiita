"""Unit tests for the data-plane failure classification both services share
(`qiita_common.data_plane_errors`) and the control-plane wrapper that files it
(`runner/_upload.py`).

Pins which DP-fetch failures are RETRIABLE (`DATA_PLANE_TRANSIENT`) — a DuckLake
serialization conflict (Postgres SQLSTATE 40001) surfaced over Flight, a gRPC
UNAVAILABLE, the data plane refusing a request for want of a free connection, and an
expired signing token — while every other DP-fetch failure stays permanent
(`BAD_INPUT`), including the other unauthenticated causes, which share the expiry's
pyarrow error class and gRPC status but not its self-healing.

The classifier matches the *stringified* exception by message, because there is no type
to match on at this layer: the pyarrow class differs per gRPC status (a `FlightError`
subclass for most, `ArrowInvalid` — a plain `ValueError` — for RESOURCE_EXHAUSTED), and
the DuckLake conflict arrives as text inside a Flight error rather than as the
`asyncpg` exception the control plane's own DB errors raise. A representative real
string is captured here for each. If the data plane ever reformats one of these, THIS
test is what fails, rather than every DP fetch silently reverting to permanent in
production.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from qiita_common.backend_failure import FailureKind
from qiita_common.data_plane_errors import (
    DATA_PLANE_BUSY_SIGNATURE,
    DATA_PLANE_TICKET_EXPIRED_SIGNATURES,
    is_data_plane_busy,
    is_data_plane_serialization_conflict,
    is_data_plane_status,
    is_data_plane_ticket_expired,
    is_data_plane_unavailable,
)
from qiita_common.models import WorkTicketFailureStage

from qiita_control_plane.runner._upload import _submission_dp_fetch_failure
from qiita_control_plane.testing.flight import REAL_BUSY_REFUSAL as _REAL_BUSY
from qiita_control_plane.testing.flight import real_refusal
from qiita_control_plane.testing.run_context import run_context

# A representative stringified pyarrow FlightError carrying the Postgres 40001
# serialization message, as seen verbatim in a real read-mask fan-out
# failure_reason (the concurrent DuckLake-attach race this classifier exists for).
# The data plane's sources, which the contract tests below parse rather than restate.
DATA_PLANE_SRC = Path(__file__).resolve().parents[2] / "qiita-data-plane" / "src"

_REAL_40001 = (
    "FlightInternalError: Flight returned internal error, with message: data plane "
    "stream error: External error: failed to attach DuckLake: Invalid Error: Failed "
    'to insert config option in DuckLake: Failed to execute query "UPDATE '
    '\\"public\\".\\"ducklake_metadata\\" SET ...": ERROR:  could not serialize '
    "access due to concurrent update\n"
)


# A representative stringified pyarrow FlightUnavailableError — the DP briefly
# unreachable (saturated by a read-mask fan-out, restarting during a deploy),
# captured verbatim from a real read-mask failure_reason. gRPC UNAVAILABLE is
# transient by definition; a redrive self-heals once the DP is back.
_REAL_UNAVAILABLE = (
    "could not materialize reads for prep_sample 30451 from the data plane: "
    "FlightUnavailableError: Flight returned unavailable error, with message: failed "
    "to connect to all addresses; last error: UNKNOWN: ipv4:127.0.0.1:50051: "
    "connection attempt timed out before receiving SETTINGS frame"
)


# A representative stringified pyarrow FlightUnauthenticatedError carrying the
# data plane's `AuthError::Expired` text, captured verbatim from a read-mask
# failure_reason. The signing token aged out before the call reached the DP; the
# next attempt mints a fresh one, so a redrive self-heals it.
# The message body of the string in the incident report, with the CP's own
# "FlightUnauthenticatedError: " prefix dropped: this is `str(exc)` as the classifier
# receives it (`_upload.py` passes the exception, not the composed failure_reason).
# With the prefix, the `unauthenticated` half of the match would be satisfied by the
# CP's own text and the fixture would stop testing pyarrow's rendering at all.
_REAL_EXPIRED = "Flight returned unauthenticated error, with message: ticket expired"


# The same gRPC status and the same pyarrow class, from `AuthError::InvalidSignature`
# — a key mismatch between the CP and the DP, which no redrive fixes. This is why
# the classifier keys off the expiry text and not the error class.
_REAL_BAD_SIGNATURE = "Flight returned unauthenticated error, with message: invalid signature"


# ---------------------------------------------------------------------------
# pyarrow's SECOND rendering.
#
# The fixtures above are the message-prefix form ("Flight returned <status> error,
# with message: …"). pyarrow also renders a status the server actually returned as
# "<message>. Detail: <Status>. gRPC client debug context: …", with the error CLASS
# NAME absent. Which form you get is not the error's kind — it is where the failure
# happened: a client-side connect failure takes the first, a status the data plane
# put on the wire takes the second.
#
# Captured from a pyarrow 23.0.1 FlightServerBase (the uv.lock version) raising each
# status, with controls: the same message under a different status renders a
# different Detail, and the same status with a different message keeps the Detail —
# so each half of the expiry match is shown to discriminate.
#
# Both fixtures are shapes a live data plane produces: it answers `unauthenticated` for
# an expired ticket and `unavailable` when it cannot open a DuckLake connection (the
# catalog unreachable or at its connection limit).
_SERVER_RETURNED_EXPIRED = (
    "ticket expired. Detail: Unauthenticated. gRPC client debug context: "
    "UNKNOWN:Error received from peer ipv4:127.0.0.1:50112 "
    '{created_time:"2026-09-03T21:17:51.828988-06:00", grpc_status:16, '
    'grpc_message:"ticket expired. Detail: Unauthenticated"}. Client context: '
    "IOError: Server never sent a data message. Detail: Internal"
)

# A server-returned UNAVAILABLE: no connect failure happened, so none of the
# connect-shaped substrings appear — which is the half of the match this fixture
# discriminates.
_SERVER_RETURNED_UNAVAILABLE = (
    "data plane is shutting down. Detail: Unavailable. gRPC client debug context: "
    "UNKNOWN:Error received from peer ipv4:127.0.0.1:50112 "
    '{created_time:"2026-09-03T21:17:51.830074-06:00", grpc_status:14, '
    'grpc_message:"data plane is shutting down. Detail: Unavailable"}'
)


def test_expiry_is_detected_in_both_pyarrow_renderings():
    """The classifier must fire on the form a live data plane produces, not only on
    the message-prefix form the other fixtures use."""
    assert is_data_plane_ticket_expired(Exception(_REAL_EXPIRED)) is True
    assert is_data_plane_ticket_expired(Exception(_SERVER_RETURNED_EXPIRED)) is True


def test_a_data_plane_that_is_up_but_unavailable_is_retriable():
    """A server-returned UNAVAILABLE carries no connect failure, so the three
    connect-shaped substrings never appear and only "detail: unavailable" matches it.
    The data plane answers this status when it cannot open a DuckLake connection, and
    gRPC defines it as retriable, so a redrive self-heals it and it must not land as a
    bad-input an operator resolves."""
    assert is_data_plane_unavailable(Exception(_SERVER_RETURNED_UNAVAILABLE)) is True
    f = _submission_dp_fetch_failure("could not fetch ...", Exception(_SERVER_RETURNED_UNAVAILABLE))
    assert f.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert f.transient is True


def test_the_two_renderings_do_not_cross_contaminate():
    """The controls that make the above discriminating: a different status under the
    same message must not read as an expiry, and neither rendering of UNAVAILABLE
    may read as one."""
    # Synthesized from the captured fixture, not captured: the grpc_status:16 it
    # leaves behind makes it a string pyarrow would not emit. That is fine here —
    # the subject is the substring match, not the rendering.
    same_message_other_status = _SERVER_RETURNED_EXPIRED.replace(
        "Detail: Unauthenticated", "Detail: Internal"
    )
    assert is_data_plane_ticket_expired(Exception(same_message_other_status)) is False
    assert is_data_plane_ticket_expired(Exception(_SERVER_RETURNED_UNAVAILABLE)) is False
    assert is_data_plane_unavailable(Exception(_SERVER_RETURNED_EXPIRED)) is False


def test_serialization_conflict_is_detected():
    assert is_data_plane_serialization_conflict(Exception(_REAL_40001)) is True


def test_non_serialization_error_is_not_detected():
    assert is_data_plane_serialization_conflict(Exception("some other flight error")) is False
    assert is_data_plane_serialization_conflict(FileNotFoundError("missing file")) is False


def test_unavailable_is_detected():
    assert is_data_plane_unavailable(Exception(_REAL_UNAVAILABLE)) is True


def test_non_unavailable_error_is_not_detected():
    # A serialization conflict is retriable, but NOT via the unavailable path.
    assert is_data_plane_unavailable(Exception(_REAL_40001)) is False
    assert is_data_plane_unavailable(Exception("some other flight error")) is False


def test_ticket_expired_is_detected():
    assert is_data_plane_ticket_expired(Exception(_REAL_EXPIRED)) is True


def test_other_unauthenticated_errors_are_not_detected():
    # Same class, same gRPC status, permanent cause — must not be swept in.
    assert is_data_plane_ticket_expired(Exception(_REAL_BAD_SIGNATURE)) is False
    assert is_data_plane_ticket_expired(Exception(_REAL_40001)) is False
    assert is_data_plane_ticket_expired(Exception("some other flight error")) is False
    # `AuthError::ExpiryTooFar` — the nearest miss, and the variant a reword of the
    # Rust `Display` impl is most likely to collide with.
    assert (
        is_data_plane_ticket_expired(
            Exception(
                "Flight returned unauthenticated error, with message: "
                "ticket expiry too far in the future"
            )
        )
        is False
    )


def test_an_expired_work_ticket_is_not_an_expired_flight_ticket():
    """ "ticket" names both a Flight ticket and a work_ticket in this repo, and
    "work ticket expired" contains the expiry text. The unauthenticated marker is
    what separates them, so a non-Flight message must not classify retriable."""
    assert is_data_plane_ticket_expired(Exception("work ticket expired while queued")) is False


def test_expiry_signatures_match_the_data_planes_wording():
    """The classifier keys off text the Rust `Display` impl produces. Neither
    language can import the other, so the const is parsed out of the source —
    the same mechanism `tests/auth/test_auth.py` uses for the projection allowlist.
    A reword in `auth.rs` fails HERE rather than silently reverting every expired
    token to a permanent BAD_INPUT."""
    import re

    src = (DATA_PLANE_SRC / "auth.rs").read_text()
    m = re.search(r'AuthError::Expired => write!\(f, "([^"]+)"\)', src)
    assert m, "AuthError::Expired arm not found in auth.rs"
    assert m.group(1) == "ticket expired", (
        f"the data plane now renders an expired ticket as {m.group(1)!r}; "
        f"update DATA_PLANE_TICKET_EXPIRED_SIGNATURES ({DATA_PLANE_TICKET_EXPIRED_SIGNATURES!r}) "
        "or expired tokens silently classify permanent again"
    )
    # The other half of the match: every ticket verification maps its AuthError to
    # gRPC unauthenticated, which is what puts that word in the client's error. A
    # verify site mapped to any other Status would break the match, so read them
    # out of the source rather than asserting the constant against itself.
    service = "".join(
        p.read_text()
        for p in sorted((DATA_PLANE_SRC / "flight_service").glob("*.rs"))
        if not p.stem.endswith("tests") and p.stem != "test_support"
    )
    verify_calls = re.findall(
        r"auth::verify_\w+\([^;]*?\.map_err\(\|e\| Status::(\w+)\(", service, flags=re.DOTALL
    )
    assert verify_calls, "no auth::verify_* -> Status mapping found in flight_service/"
    assert set(verify_calls) == {"unauthenticated"}, (
        f"a ticket verification now maps to {sorted(set(verify_calls))}; the classifier's "
        f"{DATA_PLANE_TICKET_EXPIRED_SIGNATURES!r} match assumes every one is unauthenticated"
    )
    # The DoAction methods verify through `verify_action_payload` in mod.rs, which
    # passes `auth::verify_*` as an argument and maps its error once. Read that
    # mapping, and require every `<action>_action` method to verify either through
    # the helper or by a direct `auth::verify_*` call the match above already read.
    helper = re.search(r"fn verify_action_payload<.*?\n    \}\n", service, flags=re.DOTALL)
    assert helper, "verify_action_payload not found in flight_service/"
    helper_maps = re.findall(
        r"verify\(&action\.body, &self\.flight_public_key\)\s*"
        r"\.map_err\(\|e\| Status::(\w+)\(",
        helper.group(0),
    )
    assert helper_maps == ["unauthenticated"], (
        f"verify_action_payload now maps a failed verification to {helper_maps}; the "
        f"classifier's {DATA_PLANE_TICKET_EXPIRED_SIGNATURES!r} match assumes unauthenticated"
    )
    bodies = dict(
        re.findall(
            r"    pub\(super\) async fn (\w+_action)\((.*?)\n    \}\n",
            service,
            flags=re.DOTALL,
        )
    )
    assert bodies, "no <action>_action methods found in flight_service/"
    # Fail closed on the method set: every method the dispatcher calls must be one
    # the match above read, so a method it misses (another visibility, another
    # indent) fails here instead of going unchecked.
    dispatched = set(
        re.findall(
            r'"(\w+)" => self\.(\w+_action)\(',
            (DATA_PLANE_SRC / "flight_service" / "mod.rs").read_text(),
        )
    )
    assert dispatched, "no do_action dispatcher arms found in flight_service/mod.rs"
    assert {method for _, method in dispatched} == set(bodies), (
        f"dispatcher calls {sorted(m for _, m in dispatched)}, but the methods read are "
        f"{sorted(bodies)}"
    )
    unchecked = [
        name
        for name, body in bodies.items()
        if not re.search(r"self\s*\.verify_action_payload\(", body)
        and not re.search(
            r"auth::verify_\w+\([^;]*?\.map_err\(\|e\| Status::unauthenticated\(",
            body,
            flags=re.DOTALL,
        )
    ]
    assert not unchecked, (
        f"{unchecked} verify their token neither through verify_action_payload nor by an "
        "auth::verify_* call mapped to unauthenticated"
    )


def test_serialization_conflict_classified_retriable():
    f = _submission_dp_fetch_failure(
        "could not fetch adapter sequences ...", Exception(_REAL_40001)
    )
    assert f.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert f.transient is True  # a redrive self-heals
    assert f.stage is WorkTicketFailureStage.SUBMISSION
    assert f.step_name is None


def test_unavailable_classified_retriable():
    f = _submission_dp_fetch_failure(
        "could not materialize reads for prep_sample 30451 ...",
        Exception(_REAL_UNAVAILABLE),
    )
    assert f.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert f.transient is True  # DP was briefly unreachable; a redrive self-heals
    assert f.stage is WorkTicketFailureStage.SUBMISSION
    assert f.step_name is None


def test_busy_data_plane_classified_retriable():
    """A refusal for want of a free connection is overload, not bad input: the same
    fetch succeeds once a connection frees, so it must not be filed permanent."""
    f = _submission_dp_fetch_failure(
        "could not materialize reads for prep_sample 31074 ...",
        ValueError(_REAL_BUSY),
    )
    assert f.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert f.transient is True  # a redrive self-heals once the pool frees up
    assert f.stage is WorkTicketFailureStage.SUBMISSION
    assert f.step_name is None


def test_busy_predicate_does_not_fire_on_the_other_dp_errors():
    """The match is the data plane's own prefix, so it covers the refusal and nothing
    else that carries the same gRPC status."""
    assert is_data_plane_busy(ValueError(_REAL_BUSY)) is True
    assert is_data_plane_busy(Exception(_REAL_40001)) is False
    assert is_data_plane_busy(Exception(_REAL_UNAVAILABLE)) is False
    assert is_data_plane_busy(Exception(_REAL_EXPIRED)) is False
    assert is_data_plane_busy(Exception("Flight returned internal error: no such table")) is False
    # The case the status name alone would have swallowed: gRPC answers
    # RESOURCE_EXHAUSTED for an oversized message too, and no redrive shrinks it.
    assert (
        is_data_plane_busy(
            ValueError(
                "gRPC returned resource exhausted error, with message: Received message "
                "larger than max (21368092 vs. 4194304)"
            )
        )
        is False
    )


def test_busy_signature_matches_the_data_planes_wording():
    """The signature is the data plane's own prefix, which no client library renders
    for us, so a reword in the Rust fails HERE rather than silently reverting every
    refusal to a permanent BAD_INPUT. Every `resource_exhausted` refusal in the
    component is checked — whatever shape it is written in — so one added later cannot
    ship unclassified."""
    import re

    refusals: list[str] = []
    for src_file in sorted(DATA_PLANE_SRC.glob("*.rs")):
        src = src_file.read_text()
        for call in re.finditer(r"Status::resource_exhausted\(", src):
            # The literals inside this call only: up to its `");`, which is where
            # a `format!` refusal ends. Reading past it collects whatever literal
            # comes next in the function.
            tail = src[call.end() : call.end() + 600]
            refusals.extend(re.findall(r'"([^"]*)"', tail.split(");", 1)[0]))
    assert refusals, "no Status::resource_exhausted refusal found in the data plane"
    assert any(DATA_PLANE_BUSY_SIGNATURE in r.lower() for r in refusals), (
        f"no data-plane refusal carries {DATA_PLANE_BUSY_SIGNATURE!r}; found {refusals!r}. "
        "Update the signature or a busy data plane classifies permanent again"
    )
    for refusal in refusals:
        assert DATA_PLANE_BUSY_SIGNATURE in refusal.lower(), (
            f"the data plane has a refusal that does not carry "
            f"{DATA_PLANE_BUSY_SIGNATURE!r}: {refusal!r}"
        )


def test_ticket_expired_classified_retriable():
    f = _submission_dp_fetch_failure(
        "could not materialize reads for prep_sample 30504 ...",
        Exception(_REAL_EXPIRED),
    )
    assert f.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert f.transient is True  # the next attempt mints a fresh token
    assert f.stage is WorkTicketFailureStage.SUBMISSION
    assert f.step_name is None


def test_other_dp_fetch_failure_stays_permanent():
    f = _submission_dp_fetch_failure("could not fetch adapter sequences ...", Exception("boom"))
    assert f.kind is FailureKind.BAD_INPUT
    assert f.transient is False  # not retried — an operator must resolve it
    assert f.stage is WorkTicketFailureStage.SUBMISSION
    assert f.step_name is None


def test_bad_signature_stays_permanent():
    """A signing-key mismatch reaches this layer as the SAME pyarrow class as an
    expired token. It must stay permanent — a redrive re-signs with the same wrong
    key and fails identically."""
    f = _submission_dp_fetch_failure(
        "could not materialize reads for prep_sample 30504 ...",
        Exception(_REAL_BAD_SIGNATURE),
    )
    assert f.kind is FailureKind.BAD_INPUT
    assert f.transient is False


# ---------------------------------------------------------------------------
# An `action:` entry's data-plane failure (`runner/_reconstruct._dispatch_action`).


async def _dispatch_action_raising(
    monkeypatch, exc: BaseException, name: str = "register-files"
) -> tuple[BaseException, list]:
    """Run `_dispatch_action` with its primitive raising `exc` and the progress-row
    writes stubbed; returns what it raised and the failure kinds it recorded."""
    import tempfile

    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _reconstruct

    recorded: list = []

    async def _noop(*a, **k):
        return None

    async def _record_failed(pool, **kw):
        recorded.append(kw["failure_kind"])

    async def _raise(*a, **k):
        raise exc

    monkeypatch.setattr(_reconstruct.step_progress, "record_submitting", _noop)
    monkeypatch.setattr(_reconstruct, "_best_effort_record_failed", _record_failed)
    monkeypatch.setattr(_reconstruct, "_run_action_primitive", _raise)
    entry = WorkflowAction(kind="action", name=name, inputs=[], outputs=[])
    # _dispatch_action writes the action's step log under the workspace, so it must
    # be a real writable dir (not a placeholder path).
    with tempfile.TemporaryDirectory() as workspace:
        try:
            await _reconstruct._dispatch_action(
                run_context(
                    pool=object(),
                    scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                    work_ticket_idx=1,
                    signing_key=b"\x00" * 32,
                    data_plane_url="grpc://dp:50051",
                ),
                entry,
                {},
                Path(workspace),
                step_index=0,
                attempt=0,
            )
        except BaseException as raised:
            return raised, recorded
    raise AssertionError("_dispatch_action did not raise")


async def test_action_dispatch_writes_a_completed_receipt(monkeypatch, tmp_path):
    """A successful `action:` entry writes one JSON receipt to the workspace step log
    and names itself in the narrative (`runner/_reconstruct._dispatch_action`)."""
    import json
    import logging

    from qiita_common.actions import WorkflowAction
    from qiita_common.step_log import COMPLETED_KIND

    from qiita_control_plane.runner import _reconstruct
    from qiita_control_plane.workspace import step_logs_dir

    async def _noop(*a, **k):
        return None

    async def _ok(*a, **k):
        return {}

    monkeypatch.setattr(_reconstruct.step_progress, "record_submitting", _noop)
    monkeypatch.setattr(_reconstruct.step_progress, "record_completed", _noop)
    monkeypatch.setattr(_reconstruct, "_run_action_primitive", _ok)
    entry = WorkflowAction(kind="action", name="register-files", inputs=[], outputs=[])
    # The narrative reaches capture_to's handler only if the root logger passes INFO,
    # as the control plane configures it in production.
    root = logging.getLogger()
    prev_level = root.level
    root.setLevel(logging.INFO)
    try:
        await _reconstruct._dispatch_action(
            run_context(
                pool=object(),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                work_ticket_idx=1,
                signing_key=b"\x00" * 32,
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {},
            tmp_path,
            step_index=0,
            attempt=0,
        )
    finally:
        root.setLevel(prev_level)
    logs = step_logs_dir(tmp_path)
    assert json.loads((logs / "stdout").read_text().strip()) == {
        "kind": COMPLETED_KIND,
        "step_name": "register-files",
        "summary": {},
    }
    assert "register-files" in (logs / "stderr").read_text()


async def test_action_dispatch_writes_a_failure_receipt(monkeypatch, tmp_path):
    """A failing `action:` entry writes a failure receipt (its kind + reason) to the
    step log, not only the progress row — the receipt arm is separate from the
    progress arm and must not be skipped on failure."""
    import json
    import logging

    import pytest
    from qiita_common.actions import WorkflowAction
    from qiita_common.backend_failure import BackendFailure

    from qiita_control_plane.runner import _reconstruct
    from qiita_control_plane.workspace import step_logs_dir

    async def _noop(*a, **k):
        return None

    async def _raise(*a, **k):
        raise BackendFailure(
            kind=FailureKind.BAD_INPUT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name="register-files",
            reason="boom",
        )

    monkeypatch.setattr(_reconstruct.step_progress, "record_submitting", _noop)
    monkeypatch.setattr(_reconstruct, "_best_effort_record_failed", _noop)
    monkeypatch.setattr(_reconstruct, "_run_action_primitive", _raise)
    entry = WorkflowAction(kind="action", name="register-files", inputs=[], outputs=[])
    root = logging.getLogger()
    prev_level = root.level
    root.setLevel(logging.INFO)
    try:
        with pytest.raises(BackendFailure):
            await _reconstruct._dispatch_action(
                run_context(
                    pool=object(),
                    scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                    work_ticket_idx=1,
                    signing_key=b"\x00" * 32,
                    data_plane_url="grpc://dp:50051",
                ),
                entry,
                {},
                tmp_path,
                step_index=0,
                attempt=0,
            )
    finally:
        root.setLevel(prev_level)
    receipt_row = json.loads((step_logs_dir(tmp_path) / "stdout").read_text().strip())
    assert receipt_row == {
        "kind": FailureKind.BAD_INPUT.value,
        "step_name": "register-files",
        "reason": "boom",
    }


async def test_action_dispatch_writes_a_transient_failure_receipt(monkeypatch, tmp_path):
    """The retriable arm writes its receipt too: a busy data plane leaves a
    `DATA_PLANE_TRANSIENT` receipt, not only the progress row."""
    import json

    import pyarrow.flight as flight
    import pytest
    from qiita_common.actions import WorkflowAction
    from qiita_common.backend_failure import BackendFailure

    from qiita_control_plane.runner import _reconstruct
    from qiita_control_plane.workspace import step_logs_dir

    async def _noop(*a, **k):
        return None

    async def _raise(*a, **k):
        raise flight.FlightUnavailableError(_REAL_BUSY)

    monkeypatch.setattr(_reconstruct.step_progress, "record_submitting", _noop)
    monkeypatch.setattr(_reconstruct, "_best_effort_record_failed", _noop)
    monkeypatch.setattr(_reconstruct, "_run_action_primitive", _raise)
    entry = WorkflowAction(kind="action", name="register-files", inputs=[], outputs=[])
    with pytest.raises(BackendFailure):
        await _reconstruct._dispatch_action(
            run_context(
                pool=object(),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                work_ticket_idx=1,
                signing_key=b"\x00" * 32,
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {},
            tmp_path,
            step_index=0,
            attempt=0,
        )
    receipt_row = json.loads((step_logs_dir(tmp_path) / "stdout").read_text().strip())
    assert receipt_row["kind"] == FailureKind.DATA_PLANE_TRANSIENT.value
    assert receipt_row["step_name"] == "register-files"
    assert receipt_row["reason"]  # the untyped error's reason is carried, not empty


async def test_action_dispatch_writes_an_unknown_permanent_receipt(monkeypatch, tmp_path):
    """The non-retriable arm writes its receipt too: a plain Python error leaves an
    `UNKNOWN_PERMANENT` receipt carrying the full reason, and re-raises unchanged."""
    import json

    import pytest
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _reconstruct
    from qiita_control_plane.workspace import step_logs_dir

    async def _noop(*a, **k):
        return None

    async def _raise(*a, **k):
        raise ValueError("boom")

    monkeypatch.setattr(_reconstruct.step_progress, "record_submitting", _noop)
    monkeypatch.setattr(_reconstruct, "_best_effort_record_failed", _noop)
    monkeypatch.setattr(_reconstruct, "_run_action_primitive", _raise)
    entry = WorkflowAction(kind="action", name="register-files", inputs=[], outputs=[])
    with pytest.raises(ValueError):
        await _reconstruct._dispatch_action(
            run_context(
                pool=object(),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                work_ticket_idx=1,
                signing_key=b"\x00" * 32,
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {},
            tmp_path,
            step_index=0,
            attempt=0,
        )
    receipt_row = json.loads((step_logs_dir(tmp_path) / "stdout").read_text().strip())
    assert receipt_row == {
        "kind": FailureKind.UNKNOWN_PERMANENT.value,
        "step_name": "register-files",
        "reason": "ValueError: boom",
    }


async def test_action_entry_busy_data_plane_is_retried(monkeypatch):
    """A busy refusal from an `action:` entry's DoAction leaves `_dispatch_action` as a
    transient `DATA_PLANE_TRANSIENT` failure, which the retry loop re-runs."""
    import pyarrow.flight as flight
    from qiita_common.backend_failure import BackendFailure

    raised, recorded = await _dispatch_action_raising(
        monkeypatch, flight.FlightUnavailableError(_REAL_BUSY)
    )
    assert isinstance(raised, BackendFailure)
    assert raised.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert raised.transient is True
    assert raised.stage is WorkTicketFailureStage.STEP_RUN
    assert raised.step_name == "register-files"
    assert recorded == [FailureKind.DATA_PLANE_TRANSIENT.value]
    # ...and the retry loop waits it out as a busy refusal, apart from `max_retries`.
    from qiita_control_plane.runner._workflow import _is_busy_refusal

    assert _is_busy_refusal(raised) is True


async def test_action_entry_other_failure_stays_unchanged(monkeypatch):
    """Any other failure from an `action:` entry propagates as it was raised and is
    recorded `UNKNOWN_PERMANENT`, as before."""
    exc = RuntimeError("boom")
    raised, recorded = await _dispatch_action_raising(monkeypatch, exc)
    assert raised is exc
    assert recorded == [FailureKind.UNKNOWN_PERMANENT.value]


async def test_action_entry_postgres_error_is_not_filed_as_a_data_plane_failure(monkeypatch):
    """A primitive's own Postgres serialization failure carries the same SQLSTATE text
    the data-plane classifier matches, but is not a pyarrow error, so it is not filed
    `DATA_PLANE_TRANSIENT`."""
    exc = RuntimeError("could not serialize access due to concurrent update")
    raised, recorded = await _dispatch_action_raising(monkeypatch, exc)
    assert raised is exc
    assert recorded == [FailureKind.UNKNOWN_PERMANENT.value]


async def test_register_files_rerun_after_the_files_moved_says_so(tmp_path):
    """The data plane moves the staged files before its catalog transaction, so a
    re-run of `register-files` can find the staging directory empty. Its reason says
    that an earlier attempt may have committed rather than only that nothing is there."""
    import pytest
    from qiita_common.actions import WorkflowAction

    from qiita_control_plane.runner import _run_action_primitive

    staging = tmp_path / "staging"
    staging.mkdir()
    entry = WorkflowAction(kind="action", name="register-files", inputs=["staging"], outputs=[])
    with pytest.raises(RuntimeError, match="registration may have committed"):
        await _run_action_primitive(
            run_context(
                pool=object(),
                scope_target={"kind": "prep_sample", "prep_sample_idx": 1},
                work_ticket_idx=1,
                signing_key=b"\x00" * 32,
                data_plane_url="grpc://dp:50051",
            ),
            entry,
            {"staging": str(staging)},
            tmp_path,
        )


async def test_register_files_is_rerun_after_an_unavailable_data_plane(monkeypatch):
    """An unavailable data plane may have dropped partway through moving the staged
    files; `register-files` is re-run on it anyway, because the re-run resends the
    payload the first call recorded rather than what is left in staging."""
    import pyarrow.flight as flight
    from qiita_common.backend_failure import BackendFailure

    raised, recorded = await _dispatch_action_raising(
        monkeypatch, flight.FlightUnavailableError(_REAL_UNAVAILABLE)
    )
    assert isinstance(raised, BackendFailure)
    assert raised.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert recorded == [FailureKind.DATA_PLANE_TRANSIENT.value]


async def test_other_action_entry_is_rerun_after_an_unavailable_data_plane(monkeypatch):
    """Any other action entry is re-run on every transient data-plane failure."""
    import pyarrow.flight as flight
    from qiita_common.backend_failure import BackendFailure

    raised, recorded = await _dispatch_action_raising(
        monkeypatch,
        flight.FlightUnavailableError(_REAL_UNAVAILABLE),
        name="delete-alignment-sample",
    )
    assert isinstance(raised, BackendFailure)
    assert raised.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert recorded == [FailureKind.DATA_PLANE_TRANSIENT.value]


async def test_register_files_is_rerun_after_an_expired_token(monkeypatch):
    """An expired token is refused at verification, before the data plane moves any
    staged file, so `register-files` is re-run on it."""
    import pyarrow.flight as flight
    from qiita_common.backend_failure import BackendFailure

    raised, recorded = await _dispatch_action_raising(
        monkeypatch, flight.FlightUnauthenticatedError(_REAL_EXPIRED)
    )
    assert isinstance(raised, BackendFailure)
    assert raised.kind is FailureKind.DATA_PLANE_TRANSIENT
    assert recorded == [FailureKind.DATA_PLANE_TRANSIENT.value]


@pytest.mark.parametrize(
    ("text", "from_server"),
    [
        (real_refusal("staged subject has a NULL column"), True),
        ("Flight returned invalid argument error, with message: bad dest", True),
        (_REAL_BUSY, True),
        (_SERVER_RETURNED_UNAVAILABLE, True),
        # Raised by the client with no server reached (pyarrow 23.0.1).
        ("Cannot parse URI: 'not a uri' due to syntax error at character ' ' (position 3)", False),
        ("No client transport implementation for bogus", False),
    ],
    ids=["failed-precondition", "invalid-argument", "busy", "pyarrow-server", "uri", "scheme"],
)
def test_a_status_the_server_sent_is_told_from_a_client_side_error(text, from_server):
    assert is_data_plane_status(Exception(text)) is from_server
