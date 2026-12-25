"""`qiita ticket steps`, `ticket dismiss`, `ticket summary`, the `ticket list` flags
for the study, follow-on-error, dismissal and failure-type filters, and
`qiita action list`: each request the command sends."""

import pytest
from qiita_common.api_paths import (
    URL_ACTION_LIST,
    URL_WORK_TICKET_DISMISS,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_STEP,
    URL_WORK_TICKET_SUMMARY,
)

from qiita_control_plane.cli.user import main

from .conftest import _stub_post

_BASE = "https://q.example.test"
_LIST = {"tickets": [], "count": 0, "truncated": False}


def _call(monkeypatch, argv, response_json) -> dict:
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=response_json, status=200)
    assert main(["--base-url", _BASE, *argv]) == 0
    return captured


def test_ticket_steps_gets_the_step_list(monkeypatch):
    captured = _call(monkeypatch, ["ticket", "steps", "12"], {"work_ticket_idx": 12, "steps": []})

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_STEP.format(work_ticket_idx=12)}"
    assert captured["json"] is None


def test_ticket_dismiss_posts_with_no_body(monkeypatch):
    captured = _call(
        monkeypatch,
        ["ticket", "dismiss", "12"],
        {
            "work_ticket_idx": 12,
            "dismissed_state": "failed",
            "dismissed_at": "2026-12-25T00:00:00Z",
        },
    )

    assert captured["method"] == "POST"
    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_DISMISS.format(work_ticket_idx=12)}"
    assert captured["json"] is None


def test_ticket_summary_gets_the_summary(monkeypatch):
    empty = {"tickets": [], "total": 0, "truncated": False}
    captured = _call(
        monkeypatch,
        ["ticket", "summary"],
        {"counts_by_state": {}, "running_now": empty, "needs_attention": empty},
    )

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_SUMMARY}"


def test_action_list_gets_the_action_list(monkeypatch):
    captured = _call(monkeypatch, ["action", "list"], {"actions": []})

    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_ACTION_LIST}"


@pytest.mark.parametrize(
    ("flags", "params"),
    [
        (["--study", "QS41"], {"study": "QS41"}),
        (["--study", "10317"], {"study": "10317"}),
        (["--follow-on-error"], {"follow_on_error": "true"}),
        (["--dismissed", "yes"], {"dismissed": "true"}),
        (["--dismissed", "no"], {"dismissed": "false"}),
        (["--failure-type", "retriable"], {"failure_type": "retriable"}),
        (
            ["--failure-type", "retriable", "--dismissed", "no"],
            {"failure_type": "retriable", "dismissed": "false"},
        ),
    ],
)
def test_ticket_list_sends_the_new_filters(monkeypatch, flags, params):
    captured = _call(monkeypatch, ["ticket", "list", *flags], _LIST)

    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_LIST}"
    assert captured["params"] == params


@pytest.mark.parametrize(
    "argv",
    [
        ["ticket", "list", "--study", "QB41"],
        ["ticket", "list", "--study", "qs41"],
        ["ticket", "list", "--study", "4a"],
        ["ticket", "list", "--dismissed", "maybe"],
        ["ticket", "list", "--failure-type", "bogus"],
    ],
)
def test_ticket_list_refuses_a_bad_value_before_any_request(capsys, argv):
    with pytest.raises(SystemExit) as exc_info:
        main(argv)

    assert exc_info.value.code == 2
    assert argv[-1] in capsys.readouterr().err
