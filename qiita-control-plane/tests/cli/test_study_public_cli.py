"""`qiita study list --public` and `qiita study get --study-export-id`: the two
commands that work without a token. The routes are covered in
tests/routes/test_study_public.py."""

import json
import os

import httpx
import pytest
from qiita_common.api_paths import URL_STUDY_BY_HANDLE, URL_STUDY_BY_IDX, URL_STUDY_PUBLIC
from qiita_common.auth_constants import BEARER_PREFIX

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main

_BASE = "https://q.example.test"


@pytest.fixture
def no_token(monkeypatch, tmp_path):
    """No $QIITA_TOKEN and no token file."""
    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    monkeypatch.setattr(_common, "TOKEN_FILE_DEFAULT", tmp_path / "absent-token")


@pytest.fixture
def server(monkeypatch):
    """Answer each request from the queued bodies (or `{}`); record method, URL,
    params and Authorization header."""
    queued: list[tuple[int, object]] = []
    calls: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append(
            {
                "method": method,
                "url": url,
                "params": dict(params or {}),
                "auth": (headers or {}).get("Authorization"),
            }
        )
        status, body = queued.pop(0) if queued else (200, {})
        return httpx.Response(status, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    return queued, calls


def _row(handle: str) -> dict:
    return {"export_entity_id": handle}


def test_list_public_needs_no_token_and_sends_none(no_token, server, capsys):
    queued, calls = server
    queued.append((200, {"studies": [_row("QS9")], "next_after": "QS9"}))
    assert main(["--base-url", _BASE, "study", "list", "--public", "--limit", "1"]) == 0
    assert calls == [
        {"method": "GET", "url": _BASE + URL_STUDY_PUBLIC, "params": {"limit": 1}, "auth": None}
    ]
    assert json.loads(capsys.readouterr().out) == {"studies": [_row("QS9")], "next_after": "QS9"}


def test_list_public_sends_no_token_even_when_one_is_set(monkeypatch, server):
    """The list is the same for every caller, so a stale token cannot break it."""
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    queued, calls = server
    queued.append((200, {"studies": [], "next_after": None}))
    assert main(["--base-url", _BASE, "study", "list", "--public"]) == 0
    assert calls[0]["auth"] is None


def test_list_public_all_follows_the_handle_cursor(no_token, server, capsys):
    queued, calls = server
    queued += [
        (200, {"studies": [_row("QS9"), _row("QS8")], "next_after": "QS8"}),
        (200, {"studies": [_row("QS3")], "next_after": None}),
    ]
    argv = ["--base-url", _BASE, "study", "list", "--public", "--all", "--limit", "2"]
    assert main([*argv, "--after-study-export-id", "QS10"]) == 0
    assert [c["params"] for c in calls] == [
        {"limit": 2, "after": "QS10"},
        {"limit": 2, "after": "QS8"},
    ]
    out = json.loads(capsys.readouterr().out)
    assert out == {"studies": [_row("QS9"), _row("QS8"), _row("QS3")], "next_after": None}


@pytest.mark.parametrize(
    "extra",
    [["--query", "soil"], ["--min-tier", "public"], ["--after-study-idx", "5"]],
)
def test_list_public_refuses_the_signed_in_list_flags(no_token, server, extra, capsys):
    _, calls = server
    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, "study", "list", "--public", *extra])
    assert (exc_info.value.code, calls) == (2, [])
    assert extra[0] in capsys.readouterr().err


def test_handle_cursor_without_public_is_refused(no_token, server):
    _, calls = server
    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, "study", "list", "--after-study-export-id", "QS3"])
    assert (exc_info.value.code, calls) == (2, [])


def test_handle_cursor_must_be_a_study_handle(no_token, server):
    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, "study", "list", "--public", "--after-study-export-id", "17"])
    assert exc_info.value.code == 2


def test_get_by_handle_without_a_token_is_anonymous(no_token, server, capsys):
    queued, calls = server
    queued.append((200, {"view": "public", "export_entity_id": "QS7"}))
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    assert [(c["method"], c["url"], c["auth"]) for c in calls] == [
        ("GET", _BASE + URL_STUDY_BY_HANDLE.format(handle="QS7"), None)
    ]
    assert json.loads(capsys.readouterr().out)["view"] == "public"


def test_get_by_handle_sends_the_token_when_one_is_set(monkeypatch, server):
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "10317"]) == 0
    assert [(c["url"], c["auth"]) for c in calls] == [
        (_BASE + URL_STUDY_BY_HANDLE.format(handle="10317"), f"{BEARER_PREFIX}qk_test")
    ]


@pytest.mark.parametrize("value", ["", "  ", "qs7", "QS7/../x", "QS-1"])
def test_get_by_handle_refuses_other_spellings_before_any_request(no_token, server, value):
    _, calls = server
    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, "study", "get", "--study-export-id", value])
    assert (exc_info.value.code, calls) == (2, [])


def test_get_by_handle_reports_the_404(no_token, server, capsys):
    queued, _ = server
    queued.append((404, {"detail": "study QS7 not found"}))
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 1
    assert "study QS7 not found" in capsys.readouterr().err


def test_get_by_idx_still_needs_the_token(no_token, server, capsys):
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-idx", "42"]) == 1
    assert calls == []
    assert "no PAT found" in capsys.readouterr().err


def test_get_by_idx_reads_the_idx_route(monkeypatch, server):
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-idx", "42"]) == 0
    assert [c["url"] for c in calls] == [_BASE + URL_STUDY_BY_IDX.format(study_idx=42)]


def test_get_by_handle_retries_signed_out_when_the_token_is_refused(monkeypatch, server, capsys):
    """A revoked or expired token (401) does not block the public read: one more call
    without it, and a stderr line saying the read was made signed out."""
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_revoked")
    queued, calls = server
    queued += [
        (401, {"detail": "invalid or revoked token"}),
        (200, {"view": "public", "export_entity_id": "QS7"}),
    ]
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    url = _BASE + URL_STUDY_BY_HANDLE.format(handle="QS7")
    assert [(c["url"], c["auth"]) for c in calls] == [
        (url, f"{BEARER_PREFIX}qk_revoked"),
        (url, None),
    ]
    out, err = capsys.readouterr()
    assert json.loads(out)["view"] == "public"
    assert "refused your token" in err and "signed out" in err


def test_get_by_handle_reports_the_signed_out_404_after_a_refused_token(
    monkeypatch, server, capsys
):
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_revoked")
    queued, calls = server
    queued += [
        (401, {"detail": "invalid or revoked token"}),
        (404, {"detail": "study QS7 not found"}),
    ]
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 1
    err = capsys.readouterr().err
    assert len(calls) == 2
    assert "signed out" in err and "study QS7 not found" in err


@pytest.mark.parametrize("status", [403, 404, 500])
def test_get_by_handle_does_not_retry_on_another_refusal(monkeypatch, server, capsys, status):
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    queued, calls = server
    queued.append((status, {"detail": "refused"}))
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 1
    assert [c["auth"] for c in calls] == [f"{BEARER_PREFIX}qk_test"]
    assert "signed out" not in capsys.readouterr().err


def test_get_by_handle_without_a_token_makes_one_call_on_a_401(no_token, server, capsys):
    queued, calls = server
    queued.append((401, {"detail": "not authenticated"}))
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 1
    assert [c["auth"] for c in calls] == [None]
    assert "signed out" not in capsys.readouterr().err


# ---------------------------------------------------------------------------
# A token file that exists but cannot be read is not an absent one
# ---------------------------------------------------------------------------


@pytest.fixture
def token_file(monkeypatch, tmp_path):
    """A token file at tmp_path/qiita/token holding qk_file, with no $QIITA_TOKEN;
    its permissions are restored afterwards so tmp_path can be removed."""
    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    directory = tmp_path / "qiita"
    directory.mkdir()
    path = directory / "token"
    path.write_text("qk_file\n")
    monkeypatch.setattr(_common, "TOKEN_FILE_DEFAULT", path)
    yield path
    directory.chmod(0o700)
    path.chmod(0o600)


def test_a_readable_token_file_is_sent(token_file, server):
    """The control for the two cases below: the same file, readable, is sent."""
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    assert [c["auth"] for c in calls] == [f"{BEARER_PREFIX}qk_file"]


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file whatever its mode")
@pytest.mark.parametrize("which", ["directory", "file"])
def test_an_unreadable_token_file_fails_before_any_request(token_file, server, capsys, which):
    """An untraversable token directory or an unreadable token file is an error naming
    the path, not an anonymous call, which would answer a study the caller can read as
    one that does not exist."""
    (token_file.parent if which == "directory" else token_file).chmod(0o000)
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 1
    assert calls == []
    err = capsys.readouterr().err
    assert "cannot read the token file" in err and str(token_file) in err


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file whatever its mode")
def test_list_public_does_not_read_the_token_file(token_file, server):
    """The public list sends no token, so an unreadable token file does not stop it."""
    token_file.parent.chmod(0o000)
    queued, calls = server
    queued.append((200, {"studies": [], "next_after": None}))
    assert main(["--base-url", _BASE, "study", "list", "--public"]) == 0
    assert [c["auth"] for c in calls] == [None]


# ---------------------------------------------------------------------------
# An empty token is an absent one
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("content", ["", "\n", "  \t\n"])
def test_an_empty_token_file_reads_signed_out(token_file, server, capsys, content):
    """An empty or whitespace-only token file sends no Authorization header (an empty
    `Bearer ` would be refused with 401) and makes one call."""
    token_file.write_text(content)
    queued, calls = server
    queued.append((200, {"view": "public", "export_entity_id": "QS7"}))
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    assert [c["auth"] for c in calls] == [None]
    assert "refused your token" not in capsys.readouterr().err


@pytest.mark.parametrize("value", ["", " ", "\t\n"])
def test_an_empty_qiita_token_falls_through_to_the_token_file(
    token_file, monkeypatch, server, value
):
    """An empty or whitespace-only $QIITA_TOKEN is unset: the token file is read."""
    monkeypatch.setenv(QIITA_TOKEN_ENV, value)
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    assert [c["auth"] for c in calls] == [f"{BEARER_PREFIX}qk_file"]


@pytest.mark.parametrize("value", ["", " ", "\t\n"])
def test_an_empty_qiita_token_with_no_token_file_reads_signed_out(
    no_token, monkeypatch, server, value
):
    monkeypatch.setenv(QIITA_TOKEN_ENV, value)
    _, calls = server
    assert main(["--base-url", _BASE, "study", "get", "--study-export-id", "QS7"]) == 0
    assert [c["auth"] for c in calls] == [None]
