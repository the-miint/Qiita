"""Unit tests for qiita-admin CLI helpers (no DB, no live HTTP).

set-system-role's database path needs a real DB and is tested with the DB tier
beside the admin routes. The HTTP subcommand helpers are tested here against
a stubbed httpx response.

Shared helpers (token I/O, loopback login, whoami) live in
qiita_control_plane.cli._common and are tested directly there or via
test_cli_login.py. This file covers admin-specific surface plus the
argparse wiring on the admin entry point.
"""

import argparse
import json
import os

import asyncpg
import httpx
import pytest
from qiita_common.api_paths import (
    URL_ADMIN_AUDIT,
    URL_ADMIN_PRINCIPAL_DELETE,
    URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS,
    URL_ADMIN_PRINCIPAL_REVOKE_TOKENS,
    URL_ADMIN_PRINCIPAL_SYSTEM_ROLE,
    URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP,
    URL_ADMIN_STUDY_OWNER_BIOSAMPLE_ID,
    URL_AUTH_WHOAMI,
    URL_STUDY_LOOKUP,
)
from qiita_common.auth_constants import (
    BEARER_PREFIX,
    MSG_PRINCIPAL_NOT_FOUND,
    AuthEventType,
    Scope,
)
from qiita_common.models import (
    DeprecationRefusal,
)

from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.admin._helpers import (
    EXIT_PRECONDITION_FAILED,
    open_admin_connection,
    open_admin_pool,
    requires_database_url,
)

# The return code the stub handler hands back, distinct from every code the
# decorator itself can produce, so a passed-through code is unambiguous.
_HANDLER_RETURN_CODE = 7


def _handler_recording_into(calls: list[str]):
    """A decorated handler that records the database_url it was passed."""

    @requires_database_url
    def handler(args, parser, database_url):
        calls.append(database_url)
        return _HANDLER_RETURN_CODE

    return handler


def test_read_token_from_env(monkeypatch):
    from qiita_control_plane.cli._common import read_token

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test_token")
    assert read_token() == "qk_test_token"


def test_read_token_from_file(monkeypatch, tmp_path):
    from qiita_control_plane.cli._common import read_token

    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    f = tmp_path / "token"
    f.write_text("qk_from_file\n")
    assert read_token(token_file=f) == "qk_from_file"


def test_read_token_raises_with_actionable_message(monkeypatch, tmp_path):
    from qiita_control_plane.cli._common import read_token

    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    nonexistent = tmp_path / "nope"
    with pytest.raises(RuntimeError, match=QIITA_TOKEN_ENV):
        read_token(token_file=nonexistent)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads through any permission bits")
@pytest.mark.parametrize("locked", ["directory", "file"])
def test_read_token_reports_a_token_file_it_cannot_read(monkeypatch, tmp_path, locked):
    """Only a missing token file means no token: an untraversable directory or an
    unreadable file is reported with its path, not as "no PAT found"."""
    from qiita_control_plane.cli._common import read_token

    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    parent = tmp_path / "qiita"
    parent.mkdir()
    path = parent / "token"
    path.write_text("qk_unreadable\n")
    target = parent if locked == "directory" else path
    target.chmod(0)
    try:
        with pytest.raises(RuntimeError, match=r"cannot read the token file .*Permission denied"):
            read_token(token_file=path)
    finally:
        target.chmod(0o700)


@pytest.mark.parametrize("env_value", [None, "", "   "])
@pytest.mark.parametrize("file_text", [None, "", " \n"])
def test_read_token_treats_an_empty_token_as_unset(monkeypatch, tmp_path, env_value, file_text):
    """An empty or whitespace-only ${QIITA_TOKEN} or token file is no token: the
    call is refused here rather than sent as `Authorization: Bearer `."""
    from qiita_control_plane.cli._common import read_token

    if env_value is None:
        monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    else:
        monkeypatch.setenv(QIITA_TOKEN_ENV, env_value)
    path = tmp_path / "token"
    if file_text is not None:
        path.write_text(file_text)
    with pytest.raises(RuntimeError, match=QIITA_TOKEN_ENV):
        read_token(token_file=path)


def test_read_token_falls_through_an_empty_env_to_the_file(monkeypatch, tmp_path):
    from qiita_control_plane.cli._common import read_token

    monkeypatch.setenv(QIITA_TOKEN_ENV, "  ")
    path = tmp_path / "token"
    path.write_text("qk_from_file\n")
    assert read_token(token_file=path) == "qk_from_file"


def test_whoami_calls_correct_url(monkeypatch):
    """`_common.whoami` round-trips through the unified `call` helper:
    base-url trimmed, API_PREFIX prepended, BEARER_PREFIX in the auth
    header. Patches httpx.request (the verb-agnostic entry point `call`
    delegates to) so a single test exercises the shared shape."""
    from qiita_control_plane.cli import _common

    captured = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        return httpx.Response(
            200,
            json={"kind": "human", "principal_idx": 7},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    body = _common.whoami("https://api.example.com/", "qk_X")
    assert captured["method"] == "GET"
    assert captured["url"] == f"https://api.example.com{URL_AUTH_WHOAMI}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_X"
    assert body == {"kind": "human", "principal_idx": 7}


def _capture_revoke_request(monkeypatch, captured: dict, response: httpx.Response | None = None):
    """Patch httpx.request to record the call into `captured` and answer
    `response`, or a 200 revoke body when it is None."""
    from qiita_control_plane.cli import _common

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["params"] = params
        if response is not None:
            return httpx.Response(
                response.status_code,
                content=response.content,
                headers=response.headers,
                request=httpx.Request(method, url),
            )
        return httpx.Response(
            200,
            json={"revoked_token_idxs": [1, 2], "already_revoked_count": 0},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")


_REVOKE_ARGV = [
    "--base-url",
    "http://localhost:8080",
    "token",
    "revoke-all",
    "--principal-idx",
    "42",
]


@pytest.mark.parametrize(
    ("argv_which", "expected_url", "expected_params"),
    [
        (["--all"], URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS, None),
        (["--origin", "browser"], URL_ADMIN_PRINCIPAL_REVOKE_TOKENS, {"origin": "browser"}),
    ],
)
def test_token_revoke_all_routes_by_flag(monkeypatch, argv_which, expected_url, expected_params):
    """`--all` calls `revoke-all-tokens` with no query; `--origin O` calls
    `revoke-tokens?origin=O`."""
    from qiita_control_plane.cli import admin as cli

    captured: dict = {}
    _capture_revoke_request(monkeypatch, captured)
    rc = cli.main(_REVOKE_ARGV + argv_which)
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == f"http://localhost:8080{expected_url.format(principal_idx=42)}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_admin"
    assert captured["params"] == expected_params


@pytest.mark.parametrize(
    "argv_which",
    [[], ["--all", "--origin", "cli"], ["--origin", "pat"]],
    ids=["neither", "both", "unknown-origin"],
)
def test_token_revoke_all_refuses_without_exactly_one_known_selection(monkeypatch, argv_which):
    """argparse refuses a bare `revoke-all`, `--all` with `--origin`, and an
    unknown origin, before any request is sent."""
    from qiita_control_plane.cli import admin as cli

    captured: dict = {}
    _capture_revoke_request(monkeypatch, captured)
    with pytest.raises(SystemExit) as exc:
        cli.main(_REVOKE_ARGV + argv_which)
    assert exc.value.code == 2
    assert captured == {}


@pytest.mark.parametrize(
    ("response", "shown"),
    [
        pytest.param(
            httpx.Response(404, json={"detail": "Not Found"}),
            'http error 404: {"detail":"Not Found"}',
            id="json",
        ),
        pytest.param(
            httpx.Response(404, content=b"<html><body>404 Not Found</body></html>"),
            "http error 404: <html><body>404 Not Found</body></html>",
            id="html",
        ),
    ],
)
def test_token_revoke_all_origin_against_server_without_route(
    monkeypatch, capsys, response: httpx.Response, shown: str
):
    """A server without `revoke-tokens` answers 404, FastAPI's
    `{"detail":"Not Found"}` or a proxy's HTML page: the CLI exits 1, names the
    missing route and `--all`, and still shows the 404."""
    from qiita_control_plane.cli import admin as cli

    captured: dict = {}
    _capture_revoke_request(monkeypatch, captured, response)
    rc = cli.main(_REVOKE_ARGV + ["--origin", "cli"])
    assert rc == 1
    err = capsys.readouterr().err
    assert f"the server has no POST {URL_ADMIN_PRINCIPAL_REVOKE_TOKENS}" in err
    assert "Nothing was revoked" in err
    assert "--all" in err
    assert shown in err


def test_token_revoke_all_origin_unknown_principal_reports_only_the_404(monkeypatch, capsys):
    """The route's own 404 for an unknown principal is reported as it is, without
    the missing-route line."""
    from qiita_control_plane.cli import admin as cli

    captured: dict = {}
    _capture_revoke_request(
        monkeypatch, captured, httpx.Response(404, json={"detail": MSG_PRINCIPAL_NOT_FOUND})
    )
    rc = cli.main(_REVOKE_ARGV + ["--origin", "cli"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "the server has no POST" not in err
    assert f'http error 404: {{"detail":"{MSG_PRINCIPAL_NOT_FOUND}"}}' in err


def _fake_lookup_then_patch(calls, *, system_role="user", disabled=False, retired=False):
    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append((method, url, json))
        if method == "POST":
            body = {
                "principal_idx": 42,
                "system_role": system_role,
                "disabled": disabled,
                "retired": retired,
            }
            return httpx.Response(200, json=body, request=httpx.Request(method, url))
        return httpx.Response(204, request=httpx.Request(method, url))

    return fake_request


def test_principal_set_role_looks_up_then_patches(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(_common.httpx, "request", _fake_lookup_then_patch(calls))
    result = cli._principal_set_role(
        "http://localhost:8080", "qk_admin", "PI@example.com", "wet_lab_admin", "lab lead"
    )
    assert calls == [
        (
            "POST",
            f"http://localhost:8080{URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL}",
            {"email": "PI@example.com"},
        ),
        (
            "PATCH",
            f"http://localhost:8080{URL_ADMIN_PRINCIPAL_SYSTEM_ROLE.format(principal_idx=42)}",
            {"system_role": "wet_lab_admin", "reason": "lab lead"},
        ),
    ]
    assert result == {
        "principal_idx": 42,
        "email": "PI@example.com",
        "from": "user",
        "to": "wet_lab_admin",
        "changed": True,
    }


def test_principal_set_role_same_role_sends_no_patch(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(
        _common.httpx, "request", _fake_lookup_then_patch(calls, system_role="wet_lab_admin")
    )
    result = cli._principal_set_role(
        "http://localhost:8080", "qk_admin", "pi@example.com", "wet_lab_admin", "again"
    )
    assert [c[0] for c in calls] == ["POST"]
    assert result["changed"] is False


@pytest.mark.parametrize("flag", ["disabled", "retired"])
def test_principal_set_role_refuses_inactive_principal(monkeypatch, capsys, flag):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(_common.httpx, "request", _fake_lookup_then_patch(calls, **{flag: True}))
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    rc = cli.main(
        ["principal", "set-role", "--email", "x@example.com", "--role", "user", "--reason", "r"]
    )
    assert rc == 1
    assert [c[0] for c in calls] == ["POST"]
    assert flag in capsys.readouterr().err


@pytest.mark.parametrize("reason", ["", "   "])
def test_principal_set_role_rejects_blank_reason(reason):
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(
            [
                "principal",
                "set-role",
                "--email",
                "x@example.com",
                "--role",
                "user",
                "--reason",
                reason,
            ]
        )
    assert exc.value.code == 2


def test_principal_set_role_unknown_email_does_not_patch(monkeypatch, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    methods = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        methods.append(method)
        return httpx.Response(
            404, json={"detail": "principal not found"}, request=httpx.Request(method, url)
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    rc = cli.main(
        [
            "principal",
            "set-role",
            "--email",
            "nobody@example.com",
            "--role",
            "user",
            "--reason",
            "x",
        ]
    )
    assert rc == 1
    assert methods == ["POST"]


def test_principal_delete_looks_up_then_posts(monkeypatch, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    deleted = {"principal_idx": 42, "revoked_token_idxs": [7], "removed_study_access_count": 1}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append((method, url, json))
        found = {"principal_idx": 42, "system_role": "user", "disabled": False, "retired": False}
        body = deleted if url.endswith("/delete") else found
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    argv = ["principal", "delete", "--email", "x@example.com", "--reason", "left"]
    assert cli.main(["--base-url", "http://localhost:8080", *argv]) == 0
    assert calls == [
        (
            "POST",
            f"http://localhost:8080{URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL}",
            {"email": "x@example.com"},
        ),
        (
            "POST",
            f"http://localhost:8080{URL_ADMIN_PRINCIPAL_DELETE.format(principal_idx=42)}",
            {"reason": "left"},
        ),
    ]
    assert json.loads(capsys.readouterr().out) == {"email": "x@example.com", **deleted}


_TRANSFER_ARGV = ["principal", "transfer-ownership", "--from", "a@x.com", "--to", "b@x.com"]


def _fake_transfer(calls):
    """Answers the two email lookups (a: 1, b: 2), the study lookup (QS7 and QS8 are
    studies 70 and 80) and the transfer."""

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        if url.endswith(URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL):
            idx = {"a@x.com": 1, "b@x.com": 2}[json["email"]]
            body = {
                "principal_idx": idx,
                "system_role": "user",
                "disabled": False,
                "retired": False,
            }
        elif url.endswith(URL_STUDY_LOOKUP):
            known = {"QS7": 70, "QS8": 80}
            body = {
                "resolved": {v: known[v] for v in json["values"] if v in known},
                "missing": [v for v in json["values"] if v not in known],
            }
        else:
            calls.append((method, url, json, timeout))
            body = {"studies": [], "biosample_count": 0}
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    return fake_request


@pytest.mark.parametrize(
    "studies, sent", [(["all"], "all"), (["QS7"], [70]), (["QS8", "QS7"], [80, 70])]
)
def test_principal_transfer_ownership_sends_the_studies(monkeypatch, capsys, studies, sent):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(_common.httpx, "request", _fake_transfer(calls))
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    argv = [*_TRANSFER_ARGV, "--studies", *studies, "--reason", "left"]
    assert cli.main(["--base-url", "http://localhost:8080", *argv]) == 0
    path = URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP.format(principal_idx=1)
    assert calls == [
        (
            "POST",
            f"http://localhost:8080{path}",
            {"to_principal_idx": 2, "study_idxs": sent, "reason": "left"},
            _common.BULK_READ_HTTP_TIMEOUT_SECONDS,
        )
    ]
    assert json.loads(capsys.readouterr().out) == {
        "from": "a@x.com",
        "to": "b@x.com",
        "studies": [],
        "biosample_count": 0,
    }


def test_principal_transfer_ownership_unknown_study_moves_nothing(monkeypatch, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(_common.httpx, "request", _fake_transfer(calls))
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    argv = [*_TRANSFER_ARGV, "--studies", "QS7", "QS99", "QS98", "--reason", "left"]
    assert cli.main(argv) == 1
    assert calls == []
    assert "no study has the export id QS99, QS98" in capsys.readouterr().err


@pytest.mark.parametrize(
    "failure, unknown",
    [
        (500, True),
        (502, True),
        (504, True),
        (httpx.ReadTimeout("probe"), True),
        (httpx.RemoteProtocolError("probe"), True),
        (503, False),
        (422, False),
        (httpx.ConnectError("probe"), False),
        (httpx.ConnectTimeout("probe"), False),
    ],
    ids=lambda value: type(value).__name__ if isinstance(value, Exception) else str(value),
)
def test_principal_transfer_ownership_says_when_its_outcome_is_unknown(
    monkeypatch, capsys, failure, unknown
):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    answer = _fake_transfer([])

    def fail_the_transfer(method, url, **kwargs):
        if not url.endswith(URL_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP.format(principal_idx=1)):
            return answer(method, url, **kwargs)
        if isinstance(failure, httpx.RequestError):
            raise failure
        request = httpx.Request(method, url)
        return httpx.Response(failure, json={"detail": "probe"}, request=request)

    monkeypatch.setattr(_common.httpx, "request", fail_the_transfer)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    assert cli.main([*_TRANSFER_ARGV, "--studies", "all", "--reason", "left"]) == 1
    note = (
        "the transfer may have been committed, or may still be running. To find out, look for its"
        " event, dated since you started this command and with to_principal_idx 2 in its detail:"
        f" GET {URL_ADMIN_AUDIT}?event_type={AuthEventType.OWNERSHIP_TRANSFER}&principal_idx=1"
        f" (requires {Scope.ADMIN_AUDIT_READ}). If there is none, it may still be running, or have"
        " moved nothing: look again later, or run the command again, which moves nothing twice.\n"
    )
    err = capsys.readouterr().err
    assert err.startswith(note) == unknown, err
    assert ("the transfer may" in err) == unknown, err
    assert "probe" in err


@pytest.mark.parametrize(
    "options",
    [
        ["--reason", "left"],
        ["--reason", "left", "--studies"],
        ["--reason", "left", "--studies", "all", "QS7"],
        ["--reason", "left", "--studies", " "],
        ["--reason", " ", "--studies", "all"],
    ],
)
def test_principal_transfer_ownership_requires_all_or_a_list_and_a_reason(monkeypatch, options):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    calls = []
    monkeypatch.setattr(_common.httpx, "request", _fake_transfer(calls))
    with pytest.raises(SystemExit) as exc:
        cli.main([*_TRANSFER_ARGV, *options])
    assert exc.value.code == 2
    assert calls == []


def test_main_login_dispatches_to_do_login(monkeypatch):
    """Wiring test: `qiita-admin login` calls `_common.do_login` with the parsed
    --base-url and --token-file, plus cli_command="qiita-admin login" so
    error messages tell the user to re-run the admin binary. The actual
    flow logic is exercised by test_cli_login.py (helpers) and
    tests/integration (end-to-end)."""
    from pathlib import Path

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    captured: dict = {}

    def fake_do_login(*, base_url: str, token_file: Path, cli_command: str) -> int:
        captured["base_url"] = base_url
        captured["token_file"] = token_file
        captured["cli_command"] = cli_command
        return 0

    monkeypatch.setattr(_common, "do_login", fake_do_login)

    rc = cli.main(
        ["--base-url", "https://qiita.example.test", "login", "--token-file", "/tmp/qiita-cli-test"]
    )
    assert rc == 0
    assert captured["base_url"] == "https://qiita.example.test"
    assert captured["token_file"] == Path("/tmp/qiita-cli-test")
    assert captured["cli_command"] == "qiita-admin login"


def test_main_set_system_role_validates_role():
    import asyncio

    from qiita_control_plane.cli.admin import _set_system_role

    with pytest.raises(ValueError, match="role must be one of"):
        asyncio.run(_set_system_role("postgres://x", "x@x.com", "super_admin"))


def test_main_whoami_without_token(monkeypatch, tmp_path, capsys):
    """If QIITA_TOKEN is unset and no token file exists, whoami exits 1."""
    from qiita_control_plane.cli.admin import main

    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    monkeypatch.setattr(
        "qiita_control_plane.cli._common.TOKEN_FILE_DEFAULT",
        tmp_path / "absent",
    )
    rc = main(["whoami"])
    assert rc == 1
    assert QIITA_TOKEN_ENV in capsys.readouterr().err


# ----------------------------------------------------------------------------
# ticket force-fail — client-side CHECK-constraint mirror
# ----------------------------------------------------------------------------


def test_force_fail_requires_step_name_when_stage_is_step_run():
    """Mirrors work_ticket_failure_step_name_consistent: stage=step_run
    must be paired with a non-empty failure_step_name. Surface the
    constraint client-side so the operator gets a direct error message
    instead of an asyncpg CheckViolationError."""
    from qiita_control_plane.cli.admin import _validate_force_fail_args

    with pytest.raises(ValueError, match="--step-name is required when --stage=step_run"):
        _validate_force_fail_args("step_run", None)


def test_force_fail_rejects_step_name_when_stage_is_submission():
    """Mirrors the other half of the CHECK constraint: stages other
    than step_run must NOT carry a failure_step_name."""
    from qiita_control_plane.cli.admin import _validate_force_fail_args

    with pytest.raises(ValueError, match="--step-name must not be set when --stage=submission"):
        _validate_force_fail_args("submission", "fastq")


def test_force_fail_rejects_step_name_when_stage_is_finalize():
    from qiita_control_plane.cli.admin import _validate_force_fail_args

    with pytest.raises(ValueError, match="--step-name must not be set when --stage=finalize"):
        _validate_force_fail_args("finalize", "register")


def test_force_fail_happy_path_validation():
    """Allowed combinations don't raise."""
    from qiita_control_plane.cli.admin import _validate_force_fail_args

    _validate_force_fail_args("step_run", "fastq")
    _validate_force_fail_args("submission", None)
    _validate_force_fail_args("finalize", None)


def test_force_fail_refuses_terminal_ticket(monkeypatch):
    """Even with valid stage/step-name, the DB-facing function refuses
    to overwrite a ticket that's already in a terminal state. This
    test stubs asyncpg so we exercise the eligibility check without
    needing a live DB."""
    import asyncio

    from qiita_control_plane.cli import admin as cli

    class _FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc_info):
            return None

    class _FakeConn:
        def __init__(self):
            self.executed: list = []

        def transaction(self):
            return _FakeTx()

        async def fetchval(self, query, *args):
            assert "FOR UPDATE" in query
            return "completed"  # terminal

        async def execute(self, query, *args):
            self.executed.append((query, args))

        async def close(self):
            pass

    fake = _FakeConn()

    async def fake_connect(database_url, **kwargs):
        return fake

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    with pytest.raises(RuntimeError, match="terminal state 'completed'"):
        asyncio.run(
            cli._force_fail_ticket(
                "postgres://x",
                work_ticket_idx=42,
                stage="step_run",
                step_name="fastq",
                reason="stuck",
            )
        )
    # No UPDATE issued because the eligibility check failed first.
    assert fake.executed == []


def test_force_fail_happy_path_runs_update(monkeypatch):
    """A processing ticket transitions cleanly: eligibility check
    passes, UPDATE is issued with the expected column values, and the
    handler returns a dict carrying the previous state for the operator."""
    import asyncio

    from qiita_control_plane.cli import admin as cli

    class _FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc_info):
            return None

    class _FakeConn:
        def __init__(self):
            self.executed: list = []

        def transaction(self):
            return _FakeTx()

        async def fetchval(self, query, *args):
            return "processing"

        async def execute(self, query, *args):
            self.executed.append((query, args))

        async def close(self):
            pass

    fake = _FakeConn()

    async def fake_connect(database_url, **kwargs):
        return fake

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    result = asyncio.run(
        cli._force_fail_ticket(
            "postgres://x",
            work_ticket_idx=7,
            stage="step_run",
            step_name="fastq",
            reason="hand-failed by operator",
        )
    )
    assert result["work_ticket_idx"] == 7
    assert result["previous_state"] == "processing"
    assert result["state"] == "failed"
    assert result["failure_stage"] == "step_run"
    assert result["failure_step_name"] == "fastq"
    assert result["failure_type"] == "permanent"
    assert result["failure_reason"] == "hand-failed by operator"
    # The UPDATE was issued with the expected scalars.
    assert len(fake.executed) == 1
    _query, params = fake.executed[0]
    assert params == (7, "step_run", "fastq", "hand-failed by operator")


# ---------------------------------------------------------------------------
# compute-readiness wrapper
# ---------------------------------------------------------------------------


def test_compute_readiness_missing_venv_returns_2(monkeypatch, tmp_path, capsys):
    """When the orchestrator venv doesn't exist, the wrapper must
    short-circuit before invoking subprocess.call — and the error
    message must name the path it looked for so the operator can fix
    the typo or pass --orchestrator-venv."""
    from qiita_control_plane.cli import admin as cli

    bogus = tmp_path / "no-such-venv"
    # subprocess.call should NOT be reached on this path.
    monkeypatch.setattr(
        cli.compute_readiness.subprocess,
        "call",
        lambda *a, **k: pytest.fail("subprocess.call should not run when python is missing"),
    )
    rc = cli.main(["compute-readiness", "--orchestrator-venv", str(bogus)])
    assert rc == 2
    err = capsys.readouterr().err
    assert str(bogus / "bin" / "python") in err
    assert "--orchestrator-venv" in err


def test_compute_readiness_invokes_orchestrator_module(monkeypatch, tmp_path):
    """Happy path: when the venv's python exists, the wrapper exec's
    `<python> -m qiita_compute_orchestrator.cli.compute_readiness`
    and returns whatever the subprocess returned. No translation."""
    from qiita_control_plane.cli import admin as cli

    venv = tmp_path / "venv"
    python = venv / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\nexit 0\n")
    python.chmod(0o755)

    captured: dict[str, list] = {}

    def fake_call(cmd, *a, **k):
        captured["cmd"] = list(cmd)
        return 0

    monkeypatch.setattr(cli.compute_readiness.subprocess, "call", fake_call)
    rc = cli.main(["compute-readiness", "--orchestrator-venv", str(venv)])
    assert rc == 0
    assert captured["cmd"][0] == str(python)
    assert captured["cmd"][1:4] == [
        "-m",
        "qiita_compute_orchestrator.cli.compute_readiness",
    ]
    # No optional flags were passed → none appear in the command.
    assert "--no-slurm-probe" not in captured["cmd"]
    assert "--json" not in captured["cmd"]
    assert "--probe-timeout-seconds" not in captured["cmd"]


def test_compute_readiness_propagates_flags(monkeypatch, tmp_path):
    """Optional flags forward to the orchestrator-side CLI exactly. A
    propagation bug here would silently mask the operator's intent
    (e.g., a `--no-slurm-probe` request running the SLURM probe
    anyway), so each flag is asserted independently."""
    from qiita_control_plane.cli import admin as cli

    venv = tmp_path / "venv"
    python = venv / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\nexit 0\n")
    python.chmod(0o755)

    captured: dict[str, list] = {}

    def fake_call(cmd, *a, **k):
        captured["cmd"] = list(cmd)
        return 1

    monkeypatch.setattr(cli.compute_readiness.subprocess, "call", fake_call)
    rc = cli.main(
        [
            "compute-readiness",
            "--orchestrator-venv",
            str(venv),
            "--no-slurm-probe",
            "--json",
            "--probe-timeout-seconds",
            "120",
        ]
    )
    assert rc == 1  # forwarded from subprocess
    assert "--no-slurm-probe" in captured["cmd"]
    assert "--json" in captured["cmd"]
    # --probe-timeout-seconds is passed with its value as the next arg.
    idx = captured["cmd"].index("--probe-timeout-seconds")
    assert captured["cmd"][idx + 1] == "120.0"


# ---------------------------------------------------------------------------
# owner-biosample-id export
# ---------------------------------------------------------------------------


def _fake_export_request(captured, body):
    """Build a fake httpx.request that records the call and returns `body`."""

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["params"] = params
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    return fake_request


def test_owner_biosample_id_study_export_writes_tsv(monkeypatch, tmp_path, capsys):
    """Study-wide export writes the base columns; NULL accession becomes an
    empty cell, the file is 0600, and owner names never reach stdout."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {
        "study_idx": 7,
        "sequenced_pool_idx": None,
        "row_count": 2,
        "rows": [
            {
                "biosample_idx": 100,
                "biosample_accession": "SAMN1",
                "owner_biosample_id": "OWNER-A",
                "prep_sample_idx": None,
                "ena_experiment_accession": None,
                "ena_run_accession": None,
            },
            {
                "biosample_idx": 101,
                "biosample_accession": None,
                "owner_biosample_id": "OWNER-B",
                "prep_sample_idx": None,
                "ena_experiment_accession": None,
                "ena_run_accession": None,
            },
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_export_request(captured, body))

    out = tmp_path / "owner.tsv"
    rc = cli.main(["owner-biosample-id", "--study-idx", "7", "--output", str(out)])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"].endswith(URL_ADMIN_STUDY_OWNER_BIOSAMPLE_ID.format(study_idx=7))
    assert captured["params"] is None  # no pool filter

    lines = out.read_text().splitlines()
    assert lines[0] == "biosample_idx\tbiosample_accession\towner_biosample_id"
    assert lines[1] == "100\tSAMN1\tOWNER-A"
    assert lines[2] == "101\t\tOWNER-B"  # NULL accession -> empty cell
    assert (out.stat().st_mode & 0o777) == 0o600

    captured_io = capsys.readouterr()
    assert "wrote 2 rows" in captured_io.out
    # The PII owner names go to the file only, never to stdout.
    assert "OWNER-A" not in captured_io.out


def test_owner_biosample_id_pool_filter_writes_pathway_columns(monkeypatch, tmp_path):
    """With --sequenced-pool-idx the pool filter is sent as a query param and
    the TSV carries the prep_sample_idx + ENA accession columns."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {
        "study_idx": 7,
        "sequenced_pool_idx": 5,
        "row_count": 1,
        "rows": [
            {
                "biosample_idx": 100,
                "biosample_accession": "SAMN1",
                "owner_biosample_id": "OWNER-A",
                "prep_sample_idx": 200,
                "ena_experiment_accession": "ERX1",
                "ena_run_accession": "ERR1",
            }
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_export_request(captured, body))

    out = tmp_path / "owner-pool.tsv"
    rc = cli.main(
        [
            "owner-biosample-id",
            "--study-idx",
            "7",
            "--sequenced-pool-idx",
            "5",
            "--output",
            str(out),
        ]
    )
    assert rc == 0
    assert captured["params"] == {"sequenced_pool_idx": 5}

    lines = out.read_text().splitlines()
    assert lines[0] == (
        "biosample_idx\tbiosample_accession\tprep_sample_idx"
        "\tena_experiment_accession\tena_run_accession\towner_biosample_id"
    )
    assert lines[1] == "100\tSAMN1\t200\tERX1\tERR1\tOWNER-A"
    assert (out.stat().st_mode & 0o777) == 0o600


def test_owner_biosample_id_missing_output_dir_fails_clean(monkeypatch, tmp_path, capsys):
    """A nonexistent --output directory is rejected up front (exit 2, clean
    message) BEFORE any HTTP call, so the PII export is never even fetched."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    called = {"http": False}

    def fake_request(*a, **k):
        called["http"] = True
        raise AssertionError("HTTP must not be called when the --output dir is missing")

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    missing = tmp_path / "nope" / "out.tsv"
    rc = cli.main(["owner-biosample-id", "--study-idx", "7", "--output", str(missing)])
    assert rc == 2
    assert "output directory does not exist" in capsys.readouterr().err
    assert not called["http"]
    assert not missing.exists()


def test_owner_biosample_id_write_failure_preserves_existing_file(monkeypatch, tmp_path, capsys):
    """If the atomic rename fails mid-write, the pre-existing export is left
    intact (no truncation), no stray temp file remains, and the command exits 1
    with a clean message rather than a traceback."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {
        "study_idx": 7,
        "sequenced_pool_idx": None,
        "row_count": 1,
        "rows": [
            {
                "biosample_idx": 1,
                "biosample_accession": "S",
                "owner_biosample_id": "O",
                "prep_sample_idx": None,
                "ena_experiment_accession": None,
                "ena_run_accession": None,
            }
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_export_request(captured, body))

    out = tmp_path / "owner.tsv"
    out.write_text("OLD CONTENT\n")

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(cli.os, "replace", boom)
    rc = cli.main(["owner-biosample-id", "--study-idx", "7", "--output", str(out)])
    assert rc == 1
    assert "could not write" in capsys.readouterr().err
    assert out.read_text() == "OLD CONTENT\n"  # untouched
    leftovers = sorted(p.name for p in tmp_path.iterdir() if p.name != "owner.tsv")
    assert leftovers == [], f"stray temp files left behind: {leftovers}"


def test_owner_biosample_id_unreachable_control_plane_is_one_line(monkeypatch, tmp_path, capsys):
    """A connection failure (no HTTP response at all) is one stderr line naming
    the URL it tried, and exit 1, not a traceback; no file is written."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")

    def unreachable(method, url, **kwargs):
        raise httpx.ConnectError("Connection refused", request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", unreachable)

    out = tmp_path / "owner.tsv"
    rc = cli.main(
        [
            "--base-url",
            "http://localhost:9999",
            "owner-biosample-id",
            "--study-idx",
            "7",
            "--output",
            str(out),
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "could not reach http://localhost:9999" in err
    assert not out.exists()


# ---------------------------------------------------------------------------
# ticket cancel (calls the CP cancel route)
# ---------------------------------------------------------------------------


def test_ticket_cancel_posts_idxs_and_filter(monkeypatch, capsys):
    """`ticket cancel <idx...> --action-id --sequenced-pool-idx` POSTs the right
    body to the cancel route and renders the per-ticket summary."""
    from qiita_common.api_paths import URL_WORK_TICKET_CANCEL

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    resp_body = {
        "requested": 2,
        "cancelled": 1,
        "results": [
            {
                "work_ticket_idx": 10,
                "previous_state": "processing",
                "state": "cancelled",
                "cancelled": True,
                "cancelled_job_ids": [518235],
                "reap_error": None,
                "not_found": False,
            },
            {
                "work_ticket_idx": 11,
                "previous_state": "failed",
                "state": "failed",
                "cancelled": False,
                "cancelled_job_ids": [],
                "reap_error": None,
                "not_found": False,
            },
        ],
    }

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        return httpx.Response(200, json=resp_body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    rc = cli.main(
        [
            "ticket",
            "cancel",
            "10",
            "11",
            "--action-id",
            "read-mask",
            "--sequenced-pool-idx",
            "25016",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"].endswith(URL_WORK_TICKET_CANCEL)
    assert captured["json"] == {
        "work_ticket_idxs": [10, 11],
        "action_id": "read-mask",
        "sequenced_pool_idx": 25016,
    }
    err = capsys.readouterr().err
    assert "canceled 1/2" in err
    assert "wt 10: processing -> cancelled" in err
    assert "wt 11: already failed" in err


def test_ticket_cancel_requires_a_selector():
    """Neither idxs nor --action-id → parser.error (exit 2), before any network."""
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["ticket", "cancel"])
    assert exc.value.code == 2


def test_ticket_cancel_run_idx_requires_action_id():
    """--sequencing-run-idx without --action-id → parser.error (exit 2)."""
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["ticket", "cancel", "--sequencing-run-idx", "3"])
    assert exc.value.code == 2


# ---------------------------------------------------------------------------
# fanout (calls the CP fan-out control routes)
# ---------------------------------------------------------------------------


def _fanout_status(**overrides):
    base = {
        "kind": "align_block",
        "key": 2,
        "label": "align_block(alignment_idx=2)",
        "total": 46,
        "held": 30,
        "running": 8,
        "failed": 0,
        "fail_stopped": False,
        "max_inflight": 8,
        "override": None,
    }
    base.update(overrides)
    return base


def test_fanout_list_renders_each_cohort(monkeypatch, capsys):
    from qiita_common.api_paths import URL_WORK_TICKET_FANOUT

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {
        "cohorts": [
            _fanout_status(),
            _fanout_status(kind="shard", key=16, fail_stopped=True, failed=1, held=900, running=0),
        ]
    }

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    rc = cli.main(["fanout", "list"])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"].endswith(URL_WORK_TICKET_FANOUT)
    err = capsys.readouterr().err
    assert "align_block/2" in err
    assert "shard/16" in err
    # A frozen cohort must be called out, not left for the reader to infer from counts.
    assert "FAIL-STOPPED" in err


def test_fanout_set_patches_the_cap(monkeypatch, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {
        "released": [7011, 7012, 7013],
        "status": _fanout_status(held=27, running=11, max_inflight=16, override=16),
    }

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    rc = cli.main(["fanout", "set", "align_block", "2", "--max-inflight", "16"])
    assert rc == 0
    assert captured["method"] == "PATCH"
    assert captured["url"].endswith("/work-ticket/fanout/align_block/2")
    assert captured["json"] == {"max_inflight": 16}
    err = capsys.readouterr().err
    assert "released 3" in err


def test_fanout_set_clear_sends_an_explicit_null(monkeypatch):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return httpx.Response(
            200,
            json={"released": [], "status": _fanout_status()},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    assert cli.main(["fanout", "set", "align_block", "2", "--clear"]) == 0
    # Explicit null, not an omitted key — the route requires the field.
    assert captured["json"] == {"max_inflight": None}


def test_fanout_set_requires_a_cap_or_clear():
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["fanout", "set", "align_block", "2"])
    assert exc.value.code == 2


def test_fanout_set_rejects_cap_and_clear_together():
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["fanout", "set", "align_block", "2", "--max-inflight", "16", "--clear"])
    assert exc.value.code == 2


def test_fanout_set_rejects_a_cap_above_the_ceiling():
    """Bounded client-side too, so a typo costs no round trip."""
    from qiita_common.models import MAX_FANOUT_OVERRIDE

    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(
            ["fanout", "set", "align_block", "2", "--max-inflight", str(MAX_FANOUT_OVERRIDE + 1)]
        )
    assert exc.value.code == 2


def test_fanout_set_rejects_an_unknown_kind():
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["fanout", "set", "not_a_kind", "2", "--max-inflight", "16"])
    assert exc.value.code == 2


def _dispatch_cap_status(**overrides) -> dict:
    base = {
        "default": 8,
        "override": None,
        "max_inflight": 8,
        "running": 8,
        "waiting": 990,
        "max_settable": 12,
        "choices": [8, 12, 16, 24],
    }
    base.update(overrides)
    return base


def _capture_dispatch_cap_request(monkeypatch, body: dict) -> dict:
    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured.update(method=method, url=url, json=json)
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    return captured


def test_dispatch_cap_without_flags_reads_it(monkeypatch, capsys):
    from qiita_common.api_paths import URL_WORK_TICKET_DISPATCH_CAP

    from qiita_control_plane.cli import admin as cli

    captured = _capture_dispatch_cap_request(monkeypatch, _dispatch_cap_status())
    assert cli.main(["dispatch-cap"]) == 0
    assert captured["method"] == "GET"
    assert captured["url"].endswith(URL_WORK_TICKET_DISPATCH_CAP)
    err = capsys.readouterr().err
    assert "cap 8 (DISPATCH_MAX_INFLIGHT)" in err
    assert "990 waiting" in err


def test_dispatch_cap_set_patches_the_override(monkeypatch, capsys):
    from qiita_control_plane.cli import admin as cli

    captured = _capture_dispatch_cap_request(
        monkeypatch, _dispatch_cap_status(override=12, max_inflight=12, running=12)
    )
    assert cli.main(["dispatch-cap", "--set", "12"]) == 0
    assert captured["method"] == "PATCH"
    assert captured["json"] == {"max_inflight": 12}
    assert "after a restart" in capsys.readouterr().err


def test_dispatch_cap_reset_sends_an_explicit_null(monkeypatch):
    from qiita_control_plane.cli import admin as cli

    captured = _capture_dispatch_cap_request(monkeypatch, _dispatch_cap_status())
    assert cli.main(["dispatch-cap", "--reset"]) == 0
    assert captured["method"] == "PATCH"
    # Explicit null, not an omitted key: the route requires the field.
    assert captured["json"] == {"max_inflight": None}


@pytest.mark.parametrize("argv", [["--set", "10"], ["--set", "12", "--reset"]])
def test_dispatch_cap_rejects_a_value_outside_the_choices_or_both_flags(argv):
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["dispatch-cap", *argv])
    assert exc.value.code == 2


def test_fanout_pump_posts_and_reports_fail_stop(monkeypatch, capsys):
    """A pump that releases nothing because the cohort is frozen must say so —
    a bare `released 0` is what made the original incident hard to read."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}
    body = {"released": [], "status": _fanout_status(fail_stopped=True, failed=1)}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    rc = cli.main(["fanout", "pump", "align_block", "2"])
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"].endswith("/work-ticket/fanout/align_block/2/pump")
    err = capsys.readouterr().err
    assert "FAIL-STOPPED" in err
    assert "released 0" in err


def test_requires_database_url(monkeypatch):
    """Tests the case where DATABASE_URL holds a value: the handler runs,
    receives that value, and its own return code passes through."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://user@host/db")
    calls: list[str] = []
    handler = _handler_recording_into(calls)

    rc = handler(argparse.Namespace(), argparse.ArgumentParser())

    assert rc == _HANDLER_RETURN_CODE
    assert calls == ["postgresql://user@host/db"]


def test_requires_database_url_unset(monkeypatch, capsys):
    """Tests the case where DATABASE_URL is unset: the handler never runs and
    the precondition exit code is returned, naming the variable on stderr."""
    monkeypatch.delenv("DATABASE_URL", raising=False)
    calls: list[str] = []
    handler = _handler_recording_into(calls)

    rc = handler(argparse.Namespace(), argparse.ArgumentParser())

    assert rc == EXIT_PRECONDITION_FAILED
    assert calls == []
    assert "DATABASE_URL" in capsys.readouterr().err


def test_requires_database_url_empty(monkeypatch, capsys):
    """Tests the case where DATABASE_URL holds the empty string: it counts as
    unset, because an empty connection string is unusable."""
    monkeypatch.setenv("DATABASE_URL", "")
    calls: list[str] = []
    handler = _handler_recording_into(calls)

    rc = handler(argparse.Namespace(), argparse.ArgumentParser())

    assert rc == EXIT_PRECONDITION_FAILED
    assert calls == []
    assert "DATABASE_URL" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("opener", "asyncpg_name"),
    [
        pytest.param(open_admin_pool, "create_pool", id="pool"),
        pytest.param(open_admin_connection, "connect", id="connection"),
    ],
)
async def test_admin_opener_wraps_a_connect_failure(monkeypatch, opener, asyncpg_name):
    """Tests the case where asyncpg cannot open the database: each opener raises a
    RuntimeError naming the underlying exception's type and text, chained to it."""
    cause = OSError("connection refused")

    async def refuse(*_args, **_kwargs):
        raise cause

    monkeypatch.setattr(asyncpg, asyncpg_name, refuse)

    with pytest.raises(RuntimeError) as excinfo:
        await opener("postgresql://unreachable/db")

    assert str(excinfo.value) == "could not connect to DATABASE_URL: OSError: connection refused"
    assert excinfo.value.__cause__ is cause


def test_backfill_mask_adapter_hash_execute_reports_skipped_rows(monkeypatch, capsys):
    """`--execute` reports the rows apply skipped, as planned minus written."""
    from qiita_control_plane.backfill.mask_adapter_hash import RekeyPlan, RekeyRow
    from qiita_control_plane.cli import admin as cli

    rows = [RekeyRow(i, b"\x00" * 32, {}, b"\x01" * 32) for i in (7, 8)]
    plan = RekeyPlan(reference_idx=5, current_hash="h", convertible=rows)

    async def _fake(database_url, *, report, execute, **_):
        report(plan)
        assert execute
        return plan, 1

    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setattr(cli, "_backfill_mask_adapter_hash", _fake)
    rc = cli.main(["backfill", "mask-adapter-hash", "--reference-idx", "5", "--execute"])

    assert rc == 0
    assert "wrote 1 mask_definition row(s); skipped 1 re-keyed since" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# alignment (calls the /alignment-definition lifecycle routes)
# ---------------------------------------------------------------------------


def _capture_alignment_call(monkeypatch, response_body, status=200):
    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured.update(method=method, url=url, json=json)
        return httpx.Response(status, json=response_body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    return captured


def test_alignment_deprecate_patches_status_with_reason(monkeypatch, capsys):
    from qiita_common.api_paths import URL_ALIGNMENT_DEFINITION_STATUS

    from qiita_control_plane.cli import admin as cli

    captured = _capture_alignment_call(
        monkeypatch,
        {"alignment_idx": 7, "status": "deprecated", "deprecation_reason": "bad build"},
    )
    rc = cli.main(["alignment", "deprecate", "7", "--reason", "bad build", "--superseded-by", "9"])
    assert rc == 0
    assert captured["method"] == "PATCH"
    assert captured["url"].endswith(URL_ALIGNMENT_DEFINITION_STATUS.format(alignment_idx=7))
    assert captured["json"] == {"status": "deprecated", "reason": "bad build", "superseded_by": 9}
    assert "alignment 7: deprecated (bad build)" in capsys.readouterr().err


def test_alignment_deprecate_surfaces_the_unfinished_tickets_409(monkeypatch, capsys):
    from qiita_control_plane.cli import admin as cli

    _capture_alignment_call(
        monkeypatch,
        {
            "detail": {
                "detail": "alignment 7 has 1 unfinished work ticket(s): [42]",
                "reason": DeprecationRefusal.LIVE_WORK.value,
                "work_ticket_idx": [42],
            }
        },
        status=409,
    )
    rc = cli.main(["alignment", "deprecate", "7", "--reason", "bad build"])
    assert rc == 1
    assert "[42]" in capsys.readouterr().err


def test_alignment_deprecate_requires_a_reason():
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit):
        cli.main(["alignment", "deprecate", "7"])


def test_alignment_activate_sends_no_reason(monkeypatch):
    from qiita_control_plane.cli import admin as cli

    captured = _capture_alignment_call(monkeypatch, {"alignment_idx": 7, "status": "active"})
    assert cli.main(["alignment", "activate", "7"]) == 0
    assert captured["json"] == {"status": "active"}


def test_alignment_invalidate_and_restore_patch_sample_status(monkeypatch, capsys):
    from qiita_common.api_paths import URL_ALIGNMENT_DEFINITION_SAMPLE_STATUS

    from qiita_control_plane.cli import admin as cli

    body = {
        "alignment_idx": 7,
        "state": "invalidated",
        "updated": [11],
        "unchanged": [],
        "not_found": [13],
        "skipped_pending": [12],
    }
    captured = _capture_alignment_call(monkeypatch, body)
    rc = cli.main(
        [
            "alignment",
            "invalidate",
            "7",
            "--prep-sample-idx",
            "11",
            "12",
            "13",
            "--reason",
            "OOM-escalated run",
        ]
    )
    assert rc == 0
    assert captured["url"].endswith(URL_ALIGNMENT_DEFINITION_SAMPLE_STATUS.format(alignment_idx=7))
    assert captured["json"] == {
        "prep_sample_idx": [11, 12, 13],
        "state": "invalidated",
        "reason": "OOM-escalated run",
    }
    err = capsys.readouterr().err
    assert "not_found" in err and "skipped_pending" in err

    captured = _capture_alignment_call(monkeypatch, {**body, "state": "completed"})
    assert cli.main(["alignment", "restore", "7", "--prep-sample-idx", "11"]) == 0
    assert captured["json"] == {"prep_sample_idx": [11], "state": "completed"}


def test_alignment_abandon_plan_posts_and_summarizes(monkeypatch, capsys):
    from qiita_common.api_paths import URL_ALIGNMENT_DEFINITION_ABANDON_PLAN

    from qiita_control_plane.cli import admin as cli

    captured = _capture_alignment_call(
        monkeypatch,
        {
            "alignment_idx": 7,
            "abandoned_block_idx": [3, 4],
            "cancelled_work_ticket_idx": [44],
            "cleared_prep_sample_idx": [11, 12],
            "rows_deleted": 900,
        },
    )
    assert cli.main(["alignment", "abandon-plan", "7"]) == 0
    assert captured["json"] is None
    assert captured["method"] == "POST"
    assert captured["url"].endswith(URL_ALIGNMENT_DEFINITION_ABANDON_PLAN.format(alignment_idx=7))
    err = capsys.readouterr().err
    assert "2 block(s) abandoned" in err
    assert "1 held ticket(s) canceled," in err
    assert "only_missing=true" in err

    assert cli.main(["alignment", "abandon-plan", "7", "--allow-rearmed"]) == 0
    assert captured["json"] == {"allow_rearmed": True}
