"""The CLI's terms of use: `qiita terms show|accept` and the offer after a login.

After `qiita login` (or `qiita-admin login`) saves a token, `finish_login` reads
whoami; a human who has not accepted the current terms is shown the terms' link and
the ABS statement, told that `qiita terms show` prints the full text, and asked, on
an interactive stdin only. A whoami failure skips the
offer. The faked `GET /api/v1/terms` (`conftest.fake_terms`) answers `FAKE_TERMS`.
"""

import io
import json

import httpx
import pytest
from qiita_common.api_paths import PATH_TERMS_ACCEPTANCE, PATH_TERMS_PREFIX, URL_TERMS
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND, TERMS_SHOW_COMMAND
from qiita_common.models import TermsAcceptanceResponse, TermsAcceptanceState

from qiita_control_plane.cli import _common, _terms
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli._terms import fetch_terms as real_fetch_terms
from qiita_control_plane.cli.user import main

from .conftest import FAKE_TERMS

_BASE = "https://qiita.example.test"
_TOKEN = "qk_test"
_ACCEPTANCE_PATH = f"{PATH_TERMS_PREFIX}{PATH_TERMS_ACCEPTANCE}"


class _Stdin(io.StringIO):
    """A stdin holding `reply`, a terminal or not, that records whether it was read."""

    def __init__(self, reply: str, *, tty: bool) -> None:
        super().__init__(reply)
        self._tty = tty
        self.read_from = False

    def isatty(self) -> bool:
        return self._tty

    def readline(self, *args) -> str:
        self.read_from = True
        return super().readline(*args)


@pytest.fixture
def login(monkeypatch, tmp_path):
    """Drive `finish_login` with a faked whoami and acceptance. Returns a function
    taking the whoami state, the stdin (a `_Stdin`, or None for no stdin at all);
    it answers (exit status, versions accepted)."""
    accepted: list[str] = []

    def fake_accept(base_url, token, version):
        accepted.append(version)
        return TermsAcceptanceResponse(version=version, accepted_at="2026-12-24T00:00:00Z")

    monkeypatch.setattr(_terms, "accept_terms", fake_accept)

    def run(state, stdin: _Stdin | None) -> tuple[int, list[str]]:
        monkeypatch.setattr(
            _common, "whoami", lambda base_url, token: {"kind": "human", "terms_acceptance": state}
        )
        monkeypatch.setattr(_common.sys, "stdin", stdin)
        rc = _common.finish_login(_BASE, tmp_path / "token", _TOKEN)
        return rc, accepted

    return run


@pytest.fixture
def terms_body(monkeypatch):
    """Serve `GET /api/v1/terms` through the real `fetch_terms`, answering 200 with the body
    the test sets (bytes); returns a setter."""
    monkeypatch.setattr(_terms, "fetch_terms", real_fetch_terms)

    def serve(content: bytes) -> None:
        def fake_get(url, **kwargs):
            return httpx.Response(200, content=content, request=httpx.Request("GET", url))

        monkeypatch.setattr(_terms.httpx, "get", fake_get)

    return serve


def test_a_yes_records_the_acceptance_of_the_version_shown(login, capsys):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, _Stdin("y\n", tty=True))
    assert (rc, accepted) == (0, [FAKE_TERMS.version])
    err = capsys.readouterr().err
    assert FAKE_TERMS.terms_url in err
    assert FAKE_TERMS.abs_statement in err


def test_the_prompt_names_the_command_that_prints_the_full_text(login, capsys):
    login(TermsAcceptanceState.NOT_ACCEPTED, _Stdin("n\n", tty=True))
    err = capsys.readouterr().err
    assert TERMS_SHOW_COMMAND in err
    assert FAKE_TERMS.terms not in err


def test_the_prompt_goes_to_stderr(login, capsys):
    login(TermsAcceptanceState.NOT_ACCEPTED, _Stdin("y\n", tty=True))
    captured = capsys.readouterr()
    assert _terms.ACCEPT_PROMPT in captured.err
    assert _terms.ACCEPT_PROMPT not in captured.out


@pytest.mark.parametrize("reply", ["", "\n", "n\n", "no\n", "maybe\n"])
def test_anything_else_declines_and_names_the_command(login, capsys, reply):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, _Stdin(reply, tty=True))
    assert (rc, accepted) == (0, [])
    assert TERMS_ACCEPT_COMMAND in capsys.readouterr().err


def test_a_non_interactive_login_does_not_ask(login, capsys):
    stdin = _Stdin("y\n", tty=False)
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, stdin)
    assert (rc, accepted, stdin.read_from) == (0, [], False)
    err = capsys.readouterr().err
    assert TERMS_ACCEPT_COMMAND in err
    assert FAKE_TERMS.abs_statement in err


def test_a_login_with_no_stdin_does_not_ask(login, capsys):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, None)
    assert (rc, accepted) == (0, [])
    assert TERMS_ACCEPT_COMMAND in capsys.readouterr().err


@pytest.mark.parametrize(
    "state", [TermsAcceptanceState.ACCEPTED, TermsAcceptanceState.TERMS_UNAVAILABLE]
)
def test_no_offer_when_accepted_or_unavailable(login, monkeypatch, state):
    monkeypatch.setattr(_terms, "fetch_terms", lambda base_url: pytest.fail("fetched terms"))
    stdin = _Stdin("y\n", tty=True)
    assert login(state, stdin) == (0, [])
    assert not stdin.read_from


def test_a_whoami_failure_skips_the_offer(monkeypatch, tmp_path, capsys):
    def fail(base_url, token):
        raise httpx.ConnectError("refused")

    monkeypatch.setattr(_common, "whoami", fail)
    monkeypatch.setattr(_terms, "fetch_terms", lambda base_url: pytest.fail("fetched terms"))
    assert _common.finish_login(_BASE, tmp_path / "token", _TOKEN) == 0
    assert "whoami failed" in capsys.readouterr().err


def test_a_refused_acceptance_fails_the_login(login, monkeypatch, capsys):
    def refuse(base_url, token, version):
        request = httpx.Request("POST", _BASE)
        raise httpx.HTTPStatusError(
            "conflict", request=request, response=httpx.Response(409, request=request)
        )

    monkeypatch.setattr(_terms, "accept_terms", refuse)
    rc, _ = login(TermsAcceptanceState.NOT_ACCEPTED, _Stdin("yes\n", tty=True))
    assert rc == 1
    assert "http error 409" in capsys.readouterr().err


def test_a_failed_terms_read_after_login_warns_and_succeeds(login, monkeypatch, capsys):
    def unreachable(base_url):
        raise httpx.ConnectError("refused", request=httpx.Request("GET", _BASE + URL_TERMS))

    monkeypatch.setattr(_terms, "fetch_terms", unreachable)
    stdin = _Stdin("y\n", tty=True)
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, stdin)
    assert (rc, accepted, stdin.read_from) == (0, [], False)
    err = capsys.readouterr().err
    assert "could not reach" in err
    assert "warning: token saved to" in err


# A body that is not JSON, and one that is JSON but not the terms.
_BAD_TERMS_BODIES = [b"<html>maintenance</html>", b"{}"]


@pytest.mark.parametrize("content", _BAD_TERMS_BODIES)
def test_terms_show_reports_a_bad_body(terms_body, capsys, content):
    terms_body(content)
    assert main(["--base-url", _BASE, "terms", "show"]) == 1
    captured = capsys.readouterr()
    assert captured.err.startswith("error: invalid TermsResponse")
    assert "Traceback" not in captured.err
    assert captured.out == ""


@pytest.mark.parametrize("content", _BAD_TERMS_BODIES)
def test_terms_accept_reports_a_bad_body(terms_body, monkeypatch, capsys, content):
    monkeypatch.setenv(QIITA_TOKEN_ENV, _TOKEN)
    monkeypatch.setattr(_common, "call", lambda *a, **k: pytest.fail("accepted"))
    terms_body(content)
    assert main(["--base-url", _BASE, "terms", "accept"]) == 1
    assert capsys.readouterr().err.startswith("error: invalid TermsResponse")


@pytest.mark.parametrize("content", _BAD_TERMS_BODIES)
def test_the_offer_after_login_reports_a_bad_body(login, terms_body, capsys, content):
    terms_body(content)
    stdin = _Stdin("y\n", tty=True)
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, stdin)
    assert (rc, accepted, stdin.read_from) == (0, [], False)
    err = capsys.readouterr().err
    assert "error: invalid TermsResponse" in err
    assert "warning: token saved to" in err
    assert "Traceback" not in err


def test_a_non_json_acceptance_body_is_reported(monkeypatch, capsys):
    monkeypatch.setenv(QIITA_TOKEN_ENV, _TOKEN)

    def fake_request(method, url, **kwargs):
        return httpx.Response(200, content=b"<html>", request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    assert main(["--base-url", _BASE, "terms", "accept"]) == 1
    last_line = capsys.readouterr().err.splitlines()[-1]
    assert last_line.startswith("error: the control plane answered a body that is not JSON")


def test_fetch_terms_sends_no_token(monkeypatch):
    seen = {}

    def fake_get(url, **kwargs):
        seen["url"], seen["headers"] = url, kwargs.get("headers")
        return httpx.Response(200, json=FAKE_TERMS.model_dump(), request=httpx.Request("GET", url))

    monkeypatch.setattr(_terms.httpx, "get", fake_get)
    assert real_fetch_terms(_BASE) == FAKE_TERMS
    assert seen == {"url": f"{_BASE}{URL_TERMS}", "headers": None}


def test_terms_show_prints_the_full_terms_without_a_token(capsys):
    # Run as the constant spells it, so the command the prompt and the notice name is
    # the one that prints the full text.
    program, *argv = TERMS_SHOW_COMMAND.split()
    assert program == "qiita"
    assert main(["--base-url", _BASE, *argv]) == 0
    out = capsys.readouterr().out
    assert FAKE_TERMS.terms_url in out
    assert FAKE_TERMS.version in out
    body_at = out.index(FAKE_TERMS.terms)
    statement_at = out.index(FAKE_TERMS.abs_statement)
    notice_at = out.index(FAKE_TERMS.data_user_notice)
    assert body_at < statement_at < notice_at


def test_terms_accept_prints_the_statement_and_accepts_the_version_shown(monkeypatch, capsys):
    monkeypatch.setenv(QIITA_TOKEN_ENV, _TOKEN)
    calls = []

    def fake_call(method, base_url, token, path, *, json=None, **kwargs):
        calls.append((method, path, json))
        return {"version": json["version"], "accepted_at": "2026-12-24T00:00:00Z"}

    monkeypatch.setattr(_common, "call", fake_call)
    assert main(["--base-url", _BASE, "terms", "accept"]) == 0
    assert calls == [("POST", _ACCEPTANCE_PATH, {"version": FAKE_TERMS.version})]
    captured = capsys.readouterr()
    assert FAKE_TERMS.abs_statement in captured.err
    assert json.loads(captured.out)["version"] == FAKE_TERMS.version


def test_terms_accept_without_a_token_fails(capsys):
    assert main(["--base-url", _BASE, "terms", "accept"]) == 1
    assert capsys.readouterr().err.startswith("error: ")


def test_the_notice_file_names_the_terms_it_comes_from():
    text = _terms.data_user_notice_text(FAKE_TERMS)
    assert text.startswith(FAKE_TERMS.data_user_notice)
    after_notice = text[len(FAKE_TERMS.data_user_notice) :]
    assert FAKE_TERMS.version in after_notice
    assert FAKE_TERMS.terms_url in after_notice
    assert TERMS_SHOW_COMMAND in after_notice
