"""The CLI's terms of use: `qiita terms show|accept`, the offer after a login, and
`qiita study traditional-knowledge set`.

After `qiita login` (or `qiita-admin login`) saves a token, `finish_login` reads
whoami; a human who has not accepted the current terms is shown the terms' link and
the ABS statement and asked, on an interactive stdin only. A whoami failure skips the
offer. The faked `GET /terms` (`conftest.fake_terms`) answers `FAKE_TERMS`.
"""

import io
import json

import httpx
import pytest
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND
from qiita_common.models import TermsAcceptanceResponse, TermsAcceptanceState

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli._common import fetch_terms as real_fetch_terms
from qiita_control_plane.cli.user import main

from .conftest import FAKE_TERMS

_BASE = "https://qiita.example.test"
_TOKEN = "qk_test"


class _Stdin(io.StringIO):
    def __init__(self, *, tty: bool) -> None:
        super().__init__()
        self._tty = tty

    def isatty(self) -> bool:
        return self._tty


@pytest.fixture
def login(monkeypatch, tmp_path):
    """Drive `finish_login` with a faked whoami and acceptance. Returns a function
    taking the whoami state, whether stdin is a terminal and the reply typed (None:
    `input` must not be called); it answers (exit status, versions accepted)."""
    accepted: list[str] = []

    def fake_accept(base_url, token, version):
        accepted.append(version)
        return TermsAcceptanceResponse(version=version, accepted_at="2026-12-24T00:00:00Z")

    monkeypatch.setattr(_common, "accept_terms", fake_accept)

    def run(state, *, tty: bool, reply: str | None) -> tuple[int, list[str]]:
        monkeypatch.setattr(
            _common, "whoami", lambda base_url, token: {"kind": "human", "terms_acceptance": state}
        )
        monkeypatch.setattr(_common.sys, "stdin", _Stdin(tty=tty))

        def fake_input(prompt: str) -> str:
            assert reply is not None, "the login asked although it must not"
            return reply

        monkeypatch.setattr("builtins.input", fake_input)
        rc = _common.finish_login(_BASE, tmp_path / "token", _TOKEN)
        return rc, accepted

    return run


def test_a_yes_records_the_acceptance_of_the_version_shown(login, capsys):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, tty=True, reply="y")
    assert (rc, accepted) == (0, [FAKE_TERMS.version])
    err = capsys.readouterr().err
    assert FAKE_TERMS.terms_url in err
    assert FAKE_TERMS.abs_statement in err


@pytest.mark.parametrize("reply", ["", "n", "no", "maybe"])
def test_anything_else_declines_and_names_the_command(login, capsys, reply):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, tty=True, reply=reply)
    assert (rc, accepted) == (0, [])
    assert TERMS_ACCEPT_COMMAND in capsys.readouterr().err


def test_a_non_interactive_login_does_not_ask(login, capsys):
    rc, accepted = login(TermsAcceptanceState.NOT_ACCEPTED, tty=False, reply=None)
    assert (rc, accepted) == (0, [])
    err = capsys.readouterr().err
    assert TERMS_ACCEPT_COMMAND in err
    assert FAKE_TERMS.abs_statement in err


@pytest.mark.parametrize(
    "state", [TermsAcceptanceState.ACCEPTED, TermsAcceptanceState.TERMS_UNAVAILABLE]
)
def test_no_offer_when_accepted_or_unavailable(login, monkeypatch, state):
    monkeypatch.setattr(_common, "fetch_terms", lambda base_url: pytest.fail("fetched terms"))
    assert login(state, tty=True, reply=None) == (0, [])


def test_a_whoami_failure_skips_the_offer(monkeypatch, tmp_path, capsys):
    def fail(base_url, token):
        raise httpx.ConnectError("refused")

    monkeypatch.setattr(_common, "whoami", fail)
    monkeypatch.setattr(_common, "fetch_terms", lambda base_url: pytest.fail("fetched terms"))
    assert _common.finish_login(_BASE, tmp_path / "token", _TOKEN) == 0
    assert "whoami failed" in capsys.readouterr().err


def test_a_refused_acceptance_fails_the_login(login, monkeypatch, capsys):
    def refuse(base_url, token, version):
        request = httpx.Request("POST", _BASE)
        raise httpx.HTTPStatusError(
            "conflict", request=request, response=httpx.Response(409, request=request)
        )

    monkeypatch.setattr(_common, "accept_terms", refuse)
    rc, _ = login(TermsAcceptanceState.NOT_ACCEPTED, tty=True, reply="yes")
    assert rc == 1


def test_fetch_terms_sends_no_token(monkeypatch):
    seen = {}

    def fake_get(url, **kwargs):
        seen["url"], seen["headers"] = url, kwargs.get("headers")
        return httpx.Response(200, json=FAKE_TERMS.model_dump(), request=httpx.Request("GET", url))

    monkeypatch.setattr(_common.httpx, "get", fake_get)
    assert real_fetch_terms(_BASE) == FAKE_TERMS
    assert seen == {"url": f"{_BASE}/api/v1/terms", "headers": None}


def test_terms_show_prints_the_terms_without_a_token(capsys):
    assert main(["--base-url", _BASE, "terms", "show"]) == 0
    assert json.loads(capsys.readouterr().out) == FAKE_TERMS.model_dump()


def test_terms_accept_prints_the_statement_and_accepts_the_version_shown(monkeypatch, capsys):
    monkeypatch.setenv(QIITA_TOKEN_ENV, _TOKEN)
    calls = []

    def fake_call(method, base_url, token, path, *, json=None, **kwargs):
        calls.append((method, path, json))
        return {"version": json["version"], "accepted_at": "2026-12-24T00:00:00Z"}

    monkeypatch.setattr(_common, "call", fake_call)
    assert main(["--base-url", _BASE, "terms", "accept"]) == 0
    assert calls == [("POST", "/terms/acceptance", {"version": FAKE_TERMS.version})]
    captured = capsys.readouterr()
    assert FAKE_TERMS.abs_statement in captured.err
    assert json.loads(captured.out)["version"] == FAKE_TERMS.version


def test_traditional_knowledge_set_puts_the_answer(monkeypatch):
    monkeypatch.setenv(QIITA_TOKEN_ENV, _TOKEN)
    calls = []

    def fake_call_with_status(method, base_url, token, path, *, json=None):
        calls.append((method, path, json))
        return {}, 200

    monkeypatch.setattr(_common, "call_with_status", fake_call_with_status)
    argv = ["--base-url", _BASE, "study", "traditional-knowledge", "set", "--study-idx", "5"]
    assert main([*argv, "--answer", "not_used"]) == 0
    assert calls == [("PUT", "/study/5/traditional-knowledge", {"answer": "not_used"})]


def test_traditional_knowledge_set_offers_no_unanswered():
    argv = ["--base-url", _BASE, "study", "traditional-knowledge", "set", "--study-idx", "5"]
    with pytest.raises(SystemExit) as exc_info:
        main([*argv, "--answer", "unanswered"])
    assert exc_info.value.code == 2


def test_the_notice_file_names_the_terms_it_comes_from():
    text = _common.data_user_notice_text(FAKE_TERMS)
    assert text.startswith(FAKE_TERMS.data_user_notice)
    assert FAKE_TERMS.version in text
    assert FAKE_TERMS.terms_url in text
