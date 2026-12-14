"""`qiita study access list|grant|set-tier|revoke`: each subcommand's method,
URL, and body. The route behavior is covered in tests/routes/test_study_access.py."""

import httpx
import pytest
from qiita_common.api_paths import URL_STUDY_ACCESS, URL_STUDY_ACCESS_BY_PRINCIPAL, URL_STUDY_LOOKUP
from qiita_common.models import EXPORT_ENTITY_ID, IDX_KEY

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main

_BASE = "https://q.example.test"


@pytest.fixture
def captured(monkeypatch):
    calls: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append({"method": method, "url": url, "json": json})
        body = [] if method == "GET" else {"access_tier": "viewer"}
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return calls


def test_list(captured):
    assert main(["--base-url", _BASE, "study", "access", "list", "--study-idx", "7"]) == 0
    assert captured == [
        {"method": "GET", "url": _BASE + URL_STUDY_ACCESS.format(study_idx=7), "json": None}
    ]


def test_grant_sends_email_and_tier(captured):
    argv = ["--base-url", _BASE, "study", "access", "grant", "--study-idx", "7"]
    argv += ["--email", "someone@example.org", "--tier", "member"]
    assert main(argv) == 0
    assert captured == [
        {
            "method": "POST",
            "url": _BASE + URL_STUDY_ACCESS.format(study_idx=7),
            "json": {"email": "someone@example.org", "access_tier": "member"},
        }
    ]


def test_set_tier(captured):
    argv = ["--base-url", _BASE, "study", "access", "set-tier", "--study-idx", "7"]
    argv += ["--principal-idx", "12", "--tier", "viewer"]
    assert main(argv) == 0
    assert captured == [
        {
            "method": "PATCH",
            "url": _BASE + URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=7, principal_idx=12),
            "json": {"access_tier": "viewer"},
        }
    ]


def test_revoke(captured):
    argv = ["--base-url", _BASE, "study", "access", "revoke", "--study-idx", "7"]
    argv += ["--principal-idx", "12"]
    assert main(argv) == 0
    assert captured == [
        {
            "method": "DELETE",
            "url": _BASE + URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=7, principal_idx=12),
            "json": None,
        }
    ]


@pytest.mark.parametrize("tier", ["public", "owner"])
def test_grant_rejects_tiers_that_cannot_be_stored(captured, capsys, tier):
    argv = ["study", "access", "grant", "--study-idx", "7", "--email", "a@b.org", "--tier", tier]
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert captured == []


def test_grant_rejects_a_malformed_email_before_any_request(captured, capsys):
    argv = ["study", "access", "grant", "--study-idx", "7", "--email", "not-an-email"]
    argv += ["--tier", "viewer"]
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert captured == []


@pytest.fixture
def captured_with_lookup(monkeypatch):
    """`captured`, plus a study lookup that resolves the export id QS7 to study 7 and
    finds no other."""
    calls: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append({"method": method, "url": url, "json": json})
        if url == _BASE + URL_STUDY_LOOKUP:
            resolved = {value: 7 for value in json["values"] if value == "QS7"}
            missing = [value for value in json["values"] if value != "QS7"]
            body = {"resolved": resolved, "missing": missing}
        else:
            body = [] if method == "GET" else {"access_tier": "viewer"}
        return httpx.Response(200, json=body, request=httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return calls


_ACCESS_BY_EXPORT_ID_CASES = [
    pytest.param(["list"], "GET", URL_STUDY_ACCESS.format(study_idx=7), None, id="list"),
    pytest.param(
        ["grant", "--email", "someone@example.org", "--tier", "member"],
        "POST",
        URL_STUDY_ACCESS.format(study_idx=7),
        {"email": "someone@example.org", "access_tier": "member"},
        id="grant",
    ),
    pytest.param(
        ["set-tier", "--principal-idx", "12", "--tier", "viewer"],
        "PATCH",
        URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=7, principal_idx=12),
        {"access_tier": "viewer"},
        id="set-tier",
    ),
    pytest.param(
        ["revoke", "--principal-idx", "12"],
        "DELETE",
        URL_STUDY_ACCESS_BY_PRINCIPAL.format(study_idx=7, principal_idx=12),
        None,
        id="revoke",
    ),
]


@pytest.mark.parametrize(("rest", "method", "url", "body"), _ACCESS_BY_EXPORT_ID_CASES)
def test_access_names_the_study_by_export_id(captured_with_lookup, rest, method, url, body):
    """Tests the case where an access subcommand names its study by
    --study-export-id: the id is resolved through the study lookup, then the
    subcommand sends the request it sends for --study-idx 7."""
    subcommand, *flags = rest
    argv = ["--base-url", _BASE, "study", "access", subcommand, "--study-export-id", "QS7"]
    assert main(argv + flags) == 0
    assert captured_with_lookup == [
        {
            "method": "POST",
            "url": _BASE + URL_STUDY_LOOKUP,
            "json": {"key": EXPORT_ENTITY_ID, "values": ["QS7"], "return_key": IDX_KEY},
        },
        {"method": method, "url": _BASE + url, "json": body},
    ]


@pytest.mark.parametrize(("rest", "method", "url", "body"), _ACCESS_BY_EXPORT_ID_CASES)
def test_access_unknown_export_id_exits_before_the_route(
    captured_with_lookup, capsys, rest, method, url, body
):
    """Tests the case where --study-export-id names no study: the subcommand exits 2
    with an error naming the id, and sends nothing past the lookup."""
    subcommand, *flags = rest
    argv = ["--base-url", _BASE, "study", "access", subcommand, "--study-export-id", "QS404"]
    with pytest.raises(SystemExit) as excinfo:
        main(argv + flags)
    assert excinfo.value.code == 2
    assert "QS404" in capsys.readouterr().err
    assert [call["url"] for call in captured_with_lookup] == [_BASE + URL_STUDY_LOOKUP]
