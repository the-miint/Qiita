"""Unit tests for the `qiita <entity> {get,set,clear}-field-exception` verbs.

The routes need If-Match to replace or clear an exception, and refuse it on a
create, so `set` reads the exception first and sends its ETag only when one
exists, and `clear` always reads first. Both entities are driven off one
surface: they differ only in the subcommand and the flag naming the sample.
"""

from typing import NamedTuple

import httpx
import pytest
from qiita_common.api_paths import (
    URL_BIOSAMPLE_FIELD_EXCEPTION,
    URL_SEQUENCED_SAMPLE_FIELD_EXCEPTION,
    URL_STUDY_LOOKUP,
)
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER

from qiita_control_plane.cli import _common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main

_BASE = "https://q.example.test"
_EXCEPTION_BODY = {
    "tier_override": "admin",
    "reason": "accidental PII",
    "keyed_on": "global",
    "created_by_idx": 3,
    "updated_by_idx": 3,
    "created_at": "2026-11-12T00:00:00+00:00",
    "updated_at": "2026-11-12T00:00:00+00:00",
}


class _Surface(NamedTuple):
    subcommand: str
    sample_flag: str
    path_key: str
    url_template: str


_SURFACES = (
    _Surface("biosample", "--biosample-idx", "biosample_idx", URL_BIOSAMPLE_FIELD_EXCEPTION),
    _Surface(
        "sequenced-sample",
        "--sequenced-sample-idx",
        "sequenced_sample_idx",
        URL_SEQUENCED_SAMPLE_FIELD_EXCEPTION,
    ),
)
_IDS = [s.subcommand for s in _SURFACES]


def _argv(surface: _Surface, verb: str, *extra: str) -> list[str]:
    return [
        "--base-url",
        _BASE,
        surface.subcommand,
        verb,
        "--study-idx",
        "5",
        surface.sample_flag,
        "7",
        "--study-field-idx",
        "9",
        *extra,
    ]


def _url(surface: _Surface) -> str:
    return _BASE + surface.url_template.format(
        study_idx=5, **{surface.path_key: 7}, study_field_idx=9
    )


def _serve(monkeypatch, *, existing: bool) -> list[dict]:
    """Stub the transport: the study lookup resolves export id QS5 to study 5; a
    GET finds an exception (with an ETag) when `existing`, else 404; a PUT echoes
    an exception; a DELETE answers 204."""
    requests: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append({"method": method, "url": url, "headers": headers or {}, "json": json})
        req = httpx.Request(method, url)
        if url.endswith(URL_STUDY_LOOKUP):
            return httpx.Response(200, json={"resolved": {"QS5": 5}, "missing": []}, request=req)
        if method == "GET":
            if not existing:
                return httpx.Response(404, json={"detail": "no exception"}, request=req)
            return httpx.Response(
                200, json=_EXCEPTION_BODY, headers={ETAG_HEADER: '"etag-v1"'}, request=req
            )
        if method == "PUT":
            return httpx.Response(
                200 if existing else 201,
                json=_EXCEPTION_BODY,
                headers={ETAG_HEADER: '"etag-v2"'},
                request=req,
            )
        return httpx.Response(204, request=req)

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return requests


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_get_field_exception_fills_every_placeholder(monkeypatch, surface):
    requests = _serve(monkeypatch, existing=True)

    assert main(_argv(surface, "get-field-exception")) == 0

    assert [(r["method"], r["url"], r["json"]) for r in requests] == [("GET", _url(surface), None)]


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_set_field_exception_creates_without_if_match_when_none_exists(monkeypatch, surface):
    requests = _serve(monkeypatch, existing=False)

    rc = main(_argv(surface, "set-field-exception", "--tier-override", "admin", "--reason", "PII"))

    assert rc == 0
    assert [r["method"] for r in requests] == ["GET", "PUT"]
    put = requests[1]
    assert put["url"] == _url(surface)
    assert put["json"] == {"tier_override": "admin", "reason": "PII"}
    assert IF_MATCH_HEADER not in put["headers"]


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_set_field_exception_replaces_under_the_read_etag(monkeypatch, surface):
    requests = _serve(monkeypatch, existing=True)

    rc = main(
        _argv(
            surface,
            "set-field-exception",
            "--tier-override",
            "member",
            "--reason",
            "PII",
            "--replace",
        )
    )

    assert rc == 0
    assert [r["method"] for r in requests] == ["GET", "PUT"]
    assert requests[1]["headers"][IF_MATCH_HEADER] == '"etag-v1"'
    assert requests[1]["json"] == {"tier_override": "member", "reason": "PII"}


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_set_field_exception_without_replace_leaves_a_stored_one(monkeypatch, capsys, surface):
    """An exception another admin set is never overwritten unseen: without
    --replace, set stops at the read and shows what is stored."""
    requests = _serve(monkeypatch, existing=True)

    rc = main(_argv(surface, "set-field-exception", "--tier-override", "member", "--reason", "PII"))

    assert rc == 1
    assert [r["method"] for r in requests] == ["GET"]
    err = capsys.readouterr().err
    assert _EXCEPTION_BODY["tier_override"] in err
    assert _EXCEPTION_BODY["reason"] in err
    assert "--replace" in err


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_set_field_exception_with_replace_creates_when_none_exists(monkeypatch, surface):
    requests = _serve(monkeypatch, existing=False)

    rc = main(
        _argv(
            surface,
            "set-field-exception",
            "--tier-override",
            "admin",
            "--reason",
            "PII",
            "--replace",
        )
    )

    assert rc == 0
    assert [r["method"] for r in requests] == ["GET", "PUT"]
    assert IF_MATCH_HEADER not in requests[1]["headers"]


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_clear_field_exception_deletes_under_the_read_etag(monkeypatch, capsys, surface):
    """clear prints the exception it removed, read before the delete."""
    requests = _serve(monkeypatch, existing=True)

    assert main(_argv(surface, "clear-field-exception")) == 0

    assert [(r["method"], r["url"]) for r in requests] == [
        ("GET", _url(surface)),
        ("DELETE", _url(surface)),
    ]
    assert requests[1]["headers"][IF_MATCH_HEADER] == '"etag-v1"'
    out = capsys.readouterr().out
    assert _EXCEPTION_BODY["reason"] in out


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
def test_clear_field_exception_with_none_set_exits_1(monkeypatch, surface):
    requests = _serve(monkeypatch, existing=False)

    assert main(_argv(surface, "clear-field-exception")) == 1

    assert [r["method"] for r in requests] == ["GET"]


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
@pytest.mark.parametrize(
    "extra",
    (
        ("--tier-override", "admin"),
        ("--reason", "PII"),
        ("--tier-override", "superuser", "--reason", "PII"),
        ("--tier-override", "admin", "--reason", "   "),
    ),
    ids=("no-reason", "no-tier", "unknown-tier", "blank-reason"),
)
def test_set_field_exception_refuses_a_bad_body_before_any_request(
    monkeypatch, capsys, surface, extra
):
    requests = _serve(monkeypatch, existing=False)

    with pytest.raises(SystemExit) as exc_info:
        main(_argv(surface, "set-field-exception", *extra))

    assert exc_info.value.code == 2
    assert requests == []
    # The refusal is the body's, not argparse failing to know the verb.
    assert "invalid choice: 'set-field-exception'" not in capsys.readouterr().err


@pytest.mark.parametrize("surface", _SURFACES, ids=_IDS)
@pytest.mark.parametrize(
    ("verb", "existing", "extra", "methods"),
    (
        ("get-field-exception", True, (), ["GET"]),
        (
            "set-field-exception",
            False,
            ("--tier-override", "admin", "--reason", "PII"),
            ["GET", "PUT"],
        ),
        ("clear-field-exception", True, (), ["GET", "DELETE"]),
    ),
    ids=("get", "set", "clear"),
)
def test_field_exception_by_study_export_id(monkeypatch, surface, verb, existing, extra, methods):
    """Tests the case where a field-exception subcommand names its study by
    --study-export-id: the id is resolved through the study lookup first, and
    every later request goes to the study it names."""
    requests = _serve(monkeypatch, existing=existing)
    argv = _argv(surface, verb, *extra)
    study_flag_at = argv.index("--study-idx")
    argv[study_flag_at : study_flag_at + 2] = ["--study-export-id", "QS5"]

    rc = main(argv)

    sent = [(r["method"], r["url"]) for r in requests]
    expected_sent = [("POST", _BASE + URL_STUDY_LOOKUP)] + [(m, _url(surface)) for m in methods]
    assert (rc, sent) == (0, expected_sent)
