"""Unit tests for the qiita end-user CLI scaffold + subcommands.

Subcommand-specific helpers (loopback flow, whoami, token I/O) live in
cli._common and are tested directly there or via test_cli_login.py.
This file covers the user-CLI argparse wiring and per-subcommand
dispatch.
"""

import argparse
import base64
import json
import sqlite3
import sys
import types
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import httpx
import pytest
from qiita_common.api_paths import (
    URL_ADMIN_BIOSAMPLE_RETIRED,
    URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    URL_AUTH_TOKEN_REVOKE_ALL,
    URL_AUTH_WHOAMI,
    URL_BIOSAMPLE_BY_IDX,
    URL_BIOSAMPLE_BY_STUDY,
    URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD,
    URL_BIOSAMPLE_GLOBAL_FIELD_LIST,
    URL_BIOSAMPLE_GLOBAL_FIELD_TERM,
    URL_BIOSAMPLE_LIST_BY_STUDY,
    URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD,
    URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
    URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    URL_BIOSAMPLE_STUDY_LINK,
    URL_BIOSAMPLE_STUDY_LIST,
    URL_PREP_PROTOCOL_PREFIX,
    URL_PREP_SAMPLE_GLOBAL_FIELD_LIST,
    URL_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
    URL_PREP_SAMPLE_STUDY_LIST,
    URL_RUN_FOLDER_INSPECT,
    URL_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE,
    URL_SEQUENCED_SAMPLE_BY_IDX,
    URL_SEQUENCED_SAMPLE_FROM_RUN,
    URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL,
    URL_SEQUENCING_RUN_BY_IDX,
    URL_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID,
    URL_SEQUENCING_RUN_PREFIX,
    URL_SEQUENCING_RUN_SEQUENCED_POOL,
    URL_STUDY_BY_IDX,
    URL_STUDY_LOOKUP,
    URL_STUDY_PREFIX,
    URL_USER_ME,
    URL_WORK_TICKET_BY_IDX,
    URL_WORK_TICKET_LIST,
    URL_WORK_TICKET_PREFIX,
    URL_WORK_TICKET_STEP_LOGS,
)
from qiita_common.auth_constants import BEARER_PREFIX, SystemRole
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE,
    EXPORT_ENTITY_ID,
    IDX_KEY,
    LEGACY_IDX_RESERVED_CEILING,
    PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE,
    RUN_PREFLIGHT_MAX_BYTES,
    AllOrNothingFailure,
    BiosampleRef,
    RequestItemProblem,
    StudyRef,
)
from run_preflight.constants import (
    ERR_CATEGORY_MISSING_IDENTIFIER,
    InputSampleIdentifierKind,
    ProjectIdentifierKind,
)
from run_preflight.db import (
    InputSampleIdentifiers,
    PlatformSampleInfo,
    ProjectIdentifiers,
    ProjectIdentity,
    get_project_identities,
)
from run_preflight.file_io import load_db_file

from qiita_control_plane.cli import _common as cli_common
from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.user import main
from qiita_control_plane.cli.user.pool import _read_preflight_rows
from qiita_control_plane.preflight import SampleRefs

from .conftest import _stub_post, fake_reference, fake_reference_handle

_BASE = "https://q.example.test"
_ILLUMINA_CSV = Path(__file__).resolve().parent / "data" / "good_standard_metagv100.csv"


def test_help_exits_cleanly(capsys):
    """`qiita --help` should print help and exit 0. Cheapest smoke test
    that the parser is well-formed and the entry point is reachable."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    assert "qiita" in out
    assert "--base-url" in out


def test_no_subcommand_errors():
    """Without a subcommand argparse rejects the invocation. Locks in the
    required=True wiring on the subparser."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main([])
    # argparse exits 2 on required-arg-missing.
    assert exc_info.value.code == 2


def test_login_dispatches_to_do_login_with_qiita_command_string(monkeypatch):
    """`qiita login` calls `_common.do_login` with the parsed --base-url and
    --token-file, plus cli_command="qiita login" so error messages tell
    the user to re-run the right binary (not `qiita-admin login`)."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    captured: dict = {}

    def fake_do_login(*, base_url: str, token_file: Path, cli_command: str) -> int:
        captured["base_url"] = base_url
        captured["token_file"] = token_file
        captured["cli_command"] = cli_command
        return 0

    monkeypatch.setattr(_common, "do_login", fake_do_login)

    rc = main(
        ["--base-url", "https://qiita.example.test", "login", "--token-file", "/tmp/qiita-user"]
    )
    assert rc == 0
    assert captured["base_url"] == "https://qiita.example.test"
    assert captured["token_file"] == Path("/tmp/qiita-user")
    assert captured["cli_command"] == "qiita login"


def test_whoami_dispatches_with_base_url(monkeypatch):
    """`qiita whoami` calls `_common.whoami` with the parsed --base-url and
    the PAT loaded by run_http_subcommand."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    captured: dict = {}

    def fake_whoami(base_url: str, token: str) -> dict:
        captured["base_url"] = base_url
        captured["token"] = token
        return {"kind": "human", "principal_idx": 7}

    monkeypatch.setattr(_common, "whoami", fake_whoami)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test_user")

    rc = main(["--base-url", "https://qiita.example.test", "whoami"])
    assert rc == 0
    assert captured["base_url"] == "https://qiita.example.test"
    assert captured["token"] == "qk_test_user"


def test_whoami_without_token_errors(monkeypatch, tmp_path, capsys):
    """If QIITA_TOKEN is unset and no token file exists, whoami exits 1 with
    a message naming QIITA_TOKEN. Mirrors the admin behavior."""
    from qiita_control_plane.cli.user import main

    monkeypatch.delenv(QIITA_TOKEN_ENV, raising=False)
    monkeypatch.setattr(
        "qiita_control_plane.cli._common.TOKEN_FILE_DEFAULT",
        tmp_path / "absent",
    )
    rc = main(["whoami"])
    assert rc == 1
    assert QIITA_TOKEN_ENV in capsys.readouterr().err


# ---------------------------------------------------------------------------
# profile set
# ---------------------------------------------------------------------------


def test_profile_set_sends_only_supplied_fields(monkeypatch):
    """`qiita profile set --affiliation X --phone Y` sends a body with only
    those two keys; unset fields stay absent so the server's exclude_unset
    UPDATE never touches a field the user didn't ask about."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["json"] = json
        return _httpx.Response(200, json={"principal_idx": 7}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "profile",
            "set",
            "--affiliation",
            "UCSD",
            "--phone",
            "+1-555-0100",
        ]
    )
    assert rc == 0
    assert captured["method"] == "PATCH"
    assert captured["url"] == f"{_BASE}{URL_USER_ME}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_test"
    assert captured["json"] == {"affiliation": "UCSD", "phone": "+1-555-0100"}


# ---------------------------------------------------------------------------
# token revoke-all
# ---------------------------------------------------------------------------


def test_token_revoke_all_sends_origin(monkeypatch):
    """`qiita token revoke-all --origin browser` POSTs to the self-service route
    with `?origin=browser`."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["params"] = params
        return _httpx.Response(
            200,
            json={"revoked_token_idxs": [3], "already_revoked_count": 0},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(["--base-url", _BASE, "token", "revoke-all", "--origin", "browser"])
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == f"{_BASE}{URL_AUTH_TOKEN_REVOKE_ALL}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_test"
    assert captured["params"] == {"origin": "browser"}


@pytest.mark.parametrize("argv_origin", [[], ["--origin", "pat"], ["--origin", "service"]])
def test_token_revoke_all_requires_a_known_origin(monkeypatch, argv_origin):
    """Without `--origin`, or with a value other than `cli` or `browser` (a user
    holds no `service` token), argparse exits 2 and nothing is sent."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    def fail_request(*args, **kwargs):
        raise AssertionError("no request may be sent")

    monkeypatch.setattr(_common.httpx, "request", fail_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    with pytest.raises(SystemExit) as exc:
        main(["--base-url", _BASE, "token", "revoke-all", *argv_origin])
    assert exc.value.code == 2


def test_ticket_submit_mem_gb_sets_resource_override(monkeypatch):
    """`qiita ticket submit --mem-gb 48` carries resource_override={'mem_gb':48}
    in the POST body (the convenience flag mapping onto the model field)."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["json"] = json
        return _httpx.Response(
            202,
            json={"work_ticket_idx": 1, "state": "pending"},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "submit",
            "--action-id",
            "fastq-to-parquet",
            "--action-version",
            "1.1.0",
            "--prep-sample-idx",
            "5",
            "--mem-gb",
            "48",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["json"]["resource_override"] == {"mem_gb": 48}
    assert captured["json"]["scope_target"] == {"kind": "prep_sample", "prep_sample_idx": 5}


def test_ticket_submit_without_mem_gb_omits_resource_override(monkeypatch):
    """Without --mem-gb the field stays absent (exclude_unset), so the server
    leaves every step on its YAML baseline."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(
            202,
            json={"work_ticket_idx": 1, "state": "pending"},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "submit",
            "--action-id",
            "fastq-to-parquet",
            "--action-version",
            "1.1.0",
            "--prep-sample-idx",
            "5",
        ]
    )
    assert rc == 0
    assert "resource_override" not in captured["json"]
    assert "on_success" not in captured["json"]


def test_ticket_submit_chains_a_follow_on(monkeypatch):
    """The --then-* flags chain any action as the ticket's follow-on, with an
    empty context when --then-context-json is omitted."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(
            202,
            json={"work_ticket_idx": 1, "state": "pending"},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "submit",
            "--action-id",
            "fastq-to-parquet",
            "--action-version",
            "1.1.0",
            "--prep-sample-idx",
            "5",
            "--then-action-id",
            "next-action",
            "--then-action-version",
            "2.0.0",
        ]
    )
    assert rc == 0
    assert captured["json"]["on_success"] == {
        "action_id": "next-action",
        "action_version": "2.0.0",
        "action_context": {},
    }


def test_ticket_run_posts_to_run_endpoint_with_no_body(monkeypatch):
    """`qiita ticket run <idx>` POSTs to /work-ticket/{idx}/run with no body —
    the operator resume/retry path (reset a FAILED ticket and re-dispatch,
    skipping already-completed steps)."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = str(url)
        captured["json"] = json
        return _httpx.Response(
            200,
            json={"work_ticket_idx": 7, "state": "pending"},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(["--base-url", _BASE, "ticket", "run", "7"])
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"].endswith("/work-ticket/7/run")
    assert captured["json"] is None  # no request body


def test_profile_set_boolean_optional_action_distinguishes_unset_false_true(monkeypatch):
    """--receive-processing-emails sets True, --no-receive-processing-emails sets False,
    neither leaves the field absent from the PATCH body."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured_bodies: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured_bodies.append(json)
        return _httpx.Response(200, json={"principal_idx": 7}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    # --receive-processing-emails → True
    main(["profile", "set", "--receive-processing-emails"])
    # --no-receive-processing-emails → False
    main(["profile", "set", "--no-receive-processing-emails"])

    assert captured_bodies == [
        {"receive_processing_emails": True},
        {"receive_processing_emails": False},
    ]


def test_profile_set_web_ui_preference_flags(monkeypatch, capsys):
    """--language / --color-scheme / --density send the UserUpdate field names,
    '' clears one, and --show-cli-commands / --no-show-cli-commands set the
    toggle; the printed answer carries the profile's preference fields."""
    import json as _json

    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured_bodies: list[dict] = []
    answer = {
        "principal_idx": 7,
        "ui_language": "es-MX",
        "ui_color_scheme": "",
        "ui_density": "compact",
        "ui_show_cli_commands": True,
    }

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured_bodies.append(json)
        return _httpx.Response(200, json=answer, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "profile",
            "set",
            "--language",
            "es-MX",
            "--color-scheme",
            "",
            "--density",
            "compact",
            "--show-cli-commands",
        ]
    )
    assert rc == 0
    assert _json.loads(capsys.readouterr().out) == answer
    main(["profile", "set", "--no-show-cli-commands"])
    assert captured_bodies == [
        {
            "ui_language": "es-MX",
            "ui_color_scheme": "",
            "ui_density": "compact",
            "ui_show_cli_commands": True,
        },
        {"ui_show_cli_commands": False},
    ]


@pytest.mark.parametrize(
    ("flag", "value"),
    [("--language", "fr-FR"), ("--color-scheme", "sepia"), ("--density", "roomy")],
)
def test_profile_set_rejects_unknown_preference_value(flag, value, capsys):
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["profile", "set", flag, value])
    assert exc_info.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_profile_set_requires_at_least_one_flag(capsys):
    """`qiita profile set` with no flags should error rather than POST an
    empty body. Argparse exits 2 on parser.error()."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["profile", "set"])
    assert exc_info.value.code == 2
    assert "at least one of" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# study create
# ---------------------------------------------------------------------------


def test_study_create_minimal_sends_only_title(monkeypatch):
    """`qiita study create --title X` posts a body with only `title`.
    Optional fields stay absent so the server's column defaults apply
    rather than caller-supplied nulls overriding them."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["json"] = json
        return _httpx.Response(201, json={"study_idx": 42}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(["--base-url", _BASE, "study", "create", "--title", "Smoke Study"])
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == f"{_BASE}{URL_STUDY_PREFIX}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_test"
    assert captured["json"] == {"title": "Smoke Study"}


def test_study_create_passes_through_optional_fields(monkeypatch):
    """Every supplied optional flag lands in the POST body verbatim;
    snake_case translations for hyphenated CLI flags happen on the
    client side so the server contract stays clean."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(201, json={"study_idx": 42}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "study",
            "create",
            "--title",
            "T",
            "--alias",
            "T-2026",
            "--description",
            "smoke desc",
            "--abstract",
            "abs",
            "--funding",
            "NIH",
            "--ena-study-accession",
            "PRJEB99999",
            "--bioproject-accession",
            "PRJNA12345",
            "--notes",
            "note",
            "--principal-investigator-idx",
            "5",
            "--default-tier",
            "member",
        ]
    )
    assert rc == 0
    assert captured["json"] == {
        "title": "T",
        "alias": "T-2026",
        "description": "smoke desc",
        "abstract": "abs",
        "funding": "NIH",
        "ena_study_accession": "PRJEB99999",
        "bioproject_accession": "PRJNA12345",
        "notes": "note",
        "principal_investigator_idx": 5,
        "default_tier": "member",
    }


def test_study_create_requires_title(capsys):
    """--title is the only required flag; missing it should produce an
    argparse error (exit 2)."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create"])
    assert exc_info.value.code == 2
    assert "--title" in capsys.readouterr().err


def test_study_create_rejects_invalid_default_tier(capsys):
    """argparse choices= should reject a typo in --default-tier."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", "T", "--default-tier", "owner"])
    assert exc_info.value.code == 2
    assert "default-tier" in capsys.readouterr().err


def test_study_create_pydantic_validation_error_exits_2(capsys):
    """A --title longer than StudyCreate's max_length=500 trips Pydantic
    client-side; we surface a flat error line via parser.error and exit
    2, not a traceback."""
    from qiita_control_plane.cli.user import main

    long_title = "x" * 501
    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", long_title])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "invalid StudyCreate" in err
    assert "title" in err


def test_study_create_passes_study_idx(monkeypatch):
    """--study-idx lands in the body as study_idx; who may use it is the
    server's call."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(201, json={"study_idx": 10317}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(["study", "create", "--title", "T", "--study-idx", "10317"])
    assert rc == 0
    assert captured["json"] == {"title": "T", "study_idx": 10317}


def test_study_create_rejects_study_idx_outside_reserved_band(capsys):
    """A --study-idx at or above the reserved ceiling fails StudyCreate
    client-side, before any request."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", "T", "--study-idx", str(LEGACY_IDX_RESERVED_CEILING)])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "invalid StudyCreate" in err
    assert "study_idx" in err


def test_study_create_owner_email_resolves_owner_idx_before_post(monkeypatch):
    """--owner-email is looked up through the admin principal lookup, and the
    principal_idx it returns goes out as owner_idx on the create."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    calls: list = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        calls.append((method, url, json))
        if url.endswith(URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL):
            found = {
                "principal_idx": 77,
                "system_role": SystemRole.USER,
                "disabled": False,
                "retired": False,
            }
            return _httpx.Response(200, json=found, request=_httpx.Request(method, url))
        return _httpx.Response(201, json={}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "study",
            "create",
            "--title",
            "T",
            "--owner-email",
            "owner@example.org",
        ]
    )
    assert rc == 0
    assert calls == [
        (
            "POST",
            f"{_BASE}{URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL}",
            {"email": "owner@example.org"},
        ),
        ("POST", f"{_BASE}{URL_STUDY_PREFIX}", {"title": "T", "owner_idx": 77}),
    ]


def test_study_create_rejects_malformed_owner_email(capsys):
    """A --owner-email that is not an address exits 2 before any request."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", "T", "--owner-email", "not-an-address"])
    assert exc_info.value.code == 2
    assert "not an email address" in capsys.readouterr().err


def test_study_create_passes_extra_metadata(monkeypatch):
    """--extra-metadata is parsed from JSON into a dict and lands in the
    POST body verbatim under the snake_case key."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(201, json={"study_idx": 42}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "study",
            "create",
            "--title",
            "T",
            "--extra-metadata",
            '{"site":"ucsd","vamps_id":"VAMPS-1"}',
        ]
    )
    assert rc == 0
    assert captured["json"] == {
        "title": "T",
        "extra_metadata": {"site": "ucsd", "vamps_id": "VAMPS-1"},
    }


def test_study_create_rejects_malformed_extra_metadata(capsys):
    """Non-JSON --extra-metadata exits 2 via parser.error rather than a
    JSONDecodeError traceback."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", "T", "--extra-metadata", "{not-json"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--extra-metadata" in err
    assert "not valid JSON" in err


def test_study_create_rejects_non_object_extra_metadata(capsys):
    """--extra-metadata must be a JSON object (matches the JSONB-on-server
    convention). A bare array or scalar should fail fast."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["study", "create", "--title", "T", "--extra-metadata", "[1, 2, 3]"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--extra-metadata" in err
    assert "JSON object" in err


def test_profile_set_pydantic_validation_error_exits_2(capsys):
    """A malformed --orcid trips Pydantic client-side via UserUpdate's
    pattern constraint; surfaced as a flat parser.error."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["profile", "set", "--orcid", "not-an-orcid"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "invalid UserUpdate" in err
    assert "orcid" in err


def _run(monkeypatch, argv, *, response_json, status=200) -> dict:
    """Drive `qiita <argv>` against a stubbed transport; return the captured
    request. Asserts a clean exit so a wiring break surfaces here."""
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=response_json, status=status)
    assert main(["--base-url", _BASE, *argv]) == 0
    return captured


# Canned response_json bodies for the resource creates. Hoisted out of the
# individual tests so a schema-rename only touches one site.
_BIOSAMPLE_CREATE_RESPONSE = {
    "biosample_idx": 99,
    "owner_id_biosample_study_field_idx": 5,
    "owner_id_biosample_study_field_created": True,
}
_SEQUENCED_SAMPLE_CREATE_RESPONSE = {
    "prep_sample_idx": 100,
    "sequenced_sample_idx": 200,
}


# ---------------------------------------------------------------------------
# biosample create
# ---------------------------------------------------------------------------


def test_biosample_create_defaults_owner_idx_to_caller(monkeypatch):
    """When --owner-idx is omitted, the handler resolves the caller's
    principal_idx via whoami and uses that as owner_idx on the POST body."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_CREATE_RESPONSE, whoami_idx=42)

    rc = main(
        [
            "--base-url",
            _BASE,
            "biosample",
            "create",
            "--study-idx",
            "7",
            "--owner-biosample-id-field-name",
            "owner_sample_id",
            "--owner-biosample-id-value",
            "SMK-001",
        ]
    )
    assert rc == 0
    # whoami first (to resolve owner), then the actual POST.
    assert [r["method"] for r in captured["requests"]] == ["GET", "POST"]
    whoami_req, post_req = captured["requests"]
    assert whoami_req["url"].endswith(URL_AUTH_WHOAMI)
    assert post_req["url"] == (f"{_BASE}{URL_BIOSAMPLE_BY_STUDY.format(study_idx=7)}")
    # Unset --metadata stays absent on the wire (default=None → not None
    # filter drops it); server's default_factory=dict fills the model.
    assert post_req["json"] == {
        "owner_idx": 42,
        "owner_biosample_id_field_name": "owner_sample_id",
        "owner_biosample_id_value": "SMK-001",
    }


def test_biosample_create_global_internal_names_sent_only_when_passed(monkeypatch):
    """--global-internal-names is three-state: passing it puts
    global_internal_names=true on the POST body, and omitting it leaves the
    field off the wire (the server model default fills in False)."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_CREATE_RESPONSE)

    rc = main(
        [
            "biosample",
            "create",
            "--study-idx",
            "7",
            "--owner-idx",
            "11",
            "--owner-biosample-id-field-name",
            "owner_sample_id",
            "--owner-biosample-id-value",
            "SMK-001",
            "--global-internal-names",
        ]
    )
    assert rc == 0
    post_req = next(r for r in captured["requests"] if r["method"] == "POST")
    assert post_req["json"] == {
        "owner_idx": 11,
        "owner_biosample_id_field_name": "owner_sample_id",
        "owner_biosample_id_value": "SMK-001",
        "global_internal_names": True,
    }


def test_biosample_create_explicit_owner_idx_skips_whoami(monkeypatch):
    """When --owner-idx is supplied, no whoami round-trip — the caller
    is acting on someone else's behalf (lab-tech-on-behalf path)."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_CREATE_RESPONSE)

    rc = main(
        [
            "biosample",
            "create",
            "--study-idx",
            "7",
            "--owner-idx",
            "11",
            "--owner-biosample-id-field-name",
            "owner_sample_id",
            "--owner-biosample-id-value",
            "SMK-002",
        ]
    )
    assert rc == 0
    assert [r["method"] for r in captured["requests"]] == ["POST"]
    assert captured["requests"][0]["json"]["owner_idx"] == 11


def test_biosample_create_metadata_pairs_become_dict(monkeypatch):
    """Repeated --metadata KEY=VALUE collects into a dict on the wire,
    keyed verbatim on the user-supplied display_name strings."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_CREATE_RESPONSE, whoami_idx=42)

    rc = main(
        [
            "biosample",
            "create",
            "--study-idx",
            "7",
            "--owner-biosample-id-field-name",
            "owner_sample_id",
            "--owner-biosample-id-value",
            "SMK-001",
            "--metadata",
            "host_subject_id=mouse-1",
            "--metadata",
            "collection_date=2026-05-19",
        ]
    )
    assert rc == 0
    assert captured["requests"][-1]["json"]["metadata"] == {
        "host_subject_id": "mouse-1",
        "collection_date": "2026-05-19",
    }


def test_biosample_create_passes_through_optional_fields(monkeypatch):
    """Tests the case where every CLI-exposed optional field
    (metadata_checklist_name, biosample_accession, ena_sample_accession,
    matrix_tube_id) flows into the POST body when supplied."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_CREATE_RESPONSE, whoami_idx=42)

    rc = main(
        [
            "biosample",
            "create",
            "--study-idx",
            "7",
            "--owner-biosample-id-field-name",
            "owner_sample_id",
            "--owner-biosample-id-value",
            "SMK-001",
            "--metadata-checklist-name",
            "ERC000015",
            "--biosample-accession",
            "SAMN12345678",
            "--ena-sample-accession",
            "ERS1234567",
            "--matrix-tube-id",
            "0123456789",
        ]
    )
    assert rc == 0
    body = captured["requests"][-1]["json"]
    assert body["metadata_checklist_name"] == "ERC000015"
    assert body["biosample_accession"] == "SAMN12345678"
    assert body["ena_sample_accession"] == "ERS1234567"
    assert body["matrix_tube_id"] == "0123456789"


@pytest.mark.parametrize(
    ("given", "expected_error"),
    [
        pytest.param(
            [],
            "the following arguments are required:"
            " --owner-biosample-id-field-name, --owner-biosample-id-value",
            id="no-flags",
        ),
        pytest.param(
            ["--owner-biosample-id-field-name", "sid", "--owner-biosample-id-value", "S1"],
            "one of the arguments --study-export-id --study-idx is required",
            id="no-study-flag",
        ),
    ],
)
def test_biosample_create_missing_flag_exits_2(capsys, given, expected_error):
    """Tests the case where `biosample create` lacks a flag it requires:
    argparse exits 2 and its error line names what is missing."""
    with pytest.raises(SystemExit) as exc_info:
        main(["biosample", "create", *given])
    error_line = capsys.readouterr().err.splitlines()[-1]
    expected_line = f"qiita biosample create: error: {expected_error}"
    assert (exc_info.value.code, error_line) == (2, expected_line)


def test_biosample_create_rejects_malformed_metadata(capsys):
    """A --metadata entry without '=' is a typo, not a key with empty
    value; reject loudly via parser.error (exit 2)."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "biosample",
                "create",
                "--study-idx",
                "7",
                "--owner-biosample-id-field-name",
                "owner_sample_id",
                "--owner-biosample-id-value",
                "SMK-001",
                "--metadata",
                "no_equals_sign",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--metadata" in err
    assert "missing '='" in err


def test_biosample_create_rejects_duplicate_metadata_key(capsys):
    """Duplicate --metadata KEY entries are almost always a typo; reject
    rather than silently last-wins."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "biosample",
                "create",
                "--study-idx",
                "7",
                "--owner-biosample-id-field-name",
                "owner_sample_id",
                "--owner-biosample-id-value",
                "SMK-001",
                "--metadata",
                "k=v1",
                "--metadata",
                "k=v2",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--metadata" in err
    assert "repeated" in err


# ---------------------------------------------------------------------------
# biosample link
# ---------------------------------------------------------------------------


def test_biosample_link_posts_without_body(monkeypatch, capsys):
    """Tests the case where `biosample link` names a study and a biosample: one
    body-less POST to that pair's link route, and the response printed as JSON."""
    link_response = {
        "biosample_idx": 9,
        "study_idx": 7,
        "created_by_idx": 42,
        "created_at": "2026-11-10T12:00:00Z",
    }
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=link_response)

    rc = main(
        [
            "--base-url",
            _BASE,
            "biosample",
            "link",
            "--study-idx",
            "7",
            "--biosample-idx",
            "9",
        ]
    )

    sent = [(r["method"], r["url"], r["json"], r["params"]) for r in captured["requests"]]
    expected_url = f"{_BASE}{URL_BIOSAMPLE_STUDY_LINK.format(study_idx=7, biosample_idx=9)}"
    assert (rc, sent) == (0, [("POST", expected_url, None, None)])
    printed = capsys.readouterr()
    assert (json.loads(printed.out), printed.err) == (link_response, "")


def test_biosample_link_already_linked(monkeypatch, capsys):
    """Tests the case where the pair is already linked and the route answers 200:
    the existing link is printed as JSON, and a note on stderr says that it
    already existed."""
    link_response = {
        "biosample_idx": 9,
        "study_idx": 7,
        "created_by_idx": 42,
        "created_at": "2026-11-01T12:00:00Z",
    }
    _stub_post(monkeypatch, {}, response_json=link_response, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "biosample",
            "link",
            "--study-idx",
            "7",
            "--biosample-idx",
            "9",
        ]
    )

    printed = capsys.readouterr()
    expected_err = "biosample 9 was already linked to the study\n"
    assert (rc, json.loads(printed.out), printed.err) == (0, link_response, expected_err)


def test_biosample_link_by_study_export_id(monkeypatch, capsys):
    """Tests the case where `biosample link` names its study by --study-export-id:
    the id is resolved through the study lookup, and the link is posted to that
    study."""
    link_response = {
        "biosample_idx": 9,
        "study_idx": 7,
        "created_by_idx": 42,
        "created_at": "2026-11-10T12:00:00Z",
    }
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json=link_response,
        responses_by_url={URL_STUDY_LOOKUP: {"resolved": {"QS7": 7}, "missing": []}},
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "biosample",
            "link",
            "--study-export-id",
            "QS7",
            "--biosample-idx",
            "9",
        ]
    )

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    link_url = URL_BIOSAMPLE_STUDY_LINK.format(study_idx=7, biosample_idx=9)
    expected_sent = [
        (
            "POST",
            f"{_BASE}{URL_STUDY_LOOKUP}",
            {"key": EXPORT_ENTITY_ID, "values": ["QS7"], "return_key": IDX_KEY},
        ),
        ("POST", f"{_BASE}{link_url}", None),
    ]
    assert (rc, sent, json.loads(capsys.readouterr().out)) == (0, expected_sent, link_response)


# ---------------------------------------------------------------------------
# biosample retire
# ---------------------------------------------------------------------------

_RETIRE_ARGV = ["--base-url", _BASE, "biosample", "retire", "--biosample-idx", "9"]
_RETIRE_URL = f"{_BASE}{URL_ADMIN_BIOSAMPLE_RETIRED.format(biosample_idx=9)}"


def test_biosample_retire_patches_reason_and_confirms(monkeypatch, capsys):
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={}, status=204)

    rc = main([*_RETIRE_ARGV, "--reason", "duplicate blank"])

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    body = {"retired": True, "reason": "duplicate blank"}
    assert (rc, sent) == (0, [("PATCH", _RETIRE_URL, body)])
    assert json.loads(capsys.readouterr().out) == {"biosample_idx": 9, "retired": True}


def test_biosample_unretire_patches_retired_false(monkeypatch, capsys):
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={}, status=204)

    rc = main(["--base-url", _BASE, "biosample", "un-retire", "--biosample-idx", "9"])

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    assert (rc, sent) == (0, [("PATCH", _RETIRE_URL, {"retired": False, "reason": None})])
    assert json.loads(capsys.readouterr().out) == {"biosample_idx": 9, "retired": False}


def test_biosample_retire_prints_refusal(monkeypatch, capsys):
    detail = "biosample 9 cannot be retired: it has a prep_sample"
    _stub_post(monkeypatch, {}, response_json={"detail": detail}, status=409)

    rc = main([*_RETIRE_ARGV, "--reason", "duplicate blank"])

    printed = capsys.readouterr()
    assert (rc, printed.out) == (1, "")
    assert detail in printed.err


# ---------------------------------------------------------------------------
# study delete
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("flags", "params"), [([], None), (["--force"], {"force": "true"})])
def test_study_delete_sends_delete_with_force_param(monkeypatch, capsys, flags, params):
    answer = {"study_idx": 7, "export_entity_id": "QS9"}
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=answer, status=200)

    rc = main(["--base-url", _BASE, "study", "delete", "--study-idx", "7", *flags])

    sent = [(r["method"], r["url"], r["params"]) for r in captured["requests"]]
    url = f"{_BASE}{URL_STUDY_BY_IDX.format(study_idx=7)}"
    assert (rc, sent) == (0, [("DELETE", url, params)])
    assert json.loads(capsys.readouterr().out) == answer


def test_study_delete_by_export_id_resolves_it_first(monkeypatch):
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={},
        status=200,
        responses_by_url={URL_STUDY_LOOKUP: {"resolved": {"QS9": 7}, "missing": []}},
    )

    rc = main(["--base-url", _BASE, "study", "delete", "--study-export-id", "QS9"])

    sent = [(r["method"], r["url"]) for r in captured["requests"]]
    url = f"{_BASE}{URL_STUDY_BY_IDX.format(study_idx=7)}"
    assert (rc, sent) == (0, [("POST", f"{_BASE}{URL_STUDY_LOOKUP}"), ("DELETE", url)])


def test_study_delete_prints_refusal(monkeypatch, capsys):
    detail = "Study 7 cannot be deleted: it has a recorded submission attempt"
    _stub_post(monkeypatch, {}, response_json={"detail": detail}, status=409)

    rc = main(["--base-url", _BASE, "study", "delete", "--study-idx", "7", "--force"])

    printed = capsys.readouterr()
    assert (rc, printed.out) == (1, "")
    assert detail in printed.err


# ---------------------------------------------------------------------------
# sequencing-run create
# ---------------------------------------------------------------------------


def test_sequencing_run_create_minimal(monkeypatch):
    """Only --instrument-run-id + --platform should be necessary; optional
    columns stay absent so the server's defaults apply."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequencing_run_idx": 4})

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequencing-run",
            "create",
            "--instrument-run-id",
            "240301_MN12345_0001_AAATEST",
            "--platform",
            "illumina",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == f"{_BASE}{URL_SEQUENCING_RUN_PREFIX}"
    assert captured["json"] == {
        "instrument_run_id": "240301_MN12345_0001_AAATEST",
        "platform": "illumina",
    }


def test_sequencing_run_create_passes_through_optional_fields(monkeypatch):
    """All optional flags surface verbatim in the body. --extra-metadata
    is parsed from JSON into a dict before send."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequencing_run_idx": 4})

    rc = main(
        [
            "sequencing-run",
            "create",
            "--instrument-run-id",
            "240301_MN12345_0001_AAATEST",
            "--platform",
            "oxford_nanopore",
            "--instrument-model",
            "MinION Mk1C",
            "--instrument-serial",
            "MN12345",
            "--run-performed-at",
            "2026-05-19T15:30:00Z",
            "--extra-metadata",
            '{"chemistry":"R10.4.1"}',
        ]
    )
    assert rc == 0
    assert captured["json"] == {
        "instrument_run_id": "240301_MN12345_0001_AAATEST",
        "platform": "oxford_nanopore",
        "instrument_model": "MinION Mk1C",
        "instrument_serial": "MN12345",
        # Pydantic normalizes the trailing Z to +00:00 on AwareDatetime round-trip
        "run_performed_at": "2026-05-19T15:30:00Z",
        "extra_metadata": {"chemistry": "R10.4.1"},
    }


def test_sequencing_run_create_requires_instrument_run_id_and_platform(capsys):
    """Argparse should refuse the call without the two required flags."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequencing-run", "create"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--instrument-run-id" in err


def test_sequencing_run_create_rejects_unknown_platform(capsys):
    """choices= guards a typo in --platform before any HTTP round-trip."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequencing-run",
                "create",
                "--instrument-run-id",
                "X",
                "--platform",
                "iontorrent",  # missing underscore
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--platform" in err


def test_sequencing_run_create_rejects_malformed_extra_metadata(capsys):
    """Non-JSON --extra-metadata exits 2 via parser.error rather than a
    JSONDecodeError traceback."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequencing-run",
                "create",
                "--instrument-run-id",
                "X",
                "--platform",
                "illumina",
                "--extra-metadata",
                "{not-json",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--extra-metadata" in err
    assert "not valid JSON" in err


# ---------------------------------------------------------------------------
# sequencing-run get
# ---------------------------------------------------------------------------


_SEQUENCING_RUN_RESPONSE = {
    "sequencing_run_idx": 4,
    "instrument_run_id": "240301_MN12345_0001_AAATEST",
    "platform": "illumina",
    "instrument_model": "Illumina NovaSeq 6000",
    "instrument_serial": None,
    "run_performed_at": None,
    "extra_metadata": None,
    "created_by_idx": 7,
    "created_at": "2026-05-20T00:00:00+00:00",
    "retired": False,
    "retired_by_idx": None,
    "retired_at": None,
    "retire_reason": None,
}


def test_sequencing_run_get_issues_get_against_the_idx(monkeypatch):
    """`sequencing-run get --sequencing-run-idx N` GETs the by-idx path and
    issues no body."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_SEQUENCING_RUN_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequencing-run",
            "get",
            "--sequencing-run-idx",
            "4",
        ]
    )
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == (f"{_BASE}{URL_SEQUENCING_RUN_BY_IDX.format(sequencing_run_idx=4)}")
    assert captured["json"] is None


def test_sequencing_run_get_requires_idx(capsys):
    """Omitting --sequencing-run-idx exits 2 via argparse."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequencing-run", "get"])
    assert exc_info.value.code == 2
    assert "--sequencing-run-idx" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# sequencing-run lookup
# ---------------------------------------------------------------------------


def test_sequencing_run_lookup_posts_instrument_run_ids(monkeypatch):
    """`sequencing-run lookup --instrument-run-id A --instrument-run-id B`
    POSTs the lookup path with both ids in the body list."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"resolved": {"A": 1, "B": 2}, "missing": []},
        status=200,
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequencing-run",
            "lookup",
            "--instrument-run-id",
            "A",
            "--instrument-run-id",
            "B",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == (f"{_BASE}{URL_SEQUENCING_RUN_LOOKUP_BY_INSTRUMENT_RUN_ID}")
    assert captured["json"] == {"instrument_run_ids": ["A", "B"]}


def test_sequencing_run_lookup_requires_at_least_one_id(capsys):
    """Omitting --instrument-run-id exits 2 via argparse (required=True)."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequencing-run", "lookup"])
    assert exc_info.value.code == 2
    assert "--instrument-run-id" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# <entity> list-studies
# ---------------------------------------------------------------------------

# (subcommand group, idx flag, URL template, URL placeholder) per entity whose
# single-sample study roster the CLI reads.
_LIST_STUDIES_CLI_SURFACES = [
    pytest.param(
        "biosample", "--biosample-idx", URL_BIOSAMPLE_STUDY_LIST, "biosample_idx", id="biosample"
    ),
    pytest.param(
        "prep-sample",
        "--prep-sample-idx",
        URL_PREP_SAMPLE_STUDY_LIST,
        "prep_sample_idx",
        id="prep_sample",
    ),
]


@pytest.mark.parametrize(
    ("group", "idx_flag", "url_template", "idx_param"), _LIST_STUDIES_CLI_SURFACES
)
def test_list_studies_issues_get_against_the_idx(
    monkeypatch, group, idx_flag, url_template, idx_param
):
    """Tests the case where `<entity> list-studies` names a sample: one GET of
    that sample's study-list path, with no body."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={
            "studies": [],
            "count": 0,
            "truncated": False,
            "caller_system_role": SystemRole.WET_LAB_ADMIN,
        },
        status=200,
    )

    rc = main(["--base-url", _BASE, group, "list-studies", idx_flag, "9"])

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    expected_url = f"{_BASE}{url_template.format(**{idx_param: 9})}"
    assert (rc, sent) == (0, [("GET", expected_url, None)])


@pytest.mark.parametrize(
    ("group", "idx_flag", "url_template", "idx_param"), _LIST_STUDIES_CLI_SURFACES
)
def test_list_studies_requires_idx(capsys, group, idx_flag, url_template, idx_param):
    """Tests the case where `<entity> list-studies` omits the idx flag: argparse
    exits 2 and names the flag."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main([group, "list-studies"])
    assert exc_info.value.code == 2
    assert idx_flag in capsys.readouterr().err


# ---------------------------------------------------------------------------
# sequenced-sample list
# ---------------------------------------------------------------------------


def test_sequenced_sample_list_issues_get_against_the_run(monkeypatch):
    """`sequenced-sample list --sequencing-run-idx N` GETs the run-scoped
    full-list path and issues no body; it prints the envelope verbatim."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={
            "samples": [],
            "count": 0,
            "truncated": False,
            "caller_system_role": SystemRole.WET_LAB_ADMIN,
        },
        status=200,
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequenced-sample",
            "list",
            "--sequencing-run-idx",
            "7",
        ]
    )
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == (
        f"{_BASE}{URL_SEQUENCED_SAMPLE_LIST_BY_RUN_FULL.format(sequencing_run_idx=7)}"
    )
    assert captured["json"] is None


def test_sequenced_sample_list_requires_run_idx(capsys):
    """Omitting --sequencing-run-idx exits 2 via argparse."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequenced-sample", "list"])
    assert exc_info.value.code == 2
    assert "--sequencing-run-idx" in capsys.readouterr().err


def test_sequencing_run_create_rejects_non_object_extra_metadata(capsys):
    """--extra-metadata must be a JSON object (matches the JSONB-on-server
    convention). A bare array or scalar should fail fast."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequencing-run",
                "create",
                "--instrument-run-id",
                "X",
                "--platform",
                "illumina",
                "--extra-metadata",
                "[1, 2, 3]",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--extra-metadata" in err
    assert "JSON object" in err


# ---------------------------------------------------------------------------
# sequenced-pool create
# ---------------------------------------------------------------------------


def test_sequenced_pool_create_minimal_no_preflight(monkeypatch):
    """No --run-preflight-blob / --run-preflight-filename means a pool
    with no preflight; the pair is optional."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequenced_pool_idx": 9})

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequenced-pool",
            "create",
            "--run-idx",
            "4",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == (
        f"{_BASE}{URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=4)}"
    )
    # extra_metadata=None gets stripped by exclude_unset; nothing else to send.
    assert captured["json"] == {}


def test_sequenced_pool_create_sends_the_explicit_pool_idx_without_preflight(monkeypatch):
    """--sequenced-pool-idx rides on the body with no pre-flight, beside
    --extra-metadata: the shape an already-demultiplexed legacy prep is created with."""
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequenced_pool_idx": 1331})
    rc = main(
        [
            "sequenced-pool",
            "create",
            "--run-idx",
            "4",
            "--sequenced-pool-idx",
            "1331",
            "--extra-metadata",
            '{"classic_prep_id": 1331}',
        ]
    )
    assert rc == 0
    assert captured["json"] == {
        "sequenced_pool_idx": 1331,
        "extra_metadata": {"classic_prep_id": 1331},
    }


def test_sequenced_pool_create_refuses_a_pool_idx_outside_the_band(monkeypatch, capsys):
    """An out-of-band --sequenced-pool-idx is a usage error before any request."""
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequenced_pool_idx": 9})
    with pytest.raises(SystemExit) as exc:
        main(["sequenced-pool", "create", "--run-idx", "4", "--sequenced-pool-idx", "0"])
    assert exc.value.code == 2
    assert "sequenced_pool_idx" in capsys.readouterr().err
    assert "json" not in captured


def test_sequenced_pool_create_with_preflight_blob_and_explicit_filename(monkeypatch, tmp_path):
    """--run-preflight-blob reads bytes from the file, --run-preflight-filename
    overrides the auto-default."""
    import base64

    from qiita_control_plane.cli.user import main

    blob_path = tmp_path / "RunPreflight.db"
    blob_bytes = b"fake-sqlite-preflight-content"
    blob_path.write_bytes(blob_bytes)

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequenced_pool_idx": 9})

    rc = main(
        [
            "sequenced-pool",
            "create",
            "--run-idx",
            "4",
            "--run-preflight-blob",
            str(blob_path),
            "--run-preflight-filename",
            "uploaded.db",
        ]
    )
    assert rc == 0
    body = captured["json"]
    assert body["run_preflight_filename"] == "uploaded.db"
    # On the wire, Pydantic re-encodes the bytes as base64.
    assert body["run_preflight_blob"] == base64.b64encode(blob_bytes).decode("ascii")


def test_sequenced_pool_create_defaults_filename_from_blob_path(monkeypatch, tmp_path):
    """When --run-preflight-filename is omitted, the handler defaults it to
    the basename of --run-preflight-blob so a half-populated pair never
    reaches the wire."""
    from qiita_control_plane.cli.user import main

    blob_path = tmp_path / "RunPreflight.db"
    blob_path.write_bytes(b"x")

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"sequenced_pool_idx": 9})

    rc = main(
        [
            "sequenced-pool",
            "create",
            "--run-idx",
            "4",
            "--run-preflight-blob",
            str(blob_path),
        ]
    )
    assert rc == 0
    assert captured["json"]["run_preflight_filename"] == "RunPreflight.db"


def test_sequenced_pool_create_refuses_filename_without_blob(capsys):
    """A half-populated pair would be a 422 server-side; refuse before HTTP."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequenced-pool",
                "create",
                "--run-idx",
                "4",
                "--run-preflight-filename",
                "stranded.db",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--run-preflight-filename" in err
    assert "--run-preflight-blob" in err


def test_sequenced_pool_create_refuses_missing_blob_file(capsys, tmp_path):
    """A --run-preflight-blob path that doesn't exist fails before HTTP."""
    from qiita_control_plane.cli.user import main

    missing = tmp_path / "not-there.db"
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequenced-pool",
                "create",
                "--run-idx",
                "4",
                "--run-preflight-blob",
                str(missing),
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert f"--run-preflight-blob {missing} does not exist" in err


def test_sequenced_pool_create_refuses_empty_blob_file(capsys, tmp_path):
    """An empty file would trip the model's min_length=1; surface as a
    clean argparse error."""
    from qiita_control_plane.cli.user import main

    blob_path = tmp_path / "empty.db"
    blob_path.write_bytes(b"")

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequenced-pool",
                "create",
                "--run-idx",
                "4",
                "--run-preflight-blob",
                str(blob_path),
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "is empty" in err


def test_sequenced_pool_create_sends_blob_at_preflight_limit(tmp_path, monkeypatch):
    """Tests the case where --run-preflight-blob is exactly RUN_PREFLIGHT_MAX_BYTES:
    the command sends it whole."""
    blob_path = tmp_path / "at-limit.db"
    blob_path.write_bytes(b"x" * RUN_PREFLIGHT_MAX_BYTES)
    requests = _fake_cli_request(monkeypatch, httpx.Response(201, json={"sequenced_pool_idx": 9}))

    rc = main(
        ["sequenced-pool", "create", "--run-idx", "4", "--run-preflight-blob", str(blob_path)]
    )

    sent = base64.b64decode(requests[0]["json"]["run_preflight_blob"])
    path = URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=4)
    actual = (rc, len(requests), requests[0]["url"].endswith(path), len(sent))
    assert actual == (0, 1, True, RUN_PREFLIGHT_MAX_BYTES)


def test_sequenced_pool_create_refuses_blob_over_preflight_limit(capsys, tmp_path, monkeypatch):
    """Tests the case where --run-preflight-blob is one byte over
    RUN_PREFLIGHT_MAX_BYTES: the command names the file's size and the limit,
    exits 2, and sends nothing."""
    from qiita_control_plane.cli.user import main

    blob_path = tmp_path / "big.db"
    blob_path.write_bytes(b"x" * (RUN_PREFLIGHT_MAX_BYTES + 1))
    requests = _fake_cli_request(monkeypatch, httpx.Response(201, json={}))

    with pytest.raises(SystemExit) as exc_info:
        main(["sequenced-pool", "create", "--run-idx", "4", "--run-preflight-blob", str(blob_path)])

    err = capsys.readouterr().err
    expected_tail = (
        f"--run-preflight-blob {blob_path}: {RUN_PREFLIGHT_MAX_BYTES + 1:,} bytes, over the"
        f" server's limit of {RUN_PREFLIGHT_MAX_BYTES:,} bytes for a preflight\n"
    )
    assert (exc_info.value.code, err.endswith(expected_tail), requests) == (2, True, [])


def test_sequenced_pool_create_reports_proxy_413(capsys, tmp_path, monkeypatch):
    """Tests the case where the sequenced-pool POST answers 413 with the proxy's
    page: the command says the request is larger than the server accepts and
    exits 1."""
    from qiita_control_plane.cli.user import main

    blob_path = tmp_path / "RunPreflight.db"
    blob_path.write_bytes(b"x")
    _fake_cli_request(
        monkeypatch, httpx.Response(413, text="<html>413 Request Entity Too Large</html>")
    )

    with pytest.raises(SystemExit) as exc_info:
        main(["sequenced-pool", "create", "--run-idx", "4", "--run-preflight-blob", str(blob_path)])

    expected = (
        1,
        "error: the request (the preflight and --extra-metadata) is larger than the server"
        " accepts (HTTP 413)\n",
    )
    assert (exc_info.value.code, capsys.readouterr().err) == expected


def test_sequenced_pool_create_requires_run_idx(capsys):
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequenced-pool", "create"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--run-idx" in err


# ---------------------------------------------------------------------------
# sequenced-sample create
# ---------------------------------------------------------------------------


def test_sequenced_sample_create_minimal_with_caller_owner(monkeypatch):
    """Owner defaults to the caller via whoami; primary-only (no secondary
    studies, no metadata, no checklist) sends the smallest valid body."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE, whoami_idx=42
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "sequenced-sample",
            "create",
            "--run-idx",
            "4",
            "--pool-idx",
            "9",
            "--biosample-idx",
            "55",
            "--prep-protocol-idx",
            "3",
            "--pool-item-id",
            "WELL-A1",
            "--primary-study-idx",
            "7",
        ]
    )
    assert rc == 0
    assert [r["method"] for r in captured["requests"]] == ["GET", "POST"]
    post = captured["requests"][1]
    assert post["url"] == (
        f"{_BASE}{URL_SEQUENCED_SAMPLE_FROM_RUN.format(sequencing_run_idx=4, sequenced_pool_idx=9)}"
    )
    # --metadata stays absent (default=None → filtered, server fills {}).
    # secondary_study_idxs always lands on the wire because the model's
    # dedupe_secondary_study_idxs validator reassigns it, marking the field
    # as "set" even when the caller didn't pass --secondary-study-idx.
    assert post["json"] == {
        "biosample_idx": 55,
        "prep_protocol_idx": 3,
        "owner_idx": 42,
        "sequenced_pool_item_id": "WELL-A1",
        "primary_study_idx": 7,
        "secondary_study_idxs": [],
    }


def test_sequenced_sample_create_with_secondary_studies_and_metadata(monkeypatch):
    """Repeated --secondary-study-idx accumulates into a list; metadata
    KEY=VALUE entries collect into a dict."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE, whoami_idx=42
    )

    rc = main(
        [
            "sequenced-sample",
            "create",
            "--run-idx",
            "4",
            "--pool-idx",
            "9",
            "--biosample-idx",
            "55",
            "--prep-protocol-idx",
            "3",
            "--pool-item-id",
            "WELL-A1",
            "--primary-study-idx",
            "7",
            "--secondary-study-idx",
            "8",
            "--secondary-study-idx",
            "12",
            "--metadata",
            "library_prep_kit=Nextera XT",
            "--metadata",
            "barcode=AAGCTT",
        ]
    )
    assert rc == 0
    body = captured["requests"][-1]["json"]
    assert body["secondary_study_idxs"] == [8, 12]
    assert body["metadata"] == {
        "library_prep_kit": "Nextera XT",
        "barcode": "AAGCTT",
    }


def test_sequenced_sample_create_explicit_owner_skips_whoami(monkeypatch):
    """When --owner-idx is supplied, no whoami round-trip — the caller is
    acting on someone else's behalf."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE)

    rc = main(
        [
            "sequenced-sample",
            "create",
            "--run-idx",
            "4",
            "--pool-idx",
            "9",
            "--biosample-idx",
            "55",
            "--prep-protocol-idx",
            "3",
            "--owner-idx",
            "11",
            "--pool-item-id",
            "WELL-A1",
            "--primary-study-idx",
            "7",
        ]
    )
    assert rc == 0
    assert [r["method"] for r in captured["requests"]] == ["POST"]
    assert captured["requests"][0]["json"]["owner_idx"] == 11


def test_sequenced_sample_create_metadata_checklist_passes_through(monkeypatch):
    """--metadata-checklist-name flows verbatim; ENA accession fields stay
    absent when their flags are not supplied."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE, whoami_idx=42
    )

    rc = main(
        [
            "sequenced-sample",
            "create",
            "--run-idx",
            "4",
            "--pool-idx",
            "9",
            "--biosample-idx",
            "55",
            "--prep-protocol-idx",
            "3",
            "--pool-item-id",
            "WELL-A1",
            "--primary-study-idx",
            "7",
            "--metadata-checklist-name",
            "ERC000015",
        ]
    )
    assert rc == 0
    body = captured["requests"][-1]["json"]
    assert body["metadata_checklist_name"] == "ERC000015"
    assert "ena_experiment_accession" not in body
    assert "ena_run_accession" not in body


def test_sequenced_sample_create_passes_ena_accessions(monkeypatch):
    """Tests the case where --ena-experiment-accession and --ena-run-accession
    flow into the POST body — a sequenced sample may already carry ENA
    accessions at create time."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE, whoami_idx=42
    )

    rc = main(
        [
            "sequenced-sample",
            "create",
            "--run-idx",
            "4",
            "--pool-idx",
            "9",
            "--biosample-idx",
            "55",
            "--prep-protocol-idx",
            "3",
            "--pool-item-id",
            "WELL-A1",
            "--primary-study-idx",
            "7",
            "--ena-experiment-accession",
            "ERX9999999",
            "--ena-run-accession",
            "ERR9999999",
        ]
    )
    assert rc == 0
    body = captured["requests"][-1]["json"]
    assert body["ena_experiment_accession"] == "ERX9999999"
    assert body["ena_run_accession"] == "ERR9999999"


def test_sequenced_sample_create_requires_required_flags(capsys):
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["sequenced-sample", "create"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    # argparse names the first missing required flag in its standard error
    # message; just check one of ours is mentioned so the test isn't tied
    # to argparse's choice of "which one".
    assert "required" in err
    assert "--run-idx" in err or "--pool-idx" in err or "--biosample-idx" in err


def test_sequenced_sample_create_rejects_primary_in_secondary(monkeypatch, capsys):
    """The model's primary-in-secondary validator fires client-side via
    _build_body and surfaces as a parser.error."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch, captured, response_json=_SEQUENCED_SAMPLE_CREATE_RESPONSE, whoami_idx=42
    )

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "sequenced-sample",
                "create",
                "--run-idx",
                "4",
                "--pool-idx",
                "9",
                "--biosample-idx",
                "55",
                "--prep-protocol-idx",
                "3",
                "--pool-item-id",
                "WELL-A1",
                "--primary-study-idx",
                "7",
                "--secondary-study-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "invalid SequencedSampleCreateRequest" in err
    assert "primary_study_idx" in err


# ---------------------------------------------------------------------------
# ticket submit
# ---------------------------------------------------------------------------


def test_ticket_submit_minimal_prep_sample_scope(monkeypatch):
    """--prep-sample-idx is the smoke-flow convenience; constructs the
    scope_target dict and POSTs an action_context of {} by default."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"work_ticket_idx": 12, "state": "pending"},
        status=202,
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "submit",
            "--action-id",
            "fastq-to-parquet",
            "--action-version",
            "1.0.0",
            "--prep-sample-idx",
            "55",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_PREFIX}"
    assert captured["json"] == {
        "action_id": "fastq-to-parquet",
        "action_version": "1.0.0",
        "scope_target": {"kind": "prep_sample", "prep_sample_idx": 55},
    }


def test_ticket_submit_with_context_json(monkeypatch):
    """A paired-end --context-json is parsed before POST; both fastq paths
    land on the wire as action_context."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"work_ticket_idx": 12, "state": "pending"},
        status=202,
    )

    rc = main(
        [
            "ticket",
            "submit",
            "--action-id",
            "fastq-to-parquet",
            "--action-version",
            "1.0.0",
            "--prep-sample-idx",
            "55",
            "--context-json",
            '{"fastq_path": "/scratch/filename_prefix_R1.fastq",'
            ' "reverse_fastq_path": "/scratch/filename_prefix_R2.fastq"}',
        ]
    )
    assert rc == 0
    assert captured["json"]["action_context"] == {
        "fastq_path": "/scratch/filename_prefix_R1.fastq",
        "reverse_fastq_path": "/scratch/filename_prefix_R2.fastq",
    }


def _submit_with_contexts(context: str, then_context: str) -> int:
    from qiita_control_plane.cli.user import main

    return main(
        [
            "ticket",
            "submit",
            "--action-id",
            "sylph-profile",
            "--action-version",
            "1.0.0",
            "--prep-sample-idx",
            "55",
            "--context-json",
            context,
            "--then-action-id",
            "long-read-assembly",
            "--then-action-version",
            "1.0.0",
            "--then-context-json",
            then_context,
        ]
    )


def test_ticket_submit_context_names_references_by_name_and_version(monkeypatch):
    """A `*reference: {name, version}` key, as `ticket status` prints a context, goes
    on the wire as the `*reference_idx` the action's context schema takes, in both
    the ticket's context and its follow-on's. Other keys pass through, an `_idx`
    the caller wrote included."""
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"work_ticket_idx": 12, "state": "pending"},
        status=202,
    )

    rc = _submit_with_contexts(
        json.dumps({"sylph_mask_idx": 3, "sylph_reference": fake_reference_handle(22)}),
        json.dumps({"placement_reference": fake_reference_handle(7), "other_reference_idx": 9}),
    )
    assert rc == 0
    assert captured["json"]["action_context"] == {"sylph_mask_idx": 3, "sylph_reference_idx": 22}
    assert captured["json"]["on_success"]["action_context"] == {
        "placement_reference_idx": 7,
        "other_reference_idx": 9,
    }


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({"name": "nope", "version": "1"}, "no reference is named 'nope' version '1'"),
        (None, "has been deleted"),
        ({"name": "ref-22"}, "exactly 'name' and 'version'"),
        ({"name": "ref-22", "version": 1}, "both strings"),
    ],
)
def test_ticket_submit_context_refuses_a_reference_it_cannot_resolve(
    monkeypatch, capsys, value, message
):
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={}, status=202)
    with pytest.raises(SystemExit) as exc_info:
        _submit_with_contexts(json.dumps({"sylph_reference": value}), "{}")
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--context-json: sylph_reference" in err
    assert message in err
    assert "json" not in captured


def test_ticket_submit_context_refuses_a_reference_named_twice(monkeypatch, capsys):
    """A `*reference` key beside its own `*reference_idx` is refused, not resolved
    with one of the two silently winning."""
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={}, status=202)
    context = {"sylph_reference": fake_reference_handle(22), "sylph_reference_idx": 9}
    with pytest.raises(SystemExit) as exc_info:
        _submit_with_contexts(json.dumps(context), "{}")
    assert exc_info.value.code == 2
    assert "sylph_reference and sylph_reference_idx both name" in capsys.readouterr().err
    assert "json" not in captured


def test_ticket_submit_reference_scope_target_by_name_and_version(monkeypatch):
    """A reference scope target, as `ticket status` prints it, goes on the wire with
    its reference_idx."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={"work_ticket_idx": 1}, status=202)
    rc = main(
        [
            "ticket",
            "submit",
            "--action-id",
            "reference-index-activate",
            "--action-version",
            "1.0.0",
            "--scope-target-json",
            json.dumps({"kind": "reference", "reference": fake_reference_handle(18)}),
        ]
    )
    assert rc == 0
    assert captured["json"]["scope_target"] == {"kind": "reference", "reference_idx": 18}


def test_ticket_submit_with_scope_target_json(monkeypatch):
    """--scope-target-json is the escape hatch for non-prep_sample scopes."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"work_ticket_idx": 12, "state": "pending"},
        status=202,
    )

    rc = main(
        [
            "ticket",
            "submit",
            "--action-id",
            "reference-add",
            "--action-version",
            "1.0.0",
            "--scope-target-json",
            '{"kind": "reference", "reference_idx": 8}',
        ]
    )
    assert rc == 0
    assert captured["json"]["scope_target"] == {"kind": "reference", "reference_idx": 8}


def test_ticket_submit_requires_a_scope_target(capsys):
    """The mutex group is required=True; neither flag → exit 2."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "ticket",
                "submit",
                "--action-id",
                "fastq-to-parquet",
                "--action-version",
                "1.0.0",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--prep-sample-idx" in err or "--scope-target-json" in err


def test_ticket_submit_rejects_both_scope_target_forms(capsys):
    """The mutex group rejects supplying both flags."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "ticket",
                "submit",
                "--action-id",
                "fastq-to-parquet",
                "--action-version",
                "1.0.0",
                "--prep-sample-idx",
                "55",
                "--scope-target-json",
                '{"kind": "reference", "reference_idx": 8}',
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "not allowed" in err


def test_ticket_submit_rejects_malformed_context_json(capsys):
    """Malformed --context-json exits 2 via parser.error rather than a
    JSONDecodeError traceback."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "ticket",
                "submit",
                "--action-id",
                "fastq-to-parquet",
                "--action-version",
                "1.0.0",
                "--prep-sample-idx",
                "55",
                "--context-json",
                "{not-json",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--context-json" in err
    assert "not valid JSON" in err


# ---------------------------------------------------------------------------
# ticket status
# ---------------------------------------------------------------------------


_TICKET_STATUS_RESPONSE = {
    "work_ticket_idx": 12,
    "action_id": "fastq-to-parquet",
    "action_version": "1.0.0",
    "originator_principal_idx": 7,
    "scope_target": {"kind": "prep_sample", "prep_sample_idx": 55},
    "action_context": {"fastq_path": "/scratch/sample.fastq"},
    "state": "processing",
    "retry_count": 0,
    "max_retries": 3,
    "failure_type": None,
    "failure_stage": None,
    "failure_step_name": None,
    "failure_reason": None,
    "created_at": "2026-05-20T00:00:00+00:00",
    "updated_at": "2026-05-20T00:00:01+00:00",
}


def test_ticket_status_issues_get_against_the_idx(monkeypatch):
    """Positional `work_ticket_idx` lands on the path; the handler issues
    a GET (not a POST) and the captured response shape carries the full
    WorkTicket fields the route returns."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_STATUS_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "status",
            "12",
        ]
    )
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == (f"{_BASE}{URL_WORK_TICKET_BY_IDX.format(work_ticket_idx=12)}")
    # A GET has no body — assert the stub captured no JSON payload.
    assert captured["json"] is None


def test_ticket_status_requires_idx(capsys):
    """Omitting the positional argument exits 2 with the standard
    argparse error pointing at `work_ticket_idx`."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["ticket", "status"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "work_ticket_idx" in err


# ---------------------------------------------------------------------------
# ticket logs
# ---------------------------------------------------------------------------


_TICKET_LOGS_RESPONSE = {
    "work_ticket_idx": 12,
    "step_index": 0,
    "attempt": 1,
    "step_name": "stage_local_fasta",
    "stdout": "starting\n",
    "stderr": "oom_kill event\n",
    "stdout_truncated": False,
    "stderr_truncated": False,
}


def test_ticket_logs_issues_get_against_the_step_path(monkeypatch):
    """`ticket logs <idx> --step-index N` GETs the step-logs path; with no
    --attempt / --tail-lines, no query params are sent so the server defaults
    (latest attempt, 200 lines) apply."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LOGS_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "logs",
            "12",
            "--step-index",
            "0",
        ]
    )
    assert rc == 0
    assert captured["method"] == "GET"
    expected_path = URL_WORK_TICKET_STEP_LOGS.format(work_ticket_idx=12, step_index=0)
    assert captured["url"] == f"{_BASE}{expected_path}"
    assert captured["json"] is None
    assert captured["params"] == {}


def test_ticket_logs_forwards_attempt_and_tail_lines(monkeypatch):
    """--attempt and --tail-lines ride along as query params."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LOGS_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "logs",
            "12",
            "--step-index",
            "0",
            "--attempt",
            "0",
            "--tail-lines",
            "50",
        ]
    )
    assert rc == 0
    assert captured["params"] == {"attempt": "0", "tail_lines": "50"}


def test_ticket_logs_renders_streams_raw_not_json(monkeypatch, capsys):
    """The logs verb prints each stream raw (newlines rendered) instead of a
    JSON dump, so a fetched stack trace is actually readable."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LOGS_RESPONSE, status=200)

    rc = main(["--base-url", _BASE, "ticket", "logs", "12", "--step-index", "0"])
    assert rc == 0
    out = capsys.readouterr().out
    # Raw newline rendering, not a JSON object with escaped \n.
    assert "oom_kill event" in out
    assert "\\n" not in out
    assert '"stderr"' not in out
    assert "===== stderr =====" in out


def test_ticket_logs_requires_step_index(capsys):
    """--step-index is required; omitting it exits 2 via argparse."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["ticket", "logs", "12"])
    assert exc_info.value.code == 2
    assert "step-index" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# ticket list
# ---------------------------------------------------------------------------


_TICKET_LIST_RESPONSE = {
    "tickets": [
        {
            "work_ticket_idx": 12,
            "action_id": "fastq-to-parquet",
            "action_version": "1.0.0",
            "originator_principal_idx": 7,
            "scope_target": {"kind": "prep_sample", "prep_sample_idx": 55},
            "action_context": {},
            "state": "processing",
            "retry_count": 0,
            "max_retries": 3,
            "failure_type": None,
            "failure_stage": None,
            "failure_step_name": None,
            "failure_reason": None,
            "created_at": "2026-05-20T00:00:00+00:00",
            "updated_at": "2026-05-20T00:00:01+00:00",
            "current_step_index": 0,
            "current_step_name": "convert",
            "compute_target": "slurm",
            "slurm_job_id": 4242,
            "step_state": "running",
        }
    ],
    "count": 1,
    "truncated": False,
}


def test_ticket_list_issues_get_with_no_filter_params(monkeypatch):
    """Bare `ticket list` GETs the work-ticket root with no query params
    (server defaults: own tickets, all states, default limit)."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LIST_RESPONSE, status=200)

    rc = main(["--base-url", _BASE, "ticket", "list"])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_WORK_TICKET_LIST}"
    assert captured["json"] is None
    assert captured["params"] == {}


def test_ticket_list_passes_filter_params(monkeypatch):
    """--state / --active / --all / --limit map onto the query params; --all
    is sent as `all=true` (the route's alias)."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LIST_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "list",
            "--state",
            "processing",
            "--active",
            "--all",
            "--limit",
            "10",
        ]
    )
    assert rc == 0
    assert captured["params"] == {
        "state": "processing",
        "active": "true",
        "all": "true",
        "limit": "10",
    }


def test_ticket_list_passes_scope_filter_params(monkeypatch):
    """--sequenced-pool-idx / --prep-sample-idx / --action-id map onto the
    query params the route reads, under their snake_case names."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_TICKET_LIST_RESPONSE, status=200)

    rc = main(
        [
            "--base-url",
            _BASE,
            "ticket",
            "list",
            "--sequenced-pool-idx",
            "9",
            "--prep-sample-idx",
            "55",
            "--action-id",
            "read-mask",
        ]
    )
    assert rc == 0
    assert captured["params"] == {
        "sequenced_pool_idx": "9",
        "prep_sample_idx": "55",
        "action_id": "read-mask",
    }


def test_ticket_list_rejects_unknown_state(capsys):
    """--state is constrained to the WorkTicketState values (argparse
    choices), so a bogus value exits 2 before any HTTP call."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["ticket", "list", "--state", "bogus"])
    assert exc_info.value.code == 2
    assert "bogus" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# HTTP-error handling (run_http_subcommand)
# ---------------------------------------------------------------------------


def test_run_http_subcommand_without_a_token_exits_1_before_calling(monkeypatch, capsys):
    """With no token found, run_http_subcommand prints read_token's error as one
    stderr line and exits 1 without calling `fn`, so no request goes out."""

    def no_token() -> str:
        raise RuntimeError("no PAT found")

    monkeypatch.setattr(cli_common, "read_token", no_token)

    rc = cli_common.run_http_subcommand(lambda token: pytest.fail(f"fn called with {token!r}"))

    assert rc == 1
    captured = capsys.readouterr()
    assert captured.err == "error: no PAT found\n"
    assert captured.out == ""


def test_http_error_response_prints_to_stderr_and_exits_1(monkeypatch, capsys):
    """A non-2xx response surfaces through run_http_subcommand: `call`'s
    raise_for_status() throws httpx.HTTPStatusError, the CLI prints
    `http error <code>: <body>` to stderr and returns exit code 1."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"detail": "requires study access at tier 'admin' or higher"},
        status=403,
    )

    rc = main(["study", "create", "--title", "denied-study"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "http error 403" in err
    # The server's response body is echoed so the user sees the reason.
    assert "requires study access" in err


def test_stale_scope_403_prints_clean_relogin_prompt(monkeypatch, capsys):
    """A 403 the server flags with the stale-token-scope marker header —
    the token predates a scope the caller's role now grants — surfaces a
    clean, actionable `qiita login` prompt instead of the raw JSON envelope."""
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"detail": "missing required scope 'sequenced_pool:delete' (...)"},
        status=403,
        response_headers={STALE_TOKEN_SCOPE_HEADER: "1"},
    )

    rc = main(["study", "create", "--title", "denied-study"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "qiita login" in err
    # The clean prompt replaces the raw JSON dump — no braces/quotes leak.
    assert "{" not in err
    assert '"detail"' not in err


def test_plain_403_without_marker_still_echoes_body(monkeypatch, capsys):
    """A 403 that is *not* a stale-scope case (no marker header) keeps the
    generic body echo — the clean prompt is reserved for the stale case so an
    ordinary authorization denial isn't misdescribed as a re-login fix."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"detail": "requires study access at tier 'admin' or higher"},
        status=403,
    )

    rc = main(["study", "create", "--title", "denied-study"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "http error 403" in err
    assert "requires study access" in err
    assert "qiita login" not in err


def test_marker_header_on_non_403_still_echoes_body(monkeypatch, capsys):
    """The clean prompt is gated on `status_code == 403`, not the header alone:
    a non-403 response that happens to carry the marker keeps the generic body
    echo. Pins that the status half of the guard is load-bearing."""
    from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER

    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={"detail": "conflict"},
        status=409,
        response_headers={STALE_TOKEN_SCOPE_HEADER: "1"},
    )

    rc = main(["study", "create", "--title", "denied-study"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "http error 409" in err
    assert "qiita login" not in err


def test_connection_error_prints_friendly_message_and_exits_1(monkeypatch, capsys):
    """A transport-level failure (control plane down, wrong --base-url) raises
    httpx.RequestError, which has no HTTP response. run_http_subcommand catches
    it and prints a friendly, actionable message naming the target URL — not a
    raw traceback — and returns exit code 1."""
    import httpx

    from qiita_control_plane.cli.user import main

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    def boom(base_url, token):
        # Mirror how httpx raises a connect failure: the exception carries the
        # request it was attempting, so `.request.url` is populated.
        request = httpx.Request("GET", f"{base_url}{URL_AUTH_WHOAMI}")
        raise httpx.ConnectError("Connection refused", request=request)

    monkeypatch.setattr("qiita_control_plane.cli._common.whoami", boom)

    rc = main(["--base-url", "http://localhost:9999", "whoami"])
    assert rc == 1
    err = capsys.readouterr().err
    assert "could not reach" in err
    # The target URL is named so the user can spot a wrong base-url.
    assert "localhost:9999" in err
    assert "QIITA_CONTROL_PLANE_URL" in err


def test_response_failing_its_model_prints_one_line_and_exits_1(monkeypatch, capsys):
    """A response a command parses into a model that refuses it (here a
    principal lookup carrying only principal_idx) is one stderr line naming the
    model, and exit code 1, not a traceback; the create is never sent."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    urls: list[str] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        urls.append(url)
        return _httpx.Response(200, json={"principal_idx": 77}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["study", "create", "--title", "T", "--owner-email", "owner@example.org"])
    assert rc == 1
    err = capsys.readouterr().err
    assert len(err.strip().splitlines()) == 1, err
    assert "invalid PrincipalLookupResponse" in err
    assert "system_role" in err
    assert [u for u in urls if u.endswith(URL_STUDY_PREFIX)] == []


# ---------------------------------------------------------------------------
# --base-url http-to-non-localhost guard
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "host", ["qiita.example.com", "127.attacker.example", "127.0.0.1.attacker.example"]
)
def test_http_to_non_localhost_refused_without_insecure(capsys, host):
    """Plain http:// to a non-localhost host would send the PAT in
    cleartext. The CLI refuses (exit 2) unless --insecure is set. A host name
    that begins with "127." is a name, not a loopback address."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", f"http://{host}", "whoami"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "cleartext" in err
    assert host in err
    assert "--insecure" in err


def test_http_to_non_localhost_allowed_with_insecure(monkeypatch, capsys):
    """--insecure suppresses the refuse, prints a warning to stderr, and
    proceeds with the call."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    def fake_whoami(base_url, token):
        return {"kind": "human"}

    monkeypatch.setattr(_common, "whoami", fake_whoami)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", "http://qiita.example.com", "--insecure", "whoami"])
    assert rc == 0
    err = capsys.readouterr().err
    assert "warning" in err
    assert "cleartext" in err


def test_http_to_localhost_allowed_without_insecure(monkeypatch):
    """Plain http:// to localhost / 127.0.0.1 / ::1 / 127.x.x.x is always
    permitted — traffic stays on the host."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    monkeypatch.setattr(_common, "whoami", lambda base_url, token: {})
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    # Default base-url is already http://localhost — verify a few hostnames.
    for url in (
        "http://localhost:8080",
        "http://127.0.0.1:8080",
        "http://127.0.0.2:8080",
        "http://[::1]:8080",
    ):
        rc = main(["--base-url", url, "whoami"])
        assert rc == 0, f"expected localhost URL to be allowed: {url}"


def test_https_to_non_localhost_allowed(monkeypatch):
    """https:// is always fine regardless of hostname — the bearer is
    encrypted in transit."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    monkeypatch.setattr(_common, "whoami", lambda base_url, token: {})
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", "https://qiita.example.com", "whoami"])
    assert rc == 0


# ---------------------------------------------------------------------------
# submit-bcl-convert
# ---------------------------------------------------------------------------
# The bundled bcl-convert flow chains three POSTs in one CLI gesture, with
# RunInfo.xml parsing in front of the network calls. Each test stubs httpx
# with a multi-response queue so the three legs (sequencing-run,
# sequenced-pool, work-ticket) can be sequenced independently — _stub_post
# reuses one body across calls and is not enough here.


def _bodies_for(captured: dict, url_suffix: str) -> list:
    """Bodies of every captured request whose URL ends with `url_suffix`.

    Named rather than counted. Positional indexing into `captured["requests"]`
    reads fine until a leg is added anywhere upstream, at which point every
    index in every test shifts by one and the failures point at the assertion
    rather than at the change.
    """
    return [r["json"] for r in captured["requests"] if r["url"].endswith(url_suffix)]


def _inspect_response(folder: Path, name: str | None = None) -> tuple[int, dict]:
    """The `POST /run-folder/inspect` leg every submit-bcl-convert flow now
    opens with. The control plane reads RunInfo.xml — that is what lets the
    gesture run from a machine with no view of the cluster — so the CLI's first
    call is this one, and the instrument identity arrives in its body."""
    run_id = name or folder.name
    return (
        200,
        {
            "path": str(folder),
            "platform": "illumina",
            "illumina": {
                "instrument_run_id": run_id,
                "instrument_model": "Illumina NovaSeq 6000",
            },
            "pacbio": None,
        },
    )


def _roster_response(*rows: tuple[str, int, int, list[int]]) -> tuple[int, dict]:
    """A 200 from POST /biosample/resolve-roster, one entry per
    (item_id, biosample_idx, primary_study_idx, secondary_study_idxs)."""
    return (
        200,
        {
            "rows": [
                {
                    "item_id": item_id,
                    "biosample_idx": biosample_idx,
                    "primary_study_idx": primary,
                    "secondary_study_idxs": secondaries,
                }
                for item_id, biosample_idx, primary, secondaries in rows
            ]
        },
    )


def _stub_multi_response(monkeypatch, captured: dict, *, responses):
    """Patch httpx.request to return canned ``(status, body)`` responses in
    the order supplied. `captured['requests']` collects every call so a
    test can pin per-leg URL + body + auth."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured.setdefault("requests", [])
    queue = list(responses)

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["requests"].append(
            {
                "method": method,
                "url": url,
                "auth": headers["Authorization"],
                "json": json,
            }
        )
        if not queue:
            raise AssertionError(
                f"submit-bcl-convert made an extra request beyond the stubbed responses: "
                f"{method} {url}"
            )
        status, body = queue.pop(0)
        if isinstance(body, str):  # a non-JSON body, e.g. a proxy's error page
            return _httpx.Response(status, text=body, request=_httpx.Request(method, url))
        return _httpx.Response(status, json=body, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")


def _seed_bcl_folder(tmp_path: Path, name: str, *, with_runinfo: bool = True) -> Path:
    """Create a BCL run folder. When ``with_runinfo``, also write a top-level
    RunInfo.xml whose ``Run@Id`` is the folder name and whose ``Instrument``
    serial number is the name's second underscore segment (the real run-ID
    convention), so the CLI's RunInfo reader derives the run ID + model."""
    folder = tmp_path / name
    folder.mkdir()
    if with_runinfo:
        serial = name.split("_")[1]
        (folder / "RunInfo.xml").write_text(
            '<?xml version="1.0"?>\n'
            f'<RunInfo Version="6"><Run Id="{name}">'
            f"<Instrument>{serial}</Instrument></Run></RunInfo>\n",
            encoding="utf-8",
        )
    return folder


@pytest.fixture
def preflight_stub(monkeypatch, tmp_path):
    """Install a fake `run_preflight` module + return a blob-path builder.

    The reader imports `load_db_bytes` and `get_illumina_sample_info` from
    `run_preflight` at call time; the fixture patches `sys.modules["run_preflight"]`
    so the test controls every per-sample input without a real SQLite schema.

    Returns `_install(rows=None, raises=None) -> Path`, writing a marker blob at
    `tmp_path/preflight.db`. `rows` is a list of (idx, biosample accession, primary
    bioproject accession, secondary bioproject accessions) tuples, returned as the
    library's `PlatformSampleInfo`; `raises` is an exception the accessor raises.
    """

    def _install(
        rows: list[tuple[int, str, str, list[str]]] | None = None,
        raises: Exception | None = None,
    ) -> Path:
        blob = tmp_path / "preflight.db"
        blob.write_bytes(b"\x00stub-preflight-marker")
        captured_rows = list(rows or [])

        class _StubConn:
            def close(self):
                pass

        stub_module = types.ModuleType("run_preflight")
        stub_module.load_db_bytes = lambda _blob: _StubConn()
        if raises is not None:
            captured_exc = raises

            def _get(_conn):
                raise captured_exc

            stub_module.get_illumina_sample_info = _get
        else:
            # The library's own record types, so the reader is pinned to their fields
            records = [
                PlatformSampleInfo(
                    idx,
                    "standard",
                    InputSampleIdentifiers(biosample, None, None, None),
                    ProjectIdentifiers(primary, None, None),
                    tuple(ProjectIdentifiers(s, None, None) for s in secondaries),
                    None,
                )
                for idx, biosample, primary, secondaries in captured_rows
            ]
            stub_module.get_illumina_sample_info = lambda _conn: list(records)
        monkeypatch.setitem(sys.modules, "run_preflight", stub_module)
        return blob

    return _install


def test_submit_bcl_convert_happy_path_chains_full_flow(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """The full bundled flow:
      1. whoami (resolve owner_idx for per-sample composer);
      2. POST /biosample/resolve-roster (every row resolves);
      3. POST /sequencing-run (201);
      4. POST /sequencing-run/{R}/sequenced-pool (201);
      5. POST sequenced-sample composer once per preflight row (201);
      6. POST /work-ticket (202).
    Pin each leg's URL + body; check the summary echoes per-sample
    results including resolved secondary_study_idxs."""
    import base64 as _b64
    import json as _json

    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    # Row 1: single-study sample (primary PRJ001, no secondaries).
    # Row 2: control on plate PRJ001, also linked to PRJ002 as a
    #        secondary — exercises the primary+secondary fan-out.
    # Row 3: control bridging PRJ002 + PRJ003 — exercises a row whose
    #        primary appears as another row's secondary (and vice-versa)
    #        and a row with multiple secondaries.
    blob = preflight_stub(
        rows=[
            (1, "SAMN001", "PRJ001", []),
            (2, "SAMN002", "PRJ001", ["PRJ002"]),
            (3, "SAMN003", "PRJ002", ["PRJ001", "PRJ003"]),
        ],
    )

    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            # whoami
            (200, {"kind": "human", "principal_idx": 99}),
            # resolve-roster
            _roster_response(("1", 41, 7, []), ("2", 42, 7, [8]), ("3", 43, 8, [7, 9])),
            # sequencing-run, sequenced-pool
            (201, {"sequencing_run_idx": 12}),
            (201, {"sequenced_pool_idx": 34}),
            # pool roster GET (create-missing: fresh pool -> empty, all created)
            (200, {"samples": []}),
            # sequenced-sample x3
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (201, {"sequenced_sample_idx": 72, "prep_sample_idx": 82}),
            (201, {"sequenced_sample_idx": 73, "prep_sample_idx": 83}),
            # work-ticket
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 0
    requests = captured["requests"]
    # run-folder-inspect + whoami + resolve-roster + run + pool + roster-GET
    # + 3 samples + ticket = 10 calls.
    assert len(requests) == 10

    # Leg 1: run-folder inspect. The CLI no longer opens the run folder itself,
    # so this is the first call and the instrument identity comes back in its
    # body — which is what lets the gesture run off the cluster.
    assert requests[0]["method"] == "POST"
    assert requests[0]["url"].endswith(URL_RUN_FOLDER_INSPECT)
    assert requests[0]["json"] == {"path": str(folder), "platform": "illumina"}

    # Leg 2: whoami.
    assert requests[1]["method"] == "GET"
    assert requests[1]["url"].endswith(URL_AUTH_WHOAMI)

    # Leg 3: resolve-roster, one row per preflight row keyed by illumina_sample_idx.
    assert requests[2]["method"] == "POST"
    assert requests[2]["url"].endswith("/biosample/resolve-roster")
    assert requests[2]["json"] == {
        "rows": [
            {
                "item_id": "1",
                "biosample": {"biosample_accession": "SAMN001"},
                "primary_project": {"bioproject_accession": "PRJ001"},
                "secondary_projects": [],
            },
            {
                "item_id": "2",
                "biosample": {"biosample_accession": "SAMN002"},
                "primary_project": {"bioproject_accession": "PRJ001"},
                "secondary_projects": [{"bioproject_accession": "PRJ002"}],
            },
            {
                "item_id": "3",
                "biosample": {"biosample_accession": "SAMN003"},
                "primary_project": {"bioproject_accession": "PRJ002"},
                "secondary_projects": [
                    {"bioproject_accession": "PRJ001"},
                    {"bioproject_accession": "PRJ003"},
                ],
            },
        ]
    }

    # Leg 4: POST /sequencing-run.
    assert requests[3]["method"] == "POST"
    assert requests[3]["url"] == f"{_BASE}{URL_SEQUENCING_RUN_PREFIX}"
    assert requests[3]["json"] == {
        "instrument_run_id": "230101_A00123_0001_BHXYZ",
        "platform": "illumina",
        "instrument_model": "Illumina NovaSeq 6000",
    }

    # Leg 5: POST /sequencing-run/{R}/sequenced-pool. Blob round-trips
    # byte-equal through base64.
    assert requests[4]["method"] == "POST"
    assert requests[4]["url"] == (
        f"{_BASE}{URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=12)}"
    )
    pool_body = requests[4]["json"]
    assert pool_body["run_preflight_filename"] == "preflight.db"
    assert _b64.b64decode(pool_body["run_preflight_blob"]) == blob.read_bytes()

    # Leg 6: GET the pool roster (create-missing) — empty here, so all 3 samples
    # are created next.
    assert requests[5]["method"] == "GET"
    assert requests[5]["url"].endswith("/sequencing-run/12/sequenced-pool/34/sequenced-sample/list")

    # Legs 7..9: one sequenced-sample composer POST per preflight row.
    # secondary_study_idxs preserves the row's secondary order (after
    # the model's dedup; here no row has duplicates).
    expected_per_sample = [
        (1, 41, 7, []),
        (2, 42, 7, [8]),
        (3, 43, 8, [7, 9]),
    ]
    for offset, (illumina, biosample_idx, primary_study, secondary_studies) in enumerate(
        expected_per_sample
    ):
        req = requests[6 + offset]
        assert req["method"] == "POST"
        assert req["url"].endswith("/sequencing-run/12/sequenced-pool/34/sequenced-sample")
        assert req["json"] == {
            "biosample_idx": biosample_idx,
            "owner_idx": 99,
            "prep_protocol_idx": 7,
            "sequenced_pool_item_id": str(illumina),
            "primary_study_idx": primary_study,
            "secondary_study_idxs": secondary_studies,
        }

    # Leg 10: POST /work-ticket.
    assert requests[9]["method"] == "POST"
    assert requests[9]["url"] == f"{_BASE}{URL_WORK_TICKET_PREFIX}"
    ticket_body = requests[9]["json"]
    assert ticket_body["action_id"] == "bcl-convert"
    assert ticket_body["action_version"] == "1.0.0"
    assert ticket_body["scope_target"] == {
        "kind": "sequenced_pool",
        "sequenced_pool_idx": 34,
        "sequencing_run_idx": 12,
    }
    # action_context now carries a sample_map (one entry per pool sample,
    # pool_item_id == str(illumina_sample_idx)) built from the composer
    # responses' prep_sample_idx.
    assert ticket_body["action_context"] == {
        "bcl_input_dir": str(folder),
        "sample_map": [
            {"prep_sample_idx": 81, "pool_item_id": "1"},
            {"prep_sample_idx": 82, "pool_item_id": "2"},
            {"prep_sample_idx": 83, "pool_item_id": "3"},
        ],
    }

    # CLI summary echoes per-sample idxs alongside the run/pool/ticket
    # idxs, including resolved secondary_study_idxs.
    summary = _json.loads(capsys.readouterr().out)
    assert summary["sequencing_run"]["status"] == "created"
    assert summary["sequenced_pool"]["status"] == "created"
    assert summary["work_ticket"]["work_ticket_idx"] == 56
    assert [s["sequenced_sample_idx"] for s in summary["sequenced_samples"]] == [71, 72, 73]
    assert summary["sequenced_samples"][0]["biosample"] == {"biosample_accession": "SAMN001"}
    assert summary["sequenced_samples"][0]["biosample_idx"] == 41
    assert summary["sequenced_samples"][0]["illumina_sample_idx"] == 1
    assert summary["sequenced_samples"][0]["primary_study_idx"] == 7
    assert summary["sequenced_samples"][0]["secondary_study_idxs"] == []
    assert summary["sequenced_samples"][2]["secondary_study_idxs"] == [7, 9]


def test_submit_bcl_convert_fails_fast_when_rows_do_not_resolve(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """A resolve-roster 422 prints the route's message and each problem against
    the sheet's own row label, and exits 1 before any run, pool, sample or ticket
    is created."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(
        rows=[
            (1, "SAMN001", "PRJ001", []),
            (5, "SAMN999", "PRJ001", ["PRJ888"]),
            (8, "SAMN1000", "PRJ777", []),
        ],
    )

    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            (
                422,
                {
                    "detail": {
                        "message": "2 of 3 roster rows did not resolve",
                        "problems": [
                            {"item_id": "5", "message": "no biosample has accession 'SAMN999'"},
                            {"item_id": "5", "message": "no study has accession 'PRJ888'"},
                            {"item_id": "8", "message": "no study has accession 'PRJ777'"},
                        ],
                    }
                },
            ),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 1
    assert capsys.readouterr().err.splitlines() == [
        "error: 2 of 3 roster rows did not resolve:",
        "  - illumina_sample_idx=5: no biosample has accession 'SAMN999'",
        "  - illumina_sample_idx=5: no study has accession 'PRJ888'",
        "  - illumina_sample_idx=8: no study has accession 'PRJ777'",
        "fix the registry or the preflight and re-run.",
    ]
    # inspect + whoami + resolve-roster; no side-effecting call was made.
    assert len(captured["requests"]) == 3


@pytest.mark.parametrize(
    "body",
    [{"detail": [{"loc": ["body", "rows"], "msg": "bad", "type": "x"}]}, "<html>422</html>"],
    ids=["request-shape", "non-json"],
)
def test_submit_bcl_convert_reraises_a_non_roster_422(
    monkeypatch, tmp_path, capsys, preflight_stub, body
):
    """A 422 that is not a roster verdict (a request-shape refusal, or a non-JSON
    body) is not reported as unresolved rows; it surfaces as the HTTP error it is."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            (422, body),
        ],
    )
    rc = main(
        [
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc != 0
    err = capsys.readouterr().err
    assert "http error 422" in err
    assert "roster rows did not resolve" not in err


def test_submit_bcl_convert_reports_proxy_413_on_pool_create(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """Tests the case where the sequenced-pool POST answers 413 with the proxy's
    page: the command says the preflight is larger than the server accepts, exits
    1, and makes no request after the pool's."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            _roster_response(("1", 41, 7, [])),
            (201, {"sequencing_run_idx": 12}),
            (413, "<html>413 Request Entity Too Large</html>"),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "--base-url",
                _BASE,
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )

    expected = (
        1,
        "error: the preflight is larger than the server accepts (HTTP 413)\n",
        f"{_BASE}{URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=12)}",
    )
    actual = (exc_info.value.code, capsys.readouterr().err, captured["requests"][-1]["url"])
    assert actual == expected


def test_submit_bcl_convert_rejects_preflight_without_illumina_samples(
    tmp_path, capsys, preflight_stub
):
    """An empty preflight (library returns no rows) is a misuse — the
    bcl-convert submission needs at least one row to demultiplex.
    parser.error exits 2 before any network round-trip."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[])
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    assert "no illumina_sample rows" in capsys.readouterr().err


def test_submit_bcl_convert_rejects_non_sqlite_preflight(tmp_path, capsys, preflight_stub):
    """A library failure parsing the preflight blob (stubbed here via
    `get_illumina_sample_info` raising) surfaces as a clean parser.error
    rather than a stack trace."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(
        raises=sqlite3.DatabaseError("file is not a database"),
    )
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "preflight query failed" in err


def test_submit_bcl_convert_surfaces_missing_identifier_refusal(tmp_path, capsys, preflight_stub):
    """Tests the case where the library refuses a row missing a required
    identifier: its message, which names the offenders, reaches the operator
    verbatim."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(
        raises=ValueError(f"{ERR_CATEGORY_MISSING_IDENTIFIER}: illumina_sample_idx=3 (biosample)"),
    )
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "illumina_sample_idx=3 (biosample)" in err
    assert "verify the file is a kl-run-preflight SQLite" not in err


def test_submit_bcl_convert_resolves_replicate_rows_separately(
    monkeypatch, tmp_path, preflight_stub
):
    """Two preflight rows pointing at the same biosample_accession and
    primary_project_accession (replicates) → each is its own roster row, and
    each gets its own sequenced-sample POST."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(
        rows=[
            (1, "SAMN001", "PRJ001", []),
            # Same accession + study, different illumina_sample_idx —
            # a replicate.
            (2, "SAMN001", "PRJ001", []),
        ],
    )

    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            _roster_response(("1", 41, 7, []), ("2", 41, 7, [])),
            (201, {"sequencing_run_idx": 12}),
            (201, {"sequenced_pool_idx": 34}),
            (200, {"samples": []}),  # pool roster GET (create-missing)
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (201, {"sequenced_sample_idx": 72, "prep_sample_idx": 82}),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )

    rc = main(
        [
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 0
    # One roster row per preflight row; the route dedups its own lookups.
    (roster_body,) = _bodies_for(captured, "/biosample/resolve-roster")
    assert [r["item_id"] for r in roster_body["rows"]] == ["1", "2"]
    # Both rows still produce a sequenced-sample composer POST with the
    # row's distinct illumina_sample_idx.
    sample_bodies = _bodies_for(captured, "/sequenced-sample")
    assert sample_bodies[0]["sequenced_pool_item_id"] == "1"
    assert sample_bodies[1]["sequenced_pool_item_id"] == "2"
    # Both rows resolve to the same biosample_idx (replicate convention).
    assert sample_bodies[0]["biosample_idx"] == 41
    assert sample_bodies[1]["biosample_idx"] == 41
    # Per-row owner_idx comes from the single up-front whoami round trip.
    assert sample_bodies[0]["owner_idx"] == 99
    assert sample_bodies[1]["owner_idx"] == 99


def test_submit_bcl_convert_reports_reused_when_run_post_returns_200(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """A retry that hits an existing sequencing_run row returns 200 from
    the sequencing-run POST; the CLI summary surfaces `status: "reused"`
    so the operator can confirm the find-or-create branch."""
    import json as _json

    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            _roster_response(("1", 41, 7, [])),
            (200, {"sequencing_run_idx": 12}),
            (200, {"sequenced_pool_idx": 34}),
            (200, {"samples": []}),  # pool roster GET (create-missing)
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )

    rc = main(
        [
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 0
    summary = _json.loads(capsys.readouterr().out)
    assert summary["sequencing_run"]["status"] == "reused"
    assert summary["sequenced_pool"]["status"] == "reused"


def _bcl_argv(folder: Path, blob: Path, *extra: str) -> list[str]:
    return [
        "submit-bcl-convert",
        "--bcl-input-dir",
        str(folder),
        "--preflight-blob",
        str(blob),
        "--prep-protocol-idx",
        "7",
        *extra,
    ]


def test_submit_bcl_convert_sends_the_explicit_pool_idx(monkeypatch, tmp_path, preflight_stub):
    """--sequenced-pool-idx rides on the pool create body, and the one whoami call
    confirms a system_admin."""
    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    admin = {"kind": "human", "principal_idx": 99, "system_role": SystemRole.SYSTEM_ADMIN}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            _inspect_response(folder),
            (200, admin),
            _roster_response(("1", 41, 7, [])),
            (201, {"sequencing_run_idx": 12}),
            (201, {"sequenced_pool_idx": 8735}),
            (200, {"samples": []}),
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )
    assert main(_bcl_argv(folder, blob, "--sequenced-pool-idx", "8735")) == 0
    (pool_body,) = _bodies_for(captured, "/sequenced-pool")
    assert pool_body["sequenced_pool_idx"] == 8735
    (ticket_body,) = _bodies_for(captured, URL_WORK_TICKET_PREFIX)
    assert ticket_body["scope_target"]["sequenced_pool_idx"] == 8735


def test_submit_bcl_convert_omits_the_pool_idx_by_default(monkeypatch, tmp_path, preflight_stub):
    """Without --sequenced-pool-idx the pool body carries no idx (the server mints
    one)."""
    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            _roster_response(("1", 41, 7, [])),
            (201, {"sequencing_run_idx": 12}),
            (201, {"sequenced_pool_idx": 34}),
            (200, {"samples": []}),
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )
    assert main(_bcl_argv(folder, blob)) == 0
    (pool_body,) = _bodies_for(captured, "/sequenced-pool")
    assert "sequenced_pool_idx" not in pool_body


@pytest.mark.parametrize("system_role", [SystemRole.WET_LAB_ADMIN, "future_role", None], ids=str)
def test_submit_bcl_convert_refuses_the_explicit_pool_idx_below_system_admin(
    monkeypatch, tmp_path, capsys, preflight_stub, system_role
):
    """--sequenced-pool-idx from anyone but a system_admin (a wet_lab_admin, a role
    this CLI does not know, or none) is refused after the read-only run-folder inspect
    and whoami, so nothing is created."""
    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99, "system_role": system_role}),
        ],
    )
    with pytest.raises(SystemExit) as exc:
        main(_bcl_argv(folder, blob, "--sequenced-pool-idx", "8735"))
    assert exc.value.code == 1
    err = capsys.readouterr().err
    assert "--sequenced-pool-idx requires system_admin" in err
    assert (
        "you have no system role" if system_role is None else f"your role: {system_role}"
    ) in err
    urls = [r["url"] for r in captured["requests"]]
    assert len(urls) == 2
    assert urls[0].endswith(URL_RUN_FOLDER_INSPECT)
    assert urls[1].endswith(URL_AUTH_WHOAMI)


def test_submit_bcl_convert_refuses_a_pool_idx_outside_the_band(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """An out-of-band --sequenced-pool-idx is a parser error (exit 2) before any
    network call."""
    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(monkeypatch, captured, responses=[])
    with pytest.raises(SystemExit) as exc:
        main(_bcl_argv(folder, blob, "--sequenced-pool-idx", "0"))
    assert exc.value.code == 2
    assert "invalid --sequenced-pool-idx" in capsys.readouterr().err
    assert captured["requests"] == []


def test_submit_bcl_convert_reuses_existing_roster_samples(
    monkeypatch, tmp_path, capsys, preflight_stub
):
    """Convergent re-run: when the pool roster already holds a sample, bcl-convert
    creates NO sequenced-sample (create-missing) and reuses its prep_sample_idx in
    the work-ticket sample_map. Pins the CHANGELOG 'convergent re-run' claim."""
    import json as _json

    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),
            _roster_response(("1", 41, 7, [])),
            (200, {"sequencing_run_idx": 12}),
            (200, {"sequenced_pool_idx": 34}),
            # roster already has item "1" (biosample_idx matches the resolved 41).
            (
                200,
                {
                    "samples": [
                        {
                            "sequenced_pool_item_id": "1",
                            "prep_sample_idx": 81,
                            "sequenced_sample_idx": 71,
                            "biosample_idx": 41,
                        }
                    ]
                },
            ),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )

    rc = main(
        [
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 0
    # No sequenced-sample was CREATED (POST) — the existing one is reused.
    assert not [
        r
        for r in captured["requests"]
        if r["method"] == "POST" and r["url"].endswith("/sequenced-sample")
    ]
    # The work-ticket sample_map carries the reused prep_sample_idx.
    ticket = next(r for r in captured["requests"] if r["url"].endswith("/work-ticket"))
    assert ticket["json"]["action_context"]["sample_map"] == [
        {"prep_sample_idx": 81, "pool_item_id": "1"}
    ]
    summary = _json.loads(capsys.readouterr().out)
    assert summary["sequenced_samples"][0]["prep_sample_idx"] == 81


def test_submit_bcl_convert_rejects_relative_bcl_input_dir(capsys, preflight_stub):
    """A relative --bcl-input-dir cannot be passed through to the
    orchestrator's container bind logic safely; fail at argparse time
    rather than letting the server return 422."""
    from qiita_control_plane.cli.user import main

    blob = preflight_stub()
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                "relative/path",
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    assert "must be absolute" in capsys.readouterr().err


def test_submit_bcl_convert_relative_bcl_input_dir_rejected_locally(tmp_path, capsys):
    """The one run-folder check still worth making on this machine: shape.

    Existence and readability moved to POST /run-folder/inspect, because they
    are questions about the CLUSTER's filesystem and this machine's answer
    proves nothing about it — a path that happens to exist locally is exactly
    the failure this work removes. A relative path, though, is wrong for any
    filesystem, and catching it here costs no round trip."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                "relative/run-folder",
                "--preflight-blob",
                str(tmp_path / "unused.db"),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    assert "must be absolute" in capsys.readouterr().err


def test_submit_bcl_convert_rejects_empty_preflight_blob(tmp_path, capsys):
    """A zero-byte preflight file cannot be a kl-run-preflight SQLite."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = tmp_path / "empty.db"
    blob.write_bytes(b"")
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
            ]
        )
    assert exc_info.value.code == 2
    assert "is empty" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("label", "reason"),
    [
        ("missing run folder", "host path does not exist"),
        ("outside the roots", "host path is outside every configured ingest root"),
        ("no RunInfo.xml", "RunInfo.xml not found"),
        ("unknown serial prefix", "unknown instrument serial prefix"),
    ],
)
def test_submit_bcl_convert_surfaces_a_run_folder_rejection(
    monkeypatch, tmp_path, capsys, preflight_stub, label, reason
):
    """Every reason the run folder can be unusable now comes back from
    POST /run-folder/inspect, and the CLI exits 1 with the server's message.

    The reasons themselves are the route's to produce and are pinned there
    (`tests/routes/test_run_folder.py`) against real folders; what this pins is
    that the CLI makes that call FIRST and mints nothing when it fails. A
    PacBio folder handed to bcl-convert lands in the `unknown serial prefix`
    row — the vendored table filters PacBio out, by design, since bcl-convert
    is Illumina-only."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[(422, {"detail": {"reason": reason, "path": str(folder)}})],
    )

    rc = main(
        [
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 1, label
    assert reason in capsys.readouterr().err
    # Inspect is the only call: nothing was minted before the folder was known
    # to be usable.
    assert [urlsplit(r["url"]).path for r in captured["requests"]] == [URL_RUN_FOLDER_INSPECT]


def test__read_preflight_rows_round_trips_library_records(preflight_stub):
    """Tests the case where the library returns a sample with secondary projects:
    the reader carries each record over as a ref."""
    import argparse

    from qiita_control_plane.cli.user.pool import _PreflightRow, _read_preflight_rows

    blob = preflight_stub(rows=[(7, "SAMN001", "PRJ001", ["PRJ002", "PRJ003"])])
    rows = _read_preflight_rows(blob.read_bytes(), blob, argparse.ArgumentParser())
    expected = [
        _PreflightRow(
            illumina_sample_idx=7,
            refs=SampleRefs(
                BiosampleRef(biosample_accession="SAMN001"),
                StudyRef(bioproject_accession="PRJ001"),
                (StudyRef(bioproject_accession="PRJ002"), StudyRef(bioproject_accession="PRJ003")),
            ),
        )
    ]
    assert rows == expected


@pytest.fixture
def illumina_preflight(tmp_path, set_preflight_identifiers):
    """Build a real Illumina pre-flight with run_preflight's own CSV loader (the
    sheet is kl-run-preflight's `good_standard_metagv100_wo_replicates.csv`), so
    the reader meets the true schema and the real `get_illumina_sample_info`.

    The two kinds name the identifier set on every sample and every project; the
    default names each by accession, and None leaves that side unset.
    """
    from run_preflight.legacy.api import migrate_legacy_csv_to_db_file

    def _build(
        biosample_kind: InputSampleIdentifierKind | None = "biosample_accession",
        project_kind: ProjectIdentifierKind | None = "bioproject_accession",
    ) -> Path:
        db = tmp_path / "illumina.db"
        migrate_legacy_csv_to_db_file(str(_ILLUMINA_CSV), str(db))
        set_preflight_identifiers(db, biosample_kind=biosample_kind, project_kind=project_kind)
        return db

    return _build


@pytest.mark.parametrize(
    ("biosample_kind", "project_kind", "biosample_refs", "project_ref"),
    [
        (
            "biosample_accession",
            "bioproject_accession",
            [BiosampleRef(biosample_accession=f"BIO_sample.{i}") for i in (1, 2, 3)],
            StudyRef(bioproject_accession="PRJNA99999"),
        ),
        (
            "biosample_export_entity_id",
            "study_export_entity_id",
            [BiosampleRef(export_entity_id=f"QB{i}") for i in (1, 2, 3)],
            StudyRef(export_entity_id="QS1"),
        ),
    ],
    ids=["accessions", "export-ids-only"],
)
def test__read_preflight_rows_reads_a_real_preflight(
    illumina_preflight, biosample_kind, project_kind, biosample_refs, project_ref
):
    """Tests the case where a real pre-flight names its entities by accessions,
    or by export IDs alone: each row carries the identifiers the sheet gives."""
    import argparse

    from qiita_control_plane.cli.user.pool import _PreflightRow, _read_preflight_rows

    db = illumina_preflight(biosample_kind, project_kind)
    rows = _read_preflight_rows(db.read_bytes(), db, argparse.ArgumentParser())
    expected = [
        _PreflightRow(illumina_sample_idx=idx, refs=SampleRefs(biosample, project_ref, ()))
        for idx, biosample in zip((1, 2, 3), biosample_refs, strict=True)
    ]
    assert rows == expected


def test__read_preflight_rows_refuses_a_missing_identifier(illumina_preflight, capsys):
    """Tests the case where a biosample carries no identifier: the library refuses
    it, and the operator sees the row, not a traceback."""
    import argparse

    from qiita_control_plane.cli.user.pool import _read_preflight_rows

    project_only = illumina_preflight(biosample_kind=None)
    with pytest.raises(SystemExit) as exc_info:
        _read_preflight_rows(project_only.read_bytes(), project_only, argparse.ArgumentParser())
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert f"{ERR_CATEGORY_MISSING_IDENTIFIER}: illumina_sample_idx=1 (biosample)" in err


def test__read_preflight_rows_overlong_identifier(
    illumina_preflight, set_overlong_matrix_tube_ids, overlong_tube_message, capsys
):
    """Tests the case where a sample's identifier is longer than its ref allows: the
    operator sees the sample and the field as one stderr line, not a traceback."""
    db = illumina_preflight()
    set_overlong_matrix_tube_ids(db)
    with pytest.raises(SystemExit) as exc_info:
        _read_preflight_rows(db.read_bytes(), db, argparse.ArgumentParser())
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert f"sample_idx 1: {overlong_tube_message}" in err


def test_submit_bcl_convert_records_no_host_refs(monkeypatch, tmp_path, capsys, preflight_stub):
    """bcl-convert only demultiplexes the run: no sequenced-sample composer POST
    carries a host reference, and the summary carries no host-filter intent either.
    Host filtering is decided later at submit-host-filter-pool, from each sample's
    own metadata — bcl-convert has nothing to say about it."""
    import json as _json

    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", []), (2, "SAMN002", "PRJ001", [])])
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # run-folder inspect (RunInfo.xml is read server-side now)
            _inspect_response(folder),
            (200, {"kind": "human", "principal_idx": 99}),  # whoami
            _roster_response(("1", 41, 70, []), ("2", 42, 70, [])),
            (201, {"sequencing_run_idx": 12}),
            (201, {"sequenced_pool_idx": 34}),
            (200, {"samples": []}),  # pool roster GET (create-missing)
            (201, {"sequenced_sample_idx": 71, "prep_sample_idx": 81}),
            (201, {"sequenced_sample_idx": 72, "prep_sample_idx": 82}),
            (202, {"work_ticket_idx": 56, "state": "pending"}),
        ],
    )

    rc = main(
        [
            "--base-url",
            _BASE,
            "submit-bcl-convert",
            "--bcl-input-dir",
            str(folder),
            "--preflight-blob",
            str(blob),
            "--prep-protocol-idx",
            "7",
        ]
    )
    assert rc == 0
    # No host-reference readiness GET is made — bcl-convert does not host-filter.
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]
    sample_posts = [
        r for r in captured["requests"] if r["method"] == "POST" and "sequenced-sample" in r["url"]
    ]
    for post in sample_posts:
        assert "host_rype_reference_idx" not in post["json"]
        assert "host_minimap2_reference_idx" not in post["json"]
    # Summary still echoes the per-project human_filtering flag for reference.
    summary = _json.loads(capsys.readouterr().out)
    by_illumina = {s["illumina_sample_idx"]: s for s in summary["sequenced_samples"]}
    # No host-filter intent is carried anywhere — not a reference, not a flag.
    assert "human_filtering" not in by_illumina[1]
    assert "host_rype_reference_idx" not in by_illumina[1]


def test_submit_bcl_convert_rejects_host_ref_args(monkeypatch, tmp_path, capsys, preflight_stub):
    """submit-bcl-convert no longer accepts host-reference args — they belong to
    submit-host-filter-pool. argparse rejects the unknown flag (exit 2)."""
    from qiita_control_plane.cli.user import main

    folder = _seed_bcl_folder(tmp_path, "230101_A00123_0001_BHXYZ")
    blob = preflight_stub(rows=[(1, "SAMN001", "PRJ001", [])])
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "--base-url",
                _BASE,
                "submit-bcl-convert",
                "--bcl-input-dir",
                str(folder),
                "--preflight-blob",
                str(blob),
                "--prep-protocol-idx",
                "7",
                "--host-rype-reference",
                *fake_reference(7),
            ]
        )
    assert exc_info.value.code == 2
    assert "--host-rype-reference" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# submit-host-filter-pool
# ---------------------------------------------------------------------------
# Fans out one read-mask/1.0.0 ticket per pool sample over the reads
# bcl-convert already stored — this command does NOT parse FASTQ or re-store
# reads. The flow makes GET the pool sample-list, GET /reference/{idx} +
# GET /reference/{idx}/index per given host reference, GET /sequencing-run,
# then one POST /work-ticket per resolved sample — stubbed with the same
# multi-response queue as submit-bcl-convert.


def _ref_active_body(reference_idx=7):
    return {
        "reference_idx": reference_idx,
        "name": "human-t2t",
        "version": "v2.0",
        "kind": "sequence_reference",
        "status": "active",
        "is_host": True,
        "created_by_idx": 1,
        "created_at": "2026-06-16T00:00:00Z",
    }


def _both_indexes_body(reference_idx=7):
    return [
        {
            "reference_index_idx": 1,
            "reference_idx": reference_idx,
            "index_type": "rype",
            "fs_path": "/derived/7/rype/index.ryxdi",
            "params": {},
            "created_at": "2026-06-16T00:00:00Z",
        },
        {
            "reference_index_idx": 2,
            "reference_idx": reference_idx,
            "index_type": "minimap2",
            "fs_path": "/derived/7/minimap2/index.mmi",
            "params": {},
            "created_at": "2026-06-16T00:00:00Z",
        },
    ]


def _hf(outcome, *, rype=None, minimap2=None, host=9606):
    """A roster `host_filter` block — what the server resolved for one sample.

    The CLI no longer decides host filtering; it reads this. So the tests below
    drive the submit path by choosing what the SAMPLE resolves to, not by choosing
    a flag — which is the whole point of the change.
    """
    return {
        "outcome": outcome,
        "host_term_idx": host if outcome == "filter" else None,
        "rype_reference_idx": rype,
        "minimap2_reference_idx": minimap2,
        "reason": f"test: {outcome}",
    }


def _hf_filter(rype=7, minimap2=None, host=9606):
    return _hf("filter", rype=rype, minimap2=minimap2, host=host)


_HF_PASS_THROUGH = _hf("pass_through")
_HF_CONTROL = _hf("control")
_HF_UNRESOLVED = _hf("unresolved")


def _pool_samples_body(samples):
    """samples: list of (sequenced_sample_idx, prep_sample_idx, pool_item_id[,
    host_filter][, has_read_mask_ticket]).

    Host references are not a sample property and are no longer chosen at submit
    time either: each roster row carries the RESOLVED host filtering the server
    derived from that sample's own `host_taxon_id` metadata. Supply it as the 4th
    tuple entry (see `_hf_filter` / `_HF_PASS_THROUGH` / `_HF_CONTROL` /
    `_HF_UNRESOLVED`); it defaults to a plain human FILTER against rype 7, which is
    what the overwhelming majority of these tests want.

    A 4th entry of None means the roster carried NO resolution — an older server —
    which the submit path refuses rather than guessing what to deplete.
    """

    def _resolve(entry):
        # 4th tuple entry: the sample's resolved host_filter block. Three shapes:
        #   absent      -> a plain human FILTER against rype 7 (the common case).
        #   True/False  -> shorthand for FILTER-against-7 / PASS_THROUGH. This is
        #                  the OLD `human_filtering` intent bool; the same tuples
        #                  now mean "resolves to filter / pass-through", so the
        #                  legacy tests read as before but exercise resolution.
        #   a dict      -> an explicit _hf(...) block (control, unresolved, etc.).
        if len(entry) <= 3:
            return _hf_filter()
        val = entry[3]
        if val is True:
            return _hf_filter()
        if val is False:
            return _HF_PASS_THROUGH
        return val  # explicit block (or None, for the older-server case)

    def _row(entry):
        ss, ps, item = entry[0], entry[1], entry[2]
        return {
            "sequenced_sample_idx": ss,
            "prep_sample_idx": ps,
            "sequenced_pool_item_id": item,
            "host_filter": _resolve(entry),
            # 5th tuple entry → has_read_mask_ticket (default False = no ticket).
            "has_read_mask_ticket": entry[4] if len(entry) > 4 else False,
        }

    return {
        "samples": [_row(e) for e in samples],
        "count": len(samples),
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }


def _seq_run_body(*, sequencing_run_idx=3, instrument_model="NextSeq 550"):
    """A GET /sequencing-run/{idx} response body. The CLI only reads
    instrument_model; the rest mirrors the SequencingRunResponse shape."""
    return {
        "sequencing_run_idx": sequencing_run_idx,
        "instrument_run_id": "run-001",
        "platform": "illumina",
        "instrument_model": instrument_model,
        "instrument_serial": None,
        "run_performed_at": None,
        "extra_metadata": None,
        "created_by_idx": 1,
        "created_at": "2026-06-16T00:00:00Z",
        "retired": False,
        "retired_by_idx": None,
        "retired_at": None,
        "retire_reason": None,
    }


def _run_submit_host_filter_pool(
    *,
    run=3,
    pool=5,
    rype=None,
    minimap2=None,
    syndna=None,
    force=False,
    only_missing=False,
    dry_run=False,
):
    from qiita_control_plane.cli.user import main

    argv = [
        "submit-host-filter-pool",
        "--sequencing-run-idx",
        str(run),
        "--sequenced-pool-idx",
        str(pool),
    ]
    if rype is not None:
        argv += ["--host-rype-reference", *fake_reference(rype)]
    if minimap2 is not None:
        argv += ["--host-minimap2-reference", *fake_reference(minimap2)]
    if syndna is not None:
        argv += ["--syndna-reference", *fake_reference(syndna)]
    if force:
        argv += ["--force"]
    if only_missing:
        argv += ["--only-missing"]
    if dry_run:
        argv += ["--dry-run"]
    return main(argv)


def test_submit_host_filter_pool_pacbio_run_with_no_protocol_facts_aborts(monkeypatch, capsys):
    """REGRESSION. A PacBio run whose roster carries no `sheet_type` means the server
    could not parse the pool's stored pre-flight — NOT that the pool is Illumina.

    Without this guard the submit infers "not PacBio" from the ABSENCE of sheet_type,
    takes the Illumina branch, and writes `lima_enabled: false, syndna_enabled: false`
    onto every ticket: a case-5 pool masked with no lima and no syndna, whose spike-in
    count is then structurally zero. It is caught today only incidentally (the same bad
    blob nulls human_filtering), and that backstop is --force-bypassable and disappears
    when human_filtering moves to sample metadata. So this keys on the run's `platform`,
    and NO ticket may be posted."""
    captured: dict = {}
    run_body = _seq_run_body(instrument_model="Revio")
    run_body["platform"] = "pacbio_smrt"
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # roster: samples carry human_filtering but NO sheet_type (blob unparseable)
            (200, _pool_samples_body([(100, 1000, "1", False), (101, 1001, "2", False)])),
            (200, run_body),
        ],
    )
    with pytest.raises(SystemExit) as exc:
        _run_submit_host_filter_pool(run=3, pool=5)
    assert exc.value.code == 1
    err = capsys.readouterr().err
    assert "is PacBio" in err
    assert "could not be parsed" in err
    # and nothing was submitted
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_pacbio_no_facts_not_bypassable_by_force(monkeypatch, capsys):
    """--force turns host filtering off deliberately; it must NOT also let a PacBio pool
    be masked with lima and syndna silently off."""
    captured: dict = {}
    run_body = _seq_run_body(instrument_model="Revio")
    run_body["platform"] = "pacbio_smrt"
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "1", False)])),
            (200, run_body),
        ],
    )
    with pytest.raises(SystemExit) as exc:
        _run_submit_host_filter_pool(run=3, pool=5, force=True)
    assert exc.value.code == 1
    assert "--force does not bypass this" in capsys.readouterr().err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_pacbio_sets_qc_adapter_enabled_false(monkeypatch):
    """A PacBio absquant pool: each read-mask ticket carries qc_adapter_enabled=False
    — HiFi carries no Illumina adapters, so QC skips the adapter trim (SMRTbell +
    Twist are handled by the instrument and lima). syndna_enabled is True (absquant),
    lima_enabled False (no twist adaptor). The Illumina case (qc_adapter_enabled=True)
    is covered by the fan-out test below."""
    captured: dict = {}
    run_body = _seq_run_body(instrument_model="Revio")
    run_body["platform"] = "pacbio_smrt"
    # Seawater pass-through host; absquant sheet_type; no twist adaptor (lima off).
    roster = _pool_samples_body([(100, 1000, "1", False)])
    for row in roster["samples"]:
        row["sheet_type"] = "pacbio_absquant"
        row["twist_adaptor_id"] = None
        row["syndna_is_twisted"] = None
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, roster),
            (200, run_body),
            (200, _ref_active_body(reference_idx=14)),  # syndna reference (readiness check)
            (200, [_both_indexes_body(reference_idx=14)[1]]),  # its minimap2 index
            (202, {"work_ticket_idx": 900}),
        ],
    )
    rc = _run_submit_host_filter_pool(syndna=14)
    assert rc == 0
    post = next(r for r in captured["requests"] if r["method"] == "POST")
    ctx = post["json"]["action_context"]
    assert ctx["qc_adapter_enabled"] is False  # PacBio: QC does not trim adapters
    assert ctx["syndna_enabled"] is True  # absquant
    assert ctx["lima_enabled"] is False  # no twist adaptor
    assert ctx["host_filter_enabled"] is False  # seawater pass-through
    assert ctx["syndna_reference_idx"] == 14  # the reference `--syndna-reference` named


def test_submit_host_filter_pool_fans_out_one_ticket_per_sample(monkeypatch, capsys):
    """Two samples, host-filtered against the submission's rype reference 7 →
    two read-mask/1.0.0 POSTs, each with host_filter_enabled against that
    reference, the run's instrument_model forwarded, and scoped to the sample's
    prep_sample_idx. The rype reference is pre-flighted exactly once (at
    submission, not per-sample). Reads were stored by ingest, so no fastq paths
    ride in the context."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", True), (101, 1001, "11", True)])),
            (200, _seq_run_body(instrument_model="NextSeq 550")),  # run metadata
            (200, _ref_active_body()),  # rype reference 7 (pre-flighted once)
            (200, _both_indexes_body()),  # its index list (carries rype)
            (202, {"work_ticket_idx": 900}),
            (202, {"work_ticket_idx": 901}),
        ],
    )

    rc = _run_submit_host_filter_pool()
    assert rc == 0

    # The shared rype reference is GET-pre-flighted once, not once per sample.
    ref_gets = [
        r for r in captured["requests"] if r["method"] == "GET" and "/reference/" in r["url"]
    ]
    assert len([r for r in ref_gets if r["url"].endswith("/reference/7")]) == 1

    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 2
    by_prep = {p["json"]["scope_target"]["prep_sample_idx"]: p["json"] for p in posts}
    assert set(by_prep) == {1000, 1001}
    for prep_idx in (1000, 1001):
        body = by_prep[prep_idx]
        assert body["action_id"] == "read-mask"
        assert body["action_version"] == "1.0.0"
        assert body["scope_target"] == {"kind": "prep_sample", "prep_sample_idx": prep_idx}
        ctx = body["action_context"]
        assert ctx["host_filter_enabled"] is True
        # Illumina (short-read): QC trims adapters against the default set.
        assert ctx["qc_adapter_enabled"] is True
        assert ctx["host_rype_reference_idx"] == 7
        # minimap2 not recorded → its key is omitted (rype-only host filter).
        assert "host_minimap2_reference_idx" not in ctx
        assert ctx["instrument_model"] == "NextSeq 550"
        # Reads were stored by ingest; no fastq paths ride in the context.
        assert "fastq_path" not in ctx
        assert "reverse_fastq_path" not in ctx


def test_submit_host_filter_pool_one_failure_does_not_strand_the_rest(monkeypatch, capsys):
    """A 5xx on one sample's POST is recorded and the fan-out CONTINUES — every
    other sample is still attempted (the fan-out-fragility fix). The command
    exits non-zero and the printed summary lists the submitted and the failed
    samples."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (
                200,
                _pool_samples_body(
                    [
                        (100, 1000, "10", True),
                        (101, 1001, "11", True),
                        (102, 1002, "12", True),
                    ]
                ),
            ),
            (200, _seq_run_body()),  # run metadata (read before the ref preflight)
            (200, _ref_active_body()),  # rype reference 7 (pre-flighted once)
            (200, _both_indexes_body()),  # its index list
            (202, {"work_ticket_idx": 900}),  # sample 1000 → ok
            (502, {"detail": "bad gateway"}),  # sample 1001 → transient 5xx
            (202, {"work_ticket_idx": 902}),  # sample 1002 → ok (NOT stranded)
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1

    # All three samples were attempted — the 1001 failure did not abort 1002.
    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert [p["json"]["scope_target"]["prep_sample_idx"] for p in posts] == [1000, 1001, 1002]

    summary = json.loads(capsys.readouterr().out)
    assert summary["samples_submitted"] == 2
    assert summary["samples_failed"] == 1
    assert summary["samples_skipped_existing"] == 0
    assert [f["prep_sample_idx"] for f in summary["failed"]] == [1001]
    assert summary["failed"][0]["status_code"] == 502


def test_submit_host_filter_pool_only_missing_skips_ticketed_samples(monkeypatch, capsys):
    """--only-missing submits only samples with no existing read-mask ticket
    (roster has_read_mask_ticket flag), so a re-run fills a partially-submitted
    pool without duplicating the samples already handled."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (
                200,
                _pool_samples_body(
                    [
                        (100, 1000, "10", True, True),  # already ticketed → skip
                        (101, 1001, "11", True, False),  # missing → submit
                        (102, 1002, "12", True, True),  # already ticketed → skip
                    ]
                ),
            ),
            (200, _seq_run_body()),
            (200, _ref_active_body()),
            (200, _both_indexes_body()),
            (202, {"work_ticket_idx": 900}),  # only the one missing sample
        ],
    )

    rc = _run_submit_host_filter_pool(only_missing=True)
    assert rc == 0

    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert [p["json"]["scope_target"]["prep_sample_idx"] for p in posts] == [1001]

    summary = json.loads(capsys.readouterr().out)
    assert summary["samples_submitted"] == 1
    assert summary["samples_skipped_existing"] == 2
    assert summary["samples_failed"] == 0


def test_submit_host_filter_pool_only_missing_all_present_no_posts(monkeypatch, capsys):
    """--only-missing on a fully-ticketed pool submits nothing and exits 0."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (
                200,
                _pool_samples_body([(100, 1000, "10", True, True), (101, 1001, "11", True, True)]),
            ),
        ],
    )

    rc = _run_submit_host_filter_pool(only_missing=True)
    assert rc == 0
    assert [r for r in captured["requests"] if r["method"] == "POST"] == []
    summary = json.loads(capsys.readouterr().out)
    assert summary["samples_submitted"] == 0
    assert summary["samples_skipped_existing"] == 2


def test_submit_host_filter_pool_two_reference_forwards_both(monkeypatch):
    """A sample that resolves to a two-stage profile (rype 7 + minimap2 8) →
    each reference is pre-flighted (reference + its index) and both flow into the
    per-sample action_context. The references come from the resolution, not a
    flag."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", _hf_filter(rype=7, minimap2=8))])),
            (200, _seq_run_body(instrument_model="NovaSeq 6000")),
            (200, _ref_active_body(reference_idx=7)),  # rype reference
            (200, [_both_indexes_body()[0]]),  # rype-only index list
            (200, _ref_active_body(reference_idx=8)),  # minimap2 reference
            (200, [_both_indexes_body(reference_idx=8)[1]]),  # minimap2-only index list
            (202, {"work_ticket_idx": 900}),
        ],
    )

    rc = _run_submit_host_filter_pool()
    assert rc == 0
    post = next(r for r in captured["requests"] if r["method"] == "POST")
    ctx = post["json"]["action_context"]
    assert ctx["host_filter_enabled"] is True
    assert ctx["qc_adapter_enabled"] is True  # Illumina short-read: QC adapter trim on
    assert ctx["host_rype_reference_idx"] == 7
    assert ctx["host_minimap2_reference_idx"] == 8
    assert ctx["instrument_model"] == "NovaSeq 6000"


def test_submit_host_filter_pool_no_refs_is_passthrough(monkeypatch):
    """Omitting both host-ref args → every sample gets a QC-only ticket with
    host_filter_enabled=False and no reference keys. With no host ref given, NO
    reference is pre-flighted."""
    # No host ref applied → every sample's intake intent must be not-human-filtered.
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", False)])),
            (200, _seq_run_body(instrument_model="NextSeq 550")),
            (202, {"work_ticket_idx": 900}),
        ],
    )

    rc = _run_submit_host_filter_pool()
    assert rc == 0
    # No /reference/ pre-flight GET at all when nothing is host-filtered.
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]
    post = next(r for r in captured["requests"] if r["method"] == "POST")
    ctx = post["json"]["action_context"]
    assert ctx["host_filter_enabled"] is False
    assert "host_rype_reference_idx" not in ctx
    assert "host_minimap2_reference_idx" not in ctx


def test_submit_host_filter_pool_applies_ref_to_every_sample(monkeypatch):
    """The submission's host reference applies uniformly across the whole pool:
    every sample's ticket is host_filter_enabled against the given rype 7, and
    the reference is pre-flighted exactly once at submission."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", True), (101, 1001, "11", True)])),
            (200, _seq_run_body(instrument_model="NextSeq 550")),
            (200, _ref_active_body()),  # rype reference 7
            (200, _both_indexes_body()),
            (202, {"work_ticket_idx": 900}),
            (202, {"work_ticket_idx": 901}),
        ],
    )

    rc = _run_submit_host_filter_pool()
    assert rc == 0
    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    by_prep = {
        p["json"]["scope_target"]["prep_sample_idx"]: p["json"]["action_context"] for p in posts
    }
    assert by_prep[1000]["host_filter_enabled"] is True
    assert by_prep[1000]["host_rype_reference_idx"] == 7
    assert by_prep[1001]["host_filter_enabled"] is True
    assert by_prep[1001]["host_rype_reference_idx"] == 7
    ref_gets = [
        r for r in captured["requests"] if r["method"] == "GET" and "/reference/" in r["url"]
    ]
    assert len([r for r in ref_gets if r["url"].endswith("/reference/7")]) == 1


def test_submit_host_filter_pool_instrument_model_absent_omitted(monkeypatch):
    """When the run records no instrument_model (null), the per-sample context
    omits the key — QC then defaults polyG OFF."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", True)])),
            (200, _seq_run_body(instrument_model=None)),
            (200, _ref_active_body()),
            (200, _both_indexes_body()),
            (202, {"work_ticket_idx": 900}),
        ],
    )

    rc = _run_submit_host_filter_pool()
    assert rc == 0
    post = next(r for r in captured["requests"] if r["method"] == "POST")
    assert "instrument_model" not in post["json"]["action_context"]


def test_submit_host_filter_pool_minimap2_without_rype_errors(monkeypatch, capsys):
    """--host-minimap2-reference without --host-rype-reference is rejected
    before any network call (minimap2 is the optional second stage, never
    standalone)."""
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool(minimap2=8)
    assert exc_info.value.code == 2
    assert "--host-minimap2-reference requires --host-rype-reference" in (capsys.readouterr().err)


def test_submit_host_filter_pool_reference_not_active_no_posts(monkeypatch, capsys):
    captured: dict = {}
    inactive = _ref_active_body()
    inactive["status"] = "indexing"
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", True)])),
            (200, _seq_run_body()),
            (200, inactive),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1
    assert "not active" in capsys.readouterr().err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_rype_ref_missing_rype_index_no_posts(monkeypatch, capsys):
    """The given rype reference is active but carries no rype index →
    abort before any ticket (only a minimap2 index present here)."""
    captured: dict = {}
    minimap2_only = [_both_indexes_body()[1]]
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", True)])),
            (200, _seq_run_body()),
            (200, _ref_active_body()),
            (200, minimap2_only),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert "rype" in err
    # The reference came from the resolved profile, not a flag, so the message
    # points there — telling the operator to check a flag they never passed would
    # be a wrong lead.
    assert "host_filter_profile" in err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_minimap2_ref_missing_minimap2_index_no_posts(monkeypatch, capsys):
    """A two-stage profile whose minimap2 reference is active but carries no
    minimap2 index → abort before any ticket (the rype reference passed first)."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", _hf_filter(rype=7, minimap2=8))])),
            (200, _seq_run_body()),  # run GET (read before the ref preflight)
            (200, _ref_active_body(reference_idx=7)),  # rype reference OK
            (200, [_both_indexes_body()[0]]),  # rype index present
            (200, _ref_active_body(reference_idx=8)),  # minimap2 reference active
            (200, [_both_indexes_body(reference_idx=8)[0]]),  # but only a rype index
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert "minimap2" in err
    assert "host_filter_profile" in err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


# ---------------------------------------------------------------------------
# submit-host-filter-pool: the fail-closed refusals (+ --force override)
# ---------------------------------------------------------------------------
# Host filtering is resolved per sample now, not chosen on the command line, so
# the guard is no longer "does the operator's flag match intent" — it is "can
# every sample be placed, and does the pool have a single host for its blanks".


def test_submit_host_filter_pool_unresolved_sample_aborts_no_posts(monkeypatch, capsys):
    """One sample the server could not resolve (a host we cannot name) aborts the
    whole submission with zero POSTs, and the message names the sample and points
    at the per-biosample patch. Refusing beats masking it against the wrong thing
    — or nothing."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10"), (101, 1001, "11", _HF_UNRESOLVED)])),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert "no resolvable host" in err
    assert "11" in err
    assert "backfill" not in err
    assert "patch-metadata-by-unique-field" in err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_multi_host_aborts_no_posts(monkeypatch, capsys):
    """A pool whose samples resolve to two different hosts has no single answer for
    its blanks, so it aborts before any ticket and points at the single-host-subset
    escape. Names the samples that established the competing hosts."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (
                200,
                _pool_samples_body(
                    [
                        (100, 1000, "10", _hf_filter(rype=7, host=9606)),
                        (101, 1001, "11", _hf_filter(rype=9, host=10090)),
                    ]
                ),
            ),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool()
    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert "more than one host" in err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]


def test_submit_host_filter_pool_host_ref_without_force_is_an_error(monkeypatch, capsys):
    """A --host-rype-reference with NO --force is rejected up front: the
    references are resolved from metadata now, so a bare flag would either be a
    silent no-op or a surprise override. Neither is acceptable, so it errors."""
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    with pytest.raises(SystemExit) as exc_info:
        _run_submit_host_filter_pool(rype=7)
    assert exc_info.value.code == 2
    assert "overrides" in capsys.readouterr().err


def test_submit_host_filter_pool_force_overrides_resolution_pool_wide(monkeypatch, capsys):
    """--force ignores what the samples resolve to and applies the given reference
    to EVERY sample, blanks included. The escape hatch for wrong or absent
    metadata. Here the roster says pass-through, but --force filters anyway."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", False), (101, 1001, "11", _HF_CONTROL)])),
            (200, _seq_run_body()),
            (200, _ref_active_body()),
            (200, _both_indexes_body()),
            (202, {"work_ticket_idx": 900}),
            (202, {"work_ticket_idx": 901}),
        ],
    )

    rc = _run_submit_host_filter_pool(rype=7, force=True)
    assert rc == 0
    assert "--force" in capsys.readouterr().err
    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 2
    for post in posts:
        ctx = post["json"]["action_context"]
        assert ctx["host_filter_enabled"] is True
        assert ctx["host_rype_reference_idx"] == 7


def test_submit_host_filter_pool_force_sends_both_named_references(monkeypatch, capsys):
    """--force with --host-rype-reference and --host-minimap2-reference sends the
    reference_idx of each reference the flags name."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (200, _pool_samples_body([(100, 1000, "10", False)])),
            (200, _seq_run_body(instrument_model="NovaSeq 6000")),
            (200, _ref_active_body(reference_idx=7)),  # rype reference
            (200, [_both_indexes_body()[0]]),  # rype-only index list
            (200, _ref_active_body(reference_idx=8)),  # minimap2 reference
            (200, [_both_indexes_body(reference_idx=8)[1]]),  # minimap2-only index list
            (202, {"work_ticket_idx": 900}),
        ],
    )

    rc = _run_submit_host_filter_pool(rype=7, minimap2=8, force=True)
    assert rc == 0
    post = next(r for r in captured["requests"] if r["method"] == "POST")
    ctx = post["json"]["action_context"]
    assert ctx["host_rype_reference_idx"] == 7
    assert ctx["host_minimap2_reference_idx"] == 8


def test_submit_host_filter_pool_dry_run_resolves_but_posts_nothing(monkeypatch, capsys):
    """--dry-run resolves the pool and prints the plan, then exits before any
    write — the roster GET and the run GET happen (both reads, needed to resolve and
    to run the PacBio no-facts refusal), but NO host-ref pre-flight GET and NO POST.
    The way to look before leaping."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            # A sample, then two controls (a blank and a positive control, say)
            (
                200,
                _pool_samples_body(
                    [
                        (100, 1000, "10"),
                        (101, 1001, "11", _HF_CONTROL),
                        (102, 1002, "12", _HF_CONTROL),
                    ]
                ),
            ),
            (200, _seq_run_body()),  # the run GET, now read before the dry-run return
        ],
    )

    rc = _run_submit_host_filter_pool(dry_run=True)
    assert rc == 0
    err = capsys.readouterr().err
    assert "DRY RUN" in err
    assert "(incl. 2 control(s), inheriting the pool's host)" in err
    assert not [r for r in captured["requests"] if r["method"] == "POST"]
    # Reads only — no reference readiness GET (that is a write-path preflight).
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]


# ---------------------------------------------------------------------------
# submit-block-mask-pool
# ---------------------------------------------------------------------------
# A THIN client: host filtering is resolved PER SAMPLE server-side, so the CLI does
# NO roster GET, no client-side resolution, no uniformity refusal, and no host-ref
# readiness preflight. It validates host-ref argument coherence (minimap2⇒rype; a
# host ref requires --force) and POSTs ONE BlockMaskPlanRequest to block-mask-plan.


def _run_submit_block_mask_pool(
    *, run=3, pool=5, rype=None, minimap2=None, force=False, only_missing=False
):
    from qiita_control_plane.cli.user import main

    argv = [
        "submit-block-mask-pool",
        "--sequencing-run-idx",
        str(run),
        "--sequenced-pool-idx",
        str(pool),
    ]
    if rype is not None:
        argv += ["--host-rype-reference", *fake_reference(rype)]
    if minimap2 is not None:
        argv += ["--host-minimap2-reference", *fake_reference(minimap2)]
    if force:
        argv += ["--force"]
    if only_missing:
        argv += ["--only-missing"]
    return main(argv)


def test_submit_block_mask_pool_single_plan_call_passthrough(monkeypatch, capsys):
    """No host reference: exactly ONE POST to the block-mask-plan endpoint (no
    roster GET, no per-sample fan-out, no host-ref preflight), carrying the null
    host refs + force=False + only_missing. The server resolves per sample."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (202, {"blocks_created": 1, "samples_planned": 2, "partitions": [], "blocks": []}),
        ],
    )
    rc = _run_submit_block_mask_pool()
    assert rc == 0

    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 1
    assert posts[0]["url"].endswith("/sequenced-pool/5/block-mask-plan")
    assert posts[0]["json"] == {
        "host_rype_reference_idx": None,
        "host_minimap2_reference_idx": None,
        "force": False,
        "only_missing": False,
    }
    # Thin client: no roster GET, no host-ref preflight GETs at all.
    assert [r["method"] for r in captured["requests"]] == ["POST"]
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]


def test_submit_block_mask_pool_force_posts_override(monkeypatch, capsys):
    """--force with a host reference: ONE POST carrying the override host ref +
    force=True. The server (not the CLI) checks reference readiness, so there is
    still no client-side reference preflight GET."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (202, {"blocks_created": 2, "samples_planned": 2, "partitions": [], "blocks": []}),
        ],
    )
    rc = _run_submit_block_mask_pool(rype=7, force=True, only_missing=True)
    assert rc == 0

    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 1
    assert posts[0]["json"] == {
        "host_rype_reference_idx": 7,
        "host_minimap2_reference_idx": None,
        "force": True,
        "only_missing": True,
    }
    assert [r["method"] for r in captured["requests"]] == ["POST"]
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]


def test_submit_block_mask_pool_host_ref_without_force_errors(monkeypatch, capsys):
    """A host reference without --force is a rejected override (parser.error → exit
    2), before any network call — resolution is per-sample server-side now, so a
    bare reference override that would silently do nothing is refused."""
    captured: dict = {}
    _stub_multi_response(monkeypatch, captured, responses=[])
    with pytest.raises(SystemExit):
        _run_submit_block_mask_pool(rype=7)
    assert not captured["requests"]


def test_submit_block_mask_pool_minimap2_without_rype_errors(capsys):
    """argparse-time coherence: minimap2 requires rype (exit 2), before any call."""
    with pytest.raises(SystemExit):
        _run_submit_block_mask_pool(minimap2=9)


# ---------------------------------------------------------------------------
# pool-completion (two-idx GET read command)
# ---------------------------------------------------------------------------


def test_pool_completion_issues_get_against_run_and_pool(monkeypatch):
    """pool-completion GETs the run+pool-scoped completion route and returns the
    decoded body (exit 0)."""
    import httpx as _httpx
    from qiita_common.api_paths import URL_SEQUENCED_POOL_COMPLETION

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        return _httpx.Response(
            200,
            json={"sequenced_pool_idx": 5, "complete": False},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(
        [
            "pool-completion",
            "--sequencing-run-idx",
            "3",
            "--sequenced-pool-idx",
            "5",
        ]
    )
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"].endswith(
        URL_SEQUENCED_POOL_COMPLETION.format(sequencing_run_idx=3, sequenced_pool_idx=5)
    )


def test_pool_completion_requires_both_idxs(capsys):
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["pool-completion", "--sequencing-run-idx", "3"])
    assert exc_info.value.code == 2
    assert "--sequenced-pool-idx" in capsys.readouterr().err


def test_pool_completion_help_uses_current_labels(capsys):
    """The --help text names the ingest, demux (bcl-convert or golay-demux) and
    host-masking (read-mask) stages, not the retired prep-generation /
    GenPrepFileJob labels."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc:
        main(["pool-completion", "--help"])
    assert exc.value.code == 0
    # argparse wraps help at hyphens too, so rejoin the wrapped lines first.
    out = " ".join(capsys.readouterr().out.split()).replace("- ", "-")
    for label in ("ingest", "bcl-convert", "golay-demux", "read-mask", "not_applicable"):
        assert label in out, label
    for stale in ("prep-generation", "GenPrepFileJob"):
        assert stale not in out


def _completion_body(**overrides):
    body = {
        "sequenced_pool_idx": 5,
        "sequencing_run_idx": 3,
        "demux_state": "completed",
        "sample_count": 4,
        "ingest_completed": 4,
        "ingest_in_flight": 0,
        "ingest_no_data": 0,
        "ingest_cancelled": 0,
        "ingest_failed": 0,
        "ingest_not_submitted": 0,
        "samples_completed": 4,
        "samples_invalidated": 0,
        "samples_cancelled": 0,
        "samples_in_flight": 0,
        "samples_no_data": 0,
        "samples_failed": 0,
        "samples_not_submitted": 0,
        "samples_processed": 4,
        "ingest_complete": True,
        "complete": True,
        "fully_processed": True,
    }
    return body | overrides


def test_render_pool_completion_summarizes_fully_processed(capsys):
    """The render prints the full JSON to stdout AND a human verdict line to
    stderr, so the 'is this pool done and clean?' answer is legible at a glance."""
    from qiita_control_plane.cli.user.pool import _render_pool_completion

    _render_pool_completion(_completion_body())
    cap = capsys.readouterr()
    # Full machine-readable body still on stdout.
    assert '"fully_processed": true' in cap.out
    assert "DONE and clean" in cap.err
    assert "4/4 processed" in cap.err
    assert "ingest 4 completed" in cap.err
    assert "demux completed" in cap.err


def test_render_pool_completion_flags_incomplete_and_stranded(capsys):
    """A pool with stranded (never-submitted) samples reads NOT fully processed
    with the never-submitted count front-and-center, instead of the operator
    having to spot it in the raw JSON."""
    from qiita_control_plane.cli.user.pool import _render_pool_completion

    body = _completion_body(
        sequenced_pool_idx=9,
        sample_count=200,
        ingest_completed=199,
        ingest_failed=1,
        samples_completed=5,
        samples_not_submitted=195,
        samples_processed=5,
        ingest_complete=False,
        complete=False,
        fully_processed=False,
    )
    _render_pool_completion(body)
    err = capsys.readouterr().err
    assert "NOT fully processed" in err
    assert "5/200 processed" in err
    assert "1 failed" in err
    assert "195 never-submitted" in err


def test_render_pool_completion_spells_canceled(capsys):
    """The verdict line's prose says "canceled"; the field names keep the wire
    spelling `*_cancelled`."""
    from qiita_control_plane.cli.user.pool import _render_pool_completion

    _render_pool_completion(
        _completion_body(ingest_cancelled=2, samples_cancelled=3, fully_processed=False)
    )
    err = capsys.readouterr().err
    assert "2 canceled," in err
    assert "3 canceled," in err
    assert "cancelled" not in err


def test_render_pool_completion_stays_quiet_on_unrecognized_body(capsys):
    """The render only summarizes a recognized PoolCompletionStatus body: an
    unexpected shape (a list, or a dict missing the discriminating
    `fully_processed` field) still gets its JSON on stdout but no verdict line on
    stderr, and never raises."""
    from qiita_control_plane.cli.user.pool import _render_pool_completion

    _render_pool_completion(["not", "a", "completion", "body"])
    cap = capsys.readouterr()
    assert "not" in cap.out  # JSON is still printed
    assert cap.err == ""  # no verdict on an unrecognized shape

    _render_pool_completion({"unexpected": "shape"})
    cap = capsys.readouterr()
    assert "unexpected" in cap.out
    assert cap.err == ""


# ---------------------------------------------------------------------------
# study get / biosample get / biosample list-idxs (read subcommands)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "expected_url"),
    [
        (["study", "get", "--study-idx", "42"], URL_STUDY_BY_IDX.format(study_idx=42)),
        (
            ["biosample", "get", "--biosample-idx", "100"],
            URL_BIOSAMPLE_BY_IDX.format(biosample_idx=100),
        ),
        (
            ["biosample", "list-idxs", "--study-idx", "42"],
            URL_BIOSAMPLE_LIST_BY_STUDY.format(study_idx=42),
        ),
    ],
)
def test_read_subcommand_issues_get(monkeypatch, argv, expected_url):
    """Tests the case where a read subcommand issues an authenticated GET to
    the resource's URL and returns the decoded body (exit 0)."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        return _httpx.Response(200, json={"ok": True}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", _BASE, *argv])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{expected_url}"
    assert captured["auth"] == f"{BEARER_PREFIX}qk_test"


@pytest.mark.parametrize(
    "argv",
    [
        ["study", "get"],
        ["biosample", "get"],
        ["biosample", "list-idxs"],
    ],
)
def test_read_subcommand_requires_identifying_flag(argv):
    """Tests the case where a read subcommand is given no flag naming its
    resource (an idx flag, or for `biosample list-idxs` either study flag);
    argparse rejects the invocation with exit 2."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2


def test_read_subcommand_http_error_exits_1(monkeypatch, capsys):
    """Tests the case where the GET returns a non-2xx status; the command
    exits 1 and names the status on stderr."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        return _httpx.Response(
            404, json={"detail": "not found"}, request=_httpx.Request(method, url)
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", _BASE, "study", "get", "--study-idx", "999"])
    assert rc == 1
    assert "404" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# study patch / biosample patch / sequenced-sample patch (write subcommands)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "expected_url", "expected_body"),
    [
        (
            ["study", "patch", "--study-idx", "42", "--ena-study-accession", "PRJEB1"],
            URL_STUDY_BY_IDX.format(study_idx=42),
            {"ena_study_accession": "PRJEB1"},
        ),
        (
            ["study", "patch", "--study-idx", "42", "--bioproject-accession", "PRJNA1"],
            URL_STUDY_BY_IDX.format(study_idx=42),
            {"bioproject_accession": "PRJNA1"},
        ),
        (
            ["biosample", "patch", "--biosample-idx", "100", "--ena-sample-accession", "ERS1"],
            URL_BIOSAMPLE_BY_IDX.format(biosample_idx=100),
            {"ena_sample_accession": "ERS1"},
        ),
        (
            [
                "sequenced-sample",
                "patch",
                "--sequenced-sample-idx",
                "5",
                "--ena-experiment-accession",
                "ERX1",
                "--ena-run-accession",
                "ERR1",
            ],
            URL_SEQUENCED_SAMPLE_BY_IDX.format(sequenced_sample_idx=5),
            {"ena_experiment_accession": "ERX1", "ena_run_accession": "ERR1"},
        ),
    ],
)
def test_patch_subcommand_get_etag_then_patch_if_match(
    monkeypatch, argv, expected_url, expected_body
):
    """Tests the case where a patch subcommand GETs the resource to read its
    ETag, then PATCHes with that ETag as If-Match and the supplied fields as
    the body (exit 0)."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    requests: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append({"method": method, "url": url, "headers": headers, "json": json})
        if method == "GET":
            return _httpx.Response(
                200, json={}, headers={ETAG_HEADER: "etag-v1"}, request=_httpx.Request(method, url)
            )
        return _httpx.Response(200, json={"ok": True}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(["--base-url", _BASE, *argv])
    assert rc == 0
    assert [r["method"] for r in requests] == ["GET", "PATCH"]
    get_req, patch_req = requests
    assert get_req["url"] == f"{_BASE}{expected_url}"
    assert patch_req["url"] == f"{_BASE}{expected_url}"
    assert patch_req["headers"][IF_MATCH_HEADER] == "etag-v1"
    assert patch_req["headers"]["Authorization"] == f"{BEARER_PREFIX}qk_test"
    assert patch_req["json"] == expected_body


def test_study_patch_names_the_study_by_export_id(monkeypatch):
    """Tests the case where `study patch` names its study by --study-export-id: the
    id is resolved through the study lookup before the ETag GET, and the GET and
    PATCH go to the study it names."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    requests: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append({"method": method, "url": url, "headers": headers, "json": json})
        if url.endswith(URL_STUDY_LOOKUP):
            body = {"resolved": {"QS7": 7}, "missing": []}
            return _httpx.Response(200, json=body, request=_httpx.Request(method, url))
        if method == "GET":
            return _httpx.Response(
                200, json={}, headers={ETAG_HEADER: "etag-v1"}, request=_httpx.Request(method, url)
            )
        return _httpx.Response(200, json={"ok": True}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    argv = ["study", "patch", "--study-export-id", "QS7", "--ena-study-accession", "PRJEB1"]
    assert main(["--base-url", _BASE, *argv]) == 0
    study_url = f"{_BASE}{URL_STUDY_BY_IDX.format(study_idx=7)}"
    assert [(r["method"], r["url"]) for r in requests] == [
        ("POST", f"{_BASE}{URL_STUDY_LOOKUP}"),
        ("GET", study_url),
        ("PATCH", study_url),
    ]
    assert requests[2]["headers"][IF_MATCH_HEADER] == "etag-v1"
    assert requests[2]["json"] == {"ena_study_accession": "PRJEB1"}


@pytest.mark.parametrize(
    "argv",
    [
        ["study", "patch", "--study-idx", "42"],
        ["biosample", "patch", "--biosample-idx", "100"],
        ["sequenced-sample", "patch", "--sequenced-sample-idx", "5"],
    ],
)
def test_patch_subcommand_empty_update_exits_2(argv):
    """Tests the case where a patch subcommand is invoked with no field flags;
    the PatchRequestModel's at-least-one-field rule rejects it (exit 2)."""
    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, *argv])
    assert exc_info.value.code == 2


def test_patch_subcommand_conflict_exits_1(monkeypatch, capsys):
    """Tests the case where the PATCH is rejected with 412 (stale If-Match);
    the command exits 1 and surfaces the status on stderr."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli.user import main

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        if method == "GET":
            return _httpx.Response(
                200,
                json={},
                headers={ETAG_HEADER: "etag-stale"},
                request=_httpx.Request(method, url),
            )
        return _httpx.Response(
            412, json={"detail": "If-Match did not match"}, request=_httpx.Request(method, url)
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    rc = main(
        [
            "--base-url",
            _BASE,
            "study",
            "patch",
            "--study-idx",
            "42",
            "--ena-study-accession",
            "PRJEB1",
        ]
    )
    assert rc == 1
    assert "412" in capsys.readouterr().err


def test_run_preflight_update_lane_posts_body(monkeypatch):
    """`qiita run-preflight update-lane` POSTs platform/from_lane/to_lane/reason
    to the preflight update-lane route, with integer lanes preserved."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        return _httpx.Response(
            200,
            json={"sequenced_pool_idx": 5, "rows_updated": 3},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            "run-preflight",
            "update-lane",
            "--sequencing-run-idx",
            "7",
            "--sequenced-pool-idx",
            "5",
            "--platform",
            "illumina",
            "--from-lane",
            "1",
            "--to-lane",
            "2",
            "--reason",
            "fix stale lane",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    expected_url = URL_SEQUENCED_POOL_PREFLIGHT_UPDATE_LANE.format(
        sequencing_run_idx=7, sequenced_pool_idx=5
    )
    assert captured["url"] == f"{_BASE}{expected_url}"
    assert captured["json"] == {
        "platform": "illumina",
        "from_lane": 1,
        "to_lane": 2,
        "reason": "fix stale lane",
    }


def test_run_preflight_update_lane_sends_explicit_null(monkeypatch):
    """`--to-lane none` sends a JSON null (a NULL lane is a real value), not a
    dropped field — so update_lane can clear lanes."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(
            200,
            json={"sequenced_pool_idx": 5, "rows_updated": 1},
            request=_httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "run-preflight",
            "update-lane",
            "--sequencing-run-idx",
            "7",
            "--sequenced-pool-idx",
            "5",
            "--platform",
            "illumina",
            "--from-lane",
            "1",
            "--to-lane",
            "none",
            "--reason",
            "clear lanes",
        ]
    )
    assert rc == 0
    assert captured["json"]["to_lane"] is None
    assert captured["json"]["from_lane"] == 1


def test_run_preflight_update_lane_identical_lanes_errors(monkeypatch, capsys):
    """from_lane == to_lane is rejected client-side (exit 2) before any HTTP
    call, so the SQLite change_log never gains a spurious no-op entry."""
    from qiita_control_plane.cli import _common

    def boom(*a, **k):  # pragma: no cover - must never be reached
        raise AssertionError("no HTTP request should be made for an identical-lane no-op")

    monkeypatch.setattr(_common.httpx, "request", boom)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "run-preflight",
                "update-lane",
                "--sequencing-run-idx",
                "7",
                "--sequenced-pool-idx",
                "5",
                "--platform",
                "illumina",
                "--from-lane",
                "2",
                "--to-lane",
                "2",
                "--reason",
                "noop",
            ]
        )
    assert exc_info.value.code == 2
    assert "identical" in capsys.readouterr().err


def test_run_preflight_update_lane_blank_reason_errors(monkeypatch, capsys):
    """A whitespace-only --reason is rejected client-side (exit 2) before any HTTP
    call, so the preflight change_log audit trail never gets a blank reason."""
    from qiita_control_plane.cli import _common

    def boom(*a, **k):  # pragma: no cover - must never be reached
        raise AssertionError("no HTTP request should be made for a blank reason")

    monkeypatch.setattr(_common.httpx, "request", boom)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "run-preflight",
                "update-lane",
                "--sequencing-run-idx",
                "7",
                "--sequenced-pool-idx",
                "5",
                "--platform",
                "illumina",
                "--from-lane",
                "1",
                "--to-lane",
                "2",
                "--reason",
                "   ",
            ]
        )
    assert exc_info.value.code == 2
    assert "reason" in capsys.readouterr().err


def _run_preflight_argv(subcommand: str, input_path: Path, output: Path, *extra: str) -> list[str]:
    """Return the argv for `qiita run-preflight <subcommand>` on these paths."""
    argv = [
        "--base-url",
        _BASE,
        "run-preflight",
        subcommand,
        str(input_path),
        "--output",
        str(output),
        *extra,
    ]
    return argv


def _fake_cli_request(monkeypatch, response: httpx.Response) -> list[dict]:
    """Patch the CLI's HTTP request to answer `response`; return the list that
    records each request's method, url and json."""
    requests: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append({"method": method, "url": url, "json": json})
        response.request = httpx.Request(method, url)
        return response

    monkeypatch.setattr(cli_common.httpx, "request", fake_request)
    monkeypatch.setenv(cli_common.QIITA_TOKEN_ENV, "qk_test")
    return requests


def test__handle_run_preflight_presubmit_writes_output(monkeypatch, tmp_path, capsys):
    """Tests the case where the route accepts the preflight: the request carries
    the input file base64-encoded and the legacy flag, the returned preflight is
    written to --output, and the output path and warnings are printed as JSON."""
    preflight = tmp_path / "in.db"
    preflight.write_bytes(b"uploaded preflight")
    output = tmp_path / "out.db"
    warnings = [{"item_id": "input_sample_idx=3;run=R;plate=P", "message": "is flagged"}]
    requests = _fake_cli_request(
        monkeypatch,
        httpx.Response(
            200,
            json={
                "presubmitted_preflight": base64.b64encode(b"returned preflight").decode(),
                "warnings": warnings,
            },
        ),
    )

    rc = main(_run_preflight_argv("presubmit", preflight, output, "--check-legacy-sample-name"))

    expected = (
        0,
        [
            {
                "method": "POST",
                "url": f"{_BASE}{URL_BIOSAMPLE_PRESUBMIT_PREFLIGHT}",
                "json": {
                    "preflight": base64.b64encode(b"uploaded preflight").decode(),
                    "check_legacy_sample_name": True,
                },
            }
        ],
        b"returned preflight",
        {"output": str(output), "warnings": warnings},
    )
    actual = (rc, requests, output.read_bytes(), json.loads(capsys.readouterr().out))
    assert actual == expected


def test__handle_run_preflight_presubmit_problems(monkeypatch, tmp_path, capsys):
    """Tests the case where the route answers 422 with a list of problems: each
    is printed against its item_id, the command exits 1, and no output file is
    written."""
    preflight = tmp_path / "in.db"
    preflight.write_bytes(b"uploaded preflight")
    output = tmp_path / "out.db"
    failure = AllOrNothingFailure(
        message="1 of 2 items have problems",
        problems=[RequestItemProblem(item_id="P1", message="has no study identifier")],
    )
    _fake_cli_request(
        monkeypatch, httpx.Response(422, json={"detail": failure.model_dump(mode="json")})
    )

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("presubmit", preflight, output))

    expected = (
        1,
        "error: 1 of 2 items have problems:\n"
        "  - P1: has no study identifier\n"
        "nothing was written; fix these problems and re-run.\n",
        False,
    )
    actual = (exit_info.value.code, capsys.readouterr().err, output.exists())
    assert actual == expected


@pytest.mark.parametrize("subcommand", ["presubmit", "convert-legacy"])
@pytest.mark.parametrize(
    "output_kind", ["existing", "input", "input-is-partial", "missing-directory"]
)
def test__require_new_output_run_preflight(monkeypatch, tmp_path, capsys, output_kind, subcommand):
    """Tests the case where a run-preflight command's --output already exists,
    names the input file, has the input file at its partial path, or is in a
    directory that does not exist: the command exits 2 saying so, sends nothing,
    and leaves the input and any file at --output as they were."""
    input_name = "out.db.partial" if output_kind == "input-is-partial" else "in.db"
    preflight = tmp_path / input_name
    preflight.write_bytes(b"uploaded preflight")
    output = {
        "existing": tmp_path / "out.db",
        "input": preflight,
        "input-is-partial": tmp_path / "out.db",
        "missing-directory": tmp_path / "missing" / "out.db",
    }[output_kind]
    if output_kind == "existing":
        output.write_bytes(b"an earlier output")
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv(subcommand, preflight, output))

    actual = (
        exit_info.value.code,
        capsys.readouterr().err.splitlines()[-1].split("error: ", 1)[1],
        requests,
        output.read_bytes() if output.exists() else None,
        preflight.read_bytes(),
    )
    expected_message, expected_contents = {
        "existing": (
            f"--output {output} already exists; remove it or choose another --output",
            b"an earlier output",
        ),
        "input": (f"--output {output} is the input file; choose a new path", b"uploaded preflight"),
        "input-is-partial": (
            f"--output {output}: {preflight} already exists, and writing --output would"
            " replace it; choose another --output",
            None,
        ),
        "missing-directory": (f"--output {output}: no such directory to write into", None),
    }[output_kind]
    assert actual == (2, expected_message, [], expected_contents, b"uploaded preflight")


@pytest.mark.parametrize("subcommand", ["presubmit", "convert-legacy"])
@pytest.mark.parametrize("input_kind", ["missing", "directory", "empty"])
def test__require_local_file_run_preflight(monkeypatch, tmp_path, capsys, input_kind, subcommand):
    """Tests the case where a run-preflight command's input path names no file,
    a directory, or an empty file: the command exits 2 naming the path, sends
    nothing, and writes no output file."""
    input_path = tmp_path / "in.db"
    if input_kind == "directory":
        input_path.mkdir()
    elif input_kind == "empty":
        input_path.write_bytes(b"")
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv(subcommand, input_path, output))

    actual = (
        exit_info.value.code,
        str(input_path) in capsys.readouterr().err,
        requests,
        output.exists(),
    )
    assert actual == (2, True, [], False)


def test_write_bytes_output(tmp_path):
    """Tests the case where the path is free: the data lands there and no
    partial file is left behind."""
    path = tmp_path / "out.db"

    cli_common.write_bytes_output(path, b"returned preflight")

    actual = (path.read_bytes(), path.with_name("out.db.partial").exists())
    assert actual == (b"returned preflight", False)


def test_write_bytes_output_path_taken(tmp_path):
    """Tests the case where a file is at the path when the data is written:
    FileExistsError is raised, the file is left as it was, and no partial file
    is left behind."""
    path = tmp_path / "out.db"
    path.write_bytes(b"an earlier output")

    with pytest.raises(FileExistsError, match="appeared while the output was written"):
        cli_common.write_bytes_output(path, b"returned preflight")

    actual = (path.read_bytes(), path.with_name("out.db.partial").exists())
    assert actual == (b"an earlier output", False)


def test_write_bytes_output_partial_taken(tmp_path):
    """Tests the case where a file is already at the partial path:
    FileExistsError is raised before anything is written, the file is left as it
    was, and nothing is written at the path."""
    path = tmp_path / "out.db"
    partial = path.with_name("out.db.partial")
    partial.write_bytes(b"someone else's file")

    with pytest.raises(FileExistsError, match="out.db.partial already exists"):
        cli_common.write_bytes_output(path, b"returned preflight")

    actual = (partial.read_bytes(), path.exists())
    assert actual == (b"someone else's file", False)


def test__handle_run_preflight_presubmit_write_fails(monkeypatch, tmp_path, capsys):
    """Tests the case where writing --output fails after the server has made its
    changes: the command says so, warns that sending the same input again would
    create more control biosamples, prints the returned preflight base64-encoded,
    and exits 1."""
    preflight = tmp_path / "in.db"
    preflight.write_bytes(b"uploaded preflight")
    output = tmp_path / "out.db"
    encoded = base64.b64encode(b"returned preflight").decode()
    _fake_cli_request(
        monkeypatch,
        httpx.Response(200, json={"presubmitted_preflight": encoded, "warnings": []}),
    )

    def _failing_write(path, data):
        raise OSError("disk full")

    monkeypatch.setattr(cli_common, "write_bytes_output", _failing_write)

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("presubmit", preflight, output))

    expected = (
        1,
        f"error: writing --output {output} failed: disk full\n"
        "The server's changes are already made: any control biosamples it linked or"
        " created stay, and sending the same input again would create another biosample"
        " for each control named by nothing. The returned preflight follows,"
        " base64-encoded; save it with base64 -d:\n"
        f"{encoded}\n",
        False,
    )
    actual = (exit_info.value.code, capsys.readouterr().err, output.exists())
    assert actual == expected


def test__handle_run_preflight_presubmit_too_large(monkeypatch, tmp_path, capsys):
    """Tests the case where the server refuses the upload as too large (HTTP
    413, with the proxy's HTML page): the command says the preflight is larger
    than the server accepts, exits 1, and writes no output file."""
    preflight = tmp_path / "in.db"
    preflight.write_bytes(b"uploaded preflight")
    output = tmp_path / "out.db"
    _fake_cli_request(
        monkeypatch, httpx.Response(413, text="<html>413 Request Entity Too Large</html>")
    )

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("presubmit", preflight, output))

    expected = (
        1,
        "error: the preflight is larger than the server accepts (HTTP 413)\n",
        False,
    )
    actual = (exit_info.value.code, capsys.readouterr().err, output.exists())
    assert actual == expected


def test__handle_run_preflight_presubmit_refuses_file_over_limit(monkeypatch, tmp_path, capsys):
    """Tests the case where the preflight file is one byte over
    RUN_PREFLIGHT_MAX_BYTES: the command names its size and the limit, exits 2,
    and sends nothing."""
    preflight = tmp_path / "in.db"
    preflight.write_bytes(b"x" * (RUN_PREFLIGHT_MAX_BYTES + 1))
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(200, json={}))

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("presubmit", preflight, output))

    err = capsys.readouterr().err
    expected_tail = (
        f"preflight file {preflight}: {RUN_PREFLIGHT_MAX_BYTES + 1:,} bytes, over the"
        f" server's limit of {RUN_PREFLIGHT_MAX_BYTES:,} bytes for a preflight\n"
    )
    actual = (exit_info.value.code, err.endswith(expected_tail), requests, output.exists())
    assert actual == (2, True, [], False)


def _write_two_project_legacy_csv(tmp_path: Path) -> Path:
    """Write a copy of `_ILLUMINA_CSV` whose third sample belongs to a second
    project, OtherProject_88888, and return its path."""
    csv_text = _ILLUMINA_CSV.read_text()
    csv_text = csv_text.replace(
        "MyProject_99999,sample_plate_1,sample_3", "OtherProject_88888,sample_plate_1,sample_3"
    )
    csv_text = csv_text.replace(
        "MyProject_99999,99999,True,AACC,GGTT,False,some protocol,some description,False,,\n",
        "MyProject_99999,99999,True,AACC,GGTT,False,some protocol,some description,False,,\n"
        "OtherProject_88888,88888,True,AACC,GGTT,False,some protocol,some description,False,,\n",
    )
    csv_text = csv_text.replace(
        "MyProject_99999,foo@bar.org,,,,,,,,,\n",
        "MyProject_99999,foo@bar.org,,,,,,,,,\nOtherProject_88888,foo@bar.org,,,,,,,,,\n",
    )
    legacy_csv = tmp_path / "two-projects.csv"
    legacy_csv.write_text(csv_text)
    return legacy_csv


def test__handle_run_preflight_convert_legacy_writes_output(monkeypatch, tmp_path, capsys):
    """Tests the case where each of the CSV's two projects is given its own export
    id: the preflight is written to --output with each project's
    study_export_entity_id set to the id given for it, the output path is printed
    as JSON, and nothing is sent."""
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))

    rc = main(
        _run_preflight_argv(
            "convert-legacy",
            _write_two_project_legacy_csv(tmp_path),
            output,
            "--project-study-export-id",
            "MyProject_99999=QS1",
            "--project-study-export-id",
            "OtherProject_88888=QS7",
        )
    )

    conn = load_db_file(str(output))
    try:
        identities = get_project_identities(conn)
    finally:
        conn.close()
    # project_idx is assigned by the conversion, so each is copied from the actual
    idx_by_name = {identity.project_name: idx for idx, identity in identities.items()}
    expected_identities = {
        idx_by_name[project_name]: ProjectIdentity(
            project_idx=idx_by_name[project_name],
            project_name=project_name,
            identifiers=ProjectIdentifiers(
                bioproject_accession=None,
                ena_study_accession=None,
                study_export_entity_id=export_id,
            ),
        )
        for project_name, export_id in (("MyProject_99999", "QS1"), ("OtherProject_88888", "QS7"))
    }
    expected = (0, [], expected_identities, {"output": str(output)})
    actual = (rc, requests, identities, json.loads(capsys.readouterr().out))
    assert actual == expected


def test__handle_run_preflight_convert_legacy_repeated_export_id(monkeypatch, tmp_path, capsys):
    """Tests the case where two projects are given the same export id: the command
    exits 2 naming the flag, sends nothing, and writes no output file."""
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))

    with pytest.raises(SystemExit) as exit_info:
        main(
            _run_preflight_argv(
                "convert-legacy",
                _write_two_project_legacy_csv(tmp_path),
                output,
                "--project-study-export-id",
                "MyProject_99999=QS1",
                "--project-study-export-id",
                "OtherProject_88888=QS1",
            )
        )

    error_line = capsys.readouterr().err.splitlines()[-1]
    expected = (
        2,
        "--project-study-export-id: UNIQUE constraint failed: project.study_export_entity_id;"
        " nothing was written",
        [],
        False,
    )
    actual = (exit_info.value.code, error_line.split("error: ", 1)[1], requests, output.exists())
    assert actual == expected


@pytest.mark.parametrize(
    ("pairs", "expected_problems"),
    [
        ([], "no export id given for project(s) 'MyProject_99999'"),
        (
            ["MyProject_99999=QS1", "Other_1=QS2"],
            f"no project named 'Other_1' in {_ILLUMINA_CSV}",
        ),
        (
            ["Other_1=QS2"],
            "no export id given for project(s) 'MyProject_99999';"
            f" no project named 'Other_1' in {_ILLUMINA_CSV}",
        ),
    ],
    ids=["unnamed", "unknown", "both"],
)
def test__handle_run_preflight_convert_legacy_project_mismatch(
    monkeypatch, tmp_path, capsys, pairs, expected_problems
):
    """Tests the case where a project in the CSV is given no export id, a flag
    names a project that is not in the CSV, or both: the command exits 2 listing
    every such project, and writes no output file."""
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))
    flag_args = [arg for pair in pairs for arg in ("--project-study-export-id", pair)]

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("convert-legacy", _ILLUMINA_CSV, output, *flag_args))

    error_line = capsys.readouterr().err.splitlines()[-1]
    expected = (
        2,
        f"--project-study-export-id: {expected_problems}; nothing was written",
        [],
        False,
    )
    actual = (
        exit_info.value.code,
        error_line.split("error: ", 1)[1],
        requests,
        output.exists(),
    )
    assert actual == expected


@pytest.mark.parametrize("csv_kind", ["not-a-samplesheet", "repeated-row"])
def test__handle_run_preflight_convert_legacy_invalid_csv(monkeypatch, tmp_path, capsys, csv_kind):
    """Tests the case where the CSV is not a legacy run samplesheet, or repeats a
    sample row: the command exits 2 naming the CSV, sends nothing, and writes no
    output file."""
    first_row = (
        "MyProject_99999,sample_plate_1,sample_1,CCGACTAT,sample_plate_1.sample.1.A1,"
        "TTGTCGGT,iTru5_01_A,A1,iTru7_107_07,sample.1,1\n"
    )
    csv_text = {
        "not-a-samplesheet": "not,a,samplesheet\n",
        "repeated-row": _ILLUMINA_CSV.read_text().replace(first_row, first_row * 2),
    }[csv_kind]
    legacy_csv = tmp_path / "run.csv"
    legacy_csv.write_text(csv_text)
    output = tmp_path / "out.db"
    requests = _fake_cli_request(monkeypatch, httpx.Response(500))

    with pytest.raises(SystemExit) as exit_info:
        main(_run_preflight_argv("convert-legacy", legacy_csv, output))

    actual = (
        exit_info.value.code,
        str(legacy_csv) in capsys.readouterr().err,
        requests,
        output.exists(),
    )
    assert actual == (2, True, [], False)


def test__handle_run_preflight_convert_legacy_write_fails(monkeypatch, tmp_path, capsys):
    """Tests the case where writing --output fails: the command names the path
    and the cause, exits 1, and leaves no output file."""
    output = tmp_path / "out.db"
    _fake_cli_request(monkeypatch, httpx.Response(500))

    def _failing_write(path, data):
        raise OSError("disk full")

    monkeypatch.setattr(cli_common, "write_bytes_output", _failing_write)

    with pytest.raises(SystemExit) as exit_info:
        main(
            _run_preflight_argv(
                "convert-legacy",
                _ILLUMINA_CSV,
                output,
                "--project-study-export-id",
                "MyProject_99999=QS1",
            )
        )

    expected = (1, f"error: writing --output {output} failed: disk full\n", False)
    actual = (exit_info.value.code, capsys.readouterr().err, output.exists())
    assert actual == expected


# ---------------------------------------------------------------------------
# prep-protocol list / reference list — discovery commands (#162)
# ---------------------------------------------------------------------------


def test_prep_protocol_list_default_excludes_retired(monkeypatch):
    """`prep-protocol list` GETs /prep-protocol with no include_retired param."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json=[
            {
                "prep_protocol_idx": 3,
                "name": "short_read_metagenomics",
                "description": None,
                "retired": False,
                "created_by_idx": 1,
                "created_at": "2026-01-01T00:00:00Z",
            }
        ],
        status=200,
    )
    rc = main(["--base-url", _BASE, "prep-protocol", "list"])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["url"] == f"{_BASE}{URL_PREP_PROTOCOL_PREFIX}"
    assert captured["params"] is None
    assert captured["json"] is None


def test_prep_protocol_list_all_includes_retired(monkeypatch):
    """`prep-protocol list --all` passes include_retired=true."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=[], status=200)
    rc = main(["--base-url", _BASE, "prep-protocol", "list", "--all"])
    assert rc == 0
    assert captured["method"] == "GET"
    assert captured["params"] == {"include_retired": "true"}


def _stub_reference_list(monkeypatch, *, references, indexes_by_idx):
    """Route GET /reference -> `references` and GET /reference/{idx}/index ->
    `indexes_by_idx[idx]`, recording each request. Returns the request log."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    requests: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        requests.append({"method": method, "url": url, "params": params})
        if url.endswith("/index"):
            idx = int(url.rsplit("/reference/", 1)[1].split("/")[0])
            body = indexes_by_idx.get(idx, [])
        else:
            body = references
        return _httpx.Response(200, json=body, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")
    return requests


def _ref_row(idx, **over):
    row = {
        "reference_idx": idx,
        "name": f"ref{idx}",
        "version": "v1",
        "kind": "sequence_reference",
        "status": "active",
        "is_host": True,
        "created_by_idx": 1,
        "created_at": "2026-01-01T00:00:00Z",
    }
    row.update(over)
    return row


def test_reference_list_filters_by_index_type(monkeypatch, capsys):
    """`reference list --host --active --index-type rype` sends is_host/status
    filters, enriches each row with its built index types, and drops references
    lacking the requested index — exactly the readiness-gate set."""
    from qiita_control_plane.cli.user import main

    requests = _stub_reference_list(
        monkeypatch,
        references=[_ref_row(10), _ref_row(11)],
        indexes_by_idx={
            10: [{"index_type": "rype"}, {"index_type": "minimap2"}],
            11: [{"index_type": "minimap2"}],
        },
    )
    rc = main(
        [
            "--base-url",
            _BASE,
            "reference",
            "list",
            "--host",
            "--active",
            "--index-type",
            "rype",
        ]
    )
    assert rc == 0
    list_req = next(r for r in requests if r["url"].endswith("/reference"))
    assert list_req["method"] == "GET"
    assert list_req["params"] == {"is_host": "true", "status": "active"}
    body = json.loads(capsys.readouterr().out)
    assert [(r["name"], r["version"]) for r in body] == [("ref10", "v1")]
    assert "reference_idx" not in body[0]
    assert body[0]["index_types"] == ["minimap2", "rype"]


def test_reference_list_no_filters_enriches_all(monkeypatch, capsys):
    """Without filters every reference is returned, each with its index types
    (empty list when it has none) and no query params on the list call."""
    from qiita_control_plane.cli.user import main

    requests = _stub_reference_list(
        monkeypatch, references=[_ref_row(5, is_host=False)], indexes_by_idx={}
    )
    rc = main(["--base-url", _BASE, "reference", "list"])
    assert rc == 0
    list_req = next(r for r in requests if r["url"].endswith("/reference"))
    assert list_req["params"] is None
    body = json.loads(capsys.readouterr().out)
    assert (body[0]["name"], body[0]["version"]) == ("ref5", "v1")
    assert "reference_idx" not in body[0]
    assert body[0]["index_types"] == []


def test_reference_list_index_type_no_match_returns_empty(monkeypatch, capsys):
    """`reference list --index-type rype` over references that carry only other
    index types yields an empty list (every row is filtered out)."""
    from qiita_control_plane.cli.user import main

    _stub_reference_list(
        monkeypatch,
        references=[_ref_row(20), _ref_row(21)],
        indexes_by_idx={20: [{"index_type": "minimap2"}], 21: []},
    )
    rc = main(
        [
            "--base-url",
            _BASE,
            "reference",
            "list",
            "--index-type",
            "rype",
        ]
    )
    assert rc == 0
    assert json.loads(capsys.readouterr().out) == []


# --- PacBio read-mask gate derivation ----------------------------------------
#
# The roster carries the raw pre-flight facts; the POLICY that turns them into
# `when:` gates lives in the submit. `when:` is DEFAULT-ON, so both keys must be
# written on EVERY ticket — an Illumina ticket that merely omitted lima_enabled
# would run the long-read lima chain.


def _sample(**kw):
    base = {"sequenced_pool_item_id": "bc01", "prep_sample_idx": 1, "human_filtering": False}
    base.update(kw)
    return base


def test_pacbio_gates_none_for_an_illumina_roster():
    """An Illumina roster carries no sheet_type; the submit must not invent one."""
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    assert _pacbio_gates(_sample()) is None


def test_pacbio_gates_case5_signature():
    """absquant + twist filled + syndna_is_twisted False -> both gates on."""
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    g = _pacbio_gates(
        _sample(sheet_type="pacbio_absquant", twist_adaptor_id="T1", syndna_is_twisted=False)
    )
    assert g == {"syndna_enabled": True, "lima_enabled": True}


def test_pacbio_gates_absquant_without_twist_is_syndna_only():
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    g = _pacbio_gates(
        _sample(sheet_type="pacbio_absquant", twist_adaptor_id=None, syndna_is_twisted=None)
    )
    assert g == {"syndna_enabled": True, "lima_enabled": False}


def test_pacbio_gates_twisted_syndna_disables_lima():
    """syndna_is_twisted True means the spike-in already carries the adaptor, so
    lima must NOT run even though twist_adaptor_id is filled."""
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    g = _pacbio_gates(
        _sample(sheet_type="pacbio_absquant", twist_adaptor_id="T1", syndna_is_twisted=True)
    )
    assert g["lima_enabled"] is False


def test_pacbio_gates_null_syndna_is_twisted_does_not_enable_lima():
    """NULL means the pre-flight never answered — not the same as 'no'. `not None`
    would be True and would silently enable lima."""
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    g = _pacbio_gates(
        _sample(sheet_type="pacbio_absquant", twist_adaptor_id="T1", syndna_is_twisted=None)
    )
    assert g["lima_enabled"] is False


def test_pacbio_gates_non_absquant_sheet_has_no_syndna():
    from qiita_control_plane.cli.user.pool import _pacbio_gates

    g = _pacbio_gates(
        _sample(sheet_type="pacbio_metag", twist_adaptor_id="T1", syndna_is_twisted=False)
    )
    assert g == {"syndna_enabled": False, "lima_enabled": True}


def _case5(**kw):
    return _sample(
        sheet_type="pacbio_absquant", twist_adaptor_id="T1", syndna_is_twisted=False, **kw
    )


def _decisions(*enabled_minimap2):
    """A decisions dict for `_assert_pacbio_submission_coherent`: one entry per
    (enabled, minimap2_reference_idx) pair, keyed on a positional item id."""
    from qiita_common.host_filter_plan import SampleHostFilter

    return {
        str(i): SampleHostFilter(
            enabled=enabled, rype_reference_idx=3 if enabled else None, minimap2_reference_idx=mm2
        )
        for i, (enabled, mm2) in enumerate(enabled_minimap2)
    }


def test_pacbio_submission_requires_syndna_reference(capsys):
    """An absquant pool carries SynDNA spike-ins, so --syndna-reference is
    required — unchanged by the host-filter swap."""
    from qiita_control_plane.cli.user.pool import _assert_pacbio_submission_coherent

    with pytest.raises(SystemExit) as exc:
        _assert_pacbio_submission_coherent(
            [_case5()],
            decisions=_decisions((True, None)),
            sequenced_pool_idx=1,
            syndna_reference_idx=None,
        )
    assert exc.value.code == 1
    assert "--syndna-reference is required" in capsys.readouterr().err


def test_pacbio_submission_rejects_a_resolved_minimap2_stage(capsys):
    """Long reads are rype-only: the chain binds no minimap2 index, so a resolution
    that carries a minimap2 stage on a PacBio pool cannot be honored. Silently
    dropping it would mask against less than the profile declares, so it aborts and
    points at the profile to fix."""
    from qiita_control_plane.cli.user.pool import _assert_pacbio_submission_coherent

    with pytest.raises(SystemExit) as exc:
        _assert_pacbio_submission_coherent(
            [_case5()],
            decisions=_decisions((True, 4)),  # a minimap2 stage on a PacBio sample
            sequenced_pool_idx=1,
            syndna_reference_idx=7,
        )
    assert exc.value.code == 1
    err = capsys.readouterr().err
    assert "rype-only" in err
    assert "minimap2" in err


def test_pacbio_submission_allows_a_mixed_filtered_unfiltered_pool(capsys):
    """Host filtering is per sample: a PacBio pool may legitimately mix a filtered
    sample and a pass-through one. Neither carries a minimap2 stage, so the
    coherence check passes."""
    from qiita_control_plane.cli.user.pool import _assert_pacbio_submission_coherent

    _assert_pacbio_submission_coherent(
        [_case5(), _case5()],
        decisions=_decisions((True, None), (False, None)),
        sequenced_pool_idx=1,
        syndna_reference_idx=7,
    )


def test_pacbio_submission_rejects_syndna_ref_on_a_non_absquant_pool(capsys):
    """--syndna-reference given but no sample carries SynDNA (not an absquant
    sheet) → abort. Unchanged by the host-filter swap."""
    from qiita_control_plane.cli.user.pool import _assert_pacbio_submission_coherent

    with pytest.raises(SystemExit) as exc:
        _assert_pacbio_submission_coherent(
            [_sample(sheet_type="pacbio_metag", twist_adaptor_id=None, syndna_is_twisted=None)],
            decisions=_decisions((False, None)),
            sequenced_pool_idx=1,
            syndna_reference_idx=7,
        )
    assert exc.value.code == 1
    assert "no prep_sample in this pool carries SynDNA" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# biosample create-field
# ---------------------------------------------------------------------------


class _FieldCliSurface(NamedTuple):
    """One entity's field-subcommand CLI bindings."""

    subcommand: str
    global_fk_flag: str
    internal_name_flag: str  # links to a global field by its internal_name instead
    url_template: str  # create-field and list-fields share this study-scoped path
    model_name: str  # the request model argparse validates against, named in the exit-2 stderr line
    global_field_url: str  # the registry list; no path parameter
    global_field_idx_key: str  # the request's and the registry rows' key for the global field idx
    global_field_term_url: str  # one global field's terms, by {internal_name}


_FIELD_CLI_SURFACES = [
    pytest.param(
        _FieldCliSurface(
            "biosample",
            "--biosample-global-field-idx",
            "--biosample-global-field-internal-name",
            URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
            "BiosampleStudyFieldCreateRequest",
            URL_BIOSAMPLE_GLOBAL_FIELD_LIST,
            BIOSAMPLE_GLOBAL_FIELD_IDX_WIRE,
            URL_BIOSAMPLE_GLOBAL_FIELD_TERM,
        ),
        id="biosample",
    ),
    pytest.param(
        _FieldCliSurface(
            "prep-sample",
            "--prep-sample-global-field-idx",
            "--prep-sample-global-field-internal-name",
            URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
            "PrepSampleStudyFieldCreateRequest",
            URL_PREP_SAMPLE_GLOBAL_FIELD_LIST,
            PREP_SAMPLE_GLOBAL_FIELD_IDX_WIRE,
            URL_PREP_SAMPLE_GLOBAL_FIELD_TERM,
        ),
        id="prep_sample",
    ),
]


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_create_field_local_sends_expected_body(surface, monkeypatch):
    """`<entity> create-field` for a purely-local field POSTs display_name +
    data_type to that entity's field route, omitting unset optionals."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["json"] = json
        return _httpx.Response(201, json={}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            "--base-url",
            _BASE,
            surface.subcommand,
            "create-field",
            "--study-idx",
            "5",
            "--display-name",
            "pH",
            "--data-type",
            "numeric",
        ]
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == (f"{_BASE}{surface.url_template.format(study_idx=5)}")
    assert captured["json"] == {"display_name": "pH", "data_type": "numeric"}


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_create_field_linked_omits_type_columns(surface, monkeypatch):
    """Linked mode sends only display_name + the entity-qualified global-field
    link; the inherited type columns stay absent from the body."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    captured: dict = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["json"] = json
        return _httpx.Response(201, json={}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    rc = main(
        [
            surface.subcommand,
            "create-field",
            "--study-idx",
            "5",
            "--display-name",
            "Sample pH",
            surface.global_fk_flag,
            "7",
        ]
    )
    assert rc == 0
    assert captured["json"] == {
        "display_name": "Sample pH",
        surface.global_field_idx_key: 7,
    }


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test_create_field_linked_with_data_type_exits_2(surface, capsys, monkeypatch):
    """A linked create that also passes an inherited attribute fails the
    model's mode-coupling validator and exits 2 without a POST."""
    from qiita_control_plane.cli.user import main

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                surface.subcommand,
                "create-field",
                "--study-idx",
                "5",
                "--display-name",
                "X",
                surface.global_fk_flag,
                "7",
                "--data-type",
                "text",
            ]
        )
    assert exc_info.value.code == 2
    assert surface.model_name in capsys.readouterr().err


def test_create_field_required_boolean_optional(monkeypatch):
    """--required sends True, --no-required sends False, neither omits the
    field entirely (three-state, so a local field defaults required
    server-side). The flag is entity-agnostic, so one entity covers it."""
    import httpx as _httpx

    from qiita_control_plane.cli import _common

    bodies: list[dict] = []

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        bodies.append(json)
        return _httpx.Response(201, json={}, request=_httpx.Request(method, url))

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_test")

    from qiita_control_plane.cli.user import main

    base = [
        "biosample",
        "create-field",
        "--study-idx",
        "5",
        "--display-name",
        "pH",
        "--data-type",
        "text",
    ]
    main(base + ["--required"])
    main(base + ["--no-required"])
    main(base)

    assert bodies == [
        {"display_name": "pH", "data_type": "text", "required": True},
        {"display_name": "pH", "data_type": "text", "required": False},
        {"display_name": "pH", "data_type": "text"},
    ]


# Global-field list rows as the registry returns them, keyed on each entity's
# wire name for the idx; only the keys that the internal_name lookup reads are kept.
def _global_field_rows(idx_key: str) -> list[dict]:
    return [
        {idx_key: 6, "internal_name": "temp"},
        {idx_key: 7, "internal_name": "ph"},
    ]


def _create_field_by_internal_name(surface: _FieldCliSurface, internal_name: str) -> int:
    """Run `create-field` on study 5, linking by `internal_name`; return its exit code."""
    rc = main(
        [
            "--base-url",
            _BASE,
            surface.subcommand,
            "create-field",
            "--study-idx",
            "5",
            "--display-name",
            "pH of sample",
            surface.internal_name_flag,
            internal_name,
        ]
    )
    return rc


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
@pytest.mark.parametrize("internal_name", ["ph", "  ph "], ids=["exact", "padded"])
def test__resolve_global_field_internal_name(surface, internal_name, monkeypatch):
    """Tests the case where `create-field` links its field to a global field by
    internal_name, given exactly or with surrounding whitespace: the global-field
    list is read, and the field is created linked to the idx of the field with
    that internal_name."""
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={},
        responses_by_url={
            surface.global_field_url: _global_field_rows(surface.global_field_idx_key)
        },
    )

    rc = _create_field_by_internal_name(surface, internal_name)

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    expected_sent = [
        ("GET", f"{_BASE}{surface.global_field_url}", None),
        (
            "POST",
            f"{_BASE}{surface.url_template.format(study_idx=5)}",
            {"display_name": "pH of sample", surface.global_field_idx_key: 7},
        ),
    ]
    assert (rc, sent) == (0, expected_sent)


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
@pytest.mark.parametrize(
    ("internal_name", "expected_error", "expected_methods"),
    [
        pytest.param(
            "acidity",
            " acidity: no global field has this internal_name",
            ["GET"],
            id="unknown",
        ),
        pytest.param("   ", ": must not be blank", [], id="blank"),
    ],
)
def test__resolve_global_field_internal_name_refused_exits_2(
    surface, internal_name, expected_error, expected_methods, monkeypatch, capsys
):
    """Tests the case where the internal_name given is blank or names no global
    field: the command exits 2, its error line naming the flag and the fault,
    before any request (blank) or after only the list read (unknown)."""
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={},
        responses_by_url={
            surface.global_field_url: _global_field_rows(surface.global_field_idx_key)
        },
    )

    with pytest.raises(SystemExit) as exc_info:
        _create_field_by_internal_name(surface, internal_name)

    methods = [r["method"] for r in captured["requests"]]
    error_line = capsys.readouterr().err.splitlines()[-1]
    expected_line = f"qiita: error: {surface.internal_name_flag}{expected_error}"
    assert (exc_info.value.code, methods, error_line) == (2, expected_methods, expected_line)


@pytest.mark.parametrize("surface", _FIELD_CLI_SURFACES)
def test__add_study_field_create_args_link_flags_exclusive(surface, monkeypatch):
    """Tests the case where `create-field` is given both the global field's idx
    and its internal_name: argparse exits 2 before any request."""
    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json={})

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                surface.subcommand,
                "create-field",
                "--study-idx",
                "5",
                "--display-name",
                "pH of sample",
                surface.global_fk_flag,
                "7",
                surface.internal_name_flag,
                "ph",
            ]
        )

    assert (exc_info.value.code, captured["requests"]) == (2, [])


# Subcommands that take --study-export-id and have no export-id test of their own:
# each case gives the subcommand, its remaining flags, and the request that it
# sends once the study resolves to 7. `study get` reads by the handle itself
# (tests/cli/test_study_public_cli.py).
_UNIQUE_FIELD_PAIR = {"unique_field_display_name": "host subject id", "unique_field_value": "HS-1"}
_STUDY_EXPORT_ID_CASES = [
    pytest.param(
        ["biosample", "create"],
        ["--owner-idx", "3", "--owner-biosample-id-field-name", "sid"]
        + ["--owner-biosample-id-value", "S1"],
        ("POST", URL_BIOSAMPLE_BY_STUDY),
        {"owner_idx": 3, "owner_biosample_id_field_name": "sid", "owner_biosample_id_value": "S1"},
        id="biosample-create",
    ),
    pytest.param(
        ["biosample", "list-idxs"], [], ("GET", URL_BIOSAMPLE_LIST_BY_STUDY), None, id="list-idxs"
    ),
    pytest.param(
        ["biosample", "list-fields"],
        [],
        ("GET", URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY),
        None,
        id="biosample-list-fields",
    ),
    pytest.param(
        ["prep-sample", "list-fields"],
        [],
        ("GET", URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY),
        None,
        id="prep-sample-list-fields",
    ),
    pytest.param(
        ["biosample", "create-field"],
        ["--display-name", "pH", "--data-type", "text"],
        ("POST", URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY),
        {"display_name": "pH", "data_type": "text"},
        id="biosample-create-field",
    ),
    pytest.param(
        ["prep-sample", "create-field"],
        ["--display-name", "pH", "--data-type", "text"],
        ("POST", URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY),
        {"display_name": "pH", "data_type": "text"},
        id="prep-sample-create-field",
    ),
    pytest.param(
        ["biosample", "get-by-unique-field"],
        ["--unique-field-display-name", "host subject id", "--unique-field-value", "HS-1"],
        ("POST", URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD),
        _UNIQUE_FIELD_PAIR,
        id="get-by-unique-field",
    ),
    pytest.param(
        ["biosample", "patch-metadata-by-unique-field"],
        ["--unique-field-display-name", "host subject id", "--unique-field-value", "HS-1"]
        + ["--metadata", "pH=7"],
        ("PATCH", URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD),
        {**_UNIQUE_FIELD_PAIR, "metadata": {"pH": "7"}},
        id="patch-metadata-by-unique-field",
    ),
]


@pytest.mark.parametrize(("subcommand", "rest", "method_and_url", "body"), _STUDY_EXPORT_ID_CASES)
def test_main_resolves_study_export_id(monkeypatch, subcommand, rest, method_and_url, body):
    """Tests the case where a study-scoped subcommand names its study by
    --study-export-id: the id is resolved through the study lookup, and the
    request goes to the study it names."""
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={},
        status=200,
        responses_by_url={URL_STUDY_LOOKUP: {"resolved": {"QS7": 7}, "missing": []}},
    )

    rc = main(["--base-url", _BASE, *subcommand, "--study-export-id", "QS7", *rest])

    sent = [(r["method"], r["url"], r["json"]) for r in captured["requests"]]
    method, url_template = method_and_url
    expected_sent = [
        (
            "POST",
            f"{_BASE}{URL_STUDY_LOOKUP}",
            {"key": EXPORT_ENTITY_ID, "values": ["QS7"], "return_key": IDX_KEY},
        ),
        (method, f"{_BASE}{url_template.format(study_idx=7)}", body),
    ]
    assert (rc, sent) == (0, expected_sent)


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(["study", "patch", "--ena-study-accession", "PRJEB1"], id="study-patch"),
    ],
)
def test_study_unknown_export_id_exits_before_the_route(monkeypatch, capsys, argv):
    """Tests the case where `study patch` names its study by an
    --study-export-id that names no study: the command exits 2 with an error naming
    the id, and sends nothing past the lookup."""
    captured: dict = {}
    _stub_post(
        monkeypatch,
        captured,
        response_json={},
        status=200,
        responses_by_url={URL_STUDY_LOOKUP: {"resolved": {}, "missing": ["QS404"]}},
    )

    with pytest.raises(SystemExit) as exc_info:
        main(["--base-url", _BASE, *argv, "--study-export-id", "QS404"])

    sent = [r["url"] for r in captured["requests"]]
    assert (exc_info.value.code, sent) == (2, [f"{_BASE}{URL_STUDY_LOOKUP}"])
    assert "QS404" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# submit-align-pool
# ---------------------------------------------------------------------------
# A THIN client, like submit-block-mask-pool: sample selection, aligner choice,
# reference readiness and block size are ALL resolved server-side, so the CLI does
# no roster GET, no reference preflight, and no client-side validation beyond
# argparse. It POSTs one AlignPlanRequest and renders the plan.


def _run_submit_align_pool(*, run=3, pool=5, reference=16, mask=10, only_missing=False):
    from qiita_control_plane.cli.user import main

    argv = [
        "submit-align-pool",
        "--sequencing-run-idx",
        str(run),
        "--sequenced-pool-idx",
        str(pool),
        "--reference",
        *fake_reference(reference),
        "--mask-idx",
        str(mask),
    ]
    if only_missing:
        argv += ["--only-missing"]
    return main(argv)


def _align_plan_body(**overrides):
    body = {
        "sequencing_run_idx": 3,
        "sequenced_pool_idx": 5,
        "reference_idx": 16,
        "aligner": "minimap2",
        "samples_planned": 26,
        "samples_skipped_existing": 0,
        "samples_skipped_no_mask": 0,
        "samples_skipped_mask_incomplete": 0,
        "samples_skipped_no_reads": 0,
        "partitions": [],
        "blocks": [
            {"block_idx": 1, "work_ticket_idx": 10, "read_count": 1000000},
            {"block_idx": 2, "work_ticket_idx": 11, "read_count": 451794},
        ],
        "blocks_created": 2,
    }
    body.update(overrides)
    return body


def test_submit_align_pool_single_plan_call_passthrough(monkeypatch, capsys):
    """Exactly ONE POST to the align-plan endpoint, carrying the reference + mask +
    only_missing. No roster GET and no reference-readiness preflight: the server
    owns both."""
    captured: dict = {}
    _stub_multi_response(monkeypatch, captured, responses=[(202, _align_plan_body())])
    rc = _run_submit_align_pool()
    assert rc == 0

    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 1
    assert posts[0]["url"].endswith("/sequencing-run/3/sequenced-pool/5/align-plan")
    assert posts[0]["json"] == {"reference_idx": 16, "mask_idx": 10, "only_missing": False}
    assert [r["method"] for r in captured["requests"]] == ["POST"]
    assert not [r for r in captured["requests"] if "/reference/" in r["url"]]


def test_submit_align_pool_only_missing_is_passed_through(monkeypatch, capsys):
    """--only-missing rides the body (applied server-side), still one POST."""
    captured: dict = {}
    _stub_multi_response(monkeypatch, captured, responses=[(202, _align_plan_body())])
    assert _run_submit_align_pool(only_missing=True) == 0
    posts = [r for r in captured["requests"] if r["method"] == "POST"]
    assert len(posts) == 1
    assert posts[0]["json"] == {"reference_idx": 16, "mask_idx": 10, "only_missing": True}


def test_submit_align_pool_summary_reports_the_block_read_count(monkeypatch, capsys):
    """The stderr summary names the per-block read count.

    This is the line that makes a mis-tiled plan visible at SUBMIT time: block size
    is resolved server-side from the platform, so the response is the first place it
    is observable. A short tail block renders as a min-max range, not a per-block
    list, so a 46-block plan stays one readable line. JSON still goes to stdout.
    """
    captured: dict = {}
    _stub_multi_response(monkeypatch, captured, responses=[(202, _align_plan_body())])
    assert _run_submit_align_pool() == 0
    out = capsys.readouterr()
    assert json.loads(out.out)["blocks_created"] == 2
    assert "451794-1000000 reads" in out.err
    assert "planned 26 sample(s) into 2 block(s)" in out.err
    assert "minimap2" in out.err


def test_submit_align_pool_summary_reports_skipped_samples(monkeypatch, capsys):
    """Every skip reason reaches the summary — four separate counts in the body that
    are easy to miss in raw JSON, and the difference between 'nothing to do' and
    'named the wrong mask'."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[
            (
                202,
                _align_plan_body(
                    samples_planned=0,
                    samples_skipped_mask_incomplete=4,
                    samples_skipped_no_reads=1,
                    blocks=[],
                    blocks_created=0,
                ),
            )
        ],
    )
    assert _run_submit_align_pool() == 0
    err = capsys.readouterr().err
    assert "4 masking-incomplete" in err
    assert "1 no-reads" in err
    # No blocks: the size is genuinely unknown rather than a misleading 0.
    assert "unknown reads" in err


def test_submit_align_pool_server_refusal_is_surfaced(monkeypatch, capsys):
    """A 409 (already-gated pool / unsharded reference) is the server's to raise;
    the CLI surfaces it as a non-zero exit rather than pre-empting it."""
    captured: dict = {}
    _stub_multi_response(
        monkeypatch,
        captured,
        responses=[(409, {"detail": "samples already have an alignment gate"})],
    )
    assert _run_submit_align_pool() != 0


# ---------------------------------------------------------------------------
# qiita biosample get-by-unique-field / patch-metadata-by-unique-field
# ---------------------------------------------------------------------------


_BIOSAMPLE_BY_UNIQUE_FIELD_RESPONSE = {"biosample_idx": 99, "local_metadata": {}}
_BIOSAMPLE_METADATA_WRITE_RESPONSE = {"biosample_idx": 99, "results": {}}

_UNIQUE_FIELD_ARGS = [
    "--study-idx",
    "7",
    "--unique-field-display-name",
    "host subject id",
    "--unique-field-value",
    "HS-0042",
]


def test_biosample_get_by_unique_field(monkeypatch):
    """The read posts the identifying pair as the whole body, so the value
    never reaches a URL; the study idx is the only thing filling the path."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_BY_UNIQUE_FIELD_RESPONSE, status=200)

    rc = main(["--base-url", _BASE, "biosample", "get-by-unique-field"] + _UNIQUE_FIELD_ARGS)

    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == (f"{_BASE}{URL_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD.format(study_idx=7)}")
    assert captured["json"] == {
        "unique_field_display_name": "host subject id",
        "unique_field_value": "HS-0042",
    }


def test_biosample_patch_metadata_by_unique_field(monkeypatch):
    """The write PATCHes the identifying pair alongside the metadata dict the
    repeated KEY=VALUE flags fold into."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_METADATA_WRITE_RESPONSE, status=200)

    rc = main(
        ["--base-url", _BASE, "biosample", "patch-metadata-by-unique-field"]
        + _UNIQUE_FIELD_ARGS
        + [
            "--metadata",
            "geographic location (latitude)=32.87",
            "--metadata",
            "collection date=2026-03-04",
        ]
    )

    assert rc == 0
    assert captured["method"] == "PATCH"
    assert captured["url"] == (
        f"{_BASE}{URL_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD.format(study_idx=7)}"
    )
    assert captured["json"] == {
        "unique_field_display_name": "host subject id",
        "unique_field_value": "HS-0042",
        "metadata": {
            "geographic location (latitude)": "32.87",
            "collection date": "2026-03-04",
        },
    }


def test_biosample_patch_metadata_by_unique_field_value_containing_equals(monkeypatch):
    """Only the first '=' splits a KEY=VALUE entry, so a value carrying one
    survives intact rather than being truncated or rejected."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_METADATA_WRITE_RESPONSE, status=200)

    rc = main(
        ["--base-url", _BASE, "biosample", "patch-metadata-by-unique-field"]
        + _UNIQUE_FIELD_ARGS
        + ["--metadata", "note=a=b"]
    )

    assert rc == 0
    assert captured["json"]["metadata"] == {"note": "a=b"}


def test_biosample_patch_metadata_by_unique_field_duplicate_key_exits_2(monkeypatch, capsys):
    """A repeated KEY is a typo, not a last-wins overwrite: the CLI refuses
    before any request goes out."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_METADATA_WRITE_RESPONSE, status=200)

    with pytest.raises(SystemExit) as exc:
        main(
            ["--base-url", _BASE, "biosample", "patch-metadata-by-unique-field"]
            + _UNIQUE_FIELD_ARGS
            + ["--metadata", "depth=1", "--metadata", "depth=2"]
        )

    assert exc.value.code == 2
    assert captured["requests"] == []
    err = capsys.readouterr().err
    assert "--metadata" in err
    assert "repeated" in err


def test_biosample_patch_metadata_by_unique_field_global_internal_names_opt_in(monkeypatch):
    """Tests the case where the opt-in is omitted and where it is passed:
    omitted it stays off the wire so the server default applies; passed it
    travels as true."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_METADATA_WRITE_RESPONSE, status=200)

    base = (
        [
            "--base-url",
            _BASE,
            "biosample",
            "patch-metadata-by-unique-field",
        ]
        + _UNIQUE_FIELD_ARGS
        + ["--metadata", f"{BIOSAMPLE_FIELD_HOST_TAXON_ID}=9606"]
    )

    assert main(base) == 0
    assert "global_internal_names" not in captured["json"]

    assert main(base + ["--global-internal-names"]) == 0
    assert captured["json"]["global_internal_names"] is True


def test_biosample_patch_metadata_by_unique_field_requires_metadata(monkeypatch, capsys):
    """The write has nothing to do without at least one metadata entry, so the
    flag is required and its absence exits 2 before any request."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_METADATA_WRITE_RESPONSE, status=200)

    with pytest.raises(SystemExit) as exc:
        main(
            ["--base-url", _BASE, "biosample", "patch-metadata-by-unique-field"]
            + _UNIQUE_FIELD_ARGS
        )

    assert exc.value.code == 2
    assert captured["requests"] == []
    assert "the following arguments are required: --metadata" in capsys.readouterr().err


@pytest.mark.parametrize("omitted", ["--unique-field-display-name", "--unique-field-value"])
def test_biosample_get_by_unique_field_requires_identifying_pair(monkeypatch, capsys, omitted):
    """Tests the case where one half of the identifying pair is missing:
    either half's absence exits 2 before any request, rather than sending a
    partial lookup. The flag name on stderr is what separates the argparse
    refusal from the body-validation one that would otherwise also exit 2."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_BY_UNIQUE_FIELD_RESPONSE, status=200)

    # Drop the flag and the value that follows it from the flat argv list.
    drop_at = _UNIQUE_FIELD_ARGS.index(omitted)
    kept = _UNIQUE_FIELD_ARGS[:drop_at] + _UNIQUE_FIELD_ARGS[drop_at + 2 :]

    with pytest.raises(SystemExit) as exc:
        main(["--base-url", _BASE, "biosample", "get-by-unique-field"] + kept)

    assert exc.value.code == 2
    assert captured["requests"] == []
    assert f"the following arguments are required: {omitted}" in capsys.readouterr().err


def test_biosample_get_by_unique_field_requires_study_flag(monkeypatch, capsys):
    """Tests the case where no study flag is given: the study is the only
    thing filling the path template, so its absence must refuse rather than
    dial a path with a placeholder left unresolved."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_BY_UNIQUE_FIELD_RESPONSE, status=200)

    with pytest.raises(SystemExit) as exc:
        main(
            [
                "--base-url",
                _BASE,
                "biosample",
                "get-by-unique-field",
                "--unique-field-display-name",
                "host subject id",
                "--unique-field-value",
                "HS-0042",
            ]
        )

    assert exc.value.code == 2
    assert captured["requests"] == []
    expected_err = "one of the arguments --study-export-id --study-idx is required"
    assert expected_err in capsys.readouterr().err


def test_biosample_get_by_unique_field_rejects_blank_value(monkeypatch, capsys):
    """Tests the case where the value is present but blank: argparse accepts
    it, so the refusal comes from body construction instead, and must still
    land before any request."""
    from qiita_control_plane.cli.user import main

    captured: dict = {}
    _stub_post(monkeypatch, captured, response_json=_BIOSAMPLE_BY_UNIQUE_FIELD_RESPONSE, status=200)

    with pytest.raises(SystemExit) as exc:
        main(
            [
                "--base-url",
                _BASE,
                "biosample",
                "get-by-unique-field",
                "--study-idx",
                "7",
                "--unique-field-display-name",
                "host subject id",
                "--unique-field-value",
                "   ",
            ]
        )

    assert exc.value.code == 2
    assert captured["requests"] == []
    assert "unique_field_value" in capsys.readouterr().err
