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

import asyncpg
import httpx
import pytest
from qiita_common.api_paths import (
    URL_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS,
    URL_ADMIN_PRINCIPAL_SYSTEM_ROLE,
    URL_ADMIN_STUDY_OWNER_BIOSAMPLE_ID,
    URL_AUTH_WHOAMI,
)
from qiita_common.auth_constants import BEARER_PREFIX
from qiita_common.models import (
    AS_OF_SCOPE,
    DefinitionKind,
    DeprecationRefusal,
    SampleResolutionReason,
    SampleResolutionState,
)
from qiita_common.testing.flight import DoGetStream

from qiita_control_plane.cli._common import QIITA_TOKEN_ENV
from qiita_control_plane.cli.admin._helpers import (
    EXIT_PRECONDITION_FAILED,
    open_admin_connection,
    open_admin_pool,
    requires_database_url,
)
from qiita_control_plane.repositories.block import MASK_SAMPLE_COMPLETED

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


@pytest.mark.parametrize(
    ("argv_origin", "expected_params"),
    [([], {}), (["--origin", "browser"], {"origin": "browser"})],
)
def test_token_revoke_all_calls_correct_url(monkeypatch, argv_origin, expected_params):
    """`--origin` reaches the route as `?origin=`; without it no `origin` is
    sent, so the route revokes every token."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    captured = {}

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        captured["method"] = method
        captured["url"] = url
        captured["auth"] = headers["Authorization"]
        captured["params"] = params
        return httpx.Response(
            200,
            json={"revoked_token_idxs": [1, 2], "already_revoked_count": 0},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    rc = cli.main(
        ["--base-url", "http://localhost:8080", "token", "revoke-all", "--principal-idx", "42"]
        + argv_origin
    )
    assert rc == 0
    assert captured["method"] == "POST"
    assert captured["url"] == (
        f"http://localhost:8080{URL_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS.format(principal_idx=42)}"
    )
    assert captured["auth"] == f"{BEARER_PREFIX}qk_admin"
    assert captured["params"] == expected_params


def test_token_revoke_all_refuses_unknown_origin():
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        cli.main(["token", "revoke-all", "--principal-idx", "42", "--origin", "pat"])
    assert exc.value.code == 2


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
# masked-read-export (parquet path)
# ---------------------------------------------------------------------------


class _FakeFlightResult:
    """Stands in for a pyarrow Flight DoAction result: `.body.to_pybytes()`
    yields the JSON bytes the CLI parses (here, `{"count": N}`)."""

    class _Buf:
        def __init__(self, payload: bytes):
            self._payload = payload

        def to_pybytes(self) -> bytes:
            return self._payload

    def __init__(self, payload: bytes):
        self.body = self._Buf(payload)


def _fake_flight_client_class(tables_by_prep, counts_by_prep=None):
    """Build a fake pyarrow.flight.FlightClient class whose do_get returns the
    queued table for the prep_sample_idx encoded in the (fake) ticket. The
    monkeypatched ticket endpoint encodes {"prep_sample_idx": N} as the ticket
    bytes, so the fake maps a DoGet back to its sample without real signing.

    The stream ends with the row count, and do_action serves the `count_doget`
    probe with `{"count": N}`, both for the ticket's prep: N is from
    `counts_by_prep` when given (a data plane whose rows differ from what's on
    disk, or from what reached the client) else the queued table's row count (the
    consistent "nothing changed" case)."""
    import json as _json

    def _count(prep):
        if counts_by_prep is not None and prep in counts_by_prep:
            return counts_by_prep[prep]
        return tables_by_prep[prep].num_rows

    class _FakeFlightClient:
        # Every constructed instance is recorded so a test can read back the
        # FlightCallOptions the CLI passed to do_get (buffer-alignment fix) and
        # which preps were streamed vs. only counted.
        instances: list = []

        def __init__(self, url):
            self.url = url
            self.do_get_calls = []
            self.do_get_options = []
            self.do_action_calls = []
            _FakeFlightClient.instances.append(self)

        def do_get(self, ticket, options=None):
            prep = _json.loads(bytes(ticket.ticket))["prep_sample_idx"]
            self.do_get_calls.append(prep)
            self.do_get_options.append(options)
            return DoGetStream(tables_by_prep[prep], sent=_count(prep))

        def do_action(self, action, options=None):
            assert action.type == "count_doget"
            prep = _json.loads(action.body.to_pybytes())["prep_sample_idx"]
            self.do_action_calls.append(prep)
            return [_FakeFlightResult(_json.dumps({"count": _count(prep)}).encode())]

        def close(self):
            pass

    _FakeFlightClient.instances = []
    return _FakeFlightClient


def _mask_handle(mask_idx: int) -> str:
    """The fake mask mint's handle for `mask_idx`."""
    return f"QP{900 + mask_idx}"


def _sample_handle(prep_sample_idx: int) -> str:
    """The fake per-sample mint's handle for `prep_sample_idx`."""
    return f"QM{500 + prep_sample_idx}"


def _resolution(prep_sample_idx: int, state, definition_idx, reason=None, ticket=None) -> dict:
    """A roster row's `resolution`, as the route serves it."""
    return {
        "prep_sample_idx": prep_sample_idx,
        "definition_kind": DefinitionKind.MASK.value,
        "state": state.value,
        "definition_idx": definition_idx,
        "reason": None if reason is None else reason.value,
        "work_ticket_idx": ticket,
    }


def _served_sample(sample: dict, mask_idx: int) -> dict:
    """A roster row as the route serves it: a fixture row without a `resolution` is
    processed under the named mask, with its gate there `completed`."""
    resolution = _resolution(sample["prep_sample_idx"], SampleResolutionState.PROCESSED, mask_idx)
    return {"mask_state": MASK_SAMPLE_COMPLETED, "resolution": resolution, **sample}


def _fake_masked_export_http(manifest, mints=None):
    """A fake httpx.request that serves the roster GET, the ticket POST (encoding
    prep_sample_idx and mask_idx into the returned ticket bytes) and the two mask
    handle mints (`_mask_handle`, `_sample_handle`), recording each mint body in
    `mints` when given."""
    import base64 as _b64
    import json as _json

    from qiita_common.api_paths import (
        PATH_ADMIN_MASKED_READ_EXPORT_TICKET,
        PATH_ADMIN_SEQUENCED_POOL_MASKED_READ_EXPORT,
        URL_EXPORTED_IDENTIFIER_MASK,
        URL_EXPORTED_PROCESSING_MASK,
    )

    pool_idx = manifest["sequenced_pool_idx"]
    manifest_suffix = PATH_ADMIN_SEQUENCED_POOL_MASKED_READ_EXPORT.format(
        sequenced_pool_idx=pool_idx
    )
    # The real route resolves every sample across the mask's group. Default any
    # sample that omits its resolution to processed under the named mask, so terse
    # manifests keep exercising the happy path; a test about resolution sets it.
    served = {"group": [manifest["mask_idx"]], "decisions": ROSTER_DECISIONS, **manifest}
    served["samples"] = [_served_sample(s, manifest["mask_idx"]) for s in manifest["samples"]]

    def fake_request(method, url, headers=None, json=None, params=None, timeout=None):
        request = httpx.Request(method, url)
        if method == "GET" and url.endswith(manifest_suffix):
            return httpx.Response(200, json=served, request=request)
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            tok = _b64.b64encode(
                _json.dumps(
                    {"prep_sample_idx": json["prep_sample_idx"], "mask_idx": json["mask_idx"]}
                ).encode()
            ).decode()
            return httpx.Response(201, json={"ticket": tok}, request=request)
        if method == "POST" and url.endswith(URL_EXPORTED_PROCESSING_MASK):
            if mints is not None:
                mints.append(("processing", json))
            body = {
                "mask_idx": json["mask_idx"],
                "export_processing_id": _mask_handle(json["mask_idx"]),
            }
            return httpx.Response(201, json=body, request=request)
        if method == "POST" and url.endswith(URL_EXPORTED_IDENTIFIER_MASK):
            if mints is not None:
                mints.append(("identifier", json))
            identifiers = [
                {"prep_sample_idx": ps, "export_id": _sample_handle(ps)}
                for ps in sorted(json["prep_sample_idx"])
            ]
            body = {
                "mask_idx": json["mask_idx"],
                "identifiers": identifiers,
                "count": len(identifiers),
            }
            return httpx.Response(201, json=body, request=request)
        return httpx.Response(404, request=request)

    return fake_request


def test_masked_read_export_writes_parquet_per_sample(monkeypatch, tmp_path):
    """Happy path: one <accession>.<run>.<pool>.<prep_sample>.parquet per
    prep_sample, with the streamed rows, written 0600."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    tables = {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0

    # Parquet streams straight to a ParquetWriter (no DuckDB/Acero), so it asks
    # for no buffer realignment — only the fastq path needs that. Asserted on the
    # option's value rather than on the options object being `None`: since
    # `--compress` arrived, call options are always constructed (an empty header
    # list plus no read_options, which is wire-equivalent to passing nothing) so
    # that the two independent knobs cannot drop each other.
    import pyarrow.ipc as _ipc

    for opt in fake_cls.instances[0].do_get_options:
        assert opt.read_options.ensure_alignment == _ipc.Alignment.Any
        assert opt.headers == []

    f_a = out_dir / "SAMN_A.QM542.parquet"
    f_b = out_dir / "SAMN_B.QM543.parquet"
    assert f_a.is_file() and f_b.is_file()
    assert (f_a.stat().st_mode & 0o777) == 0o600
    rows_a = (
        duckdb.connect(":memory:")
        .execute(f"SELECT read_id FROM read_parquet('{f_a}') ORDER BY read_id")
        .fetchall()
    )
    assert [r[0] for r in rows_a] == ["rA0", "rA1"]
    n_b = (
        duckdb.connect(":memory:")
        .execute(f"SELECT count(*) FROM read_parquet('{f_b}')")
        .fetchone()[0]
    )
    assert n_b == 1
    # No .partial temp files left behind.
    assert sorted(p.suffix for p in out_dir.iterdir()) == [".json", ".parquet", ".parquet"]


# The text pyarrow gives a parquet export whose data plane went away mid-stream
# (measured against a SIGKILLed data plane: the reader raised OSError with this).
_STREAM_DROPPED = (
    "Flight returned unavailable error, with message: recvmsg:Connection reset by peer. "
    "gRPC client debug context: UNKNOWN:Error received from peer"
)


def _failing_then_serving_client(tables, failures_by_prep, exc_factory):
    """A fake FlightClient whose DoGet for a prep in `failures_by_prep` streams one
    batch and then raises `exc_factory()`, that many times, before serving it whole."""
    import pyarrow as pa

    base = _fake_flight_client_class(tables)
    remaining = dict(failures_by_prep)

    def _failing(table):
        batches = table.to_batches(max_chunksize=1)

        def gen():
            yield batches[0]
            raise exc_factory()

        return DoGetStream(pa.RecordBatchReader.from_batches(table.schema, gen()))

    class _Client(base):
        def do_get(self, ticket, options=None):
            stream = super().do_get(ticket, options)
            prep = self.do_get_calls[-1]
            if remaining.get(prep, 0) > 0:
                remaining[prep] -= 1
                return _failing(tables[prep])
            return stream

    return _Client


def _run_parquet_export(cli, out_dir, *extra):
    return cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            *extra,
        ]
    )


def _two_sample_export(monkeypatch, tickets):
    import pyarrow as pa
    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    served = _fake_masked_export_http(manifest)

    def counting_request(method, url, **kw):
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            tickets.append(kw["json"]["prep_sample_idx"])
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", counting_request)
    return {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }


def test_masked_read_export_retries_a_sample_whose_stream_dropped(monkeypatch, tmp_path):
    """A data plane that goes away mid-stream (a restart) fails that prep_sample's
    attempt; the export mints a fresh ticket and exports it again from the start, and
    the run finishes with every file whole."""
    import duckdb

    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin import masked_export

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    monkeypatch.setattr(masked_export.time, "sleep", lambda _s: None)
    client = _failing_then_serving_client(tables, {42: 2}, lambda: OSError(_STREAM_DROPPED))
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir) == 0
    assert client.instances[0].do_get_calls == [42, 42, 42, 43]
    assert tickets == [42, 42, 42, 43]
    f_a = out_dir / "SAMN_A.QM542.parquet"
    n = duckdb.connect(":memory:").execute(f"SELECT count(*) FROM read_parquet('{f_a}')")
    assert n.fetchone()[0] == 2
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
        "masked-read-export.manifest.json",
    ]


def test_masked_read_export_does_not_retry_a_failure_of_its_own(monkeypatch, tmp_path, capsys):
    """An error that is not a service being unreachable fails the export on its first
    attempt, as before."""
    from qiita_control_plane.cli import admin as cli

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    client = _failing_then_serving_client(
        tables, {42: 1}, lambda: OSError(28, "No space left on device")
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir) == 1
    assert client.instances[0].do_get_calls == [42]
    assert "No space left on device" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []


def test_masked_read_export_gives_up_after_retry_seconds(monkeypatch, tmp_path, capsys):
    """With the retry window spent, a transient failure fails the export, and the
    sample being written leaves no file."""
    from qiita_control_plane.cli import admin as cli

    tickets: list[int] = []
    tables = _two_sample_export(monkeypatch, tickets)
    client = _failing_then_serving_client(tables, {42: 1}, lambda: OSError(_STREAM_DROPPED))
    monkeypatch.setattr("pyarrow.flight.FlightClient", client)

    out_dir = tmp_path / "exp"
    assert _run_parquet_export(cli, out_dir, "--retry-seconds", "0") == 1
    assert client.instances[0].do_get_calls == [42]
    assert "Connection reset by peer" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "abc"])
def test_masked_read_export_refuses_a_retry_window_that_is_not_finite_or_is_negative(
    tmp_path, capsys, value
):
    from qiita_control_plane.cli import admin as cli

    with pytest.raises(SystemExit) as exc:
        _run_parquet_export(cli, tmp_path / "exp", "--retry-seconds", value)
    assert exc.value.code == 2
    assert "must be a finite number >= 0" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("make_exc", "transient"),
    [
        (lambda r: httpx.ConnectError("Connection refused", request=r), True),
        (
            lambda r: httpx.HTTPStatusError(
                "bad gateway", request=r, response=httpx.Response(502, request=r)
            ),
            True,
        ),
        (
            lambda r: httpx.HTTPStatusError(
                "conflict", request=r, response=httpx.Response(409, request=r)
            ),
            False,
        ),
        (lambda r: OSError(_STREAM_DROPPED), True),
        (lambda r: OSError(28, "No space left on device"), False),
        # The fastq path's COPY over a dropped stream (measured, as for the OSError).
        (
            lambda r: __import__("duckdb").InvalidInputException(f"arrow_scan: {_STREAM_DROPPED}"),
            True,
        ),
        (lambda r: RuntimeError(_STREAM_DROPPED), False),
    ],
)
def test_export_failure_is_transient(make_exc, transient):
    """Which failures restart a prep_sample's export: a service unreachable, by type
    and then by text, and nothing raised as a plain bug."""
    from qiita_control_plane.cli.admin.masked_export import _export_failure_is_transient

    assert _export_failure_is_transient(make_exc(httpx.Request("POST", "http://cp"))) is transient


def test_masked_read_export_empty_sample_parquet(monkeypatch, tmp_path):
    """A sample with zero masked reads → a valid empty `<stem>.parquet`. The
    ParquetWriter is opened from `reader.schema`, so even a zero-batch stream
    produces a schema-carrying file (no crash, no missing output)."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    empty = pa.table(
        {"read_id": pa.array([], type=pa.string()), "sequence1": pa.array([], type=pa.string())}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: empty}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    f = out_dir / "SAMN_A.QM542.parquet"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    assert duckdb.connect(":memory:").execute(f"SELECT count(*) FROM '{f}'").fetchone()[0] == 0
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "masked-read-export.manifest.json",
    ]


def test_masked_read_export_parquet_coalesces_row_groups(monkeypatch, tmp_path):
    """A multi-batch stream (the data plane sends ~2048-row DataChunks) must be
    coalesced into row groups sized by ROW_GROUP_SIZE_BYTES, not written one tiny
    row group per batch. Here the whole sample is well under the byte cap, so the
    three input batches land in a single row group (guards the fragmentation
    regression a naive write_batch-per-batch would cause)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    batches = [
        pa.record_batch({"read_id": [f"r{b}{i}" for i in range(4)], "sequence1": ["ACGT"] * 4})
        for b in range(3)
    ]
    table = pa.Table.from_batches(batches)
    assert table.to_reader().read_all().num_rows == 12  # sanity: 3 batches kept
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: table}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    f = out_dir / "SAMN_A.QM542.parquet"
    md = pq.ParquetFile(f).metadata
    assert md.num_rows == 12
    assert md.num_row_groups == 1  # coalesced, not one row group per input batch


def test_masked_read_export_fastq_realigns_flight_buffers(monkeypatch, tmp_path):
    """The fastq path feeds Flight batches into DuckDB (the miint FORMAT FASTQ
    writer) → pyarrow.dataset → Acero. Flight zero-copies the gRPC body at an
    arbitrary base, so without realignment Acero logs a "poorly aligned input
    buffer" warning per column per batch (apache/arrow#37195). Regression guard:
    every fastq DoGet carries read_options with ensure_alignment=DataTypeSpecific."""
    import pyarrow as pa
    import pyarrow.ipc as ipc

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    tables = {
        42: pa.table(
            {
                "read_id": ["rA0"],
                "sequence1": ["ACGT"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        ),
        43: pa.table(
            {
                "read_id": ["rB0"],
                "sequence1": ["CCAA"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        ),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "fastq",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0

    # One client, two DoGets (one per sample), each carrying the realign option.
    assert len(fake_cls.instances) == 1
    options = fake_cls.instances[0].do_get_options
    assert len(options) == 2
    for opt in options:
        assert opt is not None, "fastq do_get called without FlightCallOptions"
        assert opt.read_options.ensure_alignment == ipc.Alignment.DataTypeSpecific


def _run_masked_export_capturing_options(monkeypatch, tmp_path, fmt, extra_argv):
    """Run masked-read-export over one sample and return the captured
    FlightCallOptions of its single DoGet."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    tables = {
        42: pa.table(
            {
                "read_id": ["rA0"],
                "sequence1": ["ACGT"],
                "qual1": _qual([[40, 40, 40, 40]]),
                "sequence2": pa.array([None], type=pa.string()),
                "qual2": _qual([None]),
            }
        )
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            *extra_argv,
        ]
    )
    assert rc == 0
    (options,) = fake_cls.instances[0].do_get_options
    return options


def test_masked_read_export_sends_no_compression_header_by_default(monkeypatch, tmp_path):
    """Default off: this CLI usually runs on the deploy host, which is above the
    break-even bandwidth. The request must stay indistinguishable from one made
    before the flag existed, so a pre-flag data plane still serves it."""
    from qiita_common.flight_constants import IPC_COMPRESSION_HEADER

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "parquet", [])
    assert IPC_COMPRESSION_HEADER.encode() not in dict(options.headers)


def test_masked_read_export_compress_flag_requests_zstd(monkeypatch, tmp_path):
    from qiita_common.flight_constants import (
        IPC_COMPRESSION_HEADER,
        IPC_COMPRESSION_ZSTD,
    )

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "parquet", ["--compress"])
    assert dict(options.headers)[IPC_COMPRESSION_HEADER.encode()] == (IPC_COMPRESSION_ZSTD.encode())


def test_masked_read_export_compress_keeps_the_fastq_realignment(monkeypatch, tmp_path):
    """The two knobs are independent and must not drop each other. Losing
    read_options here would silently reintroduce the Acero buffer-misalignment
    warnings that the realignment fix exists to suppress."""
    import pyarrow.ipc as ipc
    from qiita_common.flight_constants import IPC_COMPRESSION_HEADER

    options = _run_masked_export_capturing_options(monkeypatch, tmp_path, "fastq", ["--compress"])
    assert IPC_COMPRESSION_HEADER.encode() in dict(options.headers)
    assert options.read_options.ensure_alignment == ipc.Alignment.DataTypeSpecific


def test_masked_read_export_aborts_on_null_accession(monkeypatch, tmp_path, capsys):
    """A sample with a null biosample_accession (unsubmitted) fails the whole
    export loudly before any download — no partial output."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": None},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))

    class _BoomFlightClient:
        def __init__(self, url):
            pass

        def do_get(self, ticket):
            raise AssertionError("must not DoGet when a sample is missing its accession")

        def close(self):
            pass

    monkeypatch.setattr("pyarrow.flight.FlightClient", _BoomFlightClient)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert "biosample_accession" in err
    assert "43" in err  # names the offending prep_sample_idx
    assert list(out_dir.iterdir()) == []  # nothing written


def test_masked_read_export_aborts_on_unsafe_accession(monkeypatch, tmp_path, capsys):
    """An accession outside [A-Za-z0-9._-] (here a path separator) fails the
    export up front — guarding the filename path against traversal / SQL-string
    injection. Exit 1, no download, nothing written."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 99, "biosample_accession": "../evil'"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))

    class _BoomFlightClient:
        def __init__(self, url):
            pass

        def do_get(self, ticket):
            raise AssertionError("must not DoGet when a sample's accession is unsafe")

        def close(self):
            pass

    monkeypatch.setattr("pyarrow.flight.FlightClient", _BoomFlightClient)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert "99" in err  # names the offending prep_sample_idx
    assert list(out_dir.iterdir()) == []


def _export_argv(out_dir, fmt="parquet", *extra):
    return [
        "masked-read-export",
        *extra,
        "--sequenced-pool-idx",
        "7",
        "--mask-idx",
        "3",
        "--format",
        fmt,
        "--output-dir",
        str(out_dir),
        "--data-plane-url",
        "grpc://dp:50051",
    ]


# The `decisions` block every fake roster carries unless a test sets its own.
ROSTER_DECISIONS = {
    "decision_set": "sha256:" + "3" * 64,
    "newest_event_at": None,
    "as_of": False,
    "as_of_scope": AS_OF_SCOPE,
    "equivalences_used": 0,
    "equivalences_used_set": "sha256:" + "4" * 64,
}


# A roster resolved across mask 3's group {3, 12}: 42 processed under 3, 43 under
# 12, 44 incomplete (a ticket under 12 still running), 45 not processed anywhere
# (and unsubmitted, which does not matter for a sample that is not exported).
_GROUP_ROSTER = {
    "sequenced_pool_idx": 7,
    "sequencing_run_idx": 5,
    "mask_idx": 3,
    "group": [3, 12],
    "samples": [
        {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
        {
            "prep_sample_idx": 43,
            "biosample_accession": "SAMN_B",
            "mask_state": None,
            "resolution": _resolution(43, SampleResolutionState.PROCESSED, 12),
        },
        {
            "prep_sample_idx": 44,
            "biosample_accession": "SAMN_C",
            "mask_state": None,
            "resolution": _resolution(
                44,
                SampleResolutionState.INCOMPLETE,
                12,
                SampleResolutionReason.IN_PROGRESS,
                ticket=99,
            ),
        },
        {
            "prep_sample_idx": 45,
            "biosample_accession": None,
            "mask_state": None,
            "resolution": _resolution(
                45, SampleResolutionState.NOT_PROCESSED, None, SampleResolutionReason.NO_RUN
            ),
        },
    ],
}


def _group_tables():
    import pyarrow as pa

    return {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }


def _ticket_masks(monkeypatch, served):
    """Wrap `served` to record `(prep_sample_idx, mask_idx)` of each ticket POST."""
    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    tickets: list[tuple[int, int]] = []

    def recording(method, url, **kw):
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            tickets.append((kw["json"]["prep_sample_idx"], kw["json"]["mask_idx"]))
        return served(method, url, **kw)

    return tickets, recording


def test_masked_read_export_as_of_reaches_the_roster_and_each_ticket(monkeypatch, tmp_path):
    """--as-of-event is sent to the roster GET and on every ticket POST, and each
    manifest entry records the roster's decisions."""
    import json as _json

    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    token = "sha256:" + "5" * 64
    decisions = {**ROSTER_DECISIONS, "decision_set": token, "as_of": True}
    served = _fake_masked_export_http({**_GROUP_ROSTER, "decisions": decisions}, [])
    roster_params: list = []
    ticket_as_of: list = []

    def recording(method, url, **kw):
        if method == "GET":
            roster_params.append(kw.get("params"))
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            ticket_as_of.append(kw["json"].get("as_of_event"))
        return served(method, url, **kw)

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", recording)
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))
    out_dir = tmp_path / "exp"
    argv = _export_argv(out_dir, "parquet", "--allow-partial", "--as-of-event", token)
    assert cli.main(argv) == 0

    assert roster_params == [{"mask_idx": 3, "as_of_event": token}]
    assert ticket_as_of == [token, token]
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert {name: entry["decisions"] for name, entry in files.items()} == dict.fromkeys(
        files, decisions
    )


def test_masked_read_export_of_a_deprecated_mask_passes_the_flag_and_marks_the_read(
    monkeypatch, tmp_path, capsys
):
    """--include-deprecated reaches the roster GET; a roster marked deprecated sends
    the flag on every mint and ticket, says so on stderr, and records it per file."""
    import json as _json

    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    roster = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "deprecated": True,
        "deprecation_reason": "kept host reads",
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    mints: list = []
    served = _fake_masked_export_http(roster, mints)
    seen: dict[str, list] = {"params": [], "tickets": []}

    def recording(method, url, **kw):
        if method == "GET":
            seen["params"].append(kw.get("params"))
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            seen["tickets"].append(kw["json"])
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", recording)
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", "--include-deprecated")) == 0

    assert seen["params"] == [{"mask_idx": 3, "include_deprecated": "true"}]
    assert seen["tickets"] == [{"prep_sample_idx": 42, "mask_idx": 3, "include_deprecated": True}]
    assert all(body["include_deprecated"] is True for _, body in mints)
    entry = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]["SAMN_A.QM542.parquet"]
    assert entry["deprecated"] is True
    err = capsys.readouterr().err
    assert "mask 3 is deprecated (kept host reads)" in err
    assert "--include-deprecated" in err


def test_masked_read_export_exports_each_processed_sample_from_its_mask(
    monkeypatch, tmp_path, capsys
):
    """Across a group: each processed sample is exported under the mask it resolved
    to, the rest are listed on stderr with their reason and skipped, the run exits 0
    under --allow-partial, and the manifest names each file by public handles only."""
    import json as _json

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    mints: list = []
    tickets, recording = _ticket_masks(monkeypatch, _fake_masked_export_http(_GROUP_ROSTER, mints))
    monkeypatch.setattr(_common.httpx, "request", recording)
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0

    assert tickets == [(42, 3), (43, 12)]
    assert fake_cls.instances[0].do_get_calls == [42, 43]
    assert sorted(mints, key=lambda m: (m[0], m[1]["mask_idx"])) == [
        ("identifier", {"mask_idx": 3, "prep_sample_idx": [42]}),
        ("identifier", {"mask_idx": 12, "prep_sample_idx": [43]}),
        ("processing", {"mask_idx": 3}),
        ("processing", {"mask_idx": 12}),
    ]
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
        MANIFEST_NAME,
    ]
    text = (out_dir / MANIFEST_NAME).read_text()
    assert _json.loads(text) == {
        "files": {
            "SAMN_A.QM542.parquet": {
                "export_id": _sample_handle(42),
                "biosample_accession": "SAMN_A",
                "export_processing_id": _mask_handle(3),
                "decisions": ROSTER_DECISIONS,
            },
            "SAMN_B.QM543.parquet": {
                "export_id": _sample_handle(43),
                "biosample_accession": "SAMN_B",
                "export_processing_id": _mask_handle(12),
                "decisions": ROSTER_DECISIONS,
            },
        }
    }
    assert "_idx" not in text
    captured = capsys.readouterr()
    assert "exported 2 prep_sample(s)" in captured.out
    assert "not exported: 2 prep_sample(s)" in captured.err
    assert "prep_sample 44: incomplete (in_progress), mask 12, work_ticket 99" in captured.err
    assert "prep_sample 45: not_processed (no_run)" in captured.err


def test_masked_read_export_partial_without_the_flag_exits_1_and_keeps_its_files(
    monkeypatch, tmp_path, capsys
):
    """Without --allow-partial, a run that leaves prep_samples out exits 1; the files
    it wrote stay, recorded in the manifest."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert sorted(_read_export_manifest(out_dir)) == [
        "SAMN_A.QM542.parquet",
        "SAMN_B.QM543.parquet",
    ]
    assert (out_dir / "SAMN_A.QM542.parquet").is_file()
    err = capsys.readouterr().err
    assert "2 prep_sample(s) were not exported" in err and "--allow-partial" in err


def test_masked_read_export_a_ticket_refused_partway_is_left_out(monkeypatch, tmp_path, capsys):
    """A 409 from the ticket route for one prep_sample (its resolution changed after the
    roster was read) lists it with the refusal and the run goes on to the next."""
    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    roster = {**_GROUP_ROSTER, "samples": _GROUP_ROSTER["samples"][:2]}
    served = _fake_masked_export_http(roster)
    resolution = _resolution(
        42, SampleResolutionState.INCOMPLETE, 12, SampleResolutionReason.IN_PROGRESS, ticket=77
    )

    def refusing(method, url, **kw):
        if (
            method == "POST"
            and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET)
            and kw["json"]["prep_sample_idx"] == 42
        ):
            body = {"detail": {"reason": "incomplete", "resolution": resolution}}
            return httpx.Response(409, json=body, request=httpx.Request(method, url))
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", refusing)
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert fake_cls.instances[0].do_get_calls == [43]
    assert sorted(_read_export_manifest(out_dir)) == ["SAMN_B.QM543.parquet"]
    err = capsys.readouterr().err
    assert "prep_sample 42: incomplete (in_progress), mask 12, work_ticket 77" in err
    assert "refused: incomplete" in err
    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0


@pytest.mark.parametrize("extra", [(), ("--allow-partial",)])
def test_masked_read_export_with_nothing_processed_writes_nothing(
    monkeypatch, tmp_path, capsys, extra
):
    """No processed sample: nothing is minted or streamed, the samples are listed,
    and the run exits 1, with or without --allow-partial."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    roster = {**_GROUP_ROSTER, "samples": _GROUP_ROSTER["samples"][2:]}
    mints: list = []
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(roster, mints))
    fake_cls = _fake_flight_client_class({})
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir, "parquet", *extra)) == 1
    assert mints == [] and fake_cls.instances == []
    assert list(out_dir.iterdir()) == []
    captured = capsys.readouterr()
    assert "exported 0 prep_sample(s)" in captured.err
    assert "prep_sample 44" in captured.err and "prep_sample 45" in captured.err


def test_masked_read_export_refused_roster_is_one_error(monkeypatch, tmp_path, capsys):
    """The roster route's 409 for a deprecated mask ends the run before anything
    is written."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")

    def refusing(method, url, **kw):
        return httpx.Response(
            409,
            json={"detail": "mask_definition 3 is deprecated"},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(_common.httpx, "request", refusing)
    out_dir = tmp_path / "exp"
    assert cli.main(_export_argv(out_dir)) == 1
    assert "http error 409" in capsys.readouterr().err
    assert list(out_dir.iterdir()) == []


def _record(out_dir, name, export_processing_id):
    import json as _json

    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    (out_dir / MANIFEST_NAME).write_text(
        _json.dumps(
            {
                "files": {
                    name: {
                        "export_id": "QM1",
                        "biosample_accession": "SAMN_A",
                        "export_processing_id": export_processing_id,
                    }
                }
            }
        )
    )


@pytest.mark.parametrize(
    ("fmt", "name", "refusal"),
    [
        (
            "parquet",
            "SAMN_A.QM542.parquet",
            f"SAMN_A.QM542.parquet (recorded under QP5, now {_mask_handle(3)})",
        ),
        ("fastq", "SAMN_A.QM542.R1.fastq.gz", "refusing to overwrite 1 existing fastq file(s)"),
    ],
)
def test_masked_read_export_refuses_a_file_recorded_under_another_mask(
    monkeypatch, tmp_path, capsys, fmt, name, refusal
):
    """An existing file the manifest records under another mask's handle is never
    replaced: the whole run is refused before any stream, and nothing changes."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    mints: list = []
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER, mints))
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / name).write_bytes(b"from mask 5")
    _record(out_dir, name, "QP5")
    before = (out_dir / MANIFEST_NAME).read_text()

    assert cli.main(_export_argv(out_dir, fmt)) == 1

    err = capsys.readouterr().err
    assert refusal in err
    # The file names carry the prep_sample handles, so both kinds are minted before
    # either name check.
    assert sorted(kind for kind, _ in mints) == [
        "identifier",
        "identifier",
        "processing",
        "processing",
    ]
    assert fake_cls.instances == []
    assert (out_dir / name).read_bytes() == b"from mask 5"
    assert (out_dir / MANIFEST_NAME).read_text() == before
    assert sorted(p.name for p in out_dir.iterdir()) == [name, MANIFEST_NAME]


def test_masked_read_export_a_recorded_file_gone_from_disk_is_no_conflict(monkeypatch, tmp_path):
    """A manifest entry under another mask whose file no longer exists guards
    nothing: the sample is exported and the entry rewritten."""
    import json as _json

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class(_group_tables()))
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    _record(out_dir, "SAMN_A.QM542.parquet", "QP5")

    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert files["SAMN_A.QM542.parquet"]["export_processing_id"] == _mask_handle(3)


def test_masked_read_export_same_mask_keeps_the_count_rule(monkeypatch, tmp_path, capsys):
    """A file recorded under the same mask's handle follows the parquet count rule:
    unchanged counts skip it."""
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    tables = _group_tables()
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    pq.write_table(tables[42], out_dir / "SAMN_A.QM542.parquet")
    _record(out_dir, "SAMN_A.QM542.parquet", _mask_handle(3))

    assert cli.main(_export_argv(out_dir, "parquet", "--allow-partial")) == 0
    assert fake_cls.instances[0].do_get_calls == [43]
    assert "exported 1 prep_sample(s) (skipped 1 already up to date)" in capsys.readouterr().out


_ONE_SAMPLE_ROSTER = {
    "sequenced_pool_idx": 7,
    "sequencing_run_idx": 5,
    "mask_idx": 3,
    "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
}


def _patch_one_sample(monkeypatch, mints=None):
    import pyarrow as pa

    from qiita_control_plane.cli import _common

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(
        _common.httpx, "request", _fake_masked_export_http(_ONE_SAMPLE_ROSTER, mints)
    )
    fake_cls = _fake_flight_client_class(
        {42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]})}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    return fake_cls


@pytest.mark.parametrize("name", ["SAMN_A.QM542.parquet", "SAMN_A.5.7.42.parquet"])
def test_masked_read_export_refuses_an_unrecorded_file(monkeypatch, tmp_path, capsys, name):
    """An export file that the manifest does not record, of the current naming or of the
    earlier one, refuses the run before anything is minted or streamed."""
    from qiita_control_plane.cli import admin as cli

    mints: list = []
    fake_cls = _patch_one_sample(monkeypatch, mints)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / name).write_bytes(b"old")
    (out_dir / "notes.txt").write_text("not an export file")

    assert cli.main(_export_argv(out_dir)) == 1
    err = capsys.readouterr().err
    assert (
        f"holds 1 export file(s) that masked-read-export.manifest.json does not record ({name})"
        in err
    )
    assert "--adopt-unrecorded" in err
    assert mints == [] and fake_cls.instances == []
    assert sorted(p.name for p in out_dir.iterdir()) == [name, "notes.txt"]


def test_masked_read_export_adopt_rewrites_an_unrecorded_file_and_records_it(
    monkeypatch, tmp_path, capsys
):
    """Under --adopt-unrecorded an unrecorded file this run writes is rewritten from the
    data plane, never skipped as up to date, and recorded; the next run needs no flag."""
    import json as _json

    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    fake_cls = _patch_one_sample(monkeypatch)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    # Same count as the data plane's, so only adoption makes this a rewrite.
    pq.write_table(
        pa.table({"read_id": ["x", "y"], "sequence1": ["AAAA", "CCCC"]}),
        out_dir / "SAMN_A.QM542.parquet",
    )

    assert cli.main(_export_argv(out_dir, "parquet", "--adopt-unrecorded")) == 0
    assert fake_cls.instances[0].do_get_calls == [42]
    assert pq.read_table(out_dir / "SAMN_A.QM542.parquet").column("read_id").to_pylist() == [
        "rA0",
        "rA1",
    ]
    files = _json.loads((out_dir / MANIFEST_NAME).read_text())["files"]
    assert files == {
        "SAMN_A.QM542.parquet": {
            "export_id": _sample_handle(42),
            "biosample_accession": "SAMN_A",
            "export_processing_id": _mask_handle(3),
            "decisions": ROSTER_DECISIONS,
        }
    }
    capsys.readouterr()

    assert cli.main(_export_argv(out_dir)) == 0
    assert "(skipped 1 already up to date)" in capsys.readouterr().out


@pytest.mark.parametrize("fmt", ["parquet", "fastq"])
def test_masked_read_export_adopt_replaces_a_file_of_the_earlier_naming(
    monkeypatch, tmp_path, capsys, fmt
):
    """A file named <accession>.<run>.<pool>.<prep_sample> is replaced: the new-named
    file is written and recorded, then the old one is removed. Other files, including
    another pool's old-named file, stay; the next run needs no flag for this pool's."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import _read_export_manifest

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_ONE_SAMPLE_ROSTER))
    se = {
        "qual1": _qual([[40] * 4]),
        "sequence2": pa.array([None], type=pa.string()),
        "qual2": _qual([None]),
    }
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient",
        _fake_flight_client_class(
            {42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"], **se})}
        ),
    )
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    suffix = "parquet" if fmt == "parquet" else "fastq.gz"
    old = out_dir / f"SAMN_A.5.7.42.{suffix}"
    old.write_bytes(b"old")
    other_pool = out_dir / f"SAMN_Z.5.9.77.{suffix}"
    other_pool.write_bytes(b"other pool")
    (out_dir / "notes.txt").write_text("kept")

    assert cli.main(_export_argv(out_dir, fmt, "--adopt-unrecorded")) == 0
    captured = capsys.readouterr()
    assert (
        "replaced the earlier-named files of 1 prep_sample(s), removing 1 file(s)" in captured.out
    )
    assert "left 1 unrecorded export file(s) in place" in captured.err
    new = f"SAMN_A.QM542.{suffix}"
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [new, other_pool.name, "notes.txt", "masked-read-export.manifest.json"]
    )
    assert sorted(_read_export_manifest(out_dir)) == [new]
    # Every dot-separated part of the new name is public: no run, pool or prep_sample idx.
    assert not {"5", "7", "42", "3"} & set(new.split("."))


def test_masked_read_export_adopted_file_of_a_refused_sample_is_listed(
    monkeypatch, tmp_path, capsys
):
    """Under --adopt-unrecorded, an unrecorded file of a prep_sample whose ticket is then
    refused (409) stays unrecorded and is listed as left in place."""
    from qiita_common.api_paths import PATH_ADMIN_MASKED_READ_EXPORT_TICKET

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    _patch_one_sample(monkeypatch)
    served = _fake_masked_export_http(_ONE_SAMPLE_ROSTER)

    def refusing(method, url, **kw):
        if method == "POST" and url.endswith(PATH_ADMIN_MASKED_READ_EXPORT_TICKET):
            body = {"detail": {"reason": "x", "mask_idx": 3, "mask_state": "invalidated"}}
            return httpx.Response(409, json=body, request=httpx.Request(method, url))
        return served(method, url, **kw)

    monkeypatch.setattr(_common.httpx, "request", refusing)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / "SAMN_A.QM542.parquet").write_bytes(b"old")

    assert cli.main(_export_argv(out_dir, "parquet", "--adopt-unrecorded")) == 1
    err = capsys.readouterr().err
    assert "left 1 unrecorded export file(s) in place" in err and "SAMN_A.QM542.parquet" in err
    assert "mask_sample.state='invalidated'" in err


def test_masked_read_export_an_empty_or_new_directory_needs_no_flag(monkeypatch, tmp_path):
    from qiita_control_plane.cli import admin as cli

    _patch_one_sample(monkeypatch)
    empty = tmp_path / "empty"
    empty.mkdir()
    assert cli.main(_export_argv(empty)) == 0
    assert cli.main(_export_argv(tmp_path / "new")) == 0


def test_masked_read_export_manifest_keeps_entries_another_run_recorded(tmp_path):
    """Each record re-reads the manifest, so an entry that another run wrote after
    this one started is kept rather than overwritten by this run's copy."""
    import json as _json

    from qiita_control_plane.cli.admin.masked_export import (
        MANIFEST_NAME,
        _read_export_manifest,
        _record_in_export_manifest,
    )

    entry = {"export_id": "QM1", "biosample_accession": "SAMN_A", "export_processing_id": "QP3"}
    _record_in_export_manifest(tmp_path, {"a.parquet": entry})
    assert _read_export_manifest(tmp_path) == {"a.parquet": entry}
    # Another run records b; this one, which read the manifest before, then records c.
    _record_in_export_manifest(tmp_path, {"b.parquet": entry})
    _record_in_export_manifest(tmp_path, {"c.parquet": entry})
    files = _json.loads((tmp_path / MANIFEST_NAME).read_text())["files"]
    assert sorted(files) == ["a.parquet", "b.parquet", "c.parquet"]
    assert sorted(p.name for p in tmp_path.iterdir()) == [MANIFEST_NAME]


def test_masked_read_export_manifest_waits_for_another_runs_lock(tmp_path):
    """A record waits while another run holds the directory's lock, then merges."""
    import fcntl
    import os
    import threading

    from qiita_control_plane.cli.admin.masked_export import (
        _read_export_manifest,
        _record_in_export_manifest,
    )

    entry = {"export_id": "QM1", "biosample_accession": "SAMN_A", "export_processing_id": "QP3"}
    held = os.open(tmp_path, os.O_RDONLY)
    fcntl.flock(held, fcntl.LOCK_EX)
    try:
        writer = threading.Thread(
            target=_record_in_export_manifest, args=(tmp_path, {"a.parquet": entry})
        )
        writer.start()
        writer.join(timeout=0.5)
        assert writer.is_alive()
        assert _read_export_manifest(tmp_path) == {}
    finally:
        os.close(held)
    writer.join(timeout=10)
    assert not writer.is_alive()
    assert _read_export_manifest(tmp_path) == {"a.parquet": entry}


def test_masked_read_export_refuses_an_unreadable_manifest(monkeypatch, tmp_path, capsys):
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli
    from qiita_control_plane.cli.admin.masked_export import MANIFEST_NAME

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(_GROUP_ROSTER))
    fake_cls = _fake_flight_client_class(_group_tables())
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    (out_dir / MANIFEST_NAME).write_text('{"files": [1]}')

    assert cli.main(_export_argv(out_dir)) == 1
    assert "is not a masked-read-export manifest" in capsys.readouterr().err
    assert fake_cls.instances == []


def test_masked_read_export_creates_missing_output_dir(monkeypatch, tmp_path):
    """The output directory (and any missing parents) is created on demand — it
    need not pre-exist."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient",
        _fake_flight_client_class({42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"]})}),
    )

    out_dir = tmp_path / "new" / "nested" / "exp"  # none of these exist yet
    assert not out_dir.exists()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    assert (out_dir / "SAMN_A.QM542.parquet").is_file()


def test_masked_read_export_skips_unchanged_parquet(monkeypatch, tmp_path, capsys):
    """Re-exporting when nothing changed skips every sample: the second run probes
    the data plane's count (count_doget), finds it equals the on-disk record
    count, and neither re-streams (no DoGet) nor rewrites the file."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    tables = {
        42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]}),
        43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"]}),
    }
    fake_cls = _fake_flight_client_class(tables)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    argv = [
        "masked-read-export",
        "--sequenced-pool-idx",
        "7",
        "--mask-idx",
        "3",
        "--format",
        "parquet",
        "--output-dir",
        str(out_dir),
        "--data-plane-url",
        "grpc://dp:50051",
    ]
    assert cli.main(argv) == 0  # first export writes both files
    assert fake_cls.instances[0].do_get_calls == [42, 43]
    capsys.readouterr()  # discard first-run output

    assert cli.main(argv) == 0  # second export: nothing changed
    assert "exported 0 prep_sample(s) (skipped 2 already up to date)" in capsys.readouterr().out
    # The re-run client streamed nothing (every sample skipped) but counted both.
    rerun = fake_cls.instances[-1]
    assert rerun.do_get_calls == []
    assert sorted(rerun.do_action_calls) == [42, 43]


def test_masked_read_export_overwrites_changed_parquet(monkeypatch, tmp_path):
    """When the data plane's count differs from the on-disk file (reads added or
    removed since the last export), the sample is re-streamed and overwritten."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    # A stale on-disk export with 1 row; the data plane now reports 2.
    pq.write_table(
        pa.table({"read_id": ["old"], "sequence1": ["AAAA"]}),
        out_dir / "SAMN_A.QM542.parquet",
    )
    _record(out_dir, "SAMN_A.QM542.parquet", _mask_handle(3))
    fake_cls = _fake_flight_client_class(  # count_doget defaults to the table's 2 rows
        {42: pa.table({"read_id": ["rA0", "rA1"], "sequence1": ["ACGT", "TTGG"]})}
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 0
    # On-disk (1) != remote (2) → counted, then re-streamed and overwritten.
    assert fake_cls.instances[-1].do_action_calls == [42]
    assert fake_cls.instances[-1].do_get_calls == [42]
    assert pq.ParquetFile(out_dir / "SAMN_A.QM542.parquet").metadata.num_rows == 2


# The manifest GET runs before the loop over prep_samples and the ticket POST
# inside it; each sits under its own except arms.
@pytest.mark.parametrize("unreachable_method", ["GET", "POST"])
def test_masked_read_export_unreachable_control_plane_is_one_line(
    monkeypatch, tmp_path, capsys, unreachable_method
):
    """A connection failure (no HTTP response at all) is one stderr line naming
    the URL it tried, and exit 1, not a traceback, whichever request hits it.
    `--retry-seconds 0` so the ticket POST's failure is reported on its first
    attempt rather than after the retry window."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    serve = _fake_masked_export_http(manifest)

    def fake_request(method, url, **kwargs):
        if method == unreachable_method:
            raise httpx.ConnectError("Connection refused", request=httpx.Request(method, url))
        return serve(method, url, **kwargs)

    monkeypatch.setattr(_common.httpx, "request", fake_request)
    fake_cls = _fake_flight_client_class({42: pa.table({"read_id": ["r"], "sequence1": ["A"]})})
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "--base-url",
            "http://localhost:9999",
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "parquet",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
            "--retry-seconds",
            "0",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.count("\n") == 1
    assert "could not reach http://localhost:9999" in err
    assert list(out_dir.iterdir()) == []


# ---------------------------------------------------------------------------
# masked-read-export (fastq path — R1/R2)
#
# These run the REAL miint FORMAT FASTQ writer (miint is a core dependency,
# installed/loaded by setup_miint_test_env in tests/conftest.py). The fake
# Flight stream hands DuckDB a table carrying the read_masked macro's columns
# (read_id, sequence1, qual1, sequence2, qual2; qual* are UTINYINT[]); pairing
# is read from sequence2 null-ness, since the manifest carries no paired flag.
# ---------------------------------------------------------------------------


def _qual(rows):
    """A UTINYINT[]-typed Arrow column (list<uint8>) — what read_fastx emits and
    the FASTQ writer encodes back as ASCII phred+33."""
    import pyarrow as pa

    return pa.array(rows, type=pa.list_(pa.uint8()))


def _read_gz_text(path):
    """Decompress a gzip-compressed fastq output to text (fastq is written
    `<stem>.fastq.gz` via the FORMAT FASTQ writer's COMPRESSION 'gzip')."""
    import gzip

    with gzip.open(path, "rt") as fh:
        return fh.read()


def _run_masked_export(
    monkeypatch, tmp_path, table, *, fmt="fastq", data_plane_url="grpc://dp:50051"
):
    """Drive a single-prep_sample export against the fake manifest, returning
    (rc, out_dir). A fake Flight stream serves `table`; with `table=None` none is
    installed, so pyarrow builds a real client from `data_plane_url`."""
    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    if table is not None:
        monkeypatch.setattr("pyarrow.flight.FlightClient", _fake_flight_client_class({42: table}))

    out_dir = tmp_path / "exp"
    out_dir.mkdir(exist_ok=True)
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            data_plane_url,
        ]
    )
    return rc, out_dir


def test_masked_read_export_single_end_fastq(monkeypatch, tmp_path):
    """A single-end sample (sequence2 NULL throughout) → one gzip <stem>.fastq.gz,
    0600, no R1/R2 split. UTINYINT[] qual written ASCII phred+33 (Q40 → 'I')."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array(["rS0", "rS1"]),
            "sequence1": pa.array(["GGGGCCCC", "AAAACCCC"]),
            "qual1": _qual([[40] * 8, [40] * 8]),
            "sequence2": pa.array([None, None], type=pa.string()),
            "qual2": _qual([None, None]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    f = out_dir / "SAMN_A.QM542.fastq.gz"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    lines = _read_gz_text(f).splitlines()
    assert lines[:4] == ["@rS0", "GGGGCCCC", "+", "IIIIIIII"]
    assert len(lines) == 8  # two single-end records, 4 lines each
    # No paired split, no leftover .partial.
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.fastq.gz",
        "masked-read-export.manifest.json",
    ]


def test_masked_read_export_paired_fastq_r1_r2(monkeypatch, tmp_path):
    """A paired sample (sequence2 set) → <stem>.R1.fastq.gz + <stem>.R2.fastq.gz via
    the {ORIENTATION} placeholder, each 0600, no single-file <stem>.fastq.gz. Mates
    split sequence1→R1 / sequence2→R2; qual phred+33 (Q30..37 → '?@ABCDEF')."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array(["readP1", "readP2"]),
            "sequence1": pa.array(["ACGTACGT", "AAAACCCC"]),
            "qual1": _qual([[30, 31, 32, 33, 34, 35, 36, 37], [38] * 8]),
            "sequence2": pa.array(["TTGGCCAA", "GGGGTTTT"]),
            "qual2": _qual([[20, 21, 22, 23, 24, 25, 26, 27], [28] * 8]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    r1 = out_dir / "SAMN_A.QM542.R1.fastq.gz"
    r2 = out_dir / "SAMN_A.QM542.R2.fastq.gz"
    assert r1.is_file() and r2.is_file()
    assert (r1.stat().st_mode & 0o777) == 0o600
    assert (r2.stat().st_mode & 0o777) == 0o600
    assert _read_gz_text(r1).splitlines()[:4] == ["@readP1", "ACGTACGT", "+", "?@ABCDEF"]
    assert _read_gz_text(r2).splitlines()[:4] == ["@readP1", "TTGGCCAA", "+", "56789:;<"]
    assert len(_read_gz_text(r1).splitlines()) == 8  # two records per mate
    assert len(_read_gz_text(r2).splitlines()) == 8
    # Split output only — no single-file form, no leftover .partial.
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.R1.fastq.gz",
        "SAMN_A.QM542.R2.fastq.gz",
        "masked-read-export.manifest.json",
    ]


def test_masked_read_export_paired_fastq_streams_all_batches(monkeypatch, tmp_path):
    """Pairing is decided by peeking the FIRST batch; the rest of the stream must
    still reach the COPY. A 2-batch paired stream → both reads land in R1/R2,
    guarding against the peeked prefix being dropped (not chained back)."""
    import pyarrow as pa

    b1 = pa.record_batch(
        {
            "read_id": pa.array(["p1"]),
            "sequence1": pa.array(["ACGTACGT"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array(["TTGGCCAA"]),
            "qual2": _qual([[40] * 8]),
        }
    )
    b2 = pa.record_batch(
        {
            "read_id": pa.array(["p2"]),
            "sequence1": pa.array(["AAAACCCC"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array(["GGGGTTTT"]),
            "qual2": _qual([[40] * 8]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, pa.Table.from_batches([b1, b2]))
    assert rc == 0

    r1 = _read_gz_text(out_dir / "SAMN_A.QM542.R1.fastq.gz").splitlines()
    r2 = _read_gz_text(out_dir / "SAMN_A.QM542.R2.fastq.gz").splitlines()
    assert "@p1" in r1 and "@p2" in r1  # both reads, not only the peeked first batch
    assert "@p1" in r2 and "@p2" in r2


def test_masked_read_export_empty_sample_fastq(monkeypatch, tmp_path):
    """A sample with zero masked reads → one empty <stem>.fastq.gz, no R1/R2 split.
    `bool_or(...)` over zero rows is SQL NULL, so pairing detection must treat an
    empty sample as single-end (not crash, not split)."""
    import pyarrow as pa

    table = pa.table(
        {
            "read_id": pa.array([], type=pa.string()),
            "sequence1": pa.array([], type=pa.string()),
            "qual1": _qual([]),
            "sequence2": pa.array([], type=pa.string()),
            "qual2": _qual([]),
        }
    )
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 0

    f = out_dir / "SAMN_A.QM542.fastq.gz"
    assert f.is_file()
    assert (f.stat().st_mode & 0o777) == 0o600
    assert _read_gz_text(f) == ""  # zero records
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "SAMN_A.QM542.fastq.gz",
        "masked-read-export.manifest.json",
    ]


# Any one of the names a prep_sample's export could commit blocks the run: the
# single-end file, or either half of a prior paired export.
@pytest.mark.parametrize("suffix", ["fastq.gz", "R1.fastq.gz", "R2.fastq.gz"])
def test_masked_read_export_fastq_refuses_existing_file(monkeypatch, tmp_path, capsys, suffix):
    """fastq export never overwrites: if any target filename already exists, the
    command fails up front (exit 1) before constructing a Flight client or
    streaming — no count probe, no DoGet, and the existing file is left intact."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [
            {"prep_sample_idx": 42, "biosample_accession": "SAMN_A"},
            {"prep_sample_idx": 43, "biosample_accession": "SAMN_B"},
        ],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    se = {
        "qual1": _qual([[40] * 4]),
        "sequence2": pa.array([None], type=pa.string()),
        "qual2": _qual([None]),
    }
    fake_cls = _fake_flight_client_class(
        {
            42: pa.table({"read_id": ["rA0"], "sequence1": ["ACGT"], **se}),
            43: pa.table({"read_id": ["rB0"], "sequence1": ["CCAA"], **se}),
        }
    )
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    preexisting = out_dir / f"SAMN_B.QM543.{suffix}"
    preexisting.write_bytes(b"stale")
    _record(out_dir, preexisting.name, _mask_handle(3))

    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            "fastq",
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert "refusing to overwrite" in err
    assert preexisting.name in err
    # Failed before any Flight work; the stale file is the only thing on disk.
    assert fake_cls.instances == []
    assert preexisting.read_bytes() == b"stale"
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(
        [preexisting.name, "masked-read-export.manifest.json"]
    )


# A refused DoGet and a stream cut after its first batch reach different except
# arms in `_handle_masked_read_export`; the comment on the later arm says why.
@pytest.mark.parametrize(
    ("fmt", "failure", "prefix", "message"),
    [
        ("parquet", "refused", "flight error: ", "data plane unavailable"),
        ("parquet", "midstream", "error: ", "data plane stream cut"),
        ("fastq", "midstream", "error: Invalid Input Error: ", "data plane stream cut"),
    ],
)
def test_masked_read_export_data_plane_failure_is_an_error_not_a_traceback(
    monkeypatch, tmp_path, capsys, fmt, failure, prefix, message
):
    """A data plane failure, whether it refuses the DoGet or cuts the stream after
    its first batch, is a stderr message and exit 1, and the prep_sample being
    written leaves no partial file behind."""
    import pyarrow as pa
    import pyarrow.flight as flight

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    table = pa.table(
        {
            "read_id": pa.array(["rS0"]),
            "sequence1": pa.array(["GGGGCCCC"]),
            "qual1": _qual([[40] * 8]),
            "sequence2": pa.array([None], type=pa.string()),
            "qual2": _qual([None]),
        }
    )

    def batches():
        yield from table.to_batches()
        raise OSError("data plane stream cut")

    def do_get(self, ticket, options=None):
        if failure == "refused":
            raise flight.FlightUnavailableError("data plane unavailable")
        return DoGetStream(pa.RecordBatchReader.from_batches(table.schema, batches()))

    fake_cls = _fake_flight_client_class({42: table})
    monkeypatch.setattr(fake_cls, "do_get", do_get)
    monkeypatch.setattr("pyarrow.flight.FlightClient", fake_cls)

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith(prefix), err
    assert message in err
    assert list(out_dir.iterdir()) == []


def test_masked_read_export_miint_load_failure_is_an_error_not_a_traceback(
    monkeypatch, tmp_path, capsys
):
    """A fastq export on a client where miint cannot be installed or loaded is a
    stderr message and exit 1, before any prep_sample is streamed."""
    import duckdb
    import pyarrow as pa

    from qiita_control_plane.cli.admin import masked_export

    def no_miint():
        raise duckdb.IOException("Failed to download extension miint")

    monkeypatch.setattr(masked_export, "connect_with_miint", no_miint)
    table = pa.table({"read_id": ["rS0"], "sequence1": ["GGGG"]})
    rc, out_dir = _run_masked_export(monkeypatch, tmp_path, table)
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith("error: "), err
    assert "Failed to download extension miint" in err
    assert list(out_dir.iterdir()) == []


@pytest.mark.parametrize(
    ("data_plane_url", "message"),
    [
        ("not a uri", "Cannot parse URI"),
        # Parses, but Flight has no transport for the scheme (ArrowKeyError).
        ("http://dp:50051", "No client transport implementation for http"),
    ],
)
def test_masked_read_export_refused_data_plane_url_is_an_error(
    monkeypatch, tmp_path, capsys, data_plane_url, message
):
    """pyarrow refuses the URL when the client is built; that is a stderr
    message and exit 1, not a traceback."""
    rc, out_dir = _run_masked_export(
        monkeypatch, tmp_path, None, fmt="parquet", data_plane_url=data_plane_url
    )
    assert rc == 1
    err = capsys.readouterr().err
    assert err.startswith("error: "), err
    assert message in err
    assert list(out_dir.iterdir()) == []


def test_masked_read_export_unreadable_parquet_target_is_an_error(monkeypatch, tmp_path, capsys):
    """An existing parquet target that is not parquet cannot be counted for the
    re-export check; that is a stderr message and exit 1, and the file is left
    as it was."""
    import pyarrow as pa

    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    target = out_dir / "SAMN_A.QM542.parquet"
    target.write_bytes(b"not parquet")
    table = pa.table({"read_id": ["r"], "sequence1": ["A"]})
    rc, _ = _run_masked_export(monkeypatch, tmp_path, table, fmt="parquet")
    assert rc == 1
    assert capsys.readouterr().err.startswith("error: ")
    assert target.read_bytes() == b"not parquet"


def test_masked_read_export_bug_is_a_traceback(monkeypatch, tmp_path):
    """A plain ValueError from this code is a bug, not a failure of the data
    plane or the client host, so the handler lets it propagate."""
    import pyarrow as pa

    from qiita_control_plane.cli.admin import masked_export

    def bug(*args, **kwargs):
        raise ValueError("a bug in the writer")

    monkeypatch.setattr(masked_export, "_write_masked_sample", bug)
    table = pa.table({"read_id": ["r"], "sequence1": ["A"]})
    with pytest.raises(ValueError, match="a bug in the writer"):
        _run_masked_export(monkeypatch, tmp_path, table, fmt="parquet")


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
    assert "cancelled 1/2" in err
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


def test_export_stem_is_the_accession_and_the_export_id():
    """Pins the stem's exact shape: the biosample accession and the prep_sample's public
    handle, nothing else."""
    from qiita_control_plane.cli.admin.masked_export import _export_stem

    assert _export_stem("SAMN_A", "QM542") == "SAMN_A.QM542"


@pytest.mark.parametrize(
    ("name", "export", "legacy"),
    [
        ("SAMN_A.QM542.parquet", True, False),
        ("SAMN_A.QM542.R1.fastq.gz", True, False),
        ("SAMN_A.5.7.42.parquet", False, True),
        ("SAMN_A.5.7.42.R2.fastq.gz", False, True),
        ("SAMN_A.QM542.parquet.partial", False, False),
        ("notes.txt", False, False),
        ("SAMN_A.5.7.parquet", False, False),
    ],
)
def test_export_file_name_patterns(name, export, legacy):
    from qiita_control_plane.cli.admin.masked_export import _EXPORT_NAME, _LEGACY_NAME

    assert bool(_EXPORT_NAME.match(name)) is export
    assert bool(_LEGACY_NAME.match(name)) is legacy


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
    assert "only_missing=true" in err

    assert cli.main(["alignment", "abandon-plan", "7", "--allow-rearmed"]) == 0
    assert captured["json"] == {"allow_rearmed": True}


@pytest.mark.parametrize("fmt", ["parquet", "fastq"])
def test_masked_read_export_leaves_no_file_when_the_stream_is_short(
    monkeypatch, tmp_path, capsys, fmt
):
    """The data plane counts one row more than sample 42's stream delivers. The
    count check runs before the partials are renamed, so no file of that sample is
    left under any name, and the command reports it and exits 1."""
    import pyarrow as pa

    from qiita_control_plane.cli import _common
    from qiita_control_plane.cli import admin as cli

    monkeypatch.setenv(QIITA_TOKEN_ENV, "qk_admin")
    manifest = {
        "sequenced_pool_idx": 7,
        "sequencing_run_idx": 5,
        "mask_idx": 3,
        "samples": [{"prep_sample_idx": 42, "biosample_accession": "SAMN_A"}],
    }
    monkeypatch.setattr(_common.httpx, "request", _fake_masked_export_http(manifest))
    tables = {
        42: pa.table(
            {
                "sequence_idx": pa.array([1, 2], pa.int64()),
                "read_id": ["rA0", "rA1"],
                "sequence1": ["ACGT", "TTGG"],
                "qual1": pa.array([[30] * 4, [30] * 4], pa.list_(pa.uint8())),
                "sequence2": pa.array([None, None], pa.string()),
                "qual2": pa.array([None, None], pa.list_(pa.uint8())),
            }
        )
    }
    monkeypatch.setattr(
        "pyarrow.flight.FlightClient", _fake_flight_client_class(tables, counts_by_prep={42: 3})
    )
    out_dir = tmp_path / "exp"
    out_dir.mkdir()
    rc = cli.main(
        [
            "masked-read-export",
            "--sequenced-pool-idx",
            "7",
            "--mask-idx",
            "3",
            "--format",
            fmt,
            "--output-dir",
            str(out_dir),
            "--data-plane-url",
            "grpc://dp:50051",
        ]
    )
    assert rc == 1
    assert "delivered 2 rows, but the data plane sent 3" in capsys.readouterr().err
    assert [p.name for p in out_dir.iterdir() if "SAMN_A" in p.name] == []
