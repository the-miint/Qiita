"""Tests for control plane Settings."""

import base64
import secrets

import pytest

# Valid base64-encoded 32-byte secrets for tests. Signing key and cookie key are
# DISTINCT so tests asserting the split can't pass by accident.
_TEST_SECRET_B64 = base64.b64encode(secrets.token_bytes(32)).decode()
_TEST_COOKIE_B64 = base64.b64encode(secrets.token_bytes(32)).decode()


@pytest.fixture(autouse=True)
def _set_workspace_root(monkeypatch):
    """Default required env vars for every test (PATH_SCRATCH,
    PATH_INGEST_ROOTS, CONTACT_EMAIL, FLIGHT_TICKET_SIGNING_KEY,
    LOGIN_COOKIE_SECRET_KEY). Tests that specifically exercise an env var's
    absence or invalid value `delenv` / `setenv` to override after this fixture
    runs."""
    monkeypatch.setenv("PATH_SCRATCH", "/tmp/qiita-test-scratch-unused")
    monkeypatch.setenv("PATH_INGEST_ROOTS", "/tmp/qiita-test-ingest-unused")
    monkeypatch.setenv("CONTACT_EMAIL", "qiita-test@example.org")
    monkeypatch.setenv("FLIGHT_TICKET_SIGNING_KEY", _TEST_SECRET_B64)
    monkeypatch.setenv("LOGIN_COOKIE_SECRET_KEY", _TEST_COOKIE_B64)


def test_settings_has_database_url(monkeypatch):
    """Settings must expose a database_url field read from DATABASE_URL env var."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.database_url == "postgresql://u:p@localhost:5432/db"


def test_settings_requires_database_url(monkeypatch):
    """Settings must raise if DATABASE_URL is missing."""
    monkeypatch.delenv("DATABASE_URL", raising=False)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        Settings.from_env()


def test_settings_flight_signing_key_is_bytes(monkeypatch):
    """Settings.flight_signing_key must be the decoded 32-byte Ed25519 seed."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    raw_bytes = secrets.token_bytes(32)
    monkeypatch.setenv("FLIGHT_TICKET_SIGNING_KEY", base64.b64encode(raw_bytes).decode())

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.flight_signing_key == raw_bytes
    assert isinstance(settings.flight_signing_key, bytes)


def test_settings_rejects_invalid_base64_flight_signing_key(monkeypatch):
    """Settings must raise if FLIGHT_TICKET_SIGNING_KEY is not valid base64."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("FLIGHT_TICKET_SIGNING_KEY", "not!!!valid%%%base64")

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="base64"):
        Settings.from_env()


def test_settings_rejects_wrong_length_flight_signing_key(monkeypatch):
    """Settings must raise if FLIGHT_TICKET_SIGNING_KEY is not exactly 32 bytes
    (an Ed25519 private seed)."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("FLIGHT_TICKET_SIGNING_KEY", base64.b64encode(b"short").decode())

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="32 bytes"):
        Settings.from_env()


def test_settings_requires_flight_signing_key(monkeypatch):
    """Settings must raise if FLIGHT_TICKET_SIGNING_KEY is missing."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("FLIGHT_TICKET_SIGNING_KEY", raising=False)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="FLIGHT_TICKET_SIGNING_KEY"):
        Settings.from_env()


def test_settings_login_cookie_key_is_distinct_bytes(monkeypatch):
    """login_cookie_secret_key is decoded independently of flight_signing_key —
    the split is the whole point (one leak can't forge both)."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    cookie_bytes = secrets.token_bytes(32)
    monkeypatch.setenv("LOGIN_COOKIE_SECRET_KEY", base64.b64encode(cookie_bytes).decode())

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.login_cookie_secret_key == cookie_bytes
    assert settings.login_cookie_secret_key != settings.flight_signing_key


def test_settings_requires_login_cookie_secret_key(monkeypatch):
    """Settings must raise if LOGIN_COOKIE_SECRET_KEY is missing."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("LOGIN_COOKIE_SECRET_KEY", raising=False)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="LOGIN_COOKIE_SECRET_KEY"):
        Settings.from_env()


def test_settings_rejects_invalid_base64_login_cookie(monkeypatch):
    """Settings must raise if LOGIN_COOKIE_SECRET_KEY is not valid base64."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("LOGIN_COOKIE_SECRET_KEY", "not!!!valid%%%base64")

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="base64"):
        Settings.from_env()


def test_settings_rejects_short_login_cookie(monkeypatch):
    """Settings must raise if LOGIN_COOKIE_SECRET_KEY decodes to < 16 bytes."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("LOGIN_COOKIE_SECRET_KEY", base64.b64encode(b"short").decode())

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="at least 16 bytes"):
        Settings.from_env()


def test_settings_max_sequence_mint_count_has_default(monkeypatch):
    """max_sequence_mint_count must default to a large but finite cap so
    a buggy compute step cannot burn an unbounded slice of the
    sequence_idx space on a single POST."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("QIITA_MAX_SEQUENCE_MINT_COUNT", raising=False)

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert isinstance(settings.max_sequence_mint_count, int)
    assert settings.max_sequence_mint_count > 0


def test_settings_max_sequence_mint_count_from_env(monkeypatch):
    """QIITA_MAX_SEQUENCE_MINT_COUNT overrides the default."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("QIITA_MAX_SEQUENCE_MINT_COUNT", "12345")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.max_sequence_mint_count == 12345


@pytest.mark.parametrize("bad_value", ["0", "-1", "-10000"])
def test_settings_rejects_nonpositive_max_sequence_mint_count(monkeypatch, bad_value):
    """A non-positive cap would make the route reject every mint silently;
    reject it at startup instead."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("QIITA_MAX_SEQUENCE_MINT_COUNT", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="QIITA_MAX_SEQUENCE_MINT_COUNT"):
        Settings.from_env()


@pytest.mark.parametrize(
    "var",
    [
        "AUTHROCKET_PAT_MAX_AUTH_AGE_SECONDS",
        "QIITA_TOKEN_DEFAULT_TTL_DAYS",
        "AUTH_HANDOFF_FRESHNESS_SECONDS",
        "CLI_LOGIN_CODE_TTL_SECONDS",
    ],
)
@pytest.mark.parametrize("bad_value", ["0", "-1", "notanint"])
def test_settings_rejects_bad_positive_auth_knob(monkeypatch, var, bad_value):
    """The strictly-positive auth knobs must fail loudly (naming the var) on a
    non-positive or non-int value rather than silently collapsing an auth
    window — previously they used a bare int() that accepted 0/negatives."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv(var, bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match=var):
        Settings.from_env()


def test_settings_jwt_leeway_allows_zero(monkeypatch):
    """AUTHROCKET_JWT_LEEWAY_SECONDS=0 is a valid strict setting (tolerate no
    clock skew) and must NOT be rejected — it routes through the non-negative
    parser, not the positive-only one."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("AUTHROCKET_JWT_LEEWAY_SECONDS", "0")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.authrocket_jwt_leeway_seconds == 0


@pytest.mark.parametrize("bad_value", ["-1", "notanint"])
def test_settings_rejects_bad_jwt_leeway(monkeypatch, bad_value):
    """A negative or non-int leeway still fails loudly, naming the variable."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("AUTHROCKET_JWT_LEEWAY_SECONDS", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="AUTHROCKET_JWT_LEEWAY_SECONDS"):
        Settings.from_env()


def test_settings_rejects_non_integer_max_sequence_mint_count(monkeypatch):
    """An un-parseable env var should name itself in the failure, not
    surface a bare int() ValueError with no context."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("QIITA_MAX_SEQUENCE_MINT_COUNT", "not-an-int")

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="QIITA_MAX_SEQUENCE_MINT_COUNT"):
        Settings.from_env()


def test_settings_requires_path_scratch(monkeypatch):
    """Production boot must fail fast if PATH_SCRATCH is unset — the
    alternative is the first dispatched ticket failing at `mkdir` inside
    the runner (PATH_SCRATCH/ticket), or an `*_upload_idx` resolving
    against PATH_SCRATCH/staging, after the route has already returned
    202."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("PATH_SCRATCH", raising=False)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="PATH_SCRATCH"):
        Settings.from_env()


def test_settings_rejects_relative_path_scratch(monkeypatch):
    """A relative path resolves against the service's CWD (whatever
    systemd / uvicorn happened to start in), which is non-obvious surface
    for an operator. Force absolute."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("PATH_SCRATCH", "relative/path")

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="PATH_SCRATCH must be an absolute path"):
        Settings.from_env()


def test_settings_derives_ticket_and_staging_from_path_scratch(monkeypatch):
    """Happy path: an absolute PATH_SCRATCH derives the per-ticket
    workspace (`/ticket`) and upload-staging (`/staging`) subdirs."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("PATH_SCRATCH", "/var/lib/qiita/scratch")

    from pathlib import Path

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.path_scratch_ticket == Path("/var/lib/qiita/scratch/ticket")
    assert settings.path_scratch_staging == Path("/var/lib/qiita/scratch/staging")


def test_settings_requires_contact_email(monkeypatch):
    """Production boot must fail fast if CONTACT_EMAIL is unset — the
    landing page renders the value into both `mailto:` links, and a
    placeholder shipping into a public page is exactly the failure mode
    fail-fast is meant to catch."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("CONTACT_EMAIL", raising=False)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="CONTACT_EMAIL"):
        Settings.from_env()


@pytest.mark.parametrize(
    "bad_value",
    ["not-an-email", "@example.org", "user@", "user@localhost", "user@@example.org"],
)
def test_settings_rejects_malformed_contact_email(monkeypatch, bad_value):
    """Catch the obvious typo / placeholder shapes at boot rather than
    shipping a broken `mailto:` into the public page."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("CONTACT_EMAIL", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="CONTACT_EMAIL"):
        Settings.from_env()


def test_settings_contact_email_set_from_env(monkeypatch):
    """Happy path: a well-formed CONTACT_EMAIL lands on the Settings object."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("CONTACT_EMAIL", "qiita.help@gmail.com")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.contact_email == "qiita.help@gmail.com"


def test_require_contact_email_answers_the_address_or_raises():
    """A Settings built without CONTACT_EMAIL (as a test builds one) raises from the
    accessor rather than answering None into a message."""
    from qiita_control_plane.config import Settings

    base = {"database_url": "unused", "flight_signing_key": b"\x00" * 32, "data_plane_url": "x"}
    assert Settings(**base, contact_email="help@qiita.test").require_contact_email() == (
        "help@qiita.test"
    )
    with pytest.raises(RuntimeError, match="CONTACT_EMAIL"):
        Settings(**base).require_contact_email()


@pytest.mark.parametrize(
    "bad_value", ["grpcs://dp.example.org:443", "grpc+tls://dp:443", "dp:50051"]
)
def test_settings_rejects_a_data_plane_url_the_health_probe_cannot_dial(monkeypatch, bad_value):
    """The startup reconcile polls the data plane with a `grpc://` health probe, so any
    other scheme would leave in-flight tickets waiting forever; refuse it at boot."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("DATA_PLANE_URL", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="DATA_PLANE_URL"):
        Settings.from_env()


def test_settings_build_sha_defaults_to_none(monkeypatch):
    """BUILD_SHA is optional — set only by the deploy scripts. A boot
    without it (dev / tests / first deploy) must leave build_sha None so
    the landing footer renders the version alone, never blocking boot."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("BUILD_SHA", raising=False)

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.build_sha is None


def test_settings_build_sha_set_from_env(monkeypatch):
    """When the deploy writes BUILD_SHA, it lands on the Settings object
    for the landing footer."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("BUILD_SHA", "a28c96e")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.build_sha == "a28c96e"


def test_settings_build_sha_empty_is_none(monkeypatch):
    """An empty BUILD_SHA (activate.sh writes an empty build.env when the
    SHA is unavailable) must normalize to None, not the empty string —
    the footer keys off truthiness to decide whether to render the link."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("BUILD_SHA", "")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.build_sha is None


def test_settings_build_version_set_from_env(monkeypatch):
    """BUILD_VERSION is optional — set only by the deploy scripts. When
    the deploy writes it, it lands on the Settings object so the landing
    footer renders the calver instead of the static package version."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("BUILD_VERSION", "2026.8.6")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.build_version == "2026.8.6"


def test_settings_build_version_empty_is_none(monkeypatch):
    """An empty BUILD_VERSION (activate.sh writes an empty build.env when
    the date is unavailable) must normalize to None, not the empty
    string — the footer keys off truthiness to decide whether to render
    the calver or fall back to the static package version."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("BUILD_VERSION", "")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert settings.build_version is None


def test_settings_default_adapter_reference_idx_unset_is_none(monkeypatch):
    """Optional setting: a deploy without QC leaves it unset → None."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("QIITA_DEFAULT_ADAPTER_REFERENCE_IDX", raising=False)

    from qiita_control_plane.config import Settings

    assert Settings.from_env().default_adapter_reference_idx is None


def test_settings_default_adapter_reference_idx_parsed(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("QIITA_DEFAULT_ADAPTER_REFERENCE_IDX", "42")

    from qiita_control_plane.config import Settings

    assert Settings.from_env().default_adapter_reference_idx == 42


def test_settings_default_adapter_reference_idx_rejects_invalid(monkeypatch):
    """Present-but-invalid fails loudly (not silently treated as unset)."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")

    from qiita_control_plane.config import Settings

    for bad in ("0", "-1", "notanint"):
        monkeypatch.setenv("QIITA_DEFAULT_ADAPTER_REFERENCE_IDX", bad)
        with pytest.raises(RuntimeError, match="QIITA_DEFAULT_ADAPTER_REFERENCE_IDX"):
            Settings.from_env()


def test_settings_dispatch_max_inflight_defaults_to_8(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("DISPATCH_MAX_INFLIGHT", raising=False)

    from qiita_control_plane.config import Settings

    assert Settings.from_env().dispatch_max_inflight == 8


@pytest.mark.parametrize("value", ["8", "12", "16", "24"])
def test_settings_dispatch_max_inflight_from_env(monkeypatch, value):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT", value)

    from qiita_control_plane.config import Settings

    assert Settings.from_env().dispatch_max_inflight == int(value)


@pytest.mark.parametrize("bad_value", ["0", "-1", "10", "32", "x"])
def test_settings_rejects_dispatch_max_inflight_outside_the_choices(monkeypatch, bad_value):
    """A value outside `DISPATCH_MAX_INFLIGHT_CHOICES` fails the boot."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="DISPATCH_MAX_INFLIGHT"):
        Settings.from_env()


def test_settings_dispatch_max_inflight_ceiling_unset_is_none(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("DISPATCH_MAX_INFLIGHT_CEILING", raising=False)

    from qiita_control_plane.config import Settings

    assert Settings.from_env().dispatch_max_inflight_ceiling is None


def test_settings_dispatch_max_inflight_ceiling_above_the_default(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT", "12")
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT_CEILING", "24")

    from qiita_control_plane.config import Settings

    settings = Settings.from_env()
    assert (settings.dispatch_max_inflight, settings.dispatch_max_inflight_ceiling) == (12, 24)


@pytest.mark.parametrize(
    ("default", "ceiling", "match"),
    [
        ("12", "8", "is below DISPATCH_MAX_INFLIGHT=12"),
        ("8", "10", "must be one of"),
        ("8", "32", "must be one of"),
        ("8", "x", "DISPATCH_MAX_INFLIGHT_CEILING"),
    ],
)
def test_settings_rejects_a_bad_dispatch_max_inflight_ceiling(monkeypatch, default, ceiling, match):
    """A ceiling outside the choices or below DISPATCH_MAX_INFLIGHT fails the boot."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT", default)
    monkeypatch.setenv("DISPATCH_MAX_INFLIGHT_CEILING", ceiling)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match=match):
        Settings.from_env()


def test_settings_ena_download_run_concurrency_unset_is_none(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("ENA_DOWNLOAD_RUN_CONCURRENCY", raising=False)

    from qiita_control_plane.config import Settings

    assert Settings.from_env().ena_download_run_concurrency is None


def test_settings_ena_download_run_concurrency_from_env(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("ENA_DOWNLOAD_RUN_CONCURRENCY", "8")

    from qiita_control_plane.config import Settings

    assert Settings.from_env().ena_download_run_concurrency == 8


@pytest.mark.parametrize("bad_value", ["0", "9", "-1", "x"])
def test_settings_rejects_bad_ena_download_run_concurrency(monkeypatch, bad_value):
    """A value the job would reject must fail at boot, not on every batch ticket."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("ENA_DOWNLOAD_RUN_CONCURRENCY", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="ENA_DOWNLOAD_RUN_CONCURRENCY"):
        Settings.from_env()


def test_content_language_defaults_to_en_us(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.delenv("CONTENT_LANGUAGE", raising=False)

    from qiita_common.models import UiLanguage

    from qiita_control_plane.config import Settings

    assert Settings.from_env().content_language is UiLanguage.EN_US
    monkeypatch.setenv("CONTENT_LANGUAGE", "")
    assert Settings.from_env().content_language is UiLanguage.EN_US


def test_content_language_takes_an_interface_language(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("CONTENT_LANGUAGE", "es-MX")

    from qiita_common.models import UiLanguage

    from qiita_control_plane.config import Settings

    assert Settings.from_env().content_language is UiLanguage.ES_MX


@pytest.mark.parametrize("bad_value", ["en", "es_MX", "fr-FR", "EN-US", " en-US"])
def test_content_language_refuses_other_values(monkeypatch, bad_value):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/db")
    monkeypatch.setenv("CONTENT_LANGUAGE", bad_value)

    from qiita_control_plane.config import Settings

    with pytest.raises(RuntimeError, match="CONTENT_LANGUAGE must be one of"):
        Settings.from_env()
