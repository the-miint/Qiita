"""Control plane configuration — reads from environment variables."""

import base64
import os
import re
from dataclasses import dataclass
from pathlib import Path

from qiita_common.config import require_env
from qiita_common.models import (
    DEFAULT_DISPATCH_MAX_INFLIGHT,
    DISPATCH_MAX_INFLIGHT_CHOICES,
    UiLanguage,
)
from qiita_common.models.ena_import import MAX_ENA_DOWNLOAD_RUN_CONCURRENCY

from .fanout_dispatch import DEFAULT_FANOUT_MAX_INFLIGHT
from .workspace import WORK_TICKET_SUBDIR

# Local@domain.tld shape check for CONTACT_EMAIL. Deliberately loose —
# the real test is whether mail reaches the address. See from_env().
_CONTACT_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Field defaults for the auth-related Settings knobs. Defined once at module
# scope so the dataclass declaration and the from_env() env-var fallback
# can't drift independently.
_DEFAULT_JWT_LEEWAY_SECONDS = 30
_DEFAULT_PAT_MAX_AUTH_AGE_SECONDS = 300
_DEFAULT_TOKEN_TTL_DAYS = 90
# Cookie holding {state, timestamp_ms, cli, port} is set on /auth/login and
# read on /auth/handoff. The window bounds how long a user may take to
# complete the AuthRocket round-trip; longer windows expand replay risk.
_DEFAULT_AUTH_HANDOFF_FRESHNESS_SECONDS = 60
# Single-use code handed back to the CLI's loopback; redeemed at /auth/cli-exchange.
# Short TTL so an intercepted code dies within seconds.
_DEFAULT_CLI_LOGIN_CODE_TTL_SECONDS = 30
# How often the in-process sweeper deletes consumed/expired cli_login_code rows,
# reclaiming any plaintext PAT an abandoned login left at rest.
_DEFAULT_CLI_LOGIN_CODE_SWEEP_INTERVAL_SECONDS = 60
# How often the sweeper retries a transiently-failed follow-on, rather than
# waiting for the next CP start.
_DEFAULT_FOLLOW_ON_SWEEP_INTERVAL_SECONDS = 60

# Hard cap on a single POST /sequence-range allocation. The bigint domain
# is 2^63 so a runaway loop in a compute step could otherwise burn an
# arbitrary slice of the sequence_idx space; this gives a generous
# upper bound (10^10) while making accidental over-allocation rejected
# at the route layer rather than absorbed silently.
_DEFAULT_MAX_SEQUENCE_MINT_COUNT = 10_000_000_000


_DEFAULT_CP_TO_CO_TOKEN_PATH = Path("/etc/qiita/cp-to-co.token")


# Per-cohort cap on how many fan-out child work_tickets (sharded reference-index
# build, bulk read-mask block, bulk sharded-alignment block) the control-plane
# "pump" dispatches at once. A fan-out INSERTs all its children `dispatch_held`
# and the pump releases only this many per cohort, refilling as each finishes —
# so a 1000-shard build can't open ~1000 concurrent data-plane streams (the WOL3
# incident). The default (mirrors the operator throttle that recovered reference
# 16) lives in fanout_dispatch as the single source of truth; tune per deploy via
# FANOUT_MAX_INFLIGHT once the data plane's headroom is known. A cohort gains
# nothing above the dispatch cap (DISPATCH_MAX_INFLIGHT, or its runtime override):
# its children dispatch through the same shared process-wide slots, so they queue
# instead.
_DEFAULT_FANOUT_MAX_INFLIGHT = DEFAULT_FANOUT_MAX_INFLIGHT


# Email-notification defaults. SMTP_HOST is deliberately unset by default so a
# dev/test boot falls back to NoOpTransport (no wire sends). The relay is
# no-auth and IP-allowlisted, so none of these are secrets. The NOTIFY_* knobs
# tune the trailing-debounce-with-maxWait sweeper.
_DEFAULT_SMTP_PORT = 25
_DEFAULT_SMTP_FROM = "donotreply@ucsd.edu"
_DEFAULT_SMTP_STARTTLS = "opportunistic"
_DEFAULT_SMTP_TIMEOUT_SECONDS = 15
_SMTP_STARTTLS_CHOICES = ("opportunistic", "required", "never")
_DEFAULT_NOTIFY_SWEEP_INTERVAL_SECONDS = 60
_DEFAULT_NOTIFY_QUIET_PERIOD_SECONDS = 180
_DEFAULT_NOTIFY_MAX_BATCH_SECONDS = 900
_DEFAULT_NOTIFY_MAX_AGE_SECONDS = 21600
_DEFAULT_NOTIFY_MAX_ATTEMPTS = 5
# Per-pass owed-set cap. One sweep holds the advisory lock and sends serially,
# so an unbounded fetch on a large backlog (prolonged relay outage, huge fanout)
# would pull every owed ticket into memory and pin the lock across all of them.
# The cap bounds both; the ORDER BY makes the remainder resumable next pass.
_DEFAULT_NOTIFY_MAX_ROWS_PER_SWEEP = 5000


def _parse_ingest_roots(raw: str) -> tuple[Path, ...]:
    """Parse PATH_INGEST_ROOTS — a colon-separated list of absolute
    directories — into a deduplicated, sorted tuple.

    Each entry is normalized lexically (`os.path.normpath`) so a trailing
    slash or an interior `.` does not produce a root that a later
    `is_relative_to` containment test would miss. Symlinks are NOT resolved:
    the roots name the mount as the operator wrote it, and the containment
    check resolves the submitted path the same way (see
    `ingest_path.resolve_ingest_path`).

    Raises RuntimeError naming the offending entry on an empty list, a
    relative entry, or `/` itself — `/` as a root admits every absolute
    path, which is the state the variable exists to end.
    """
    entries = [part for part in raw.split(":") if part]
    if not entries:
        raise RuntimeError(f"PATH_INGEST_ROOTS must name at least one directory, got {raw!r}")
    roots: set[Path] = set()
    for entry in entries:
        root = Path(os.path.normpath(entry))
        if not root.is_absolute():
            raise RuntimeError(f"PATH_INGEST_ROOTS entries must be absolute, got {entry!r}")
        if root == Path("/"):
            raise RuntimeError(
                "PATH_INGEST_ROOTS may not contain '/' — every absolute path would"
                " be admitted, which is what the variable bounds"
            )
        roots.add(root)
    return tuple(sorted(roots))


def _parse_positive_int_env(var: str, default: int) -> int:
    """Read `var` from the environment as a positive int, or fall back to
    `default`. Raises RuntimeError naming the variable on a non-int value
    or on a value <= 0 — "fail loudly with context" per the project ethos.
    """
    raw = os.environ.get(var)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{var} must be an integer, got {raw!r}") from exc
    if value <= 0:
        raise RuntimeError(f"{var} must be positive, got {value}")
    return value


def _parse_nonnegative_int_env(var: str, default: int) -> int:
    """Like `_parse_positive_int_env` but accepts 0 as a valid value.

    For settings where zero is meaningful rather than a misconfiguration — e.g.
    `AUTHROCKET_JWT_LEEWAY_SECONDS=0` means "tolerate no clock skew". Still fails
    loudly, naming the variable, on a non-int or negative value.
    """
    raw = os.environ.get(var)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{var} must be an integer, got {raw!r}") from exc
    if value < 0:
        raise RuntimeError(f"{var} must be non-negative, got {value}")
    return value


def _parse_optional_positive_int_env(var: str) -> int | None:
    """Like `_parse_positive_int_env` but returns None when the var is unset,
    for genuinely optional positive-int settings (e.g. a default reference idx
    that only QC-enabled deploys configure). Still fails loudly on a present-but
    -invalid value rather than silently treating it as unset.
    """
    if os.environ.get(var) is None:
        return None
    return _parse_positive_int_env(var, default=1)


def _parse_dispatch_max_inflight() -> int:
    """DISPATCH_MAX_INFLIGHT, which must be one of `DISPATCH_MAX_INFLIGHT_CHOICES`
    (why the set is closed is on that constant)."""
    value = _parse_positive_int_env("DISPATCH_MAX_INFLIGHT", DEFAULT_DISPATCH_MAX_INFLIGHT)
    if value not in DISPATCH_MAX_INFLIGHT_CHOICES:
        raise RuntimeError(
            f"DISPATCH_MAX_INFLIGHT must be one of {list(DISPATCH_MAX_INFLIGHT_CHOICES)},"
            f" got {value}"
        )
    return value


def _parse_dispatch_max_inflight_ceiling(dispatch_max_inflight: int) -> int | None:
    """DISPATCH_MAX_INFLIGHT_CEILING, the largest runtime override of the dispatch cap,
    or None when unset. One of `DISPATCH_MAX_INFLIGHT_CHOICES` and at least
    DISPATCH_MAX_INFLIGHT, or the boot fails."""
    value = _parse_optional_positive_int_env("DISPATCH_MAX_INFLIGHT_CEILING")
    if value is None:
        return None
    if value not in DISPATCH_MAX_INFLIGHT_CHOICES:
        raise RuntimeError(
            f"DISPATCH_MAX_INFLIGHT_CEILING must be one of"
            f" {list(DISPATCH_MAX_INFLIGHT_CHOICES)}, got {value}"
        )
    if value < dispatch_max_inflight:
        raise RuntimeError(
            f"DISPATCH_MAX_INFLIGHT_CEILING={value} is below"
            f" DISPATCH_MAX_INFLIGHT={dispatch_max_inflight}"
        )
    return value


# The languages that CONTENT_LANGUAGE may name: the interface's languages
# (`UiLanguage`), without its "not set" member.
CONTENT_LANGUAGES: tuple[UiLanguage, ...] = tuple(
    language for language in UiLanguage if language is not UiLanguage.UNSET
)


def _parse_content_language() -> UiLanguage:
    """CONTENT_LANGUAGE, one of `CONTENT_LANGUAGES`; en-US when unset or empty."""
    raw = os.environ.get("CONTENT_LANGUAGE") or UiLanguage.EN_US.value
    if raw not in CONTENT_LANGUAGES:
        raise RuntimeError(
            f"CONTENT_LANGUAGE must be one of {[str(lang) for lang in CONTENT_LANGUAGES]},"
            f" got {raw!r}"
        )
    return UiLanguage(raw)


def _parse_ena_download_run_concurrency() -> int | None:
    value = _parse_optional_positive_int_env("ENA_DOWNLOAD_RUN_CONCURRENCY")
    if value is not None and value > MAX_ENA_DOWNLOAD_RUN_CONCURRENCY:
        raise RuntimeError(
            f"ENA_DOWNLOAD_RUN_CONCURRENCY must be at most "
            f"{MAX_ENA_DOWNLOAD_RUN_CONCURRENCY}, got {value}"
        )
    return value


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    flight_signing_key: bytes
    data_plane_url: str
    # HMAC key for the /auth/login → /auth/handoff cookie, kept DISTINCT from
    # flight_signing_key (which signs Flight tickets) so one leak can't forge both.
    # `from_env` requires LOGIN_COOKIE_SECRET_KEY (fail-loud, ≥16 bytes) and
    # never uses this default. The default is only a construction convenience for
    # direct Settings(...) in tests that don't touch the cookie; it can never
    # actually sign, because sign_login_cookie/verify_login_cookie raise on an
    # empty secret regardless of how Settings was built.
    login_cookie_secret_key: bytes = b""
    # Compute-orchestrator dispatch. Both fields optional: when
    # `compute_orchestrator_url` is None, the CP boots without an HTTP client
    # and any work-ticket dispatch route returns 503 — useful for tests and
    # for environments without an orchestrator (e.g. CP-only smoke).
    compute_orchestrator_url: str | None = None
    cp_to_co_token_path: Path = _DEFAULT_CP_TO_CO_TOKEN_PATH
    # AuthRocket fields. Optional in Settings — required only at
    # AuthRocketVerifier construction time, which is wired into lifespan.
    # Letting them default to None here keeps tests that don't exercise
    # the auth path from having to set every AUTHROCKET_* env var.
    #
    # `authrocket_audience` stays optional in two senses: (a) tests don't have
    # to set it, and (b) on LoginRocket Web realms the JWTs lack the `aud`
    # claim entirely — the verifier skips audience checking when this is None.
    # See `auth.oidc.JwtVerifier` for the rationale.
    authrocket_issuer: str | None = None
    authrocket_audience: str | None = None
    authrocket_jwks_url: str | None = None
    # Realm's loginrocket subdomain base URL (e.g.
    # https://merry-lion-7652.e2.loginrocket.com). Required for the /auth/login
    # → AuthRocket redirect to construct.
    authrocket_loginrocket_url: str | None = None
    authrocket_jwt_leeway_seconds: int = _DEFAULT_JWT_LEEWAY_SECONDS
    authrocket_pat_max_auth_age_seconds: int = _DEFAULT_PAT_MAX_AUTH_AGE_SECONDS
    token_default_ttl_days: int = _DEFAULT_TOKEN_TTL_DAYS
    # Externally-resolvable URL of the control plane itself (e.g.
    # https://qiita.example.com). Used to build the redirect_uri AuthRocket
    # bounces back to. Required for /auth/login.
    qiita_endpoint_url: str | None = None
    auth_handoff_freshness_seconds: int = _DEFAULT_AUTH_HANDOFF_FRESHNESS_SECONDS
    cli_login_code_ttl_seconds: int = _DEFAULT_CLI_LOGIN_CODE_TTL_SECONDS
    cli_login_code_sweep_interval_seconds: int = _DEFAULT_CLI_LOGIN_CODE_SWEEP_INTERVAL_SECONDS
    follow_on_sweep_interval_seconds: int = _DEFAULT_FOLLOW_ON_SWEEP_INTERVAL_SECONDS
    max_sequence_mint_count: int = _DEFAULT_MAX_SEQUENCE_MINT_COUNT
    # Per-cohort cap on concurrently-dispatched fan-out child work_tickets.
    fanout_max_inflight: int = _DEFAULT_FANOUT_MAX_INFLIGHT
    # Process-wide cap on concurrently-running dispatches at boot; it also sizes the
    # request pool. See the comment above `dispatch.dispatch_cap_fits_pool`.
    dispatch_max_inflight: int = DEFAULT_DISPATCH_MAX_INFLIGHT
    # The largest runtime override of that cap; when set, it sizes the request pool
    # instead. None leaves the pool sized from `dispatch_max_inflight`
    # (`dispatch.dispatch_max_inflight_ceiling`).
    dispatch_max_inflight_ceiling: int | None = None
    # Runs fetched at once per batch-submitted download ticket; None keeps the job's default.
    ena_download_run_concurrency: int | None = None
    # Per-ticket workspace root the workflow runner mints under
    # (`<root>/<work_ticket_idx>/<step>/attempt-N/`). Derived in from_env()
    # as `PATH_SCRATCH/ticket`. The CP creates the subdir; the path is
    # POSTed to the orchestrator as the SLURM job's
    # `current_working_directory`, so the same path must resolve on every
    # compute node — i.e. a shared filesystem mount. The orchestrator
    # derives the identical path from the same PATH_SCRATCH (its readiness
    # probe checks it), so set PATH_SCRATCH to the same value in both env
    # files. Optional in the dataclass so tests don't have to set it;
    # PATH_SCRATCH is required by from_env() so production boot fails fast
    # if it is unset. dispatch._run_and_log raises if None reaches use-time.
    path_scratch_ticket: Path | None = None
    # Upload staging root the data plane writes DoPut uploads under, shared
    # between CP and DP. Derived in from_env() as `PATH_SCRATCH/staging`.
    # The runner resolves `*_upload_idx` keys in a work_ticket's
    # action_context to `{root}/uploads/{idx}/upload.parquet`
    # (compute_upload_staging_path) before invoking workflow steps. The Rust
    # data plane derives the identical path from the same PATH_SCRATCH
    # (config.rs) — both sides must see the same PATH_SCRATCH. Same
    # required-but-Optional shape as path_scratch_ticket for the same
    # reasons; dispatch._run_and_log raises if None reaches use-time.
    path_scratch_staging: Path | None = None
    # Roots a work_ticket's action_context may name a host path under
    # (PATH_INGEST_ROOTS, colon-separated absolute dirs). Every host-path
    # key in a submitted action_context must resolve under one of these;
    # `ingest_path.resolve_ingest_path` is the gate. Empty tuple in the
    # dataclass so tests construct Settings without it; from_env() requires
    # PATH_INGEST_ROOTS so a production boot without it fails fast rather
    # than admitting an arbitrary absolute path.
    path_ingest_roots: tuple[Path, ...] = ()
    # The deploy's help address (CONTACT_EMAIL), the address users are told to
    # write to. Required by from_env() so no message ships with a placeholder;
    # validated as a minimal `local@domain` shape since the only real test is
    # whether mail can be delivered to it. Optional in the dataclass shape so a
    # test that does not need it leaves it unset. `require_contact_email()` is the
    # accessor: it raises when unset rather than render "None".
    contact_email: str | None = None
    # The language of user-entered text: study titles, abstracts and descriptions
    # (CONTENT_LANGUAGE). The web interface marks that text with it; one value for
    # the whole deploy, no per-study override. en-US when unset.
    content_language: UiLanguage = UiLanguage.EN_US
    # Short git SHA of the deployed commit, rendered in the landing-page
    # footer next to the package version. Optional everywhere: it is set
    # only by the deploy scripts (which write BUILD_SHA into the
    # deploy-owned /opt/qiita/control-plane/build.env the systemd unit
    # reads), so a from-source dev boot or a test leaves it None and the
    # footer simply omits the SHA. Never required at boot — a missing
    # build stamp must not keep the unit down.
    build_sha: str | None = None
    # Calver (e.g. 2026.7.15) derived from the deployed commit's date,
    # rendered in the landing-page footer as the authoritative deploy
    # version. Set per-deploy by the deploy scripts (which write
    # BUILD_VERSION into build.env); a from-source dev boot or a test
    # leaves it None and the footer falls back to the static package
    # version. Never required at boot.
    build_version: str | None = None
    # reference_idx of the canonical `artifact_sequence_set` reference the QC
    # step trims adapters against. Optional in the dataclass (tests and
    # QC-less deploys don't need it); set from QIITA_DEFAULT_ADAPTER_REFERENCE_IDX.
    # The runner's `_resolve_qc_adapters` fails the submission of any workflow
    # whose steps need `adapter_parquet` when this is None — so a QC-enabled deploy
    # must set it (after loading the adapter set), but a non-QC deploy needn't.
    default_adapter_reference_idx: int | None = None
    # Email notification. SMTP_HOST unset → NoOpTransport (no wire
    # sends) so a dev/test boot never mails. None of these are secrets (the
    # relay is no-auth, IP-allowlisted), so they live in plain
    # .env.control-plane, not a token file. The NOTIFY_* knobs tune the
    # trailing-debounce-with-maxWait sweeper; all defaulted so boot never fails
    # without them. Reply-To reuses contact_email.
    smtp_host: str | None = None
    smtp_port: int = _DEFAULT_SMTP_PORT
    smtp_from: str = _DEFAULT_SMTP_FROM
    smtp_starttls: str = _DEFAULT_SMTP_STARTTLS
    smtp_timeout_seconds: int = _DEFAULT_SMTP_TIMEOUT_SECONDS
    notify_sweep_interval_seconds: int = _DEFAULT_NOTIFY_SWEEP_INTERVAL_SECONDS
    notify_quiet_period_seconds: int = _DEFAULT_NOTIFY_QUIET_PERIOD_SECONDS
    notify_max_batch_seconds: int = _DEFAULT_NOTIFY_MAX_BATCH_SECONDS
    notify_max_age_seconds: int = _DEFAULT_NOTIFY_MAX_AGE_SECONDS
    notify_max_attempts: int = _DEFAULT_NOTIFY_MAX_ATTEMPTS
    notify_max_rows_per_sweep: int = _DEFAULT_NOTIFY_MAX_ROWS_PER_SWEEP

    def require_contact_email(self) -> str:
        """The deploy's help address. Raises when it is unset, which `from_env`
        refuses at boot, so a message never names "None" as the address."""
        if self.contact_email is None:
            raise RuntimeError("CONTACT_EMAIL is not set; it is required at boot")
        return self.contact_email

    @classmethod
    def from_env(cls) -> Settings:
        # Ed25519 private seed (32 raw bytes, base64-encoded) used to SIGN Flight
        # tickets. The data plane holds only the matching public key and verifies,
        # so a data-plane compromise can't forge tickets. Fail-loud on a missing /
        # malformed / wrong-length value.
        raw = require_env("FLIGHT_TICKET_SIGNING_KEY")
        try:
            signing_seed = base64.b64decode(raw)
        except Exception as exc:
            raise RuntimeError("FLIGHT_TICKET_SIGNING_KEY must be valid base64") from exc
        if len(signing_seed) != 32:
            raise RuntimeError(
                "FLIGHT_TICKET_SIGNING_KEY must decode to exactly 32 bytes "
                f"(an Ed25519 private seed), got {len(signing_seed)}"
            )

        # Separate secret for the login/handoff cookie — deliberately NOT the
        # Flight-ticket key, so a leak of one can't forge the other. Required
        # and fail-loud (same posture as FLIGHT_TICKET_SIGNING_KEY).
        cookie_raw = require_env("LOGIN_COOKIE_SECRET_KEY")
        try:
            login_cookie_secret_key = base64.b64decode(cookie_raw)
        except Exception as exc:
            raise RuntimeError("LOGIN_COOKIE_SECRET_KEY must be valid base64") from exc
        if len(login_cookie_secret_key) < 16:
            raise RuntimeError("LOGIN_COOKIE_SECRET_KEY must decode to at least 16 bytes")

        issuer = os.environ.get("AUTHROCKET_ISSUER") or None
        # JWKS URL defaults from issuer when issuer is set; explicit override wins.
        jwks_url = os.environ.get("AUTHROCKET_JWKS_URL")
        if not jwks_url and issuer:
            jwks_url = f"{issuer.rstrip('/')}/connect/jwks"

        compute_orchestrator_url = os.environ.get("COMPUTE_ORCHESTRATOR_URL") or None
        cp_to_co_token_path = Path(
            os.environ.get("CP_TO_CO_TOKEN_PATH", str(_DEFAULT_CP_TO_CO_TOKEN_PATH))
        )

        # Single shared-scratch base root; the per-ticket workspace and the
        # upload-staging dir are derived as fixed subdirs (`/ticket`,
        # `/staging`). Required + must be absolute: relative paths would be
        # resolved against the service's CWD (whatever systemd / uvicorn
        # happened to start in), which is non-obvious surface for an
        # operator to reason about, and these paths must resolve identically
        # on every compute node — a mismatched or non-absolute root surfaces
        # as a "no such file" deep inside a workflow step, long after the
        # route returned. The orchestrator (PATH_SCRATCH/ticket) and the
        # data plane (PATH_SCRATCH/staging) derive the same subdirs, so
        # PATH_SCRATCH must be byte-identical across all three env files.
        scratch_raw = require_env("PATH_SCRATCH")
        scratch = Path(scratch_raw)
        if not scratch.is_absolute():
            raise RuntimeError(f"PATH_SCRATCH must be an absolute path, got {scratch_raw!r}")
        ws_root = scratch / WORK_TICKET_SUBDIR
        upload_root = scratch / "staging"

        # Colon-separated roots a submitter may name a host path under.
        # Required, for the reason `_parse_ingest_roots` gives when refusing '/'.
        ingest_roots = _parse_ingest_roots(require_env("PATH_INGEST_ROOTS"))

        contact_email = require_env("CONTACT_EMAIL")
        # Minimal shape check — exactly one `@`, non-empty local part,
        # domain with at least one dot, no whitespace. Not a full RFC-5322
        # validation (the real test is whether mail reaches the address);
        # the goal is just to catch the obvious typo / placeholder cases
        # ("tbd", "foo@", "user@@example.org") at boot rather than
        # shipping them into the rendered landing page.
        if not _CONTACT_EMAIL_RE.match(contact_email):
            raise RuntimeError(
                f"CONTACT_EMAIL must be a local@domain.tld address, got {contact_email!r}"
            )

        smtp_starttls = os.environ.get("SMTP_STARTTLS", _DEFAULT_SMTP_STARTTLS)
        if smtp_starttls not in _SMTP_STARTTLS_CHOICES:
            raise RuntimeError(
                f"SMTP_STARTTLS must be one of {_SMTP_STARTTLS_CHOICES}, got {smtp_starttls!r}"
            )

        # Same minimal shape check as CONTACT_EMAIL — catch a malformed
        # envelope-from at boot rather than at wire-send time.
        smtp_from = os.environ.get("SMTP_FROM", _DEFAULT_SMTP_FROM)
        if not _CONTACT_EMAIL_RE.match(smtp_from):
            raise RuntimeError(f"SMTP_FROM must be a local@domain.tld address, got {smtp_from!r}")

        data_plane_url = os.environ.get("DATA_PLANE_URL", "grpc://localhost:50051")
        if not data_plane_url.startswith("grpc://"):
            raise RuntimeError(
                f"DATA_PLANE_URL must be a grpc://host:port address, got {data_plane_url!r}"
            )

        dispatch_max_inflight = _parse_dispatch_max_inflight()

        return cls(
            database_url=require_env("DATABASE_URL"),
            flight_signing_key=signing_seed,
            login_cookie_secret_key=login_cookie_secret_key,
            data_plane_url=data_plane_url,
            compute_orchestrator_url=compute_orchestrator_url,
            cp_to_co_token_path=cp_to_co_token_path,
            authrocket_issuer=issuer,
            authrocket_audience=os.environ.get("AUTHROCKET_AUDIENCE") or None,
            authrocket_jwks_url=jwks_url,
            authrocket_loginrocket_url=os.environ.get("AUTHROCKET_LOGINROCKET_URL") or None,
            # Leeway may legitimately be 0 (tolerate no clock skew); the other
            # four knobs are strictly positive. All route through the validating
            # parsers so a negative/zero/non-int value fails loudly, naming the
            # variable, instead of silently collapsing an auth window.
            authrocket_jwt_leeway_seconds=_parse_nonnegative_int_env(
                "AUTHROCKET_JWT_LEEWAY_SECONDS", _DEFAULT_JWT_LEEWAY_SECONDS
            ),
            authrocket_pat_max_auth_age_seconds=_parse_positive_int_env(
                "AUTHROCKET_PAT_MAX_AUTH_AGE_SECONDS", _DEFAULT_PAT_MAX_AUTH_AGE_SECONDS
            ),
            token_default_ttl_days=_parse_positive_int_env(
                "QIITA_TOKEN_DEFAULT_TTL_DAYS", _DEFAULT_TOKEN_TTL_DAYS
            ),
            qiita_endpoint_url=os.environ.get("QIITA_ENDPOINT_URL") or None,
            auth_handoff_freshness_seconds=_parse_positive_int_env(
                "AUTH_HANDOFF_FRESHNESS_SECONDS", _DEFAULT_AUTH_HANDOFF_FRESHNESS_SECONDS
            ),
            cli_login_code_sweep_interval_seconds=_parse_positive_int_env(
                "CLI_LOGIN_CODE_SWEEP_INTERVAL_SECONDS",
                _DEFAULT_CLI_LOGIN_CODE_SWEEP_INTERVAL_SECONDS,
            ),
            follow_on_sweep_interval_seconds=_parse_positive_int_env(
                "FOLLOW_ON_SWEEP_INTERVAL_SECONDS",
                _DEFAULT_FOLLOW_ON_SWEEP_INTERVAL_SECONDS,
            ),
            cli_login_code_ttl_seconds=_parse_positive_int_env(
                "CLI_LOGIN_CODE_TTL_SECONDS", _DEFAULT_CLI_LOGIN_CODE_TTL_SECONDS
            ),
            max_sequence_mint_count=_parse_positive_int_env(
                "QIITA_MAX_SEQUENCE_MINT_COUNT",
                _DEFAULT_MAX_SEQUENCE_MINT_COUNT,
            ),
            fanout_max_inflight=_parse_positive_int_env(
                "FANOUT_MAX_INFLIGHT",
                _DEFAULT_FANOUT_MAX_INFLIGHT,
            ),
            dispatch_max_inflight=dispatch_max_inflight,
            dispatch_max_inflight_ceiling=_parse_dispatch_max_inflight_ceiling(
                dispatch_max_inflight
            ),
            ena_download_run_concurrency=_parse_ena_download_run_concurrency(),
            path_scratch_ticket=ws_root,
            path_scratch_staging=upload_root,
            path_ingest_roots=ingest_roots,
            contact_email=contact_email,
            content_language=_parse_content_language(),
            build_sha=os.environ.get("BUILD_SHA") or None,
            build_version=os.environ.get("BUILD_VERSION") or None,
            default_adapter_reference_idx=_parse_optional_positive_int_env(
                "QIITA_DEFAULT_ADAPTER_REFERENCE_IDX"
            ),
            smtp_host=os.environ.get("SMTP_HOST") or None,
            smtp_port=_parse_positive_int_env("SMTP_PORT", _DEFAULT_SMTP_PORT),
            smtp_from=smtp_from,
            smtp_starttls=smtp_starttls,
            smtp_timeout_seconds=_parse_positive_int_env(
                "SMTP_TIMEOUT_SECONDS", _DEFAULT_SMTP_TIMEOUT_SECONDS
            ),
            notify_sweep_interval_seconds=_parse_positive_int_env(
                "NOTIFY_SWEEP_INTERVAL_SECONDS", _DEFAULT_NOTIFY_SWEEP_INTERVAL_SECONDS
            ),
            notify_quiet_period_seconds=_parse_positive_int_env(
                "NOTIFY_QUIET_PERIOD_SECONDS", _DEFAULT_NOTIFY_QUIET_PERIOD_SECONDS
            ),
            notify_max_batch_seconds=_parse_positive_int_env(
                "NOTIFY_MAX_BATCH_SECONDS", _DEFAULT_NOTIFY_MAX_BATCH_SECONDS
            ),
            notify_max_age_seconds=_parse_positive_int_env(
                "NOTIFY_MAX_AGE_SECONDS", _DEFAULT_NOTIFY_MAX_AGE_SECONDS
            ),
            notify_max_rows_per_sweep=_parse_positive_int_env(
                "NOTIFY_MAX_ROWS_PER_SWEEP", _DEFAULT_NOTIFY_MAX_ROWS_PER_SWEEP
            ),
            notify_max_attempts=_parse_positive_int_env(
                "NOTIFY_MAX_ATTEMPTS", _DEFAULT_NOTIFY_MAX_ATTEMPTS
            ),
        )
