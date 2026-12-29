"""Control plane FastAPI application."""

import asyncio
import json
import logging
from contextlib import asynccontextmanager, suppress
from pathlib import Path

import asyncpg
from fastapi import Depends, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.docs import (
    get_redoc_html,
    get_swagger_ui_html,
    get_swagger_ui_oauth2_redirect_html,
)
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from qiita_common.log import configure_logging, install_authorization_scrub
from qiita_common.models import HealthResponse, HealthStatus

from .auth.cli_login_code_sweeper import run_cli_login_code_sweeper
from .auth.oidc import AuthRocketVerifier
from .config import Settings
from .db import close_pool, get_pool
from .deps import get_db_pool
from .dispatch import (
    build_compute_backend_client,
    build_dispatch_semaphore,
    dispatch_max_inflight_ceiling,
    dispatch_semaphore,
    drain_running_dispatches,
    open_data_plane_gate,
    production_pool_max_size,
    reconcile_inflight_tickets,
)
from .ena_import.batch import build_ena_import_study_semaphore, reconcile_inflight_batches
from .error_responses import declare_dependency_errors
from .follow_on import reconcile_follow_ons
from .follow_on_sweeper import run_follow_on_sweeper
from .health import aggregate_health
from .notify import build_transport, load_email_templates, run_sweeper
from .pages.bibliography import load_app_bibliography
from .pages.install import install_pages
from .pages.reference_name import build_reference_lookup_semaphore
from .root_paths import (
    DOCS_OAUTH2_REDIRECT_PATH,
    DOCS_PATH,
    HEALTH_PATH,
    HEALTHZ_PATH,
    OPENAPI_PATH,
    REDOC_PATH,
    STATIC_PATH,
)
from .route_class import DeclaredMethodsRoute
from .routes import api_router
from .terms import load_app_terms
from .translation_catalog import load_app_translation_report

_log = logging.getLogger(__name__)

_STATIC_DIR = Path(__file__).resolve().parent / "static"

# Bound on how long shutdown waits for the dispatch and ena_import_batch task sets,
# drained concurrently. It stays under the unit's TimeoutStopSec
# (deploy/systemd/qiita-control-plane.service), leaving room for uvicorn's own
# shutdown before SIGKILL. Unfinished tasks are re-attached by the matching reconcile
# on the next startup.
_DRAIN_TIMEOUT_SECONDS = 60.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Before the scrubber, which attaches to the handlers this installs, and before
    # Settings.from_env() below so a fail-fast boot error is itself logged.
    log_level = configure_logging()
    install_authorization_scrub()

    settings = Settings.from_env()
    # Unconditional, and the only proof from outside the process that app logging came
    # up: uvicorn's own `INFO:` lines reach the journal whether or not the root logger
    # was ever configured, so a check for them cannot tell a working CP from the bug
    # this fixed. The fan-out and dispatch defaults are here because they are the
    # numbers an operator reconciles a `fanout list` / `dispatch-cap` reading against,
    # and overrides revert to them on restart.
    # The pool is sized from the same ceiling that the semaphore below enforces.
    dispatch_ceiling = dispatch_max_inflight_ceiling(
        settings.dispatch_max_inflight, settings.dispatch_max_inflight_ceiling
    )
    pool_max_size = production_pool_max_size(dispatch_ceiling)
    _log.info(
        "control-plane up: log_level=%s fanout_max_inflight=%d dispatch_max_inflight=%d"
        " dispatch_max_inflight_ceiling=%s max_settable=%d pool_max_size=%d",
        log_level,
        settings.fanout_max_inflight,
        settings.dispatch_max_inflight,
        settings.dispatch_max_inflight_ceiling or "unset",
        dispatch_ceiling,
        pool_max_size,
    )
    app.state.pool = await get_pool(settings.database_url, max_size=pool_max_size)
    app.state.settings = settings
    # Read once here so the outcome is logged at startup. An unusable file does not
    # stop the boot; the terms gate refuses humans until it is fixed (`terms`).
    load_app_terms(app)
    # Rendered once here so the outcome is logged at startup (`pages.bibliography`
    # says what a file it cannot read does).
    load_app_bibliography(app)
    # Built once here so the outcome is logged at startup; an unreadable catalog does
    # not stop the boot (`translation_catalog`).
    load_app_translation_report(app)
    # Build the OIDC verifier eagerly when AUTHROCKET_* is set.
    # AuthRocketVerifier.from_settings raises on missing env, which makes
    # a misconfigured prod boot fail fast. Tests inject their own verifier
    # into app.state.oidc_verifier directly via the JWKS harness.
    if settings.authrocket_issuer:
        app.state.oidc_verifier = AuthRocketVerifier.from_settings(settings)
    else:
        app.state.oidc_verifier = None

    # Compute-orchestrator dispatch wiring. The CP itself dispatches
    # workflows in-process via asyncio tasks (no polling worker). When
    # COMPUTE_ORCHESTRATOR_URL is unset, dispatch routes return 503;
    # everything else still works (auth, references, admin, etc.).
    app.state.compute_backend_client = build_compute_backend_client(
        base_url=settings.compute_orchestrator_url,
        token_path=settings.cp_to_co_token_path,
    )
    app.state.running_dispatches = set()
    app.state.dispatch_semaphore = build_dispatch_semaphore(
        settings.dispatch_max_inflight, dispatch_ceiling
    )
    # Boot-time read: if the assignment above was removed or reordered, fail
    # here — before reconcile dispatches anything — rather than post-commit at
    # the first route, or in the fan-out pump where a raise strands a released
    # ticket that no later pump counts.
    dispatch_semaphore(app)
    # See dispatch.data_plane_gate.
    app.state.data_plane_gate = asyncio.Event()
    app.state.data_plane_gate_task = asyncio.create_task(
        open_data_plane_gate(app), name="open_data_plane_gate"
    )
    # Re-attach any tickets left in non-terminal state by a previous CP
    # process — they have no live owner. Resumed in-place (re-attach to a
    # live SLURM job, finalize one that finished while we were down, or fail
    # cleanly from the filesystem) rather than blanket-failed, so a deploy
    # that stops/starts the CP undrained doesn't nuke running work. The resume
    # itself runs in a background task once the data plane is up; cancelled first
    # at shutdown so it can't add dispatches behind the drain.
    app.state.reconcile_resume_task = None
    await reconcile_inflight_tickets(app)
    # After the in-flight snapshot: see reconcile_follow_ons.
    await reconcile_follow_ons(app)

    # ena_import_batch's OWN tracked task set (see ena_import.batch's module
    # docstring for why it doesn't share running_dispatches). Re-drive any
    # batch item still pending/resolving from a previous CP process — same
    # "no live owner, resume in place" reasoning as reconcile_inflight_tickets
    # above; register_ena_study is idempotent so this is always safe.
    app.state.running_ena_import_batches = set()
    app.state.ena_import_study_semaphore = build_ena_import_study_semaphore()
    # The pages' process-wide bound on reference lookups (`pages.reference_name`).
    app.state.reference_lookup_semaphore = build_reference_lookup_semaphore()
    await reconcile_inflight_batches(app)

    # Email-notification wiring. Build the transport (SMTP relay
    # when SMTP_HOST is set, else a no-op) and start the in-process sweeper that
    # coalesces terminal work-ticket outcomes into per-originator digests.
    # Registered on app.state so the GC can't drop the task mid-run; cancelled
    # in the shutdown finally alongside the dispatch drain.
    #
    # The sweeper runs on its OWN dedicated single-connection pool, never the
    # request pool: a pass holds a session advisory lock on one connection
    # across every transport.send(), so a slow relay could otherwise pin a
    # request-serving connection for up to N × SMTP_TIMEOUT_SECONDS and starve
    # request handling. A private max_size=1 pool isolates that hold (and the
    # sweeper is a serial loop that never needs a second connection). asyncpg
    # re-establishes a dropped connection on the next acquire, so a pass that
    # loses its connection just fails and the next pass retries — no manual retry.
    load_email_templates()
    app.state.email_transport = build_transport(settings)
    app.state.notify_pool = await get_pool(settings.database_url, min_size=1, max_size=1)
    app.state.notify_sweeper_task = asyncio.create_task(
        run_sweeper(app.state.notify_pool, settings, app.state.email_transport),
        name="notify_sweeper",
    )

    # cli_login_code sweeper — deletes consumed/expired login codes so an
    # abandoned CLI login doesn't leave a usable plaintext PAT at rest. Unlike
    # the notify sweeper it holds its advisory lock only for a fast DELETE, so
    # it shares the request pool (no dedicated connection needed). Registered on
    # app.state so the GC can't drop it; cancelled in the shutdown finally.
    app.state.cli_login_code_sweeper_task = asyncio.create_task(
        run_cli_login_code_sweeper(app.state.pool, settings),
        name="cli_login_code_sweeper",
    )

    # follow-on sweeper — retries a transiently-failed follow-on once per
    # FOLLOW_ON_SWEEP_INTERVAL_SECONDS instead of waiting for the next CP start.
    # Its submit path is create-at-most-once, so it needs no advisory lock or
    # dedicated pool (see follow_on_sweeper). Registered on app.state so the GC
    # can't drop it; cancelled in the shutdown finally.
    app.state.follow_on_sweeper_task = asyncio.create_task(
        run_follow_on_sweeper(app, settings),
        name="follow_on_sweeper",
    )

    try:
        yield
    finally:
        app.state.data_plane_gate_task.cancel()
        with suppress(asyncio.CancelledError):
            await app.state.data_plane_gate_task
        if not app.state.data_plane_gate.is_set():
            # Every dispatch is waiting on a gate that can no longer open; draining
            # them would only spend the bound.
            for task in app.state.running_dispatches:
                task.cancel()
        if app.state.reconcile_resume_task is not None:
            app.state.reconcile_resume_task.cancel()
            with suppress(asyncio.CancelledError):
                await app.state.reconcile_resume_task
        app.state.follow_on_sweeper_task.cancel()
        with suppress(asyncio.CancelledError):
            await app.state.follow_on_sweeper_task
        app.state.cli_login_code_sweeper_task.cancel()
        with suppress(asyncio.CancelledError):
            await app.state.cli_login_code_sweeper_task
        app.state.notify_sweeper_task.cancel()
        with suppress(asyncio.CancelledError):
            await app.state.notify_sweeper_task
        await close_pool(app.state.notify_pool)
        await asyncio.gather(
            drain_running_dispatches(
                app.state.running_dispatches,
                timeout_seconds=_DRAIN_TIMEOUT_SECONDS,
            ),
            drain_running_dispatches(
                app.state.running_ena_import_batches,
                timeout_seconds=_DRAIN_TIMEOUT_SECONDS,
                label="ena_import_batch",
                reconcile_note="reconcile_inflight_batches",
            ),
        )
        if app.state.compute_backend_client is not None:
            await app.state.compute_backend_client.close()
        await close_pool(app.state.pool)


# docs_url / redoc_url are disabled here so we can re-serve the Swagger UI
# and ReDoc shells below from our own STATIC_PATH mount instead of FastAPI's
# default jsdelivr CDN. The deploy host (and many viewers' browsers) may
# have no outbound internet or a strict CSP, which renders the CDN-backed
# pages blank; the vendored assets in static/ make /docs and /redoc depend
# only on this service. The OpenAPI document (OPENAPI_PATH, FastAPI's default)
# is still generated live from the router tree, so new endpoints appear
# automatically. See docs/api-docs.md.
app = FastAPI(
    title="qiita-control-plane",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=OPENAPI_PATH,
    swagger_ui_oauth2_redirect_url=DOCS_OAUTH2_REDIRECT_PATH,
)
app.router.route_class = DeclaredMethodsRoute
app.include_router(api_router)

# A 422 echoes each offending value back as `input`, which helps for a bad
# field and is wrong for an oversized list: a bulk request over its row cap
# would come back at its own size. Same response as FastAPI's default handler,
# minus any `input` larger than this, and any `input` strict JSON cannot carry: a
# body may hold NaN or Infinity (Python's parser accepts them), and echoing one
# would fail the response itself, turning the 422 into a 500.
_MAX_ECHOED_INPUT_BYTES = 1024


def _echoable(value: object) -> bool:
    try:
        return len(json.dumps(value, allow_nan=False)) <= _MAX_ECHOED_INPUT_BYTES
    except ValueError:
        return False


async def _request_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = jsonable_encoder(exc.errors())
    for error in errors:
        if "input" in error and not _echoable(error["input"]):
            del error["input"]
    return JSONResponse(status_code=422, content={"detail": errors})


# The pages answer a validation error on a page path with an HTML 422 page; every
# other path keeps the JSON answer above.
install_pages(app, api_validation_handler=_request_validation_error)
app.mount(STATIC_PATH, StaticFiles(directory=str(_STATIC_DIR)), name="static")


@app.get(DOCS_PATH, include_in_schema=False)
async def swagger_ui() -> HTMLResponse:
    """Interactive Swagger UI, served from vendored assets (no CDN)."""
    return get_swagger_ui_html(
        openapi_url=app.openapi_url,
        title=f"{app.title} — API docs",
        oauth2_redirect_url=app.swagger_ui_oauth2_redirect_url,
        swagger_js_url=f"{STATIC_PATH}/swagger-ui-bundle.js",
        swagger_css_url=f"{STATIC_PATH}/swagger-ui.css",
    )


@app.get(app.swagger_ui_oauth2_redirect_url, include_in_schema=False)
async def swagger_ui_redirect() -> HTMLResponse:
    """OAuth2 redirect target the Swagger UI 'Authorize' flow posts back to."""
    return get_swagger_ui_oauth2_redirect_html()


@app.get(REDOC_PATH, include_in_schema=False)
async def redoc_ui() -> HTMLResponse:
    """Read-only ReDoc rendering, served from vendored assets (no CDN)."""
    return get_redoc_html(
        openapi_url=app.openapi_url,
        title=f"{app.title} — API docs",
        redoc_js_url=f"{STATIC_PATH}/redoc.standalone.js",
        with_google_fonts=False,
    )


@app.get(HEALTH_PATH)
async def health(
    request: Request,
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> HealthResponse:
    """Aggregated `/health` covering CP + CO + DP with a short cache.

    The legacy single-pool probe is now `_probe_cp` inside
    `qiita_control_plane.health`; everything that consumes only the
    top-level `status` field (Makefile target, landing JS) stays
    backwards-compatible.  The new `services` dict carries the
    per-component breakdown that drives the landing page's three
    status pills.
    """
    settings: Settings = request.app.state.settings
    return await aggregate_health(
        pool=pool,
        compute_orchestrator_url=settings.compute_orchestrator_url,
        data_plane_url=settings.data_plane_url,
    )


@app.get(HEALTHZ_PATH)
async def healthz() -> HealthResponse:
    """Cheap liveness probe: 200 iff this CP process is up and serving.

    Deliberately distinct from `/health` — that route aggregates CP +
    CO + DP, which is heavier and, when called from the orchestrator's
    compute-readiness checker, would cascade a CO→CP probe back through
    the CP's own aggregator. Liveness wants neither the DB hit nor the
    downstream fan-out, so this touches no dependencies: no DB, no auth,
    no downstream calls. The compute-orchestrator readiness checker GETs
    this path with the CO→CP bearer and asserts only the 200; the token
    is ignored here because "can this process answer at all" is the only
    question liveness asks. `services` stays unset — there's no aggregate
    to report.
    """
    return HealthResponse(status=HealthStatus.OK.value, service="qiita-control-plane")


declare_dependency_errors(app)
