"""Fixtures for the page tests: pure unit, no database.

`main.app` is a module-level singleton, so `main_app` saves and restores the
Settings and the reference-lookup bound it stashes (the lifespan, which builds the
bound, does not run here). `page_app` builds a fresh app with the pages installed, for
tests that need a route of their own (an in-process API call, a validated path
parameter) without adding it to the real app.
"""

import re
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from fastapi import APIRouter, FastAPI
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_AUTH_LOGIN, URL_WORK_TICKET_SUMMARY
from qiita_common.auth_constants import API_PREFIX
from qiita_common.models import TermsAcceptanceState, WorkTicketState

from qiita_control_plane.config import Settings
from qiita_control_plane.pages.access import PageAccess
from qiita_control_plane.pages.api_client import ApiAnswer
from qiita_control_plane.pages.install import install_pages
from qiita_control_plane.pages.names import FIELD_RETURN_TO
from qiita_control_plane.pages.reference_name import build_reference_lookup_semaphore
from qiita_control_plane.pages.routing import page_router
from qiita_control_plane.pages.session import SETTLED_STAMP_FIELD, BrowserSession, PageViewer

CONTACT_EMAIL = "qiita-help@example.org"
# `__Host-` cookies are `Secure`; httpx sends them back only over https.
BASE_URL = "https://test"


def page_settings(**overrides: object) -> Settings:
    fields: dict[str, object] = {
        "database_url": "unused",
        "flight_signing_key": b"\x00" * 32,
        "data_plane_url": "unused",
        "contact_email": CONTACT_EMAIL,
    }
    fields.update(overrides)
    return Settings(**fields)  # type: ignore[arg-type]


def return_fields(html: str) -> set[str]:
    """The values of the page's `return_to` fields (the header's language switch and
    the idle warning's form)."""
    return set(re.findall(rf'name="{FIELD_RETURN_TO}" value="([^"]*)"', html))


def sign_in_next(html: str) -> str:
    """The return path of the error page's sign-in link."""
    login = re.escape(URL_AUTH_LOGIN)
    found = re.search(rf'<a class="btn btn-primary" href="{login}\?next=([^"]+)">Sign in</a>', html)
    assert found is not None
    return found.group(1)


# The repo's one copy of the About page's references; page tests read it in place of
# the deployed `bibliography.BIBLIOGRAPHY_PATH`.
REPO_BIBLIOGRAPHY = Path(__file__).resolve().parents[3] / "docs" / "web-ui-bibliography.md"


@pytest.fixture
def main_app() -> Iterator[FastAPI]:
    from qiita_control_plane.main import app

    names = ("settings", "reference_lookup_semaphore", "bibliography", "bibliography_path")
    prior = {name: getattr(app.state, name) for name in names if hasattr(app.state, name)}
    app.state.settings = page_settings()
    app.state.reference_lookup_semaphore = build_reference_lookup_semaphore()
    app.state.bibliography = None
    app.state.bibliography_path = REPO_BIBLIOGRAPHY
    try:
        yield app
    finally:
        for name in names:
            if name in prior:
                setattr(app.state, name, prior[name])
            else:
                delattr(app.state, name)


def client_for(app: FastAPI, *, raise_app_exceptions: bool = True) -> AsyncClient:
    return AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
        base_url=BASE_URL,
    )


class PageApp:
    """A fresh app with the pages installed, plus a page router and an API router
    the test adds routes to before the first request."""

    def __init__(self) -> None:
        self.app = FastAPI()
        self.app.state.settings = page_settings()
        self.pages = page_router(PageAccess.PUBLIC)
        self.api = APIRouter(prefix=API_PREFIX)

    def build(self) -> FastAPI:
        self.app.include_router(self.api)
        self.app.include_router(self.pages)
        install_pages(self.app, api_validation_handler=None)
        return self.app


@pytest.fixture
def page_app() -> PageApp:
    return PageApp()


SESSION_TOKEN = "qk_" + "s" * 43
SESSION_CSRF = "c" * 43


def stub_session(
    *,
    accepted: bool = True,
    profile: dict[str, object] | None = None,
    terms: TermsAcceptanceState | None = None,
) -> PageViewer:
    """A viewer with a browser session, for page tests without a database."""
    state = terms or (
        TermsAcceptanceState.ACCEPTED if accepted else TermsAcceptanceState.NOT_ACCEPTED
    )
    session = BrowserSession(
        token=SESSION_TOKEN,
        token_idx=1,
        principal_idx=2,
        csrf_value=SESSION_CSRF,
        terms=state,
    )
    if state is TermsAcceptanceState.ACCEPTED and profile is None:
        profile = {
            "ui_language": "",
            "ui_color_scheme": "",
            "ui_density": "",
            "ui_show_cli_commands": False,
        }
    if profile is not None:
        # A profile whose once-only fill has run (the stamp set), unless the test
        # gives the stamp itself (None: the fill has not run).
        profile = {SETTLED_STAMP_FIELD: "2026-12-01T00:00:00+00:00", **profile}
    return PageViewer(
        session=session, profile=profile if state is TermsAcceptanceState.ACCEPTED else None
    )


@pytest.fixture
def as_viewer(monkeypatch):
    """Make every request's viewer the one given, in place of reading the session
    cookie from the database."""
    from qiita_control_plane.pages import session as session_module

    def use(viewer: PageViewer) -> None:
        async def read(_request):
            return viewer

        monkeypatch.setattr(session_module, "_read_viewer", read)

    return use


def empty_summary() -> dict[str, object]:
    """`GET /work-ticket/summary`'s answer for a user with no tickets."""
    empty_group = {"tickets": [], "total": 0, "truncated": False}
    return {
        "counts_by_state": {state.value: 0 for state in WorkTicketState},
        "running_now": dict(empty_group),
        "needs_attention": dict(empty_group),
    }


class ApiStub:
    """Records the pages' in-process API calls and answers each from `answers`,
    keyed by (method, url); an unlisted call answers 200 with an empty object. An
    answer may be a function of the call (its `params`, `json` and `token`), for a
    route the page calls more than once with different parameters.
    `GET /work-ticket/summary`, which Home reads, answers a user with no tickets
    unless the test sets it."""

    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []
        self.answers: dict[tuple[str, str], ApiAnswer | Callable[..., ApiAnswer]] = {
            ("GET", URL_WORK_TICKET_SUMMARY): ApiAnswer(status_code=200, body=empty_summary())
        }

    async def __call__(
        self, request, method, url, *, token=None, params=None, json=None, records_use=True
    ):
        call = {"method": method, "url": url, "token": token, "params": params, "json": json}
        # Only a call that records no use says so, so the tests comparing whole
        # calls name it only where it holds.
        if not records_use:
            call["records_use"] = False
        self.calls.append(call)
        answer = self.answers.get((method, url), ApiAnswer(status_code=200, body={}))
        if callable(answer):
            return answer(params=params, json=json, token=token)
        return answer

    def calls_to(self, method: str, url: str) -> list[dict[str, object]]:
        return [call for call in self.calls if (call["method"], call["url"]) == (method, url)]


@pytest.fixture
def api_stub(monkeypatch) -> ApiStub:
    from qiita_control_plane.pages import (
        admin_translation,
        home,
        reference,
        reference_name,
        session,
        settings,
        sign_out,
        study,
        terms,
        ticket,
        workflow,
    )

    stub = ApiStub()
    for module in (
        session,
        settings,
        sign_out,
        terms,
        home,
        ticket,
        reference_name,
        study,
        reference,
        workflow,
        admin_translation,
    ):
        monkeypatch.setattr(module, "call_api", stub)
    return stub
