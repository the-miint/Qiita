"""Who a page is rendered for: a visitor without a session, or a browser session
(`auth.browser_session`), whose user has or has not accepted the current terms.

`load_page_viewer` reads the session cookie once per request and keeps the answer
on the request, so the CSRF check (`pages.csrf`), the page route and the render
share one token check. A session whose user has not accepted the current terms
sees each page's anonymous view and calls the API without its token
(`PageViewer.api_token`); the pages that need an accepted session send it to the
terms prompt (`pages.access`).

The session cookie is set by the sign-in handoff (`routes.auth`) and cleared by
sign-out (`pages.sign_out`), each with `SESSION_COOKIE_TRANSPORT`.
"""

import logging
from dataclasses import dataclass
from typing import Any

from qiita_common.api_paths import URL_USER_ME
from qiita_common.models import TermsAcceptanceState
from qiita_common.models.user import UiColorScheme, UiDensity, UiLanguage
from starlette.requests import Request
from starlette.responses import Response

from ..auth.browser_session import (
    SESSION_COOKIE_NAME,
    records_use,
    session_cookie,
    verify_session_token,
)
from ..auth.terms_gate import terms_acceptance_state
from ..auth.token import BROWSER_SESSION_LIFETIME, BrowserToken
from ..deps import get_db_pool
from ..terms import load_app_terms
from .api_client import call_api
from .preferences import Preferences, clear_preferences_cookie, read_preferences

_log = logging.getLogger(__name__)

# The session cookie's attributes. A browser accepts the `__Host-` name only with
# `secure`, `path="/"` and no `domain` (RFC 6265bis, "Cookie Name Prefixes");
# SameSite=Strict keeps it off every request another site starts, so a link from
# email arrives without it and gets the page's anonymous view or the sign-in.
SESSION_COOKIE_TRANSPORT: dict[str, Any] = {
    "httponly": True,
    "secure": True,
    "samesite": "strict",
    "path": "/",
}
SESSION_COOKIE_MAX_AGE_SECONDS = int(BROWSER_SESSION_LIFETIME.total_seconds())

_STATE_VIEWER = "page_viewer"


@dataclass(frozen=True)
class BrowserSession:
    token: str
    token_idx: int
    principal_idx: int
    csrf_value: str
    terms: TermsAcceptanceState

    @property
    def accepted(self) -> bool:
        return self.terms is TermsAcceptanceState.ACCEPTED


@dataclass(frozen=True)
class PageViewer:
    session: BrowserSession | None = None
    # `GET /user/me`'s answer, for a session whose user has accepted the terms.
    profile: dict[str, Any] | None = None

    @property
    def signed_in(self) -> bool:
        """Whether pages render their signed-in view: a session whose user has
        accepted the current terms."""
        return self.session is not None and self.session.accepted

    @property
    def api_token(self) -> str | None:
        """The token a page's in-process API calls carry: the session's once its user
        has accepted the terms; None (anonymous calls) before."""
        return self.session.token if self.signed_in and self.session is not None else None


ANONYMOUS_VIEWER = PageViewer()


async def load_page_viewer(request: Request) -> PageViewer:
    """The request's viewer, read from the session cookie once and kept on the
    request. Touches the database only when the request carries the cookie."""
    cached = getattr(request.state, _STATE_VIEWER, None)
    if cached is not None:
        return cached
    viewer = await _read_viewer(request)
    setattr(request.state, _STATE_VIEWER, viewer)
    return viewer


def cached_viewer(request: Request) -> PageViewer:
    """The viewer `load_page_viewer` kept on the request; anonymous when it was not
    loaded (a failure before the page route ran)."""
    return getattr(request.state, _STATE_VIEWER, None) or ANONYMOUS_VIEWER


async def _read_viewer(request: Request) -> PageViewer:
    plaintext = session_cookie(request)
    if plaintext is None:
        return ANONYMOUS_VIEWER
    pool = get_db_pool(request)
    verified = await verify_session_token(pool, plaintext, record_use=records_use(request))
    if verified is None:
        return ANONYMOUS_VIEWER
    terms = await terms_acceptance_state(pool, load_app_terms(request.app), verified.principal_idx)
    session = BrowserSession(
        token=plaintext,
        token_idx=verified.token_idx,
        principal_idx=verified.principal_idx,
        csrf_value=verified.csrf_value,
        terms=terms,
    )
    if not session.accepted:
        return PageViewer(session=session)
    # A failed profile read, an error status or an exception the route raised,
    # leaves the viewer a session without a profile: the page renders with the
    # cookie's and the browser's preferences, and the CSRF check and sign-out need
    # only the session.
    try:
        answer = await call_api(request, "GET", URL_USER_ME, token=plaintext)
    except Exception:
        _log.exception("profile read for a page raised")
        return PageViewer(session=session)
    if not answer.ok or not isinstance(answer.body, dict):
        _log.warning("profile read for a page failed: status=%s", answer.status_code)
        return PageViewer(session=session)
    profile = answer.body
    # The Settings a visitor chose before signing in (the preferences cookie) fill
    # the profile's empty settings once per user: at the first page rendered for
    # them after they have accepted the current terms, however they accepted (the
    # prompt, `qiita terms accept`, `qiita login`). The profile's
    # `ui_preferences_merged_at` records that it happened, with or without a
    # cookie; after it, an empty setting is the user's choice to follow the browser
    # or the default, which a cookie must not overwrite. Of two pages racing, the
    # API lets one fill (`PATCH /user/me` with `fill_empty`).
    if profile["ui_preferences_merged_at"] is None:
        merged = await merge_preferences_into_profile(request, plaintext, read_preferences(request))
        if merged is not None:
            profile = merged
    return PageViewer(session=session, profile=profile)


def profile_fill(cookie: Preferences) -> dict[str, str]:
    """The cookie's settings as `PATCH /user/me` fields: each of language, color
    scheme and density it sets. A value outside the allowed set has already read as
    unset (`parse_preferences_cookie`) and is left out."""
    fill: dict[str, str] = {}
    if cookie.language is not UiLanguage.UNSET:
        fill["ui_language"] = cookie.language.value
    if cookie.color_scheme is not UiColorScheme.UNSET:
        fill["ui_color_scheme"] = cookie.color_scheme.value
    if cookie.density is not UiDensity.UNSET:
        fill["ui_density"] = cookie.density.value
    return fill


async def merge_preferences_into_profile(
    request: Request, token: str, cookie: Preferences
) -> dict[str, Any] | None:
    """Send the cookie's settings to `PATCH /user/me` with `fill_empty`, with the
    session's `token`: the API fills only the profile's empty settings and stamps
    `ui_preferences_merged_at`, once. Sent with no settings when the cookie has none,
    so the stamp is set. Answers the updated profile, or None when the call raised or
    did not succeed (logged; the page renders with the profile it read)."""
    try:
        answer = await call_api(
            request,
            "PATCH",
            URL_USER_ME,
            token=token,
            json={"fill_empty": True, **profile_fill(cookie)},
        )
    except Exception:
        _log.exception("preferences merge into the profile raised")
        return None
    if answer.ok and isinstance(answer.body, dict):
        return answer.body
    _log.warning(
        "preferences merge into the profile failed: %s %s",
        answer.status_code,
        answer.server_detail,
    )
    return None


def set_session_cookie(response: Response, token: BrowserToken) -> None:
    response.set_cookie(
        SESSION_COOKIE_NAME,
        token.plaintext,
        max_age=SESSION_COOKIE_MAX_AGE_SECONDS,
        **SESSION_COOKIE_TRANSPORT,
    )


def clear_browser_cookies(response: Response) -> None:
    """Delete the session and preferences cookies by name, with the attributes each
    was set with (empty value, `Max-Age=0`, `Secure`, `Path=/`, no `Domain`): a
    browser ignores a `__Host-` Set-Cookie without `Secure`, so the cookie would
    stay."""
    response.set_cookie(SESSION_COOKIE_NAME, "", max_age=0, **SESSION_COOKIE_TRANSPORT)
    clear_preferences_cookie(response)
