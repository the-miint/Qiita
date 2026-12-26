"""A browser session's credential: the `__Host-qiita_session` cookie.

The cookie holds the opaque token of an `api_token` row of origin `browser`
(`token.mint_browser_token`); a token of any other origin in the cookie is no
session, so a CLI token placed there gets neither signed-in pages nor the browser
idle limit's absence. How each kind of request may use the cookie:

  - A request with an `Authorization` header is authenticated by that header
    alone and never reads the cookie (`principal.resolve_principal`).
  - Under `/api/v1` the cookie counts only on a request whose `X-Qiita-CSRF`
    header carries the session's CSRF value, GETs included, so the API
    documentation's "Try it out" never runs on it (`principal.resolve_principal`).
  - A page request runs as the session (`pages.session`); an unsafe one must echo
    the CSRF value in its `csrf_token` form field or the header (`pages.csrf`).

A request carrying the background-refresh header (`X-Qiita-Refresh`) records no
token use, so a page left refreshing reaches the idle limit.
"""

import hmac

import asyncpg
from qiita_common.auth_constants import TokenOrigin
from starlette.requests import HTTPConnection

from ..pages.names import REFRESH_HEADER, SESSION_COOKIE_NAME
from .token import VerifiedToken, verify_api_token


def csrf_values_match(expected: str | None, submitted: object) -> bool:
    """Whether a submitted CSRF value is the expected one. Constant-time; a missing
    expected value or a non-text submission never matches."""
    if expected is None or not isinstance(submitted, str) or not submitted:
        return False
    return hmac.compare_digest(expected.encode(), submitted.encode())


def records_use(connection: HTTPConnection) -> bool:
    """Whether the request counts as the user's activity: not a background refresh."""
    return REFRESH_HEADER not in connection.headers


def session_cookie(connection: HTTPConnection) -> str | None:
    return connection.cookies.get(SESSION_COOKIE_NAME) or None


async def verify_session_token(
    pool: asyncpg.Pool, plaintext: str, *, record_use: bool
) -> VerifiedToken | None:
    """The live browser token the session cookie names, or None: an unknown,
    revoked, expired or idle token, a token of another origin, or one without a CSRF
    value."""
    verified = await verify_api_token(
        pool, plaintext, origin=TokenOrigin.BROWSER, record_use=record_use
    )
    if verified is None or verified.csrf_value is None:
        return None
    return verified
