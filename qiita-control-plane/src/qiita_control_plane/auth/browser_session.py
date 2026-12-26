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

from .token import VerifiedToken, verify_api_token

# Holds a signed-in browser's opaque session token.
SESSION_COOKIE_NAME = "__Host-qiita_session"

# The header a page script sends its CSRF value in on a request it makes itself,
# and that a cookie-authenticated `/api/v1` request must carry.
CSRF_HEADER = "X-Qiita-CSRF"

# The header a page script sets on a background refresh, so the request is not
# counted as the user's activity.
REFRESH_HEADER = "X-Qiita-Refresh"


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
    revoked, expired or idle token, or a token of another origin. A browser token's
    `csrf_value` is set (`api_token_csrf_value_browser_only_check`)."""
    return await verify_api_token(
        pool, plaintext, origin=TokenOrigin.BROWSER, record_use=record_use
    )


async def is_first_browser_session(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, principal_idx: int, token_idx: int
) -> bool:
    """Whether the browser token `token_idx` is the principal's first: no browser token
    minted before it, live or not. `api_token` rows are never deleted while their
    principal exists (revocation and expiry set columns, `principal_idx` is
    `ON DELETE RESTRICT`); the down half of the `csrf_value` migration deletes every
    browser token, after which each user's next browser session counts as a first."""
    return not await pool_or_conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.api_token"
        " WHERE principal_idx = $1 AND origin = $2 AND token_idx < $3)",
        principal_idx,
        TokenOrigin.BROWSER,
        token_idx,
    )
