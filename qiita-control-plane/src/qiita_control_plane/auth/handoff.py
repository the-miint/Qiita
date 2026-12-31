"""Helpers for the AuthRocket LoginRocket Web → /auth/handoff → CLI flow.

The flow has two pieces of crypto:

  1. **Login cookie** — set by GET /auth/login, read by GET /auth/handoff.
     Carries `{timestamp_ms, n, cli}` (plus `port` when `cli` is true, and
     `next`, the page to return to, on a browser sign-in that names one, and
     `replaces`, on a browser sign-in started with a live session) signed
     with LOGIN_COOKIE_SECRET_KEY (kept distinct from the Ed25519 Flight-ticket
     signing key so one leak can't forge both). `n` is a random value that
     /auth/login also puts in the return address it hands AuthRocket; the
     handoff refuses a cookie whose `n` differs from the address's, which binds
     the JWT that arrives there to the browser that started the sign-in.
     The handoff accepts it for AUTH_HANDOFF_FRESHNESS_SECONDS after
     /auth/login set it, which bounds how long a user has to complete the
     AuthRocket round-trip (longer windows expand replay risk); the browser
     keeps it for LOGIN_COOKIE_MAX_AGE_SECONDS.
     The cookie is qiita's freshness anchor — AuthRocket re-emits the same
     JWT across cached sessions so the JWT's iat/auth_time can't carry
     freshness, and we instead set our own timestamp before the round-trip.

  2. **One-time code** — minted by /auth/handoff in the CLI branch, redeemed
     once by POST /auth/cli-exchange. The plaintext code travels through
     the browser's URL bar to the CLI's loopback server; the SHA-256 hash
     is what's stored in qiita.cli_login_code (matching the api_token
     hash-on-disk convention). Plaintext PAT lives in the same row briefly
     between handoff and exchange.

Pure functions; no I/O, no DB access. Easy to unit-test in isolation. Routes
import these helpers and combine them with asyncpg + FastAPI plumbing.
"""

import base64
import hashlib
import hmac
import json
import secrets
import time
from enum import StrEnum
from urllib.parse import quote

from qiita_common.hashing import canonical_json

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------


# Cookie set on /auth/login, read + scrubbed on /auth/handoff. The `__Host-`
# prefix binds the cookie to this host, so a sibling host under the parent
# domain cannot set one (what the prefix requires of the cookie is at
# `routes.auth._LOGIN_COOKIE_TRANSPORT`). Under a plain name, such a host could
# set a `Domain=<parent>` cookie of its own and so plant a genuine login cookie
# with the matching `n`. The handoff reads only this name.
LOGIN_COOKIE_NAME = "__Host-qiita_login_state"

# A short-lived signed value that proves "qiita just sent this user out the
# door for AuthRocket login." 5 min Max-Age leaves slack for slow login
# UX without expanding the replay window beyond what's reasonable.
LOGIN_COOKIE_MAX_AGE_SECONDS = 300

# The name of the sign-in's random value, both in the cookie payload and as the
# query parameter of the return address (`/auth/handoff?n=<value>`).
LOGIN_NONCE_KEY = "n"

# The name of the page a browser sign-in returns to, both as /auth/login's query
# parameter and in the cookie payload, which carries it to the handoff.
LOGIN_RETURN_TO_KEY = "next"

# The `token_idx` of the live browser session whose cookie `/auth/login`'s request
# carried, in the cookie payload (when a request carries none:
# `routes.auth._live_session_token_idx`). The handoff revokes that token in the
# transaction that mints the new one, whichever principal signs in, so the session
# the new cookie replaces does not stay live until it expires. It
# travels in the login cookie because the handoff cannot read the session cookie:
# the handoff arrives from AuthRocket's site, and the session cookie is
# SameSite=Strict.
LOGIN_REPLACES_KEY = "replaces"

# Random bytes in the value: the same 256 bits as an API token body.
_LOGIN_NONCE_BYTES = 32


def generate_login_nonce() -> str:
    """A fresh url-safe random value for one sign-in."""
    return secrets.token_urlsafe(_LOGIN_NONCE_BYTES)


def login_nonce_matches(cookie_nonce: str, query_nonce: str) -> bool:
    """Whether the return address carries the cookie's value. Constant-time."""
    return hmac.compare_digest(cookie_nonce.encode(), query_nonce.encode())


# ---------------------------------------------------------------------------
# Login cookie sign/verify
# ---------------------------------------------------------------------------


class LoginRefusal(StrEnum):
    """Why /auth/handoff refused a sign-in that carried a login cookie. Each is
    named in the handoff's log line; the response is the same for all."""

    # The signature does not verify, or the cookie or its payload is malformed.
    FORGED = "forged"
    # Genuine, but older than the freshness window.
    STALE = "stale"
    # Genuine, but dated after the server's clock.
    FUTURE_DATED = "future_dated"
    # A valid cookie, and the return address carries no `n`.
    MISSING_N = "missing_n"
    # A valid cookie, and the return address's `n` is not the cookie's.
    MISMATCHED_N = "mismatched_n"


class CookieInvalid(Exception):
    """Raised when a cookie fails verification. `refusal` says which check
    failed: FORGED (bad signature, malformed cookie or payload), STALE or
    FUTURE_DATED. `stale_payload` is the payload of a STALE cookie, whose signature
    verified, so the handoff can read its branch and return-to; None for the
    others, whose payload is not one this server signed at a time it accepts."""

    def __init__(
        self, message: str, *, refusal: LoginRefusal, stale_payload: dict | None = None
    ) -> None:
        super().__init__(message)
        self.refusal = refusal
        self.stale_payload = stale_payload


def sign_login_cookie(payload: dict, secret: bytes) -> str:
    """Encode and sign a payload dict for the login cookie.

    Returns `<base64url(json)>.<base64url(hmac_sha256)>`. The payload must
    carry `timestamp_ms` and `n` for `verify_login_cookie` to accept it; the
    route also includes `cli` and, for the CLI flow, `port`.

    Raises `ValueError` on an empty `secret`: `hmac.new(b"", ...)` would sign
    happily under an empty key, so refuse it here — the login-cookie secret's
    whole point is that a leak can't forge cookies, and that guarantee must not
    depend on how `Settings` was constructed.
    """
    if not secret:
        raise ValueError("login-cookie secret is empty; refusing to sign")
    body = canonical_json(payload)
    body_b64 = _b64u_encode(body)
    sig = hmac.new(secret, body_b64.encode(), hashlib.sha256).digest()
    sig_b64 = _b64u_encode(sig)
    return f"{body_b64}.{sig_b64}"


def verify_login_cookie(
    cookie: str,
    secret: bytes,
    *,
    max_age_seconds: int,
    now_ms: int | None = None,
) -> dict:
    """Verify a signed cookie and return its payload dict.

    The signature is checked before anything in the payload is read. Raises
    `CookieInvalid` with `refusal=FORGED` for a malformed cookie, a bad
    signature, a payload that is not a JSON object, or a missing or mistyped
    `timestamp_ms` or `n`; with `STALE`, carrying the payload, for a genuine
    cookie older than `max_age_seconds`; with `FUTURE_DATED` for a genuine cookie
    dated after `now_ms`.

    `now_ms` is injectable for tests; production passes None.

    Raises `ValueError` on an empty `secret` (symmetric with
    `sign_login_cookie`): an empty key must never validate a signature,
    regardless of how `Settings` was constructed.
    """
    if not secret:
        raise ValueError("login-cookie secret is empty; refusing to verify")
    forged = LoginRefusal.FORGED
    parts = cookie.split(".")
    if len(parts) != 2:
        raise CookieInvalid("malformed cookie", refusal=forged)
    body_b64, sig_b64 = parts

    expected_sig = hmac.new(secret, body_b64.encode(), hashlib.sha256).digest()
    try:
        provided_sig = _b64u_decode(sig_b64)
    except Exception as exc:
        raise CookieInvalid("malformed signature", refusal=forged) from exc
    if not hmac.compare_digest(expected_sig, provided_sig):
        raise CookieInvalid("bad signature", refusal=forged)

    try:
        body = json.loads(_b64u_decode(body_b64))
    except Exception as exc:
        raise CookieInvalid("malformed payload", refusal=forged) from exc
    if not isinstance(body, dict):
        raise CookieInvalid("payload not an object", refusal=forged)

    timestamp_ms = body.get("timestamp_ms")
    if not isinstance(timestamp_ms, int):
        raise CookieInvalid("timestamp_ms missing or wrong type", refusal=forged)
    nonce = body.get(LOGIN_NONCE_KEY)
    if not isinstance(nonce, str) or not nonce:
        raise CookieInvalid(f"{LOGIN_NONCE_KEY} missing or wrong type", refusal=forged)

    current_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    age_ms = current_ms - timestamp_ms
    # A negative age is clock skew or a cookie signed with a leaked key; either
    # way the timestamp is not one this server set.
    if age_ms < 0:
        raise CookieInvalid("cookie future-dated", refusal=LoginRefusal.FUTURE_DATED)
    if age_ms > max_age_seconds * 1000:
        raise CookieInvalid("cookie stale", refusal=LoginRefusal.STALE, stale_payload=body)

    return body


# ---------------------------------------------------------------------------
# One-time codes for CLI handoff
# ---------------------------------------------------------------------------


# 32 bytes of entropy → 43 url-safe base64 chars. Same shape as the api_token
# body; deliberate so monitoring/leak-scanners can apply similar rules.
_OT_CODE_BYTES = 32


def generate_ot_code() -> tuple[str, bytes]:
    """Mint a fresh one-time code.

    Returns `(plaintext, hash)` — plaintext is the url-safe base64 string
    that goes through the browser URL bar to the CLI's loopback; hash is
    the 32-byte SHA-256 stored in qiita.cli_login_code.ot_code.
    """
    plaintext = secrets.token_urlsafe(_OT_CODE_BYTES)
    return plaintext, hash_ot_code(plaintext)


def hash_ot_code(plaintext: str) -> bytes:
    """SHA-256 of a plaintext ot_code. Used for storage and lookup."""
    return hashlib.sha256(plaintext.encode()).digest()


# ---------------------------------------------------------------------------
# AuthRocket login URL builder
# ---------------------------------------------------------------------------


def build_authrocket_login_url(
    *,
    loginrocket_base_url: str,
    redirect_uri: str,
) -> str:
    """Build the AuthRocket LoginRocket Web login URL.

    Appends `&prompt=login` to force interactive re-auth even when
    AuthRocket has a cached browser session. We don't depend on this for
    token freshness (AuthRocket re-emits the same JWT regardless), but it
    blocks "logged-in browser walked away → attacker pivots" by requiring
    a fresh password entry before issuing a new login.

    `redirect_uri` is URL-encoded into the query string. The caller
    is responsible for ensuring it's an https:// URL pointing at qiita's
    /auth/handoff route.
    """
    base = loginrocket_base_url.rstrip("/")
    encoded_redirect = quote(redirect_uri, safe="")
    return f"{base}/login?redirect_uri={encoded_redirect}&prompt=login"


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _b64u_encode(data: bytes) -> str:
    """base64url-without-padding encoding."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _b64u_decode(data: str) -> bytes:
    """base64url-without-padding decoding (with pad-on-the-fly)."""
    padded = data + "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(padded)
