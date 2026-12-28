"""The security headers every HTML response carries.

`PageHeadersMiddleware` adds them to any response whose `Content-Type` is
`text/html`, whatever route produced it, so a page added later, an error page, or
an HTML answer under `/api/v1` cannot miss them. The named exceptions are the
API documentation pages, which FastAPI writes with inline scripts and styles that
this policy refuses.

A response that sets `Referrer-Policy: no-referrer` itself keeps it: that policy is
stricter than the default one here, and the response that sets it says why.
"""

from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..root_paths import DOCS_OAUTH2_REDIRECT_PATH, DOCS_PATH, REDOC_PATH

CONTENT_SECURITY_POLICY = "; ".join(
    (
        "default-src 'self'",
        "script-src 'self'",
        "style-src 'self'",
        "img-src 'self'",
        "connect-src 'self'",
        "font-src 'self'",
        "object-src 'none'",
        "base-uri 'none'",
        "form-action 'self'",
        "frame-ancestors 'none'",
    )
)

REFERRER_POLICY = "Referrer-Policy"
# The policy a response sets for itself when no request it causes may carry its
# address (`PageHeadersMiddleware` keeps it).
REFERRER_POLICY_NO_REFERRER = "no-referrer"

PAGE_SECURITY_HEADERS: tuple[tuple[str, str], ...] = (
    ("Content-Security-Policy", CONTENT_SECURITY_POLICY),
    ("X-Content-Type-Options", "nosniff"),
    (REFERRER_POLICY, "same-origin"),
)

# HTML responses that keep FastAPI's own pages, inline script and style included.
CSP_EXEMPT_PATHS = frozenset({DOCS_PATH, REDOC_PATH, DOCS_OAUTH2_REDIRECT_PATH})


class PageHeadersMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in CSP_EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                if headers.get("content-type", "").lower().startswith("text/html"):
                    for name, value in PAGE_SECURITY_HEADERS:
                        if (
                            name == REFERRER_POLICY
                            and headers.get(name) == REFERRER_POLICY_NO_REFERRER
                        ):
                            continue
                        headers[name] = value
            await send(message)

        await self.app(scope, receive, send_with_headers)
