"""Where a page may send a browser back to: the return path a form or a sign-in
carries (the header's language switch, `/auth/login?next=`, the terms prompt's
`next`)."""

from urllib.parse import unquote, urlsplit

from .paths import is_page_path

# A return path longer than this is refused.
_MAX_RETURN_PATH_LENGTH = 2048
# How many times a return path is percent-decoded and checked again, for a path
# encoded more than once.
_DECODE_ROUNDS = 3
_DOT_SEGMENTS = frozenset({".", ".."})


def safe_return_path(value: object) -> str | None:
    """`value` when it is a path on this host that a page answers, else None.

    Refused: anything not starting with one `/` (an absolute URL, `//host`), a
    backslash or control character anywhere (the WHATWG URL parser reads `\\` as
    `/` in an http(s) URL, so `/\\host` is `//host`), a `.` or `..` path segment
    (RFC 3986 dot-segment removal resolves `/x/../api` to `/api`), and the same
    forms percent-encoded (`/%2F%2Fhost`, `/%5Chost`, `/%2e%2e/api`)."""
    if not isinstance(value, str) or len(value) > _MAX_RETURN_PATH_LENGTH:
        return None
    decoded = value
    for _ in range(_DECODE_ROUNDS + 1):
        if (
            not decoded.startswith("/")
            or decoded.startswith("//")
            or "\\" in decoded
            or any(ord(c) < 0x20 or ord(c) == 0x7F for c in decoded)
            or _DOT_SEGMENTS.intersection(urlsplit(decoded).path.split("/"))
        ):
            return None
        decoded = unquote(decoded)
    parts = urlsplit(value)
    if parts.scheme or parts.netloc or not is_page_path(parts.path):
        return None
    return value
