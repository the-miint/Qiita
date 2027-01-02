"""Where a page may send a browser back to: the return path a form or a sign-in
carries (the header's language switch, `/auth/login?next=`, the terms prompt's
`next`)."""

from urllib.parse import unquote, unquote_plus, urlsplit

from .names import NOTICE_QUERIES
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
    (RFC 3986 dot-segment removal resolves `/x/../api` to `/api`), a path no page
    answers (`paths.is_page_path`), and the same forms percent-encoded
    (`/%2F%2Fhost`, `/%5Chost`, `/%2e%2e/api`, `/%61pi/v1`): the server decodes a
    request's path before it routes it."""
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
            or not is_page_path(urlsplit(decoded).path)
        ):
            return None
        decoded = unquote(decoded)
    return value


def return_path_to(path: str, query: str) -> str | None:
    """The return path to the page at `path` with `query` (a page's URL), checked by
    `safe_return_path`, or None.

    It leaves out the query parameters that show a notice of a post
    (`names.NOTICE_QUERIES`) and keeps the other parameters as they were. Such a
    notice reports the post whose redirect opened the page. A browser that comes
    back to the page later, after signing in or after the header's language switch,
    did not make that post again, and the page would say it had: "Settings saved."
    after a Settings form whose session had ended, which saved nothing. A name is
    compared decoded, as the page reads it (`saved` and `%73aved` are one name)."""
    kept = [
        pair
        for pair in query.split("&")
        if pair and unquote_plus(pair.partition("=")[0]) not in NOTICE_QUERIES
    ]
    return safe_return_path(f"{path}?{'&'.join(kept)}" if kept else path)
