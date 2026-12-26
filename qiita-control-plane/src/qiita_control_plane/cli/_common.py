"""Package-private CLI helpers: argument declaration and validation, file I/O
for the PAT and for command output, authenticated HTTP calls and the runner that
wraps a subcommand around them, resolution of user-supplied names to the idx
values that routes take, and the browser login flow.

Subcommand-dispatch contract (followed by both qiita-admin and qiita;
a future third CLI should follow the same shape so the dispatch stays
uniform):

    p_<name> = sub.add_parser("<name>", help=...)
    ...   # add per-subcommand args
    p_<name>.set_defaults(handler=_handle_<name>)

    def _handle_<name>(args: argparse.Namespace,
                      parser: argparse.ArgumentParser) -> int: ...

    def main(argv=None) -> int:
        parser = _build_parser()
        args = parser.parse_args(argv)
        validate_base_url(args, parser)
        return args.handler(args, parser)

Filename's leading underscore signals "import only from inside
qiita_control_plane.cli"; the names themselves do not carry the
prefix because within the package this module is the public surface.
"""

from __future__ import annotations

import argparse
import contextlib
import http.server
import json
import os
import stat
import sys
import threading
import time
import urllib.parse
import webbrowser
from collections.abc import Callable, Iterator, Sequence
from enum import Enum, auto
from functools import partial
from pathlib import Path
from typing import Literal, NoReturn

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError
from qiita_common.api_paths import (
    LOOPBACK_HOST,
    PATH_ADMIN_PREFIX,
    PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL,
    PATH_STUDY_LOOKUP,
    PATH_STUDY_PREFIX,
)
from qiita_common.auth_constants import (
    API_PREFIX,
    BEARER_PREFIX,
    STALE_TOKEN_SCOPE_HEADER,
    STUDY_EXPORT_ID_FLAG,
)
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.loopback_http import LoopbackHTTPServer
from qiita_common.models import (
    BIOSAMPLE_EXPORT_PREFIX,
    EXPORT_ENTITY_ID,
    IDX_KEY,
    INCLUDE_DEPRECATED_FLAG,
    STUDY_EXPORT_PREFIX,
    AllOrNothingFailure,
    BiosampleExportEntityId,
    DefinitionKind,
    NaturalKeyLookupResponse,
    PrincipalLookupRequest,
    PrincipalLookupResponse,
    StudyExportEntityId,
    StudyLookupRequest,
    TermsAcceptanceState,
    flags_admitting_deprecated_upstream,
)

from ..delimited_text import write_tsv

# Environment-variable names and CLI defaults are CLI conventions (not part of
# the wire protocol — those live in qiita_common.auth_constants). Keep them
# centralized here so admin/user CLIs and the tests reference one string.
QIITA_TOKEN_ENV = "QIITA_TOKEN"
QIITA_CONTROL_PLANE_URL_ENV = "QIITA_CONTROL_PLANE_URL"
DEFAULT_CONTROL_PLANE_URL = "http://localhost:8080"

TOKEN_FILE_DEFAULT = Path.home() / ".qiita" / "token"

# How long to wait for the AuthRocket round-trip + browser bounce. 5 minutes
# is generous; longer values mostly hide bugs (browser crashed, user gave up).
LOGIN_WAIT_TIMEOUT_SECONDS = 300

# HTTP timeout for CLI-driven control-plane calls. Generous enough to tolerate
# transient network blips without papering over a hung server.
CLI_HTTP_TIMEOUT_SECONDS = 10

# How long the gateway gives an upstream to produce its first byte. nginx's
# compiled default, and `deploy/nginx/qiita.conf` sets no `proxy_read_timeout`,
# so it is what the deploy uses; measured against nginx 1.27 running that conf
# (upstream sleeping 30 s -> 200, 61 s -> 504 at 60.1 s). Read by the bulk
# timeout below.
GATEWAY_READ_TIMEOUT_SECONDS = 60

# Read-phase timeout for a call whose answer may take up to the gateway's own
# ceiling (a bulk download, a bulk import), set above that ceiling so a control
# plane too slow to answer surfaces as the gateway's 504 — which says a gateway
# gave up — rather than as a local ReadTimeout, which says nothing about where
# the time went. Every other CLI call keeps CLI_HTTP_TIMEOUT_SECONDS.
BULK_READ_HTTP_TIMEOUT_SECONDS = GATEWAY_READ_TIMEOUT_SECONDS + 30

# Floor transfer rate for a bulk body, below which the client stops waiting.
#
# A policy choice rather than a measurement: the slowest link worth waiting for.
# It can be generous because nginx buffers the whole response and releases the
# upstream immediately (measured: a 124 MB body read over 98 s left the
# upstream's write() returning at t+0.4 s), so a slow reader costs the server
# nothing and this bounds only how long a user waits on a link that will not
# finish. Set too high it breaks a working client on a slow link; set too low it
# only means a longer wait before the same error. 100 KB/s gives up under
# roughly 0.8 Mbit/s of DECODED throughput — under `Content-Encoding` that is
# less wire bandwidth than it sounds, which errs toward waiting.
BULK_READ_FLOOR_BYTES_PER_SECOND = 100_000

# Grace period before the rate floor above is applied at all. A small body can
# arrive entirely within one slow round trip, whose average rate says nothing.
BULK_READ_TRANSFER_SLACK_SECONDS = 10

# HTML rendered to the browser at the loopback after the handoff redirect
# delivers the ot_code. Friendly "you can close this tab now" message. The
# page must NOT include any script that touches the URL — we don't want
# accidental cross-site reads of the ot_code from extensions etc. The
# server consumes the code immediately upon receipt, so even if the URL
# leaks the code is dead within the cli_login_code_ttl window.
LOOPBACK_DONE_HTML = b"""\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>qiita login complete</title>
<style>
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
       max-width: 540px; margin: 4em auto; padding: 0 1em; color: #1a1a1a;
       text-align: center; }
h1   { margin-bottom: 0.4em; }
.muted { color: #555; font-size: 0.95em; }
</style>
</head>
<body>
<h1>You are logged in.</h1>
<p>Return to your terminal &mdash; the CLI has captured your token.</p>
<p class="muted">You can close this tab.</p>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# argparse helpers
# ---------------------------------------------------------------------------


def add_base_url_arg(parser: argparse.ArgumentParser) -> None:
    """Add the standard --base-url and --insecure flags. Default base URL is
    $QIITA_CONTROL_PLANE_URL or DEFAULT_CONTROL_PLANE_URL. Validate after
    parse_args via `validate_base_url(args, parser)`."""
    parser.add_argument(
        "--base-url",
        default=os.environ.get(QIITA_CONTROL_PLANE_URL_ENV, DEFAULT_CONTROL_PLANE_URL),
        help=(
            f"Control-plane base URL (default from ${QIITA_CONTROL_PLANE_URL_ENV} or"
            f" {DEFAULT_CONTROL_PLANE_URL})"
        ),
    )
    parser.add_argument(
        "--insecure",
        action="store_true",
        help=(
            "Allow plain http:// to a non-localhost host. Default behavior"
            " refuses, because the PAT in the Authorization header would be"
            " sent in cleartext on the wire."
        ),
    )


def add_token_file_arg(parser: argparse.ArgumentParser) -> None:
    """Add the standard --token-file flag. Default is TOKEN_FILE_DEFAULT
    (~/.qiita/token)."""
    parser.add_argument(
        "--token-file",
        type=Path,
        default=TOKEN_FILE_DEFAULT,
        help=f"Where to write the PAT (default {TOKEN_FILE_DEFAULT})",
    )


# Hostnames where plain http:// is considered safe — traffic does not leave
# the host. ::1 is the IPv6 loopback; 127.0.0.0/8 collapses to 127.0.0.1 in
# practice (the kernel routes the whole /8 to lo), but operators do sometimes
# bind to 127.0.0.2 etc. to dodge port collisions, so accept the broader form.
_LOOPBACK_HOSTNAMES = frozenset({"localhost", "127.0.0.1", "::1"})


def validate_base_url(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    """Refuse plain http:// to non-localhost hosts unless --insecure was
    passed. Call after parse_args(); errors via parser.error (exit 2)."""
    parsed = urllib.parse.urlparse(args.base_url)
    if parsed.scheme != "http":
        return
    hostname = (parsed.hostname or "").lower()
    if hostname in _LOOPBACK_HOSTNAMES:
        return
    if hostname.startswith("127."):
        return
    if args.insecure:
        print(
            f"warning: using plain http:// to {hostname!r}; PAT will be sent"
            " in cleartext (--insecure acknowledged).",
            file=sys.stderr,
        )
        return
    parser.error(
        f"refusing to use plain http:// to non-localhost host {hostname!r};"
        " PAT would be sent in cleartext on the wire."
        " Use https:// (recommended), QIITA_CONTROL_PLANE_URL=https://...,"
        " or pass --insecure to override."
    )


# ---------------------------------------------------------------------------
# File I/O
# ---------------------------------------------------------------------------


def read_token(token_file: Path | None = None) -> str:
    """Read PAT from $QIITA_TOKEN env or from a token file (default ~/.qiita/token).
    Empty or whitespace-only counts as unset, for both, and a token file that cannot
    be read raises naming its path, as in `read_optional_token`. Raises with a clear
    actionable message if neither is set."""
    env = os.environ.get(QIITA_TOKEN_ENV, "").strip()
    if env:
        return env
    path = token_file or TOKEN_FILE_DEFAULT
    try:
        token = path.read_text().strip()
    except FileNotFoundError:
        token = ""
    except OSError as exc:
        raise RuntimeError(f"cannot read the token file {path}: {exc}") from exc
    if token:
        return token
    raise RuntimeError(
        f"no PAT found — set ${QIITA_TOKEN_ENV} or write a token to {path}"
        f" (use POST {API_PREFIX}/auth/pat to mint one)"
    )


def read_optional_token(token_file: Path | None = None) -> str | None:
    """The PAT from ${QIITA_TOKEN} or the token file (default ~/.qiita/token), or None
    when neither is set: for a command whose route also answers an anonymous caller.

    Empty or whitespace-only counts as unset, for both: ${QIITA_TOKEN} then falls
    through to the file, as an empty ${QIITA_TOKEN} does in `read_token`, and an empty
    file gives None. Sending it would be `Authorization: Bearer `, which the control
    plane refuses with 401.

    A token file that does not exist counts as unset. One that exists but cannot be
    read (an untraversable directory, an unreadable file) raises RuntimeError naming
    the path: sending that call anonymously would answer a study the caller can read
    as one that does not exist."""
    env = os.environ.get(QIITA_TOKEN_ENV, "").strip()
    if env:
        return env
    path = token_file or TOKEN_FILE_DEFAULT
    try:
        token = path.read_text().strip()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise RuntimeError(f"cannot read the token file {path}: {exc}") from exc
    return token or None


def read_token_or_report() -> str | None:
    """`read_token()`, or None after printing its error as one stderr line, for a
    handler that exits 1 when no token is found."""
    try:
        token = read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return None
    return token


def write_token(path: Path, plaintext: str) -> None:
    """Write the PAT plaintext to `path` with mode 0600.

    Creates the parent directory if missing (with mode 0700). Overwrites
    any existing token; the caller chose to log in, so a stale token at the
    target is being deliberately replaced.
    """
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Write to a temp file then atomic-rename so an interrupted write doesn't
    # leave a half-token on disk.
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(plaintext)
    os.chmod(tmp, 0o600)
    tmp.replace(path)


def commit_partials(
    write_fn: Callable[[], None], pairs: list[tuple[Path, Path]], *, mode: int | None = None
) -> None:
    """Run `write_fn` — which writes each pair's `.partial` — then move every partial
    into place. **All-or-nothing across the set.**

    On any failure (the write raising, or a rename failing partway through a multi-file
    commit) every partial AND every already-committed final is removed, so a retry
    never finds a half-written set: no lone R1 without its R2, no table without the map
    it must be read with. The partial paths are passed in rather than derived, so a
    failure *inside* `write_fn` — which may already have created some of them — is
    cleaned up too.

    `mode`, when given, is applied to each partial BEFORE its rename, so the file is
    never visible at its final name under a looser umask, even for an instant. Whether
    that matters is the caller's to know, which is why it is a parameter and not a
    default.

    **The one gap, stated rather than implied:** a kill no Python code can catch —
    SIGKILL, an OOM kill, power loss — between two renames leaves the finals that
    already landed. Nothing here can close that, so a caller whose set must not be
    read half-committed checks for a pre-existing final before it starts, and says
    that a lone survivor means an interrupted run rather than a finished one.
    """
    committed: list[Path] = []
    try:
        write_fn()
        for partial, final in pairs:
            if mode is not None:
                partial.chmod(mode)
            os.replace(partial, final)
            committed.append(final)
    except BaseException:
        for partial, _ in pairs:
            with contextlib.suppress(FileNotFoundError):
                partial.unlink()
        for final in committed:
            with contextlib.suppress(FileNotFoundError):
                final.unlink()
        raise


def require_new_output_file(path: Path, *, flag: str) -> None:
    """Refuse an output `path` whose directory is missing or cannot be written
    into, that already exists, or whose `<path>.partial` already exists, naming
    `flag`, so a command can refuse before it changes anything.

    Raises FileNotFoundError, PermissionError or FileExistsError.
    """
    # The directory comes first, through stat(): is_dir() and exists() report False
    # for a path that cannot be reached, where stat() says why.
    parent = path.parent
    try:
        parent_status = parent.stat()
    except FileNotFoundError, NotADirectoryError:
        raise FileNotFoundError(f"{flag} {path}: no such directory to write into") from None
    except PermissionError:
        raise PermissionError(f"{flag} {path}: cannot reach {parent}") from None
    if not stat.S_ISDIR(parent_status.st_mode):
        raise FileNotFoundError(f"{flag} {path}: no such directory to write into")
    if not os.access(parent, os.W_OK | os.X_OK):
        raise PermissionError(f"{flag} {path}: cannot write into {parent}")
    if path.exists(follow_symlinks=False):
        raise FileExistsError(f"{flag} {path} already exists; remove it or choose another {flag}")
    partial = _output_partial_path(path)
    if partial.exists(follow_symlinks=False):
        raise FileExistsError(
            f"{flag} {path}: {partial} already exists, and writing {flag} would replace it;"
            f" choose another {flag}"
        )


def require_local_file(path: Path, *, flag: str) -> None:
    """Raise ValueError, naming `flag`, unless `path` is a regular file on this
    machine that is not empty. A path that does not exist, and one that cannot be
    looked at (the OS error is quoted, so a permission problem says so), each get
    their own message."""
    try:
        info = path.stat()
    except FileNotFoundError:
        raise ValueError(f"{flag} {path} does not exist") from None
    except OSError as exc:
        raise ValueError(f"{flag} {path}: cannot read: {exc.strerror}") from exc
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{flag} {path} is not a regular file")
    if info.st_size == 0:
        raise ValueError(f"{flag} {path} is empty")


def write_tsv_output(
    path: Path, columns: tuple[str, ...], rows: Sequence[Sequence[str | None]]
) -> None:
    """Write `rows` as the tab-separated table at `path`, headed by `columns`,
    all at once: the table is written to `<path>.partial` and renamed into place,
    so a failed write leaves no file at `path` and no partial behind.

    Raises what `write_tsv` raises, FileExistsError, or OSError from the rename.
    """
    _write_new_output(path, lambda partial: write_tsv(partial, columns, rows))


def write_bytes_output(path: Path, data: bytes) -> None:
    """Write `data` to the file at `path` all at once: it is written to
    `<path>.partial` and renamed into place, so a failed write leaves no file at
    `path` and no partial behind.

    Raises FileExistsError when a file is already at `<path>.partial` or `path`
    appears while the data is written, or OSError from the write or the rename.
    """
    _write_new_output(path, lambda partial: partial.write_bytes(data))


def _output_partial_path(path: Path) -> Path:
    """Return the path that a new output file at `path` is written to before it
    is renamed into place."""
    # The partial lives in the same directory, so the rename cannot cross filesystems.
    partial = path.with_name(path.name + ".partial")
    return partial


def _write_new_output(path: Path, write_partial: Callable[[Path], object]) -> None:
    """Write a new file at `path` by calling `write_partial` on `<path>.partial`,
    then renaming the partial into place.

    When a file is already at `<path>.partial`, raise FileExistsError before
    writing anything, leaving that file as it was. When a file appears at `path`
    while the partial is written, leave it as it was, delete the partial that
    this function wrote, and raise FileExistsError.
    """
    partial = _output_partial_path(path)

    # Create the partial exclusively before the commit: on failure the commit
    # deletes its partials, so a file already there must be refused first
    try:
        partial.open("xb").close()
    except FileExistsError:
        raise FileExistsError(f"{partial} already exists; left as it was") from None

    def _write() -> None:
        write_partial(partial)
        # The rename would replace a file that appeared since the caller checked.
        if path.exists(follow_symlinks=False):
            raise FileExistsError(f"{path} appeared while the output was written; left as it was")

    commit_partials(_write, [(partial, path)])


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------


def _api_url(base_url: str, path: str) -> str:
    """The full control-plane URL for a post-API-prefix `path`. One spelling, so a
    prefix or trailing-slash rule cannot differ between the JSON and binary reads."""
    return f"{base_url.rstrip('/')}{API_PREFIX}{path}"


def _auth_headers(token: str | None, **extra: str) -> dict[str, str]:
    """The bearer header every authenticated call sends, plus any extras. With no
    token (None) the call is anonymous and sends only the extras."""
    if token is None:
        return dict(extra)
    return {"Authorization": f"{BEARER_PREFIX}{token}", **extra}


def _request(
    method: str,
    base_url: str,
    token: str | None,
    path: str,
    *,
    json: dict | None = None,
    params: dict | None = None,
    extra_headers: dict[str, str] | None = None,
    timeout: float = CLI_HTTP_TIMEOUT_SECONDS,
) -> httpx.Response:
    """Issue an authenticated control-plane request and raise on non-2xx.

    `path` is the post-API-prefix segment (e.g. "/auth/whoami", "/study/7");
    the helper prepends API_PREFIX to the trailing-slash-trimmed base_url
    and attaches the bearer token (none when `token` is None, for a route that
    answers anonymous callers) plus any `extra_headers`. `params` are
    URL query parameters (e.g. list-endpoint filters). Returns the raw
    Response so the caller can read body, status, or headers; raises
    httpx.HTTPStatusError on a non-2xx status.
    """
    headers = _auth_headers(token, **(extra_headers or {}))
    resp = httpx.request(
        method,
        _api_url(base_url, path),
        headers=headers,
        json=json,
        params=params,
        timeout=timeout,
    )
    resp.raise_for_status()
    return resp


class SlowResponseError(RuntimeError):
    """A bulk body arrived too slowly to be worth continuing to wait for.

    Distinct from a timeout: the server is sending, just not fast enough to
    finish in a sane time. `httpx.Timeout` has only connect/read/write/pool — its
    `timeout` is per socket read — so a body dribbling for hours never trips it
    and this is the only thing that bounds the transfer.
    """


def _below_floor(received: int, elapsed: float, slack: float, floor_rate: int) -> bool:
    """Is the transfer so far averaging under the floor?

    False inside the grace period: a body that fits in one slow round trip has an
    average that says nothing about the link. The grace also keeps the division
    away from a zero elapsed.
    """
    return elapsed > slack and received / elapsed < floor_rate


def media_type(content_type: str) -> str:
    """`content_type`'s bare media type: without parameters (`; charset=`), which are not
    part of the type, and lowercased, since media types are case-insensitive."""
    return content_type.split(";")[0].strip().lower()


def fetch_binary(
    base_url: str,
    token: str,
    path: str,
    *,
    accept: str,
    timeout: float = BULK_READ_HTTP_TIMEOUT_SECONDS,
    floor_rate: int = BULK_READ_FLOOR_BYTES_PER_SECOND,
    slack: float = BULK_READ_TRANSFER_SLACK_SECONDS,
    json: dict | None = None,
) -> tuple[bytes, str]:
    """GET a bulk binary body, refusing to wait on a link that will not finish; with
    `json`, POST `json` as the request instead of a GET.

    Returns `(body, content_type)`. The type is handed back rather than checked
    here because only the caller knows what it asked for, and asserts it.

    Two independent bounds, because they catch different failures:

    * `timeout` is the READ-phase timeout and covers time-to-first-byte — the
      server building the body. Connect keeps the shared, shorter budget.
    * The rate floor bounds the TRANSFER, and is measured from when the headers
      land so a slow server cannot eat the transfer's budget.

    The bound is the OBSERVED rate, not a size-derived budget, because
    `Content-Length` is not something the client can rely on: with `gzip` enabled
    at the gateway a body comes back chunked with no length at all (measured), and
    where a length IS sent under `Content-Encoding` it counts compressed bytes
    while httpx yields decompressed ones. A rate check needs neither, and the
    loop below never has to ask whether a body is complete.

    Verifying what arrived is the CALLER's, and the format is what does it — an
    Arrow IPC body cut short fails to parse. This adds only the transport's own
    check, which httpx raises when a peer closes early against a declared length.
    """
    with httpx.stream(
        "GET" if json is None else "POST",
        _api_url(base_url, path),
        headers=_auth_headers(token, Accept=accept),
        json=json,
        # Only the READ phase gets the longer budget — it is the server building
        # the body. Every other phase keeps the shared one: connecting is no
        # slower here than on any other call, and a bare float would set all four,
        # so an unreachable host would take the read timeout to fail.
        timeout=httpx.Timeout(CLI_HTTP_TIMEOUT_SECONDS, read=timeout),
    ) as resp:
        if not resp.is_success:
            # A streamed response has not read its body yet, so materialize it
            # first or the raised error carries no server detail. `is_success` is
            # 2xx only: httpx does not follow redirects here, and a 3xx body would
            # otherwise reach the caller's parser as if it were the real thing.
            resp.read()
            resp.raise_for_status()
        started = time.monotonic()
        body = bytearray()
        breached = False
        for chunk in resp.iter_bytes():
            body += chunk
            elapsed = time.monotonic() - started
            below = _below_floor(len(body), elapsed, slack, floor_rate)
            # Two consecutive observations under the floor, both counting the
            # chunk in hand. One is not enough: a transfer that dips and recovers
            # is not abandoned for the dip, and a body whose breach is first seen
            # on its final chunk is returned whole because no second observation
            # follows.
            #
            # This cannot be exact — a transfer is abandoned on evidence that
            # more was coming, which a chunk that never arrives would have
            # disproved. The clock is read once per chunk so the rate reported is
            # the one the decision was made on.
            if breached and below:
                raise SlowResponseError(
                    f"{path}: {len(body):,} bytes in {elapsed:.0f}s"
                    f" ({len(body) / elapsed / 1000:.0f} KB/s) is under the"
                    f" {floor_rate // 1000} KB/s floor. Giving up rather than"
                    " waiting further."
                )
            breached = below
    return bytes(body), resp.headers.get("content-type", "")


def filter_params(**filters: int | str | None) -> dict[str, str]:
    """Stringify the supplied query filters, dropping the unset ones, so an
    omitted flag stays off the wire and the server's own default applies.

    Builds the `params` argument of `call` below, and sits beside it for that
    reason.
    """
    return {name: str(value) for name, value in filters.items() if value is not None}


def call(
    method: str,
    base_url: str,
    token: str | None,
    path: str,
    *,
    json: dict | None = None,
    params: dict | None = None,
    timeout: float = CLI_HTTP_TIMEOUT_SECONDS,
) -> dict | list:
    """Authenticated control-plane call returning the decoded JSON body; anonymous
    when `token` is None.

    `params` are URL query parameters (e.g. list-endpoint filters). The
    body is usually a JSON object, but list endpoints return a JSON array
    — hence the `dict | list` return; raises httpx.HTTPStatusError on a
    non-2xx status. `timeout` is for a route whose own work is bounded above
    the default.
    """
    return _request(method, base_url, token, path, json=json, params=params, timeout=timeout).json()


def call_with_status(
    method: str,
    base_url: str,
    token: str,
    path: str,
    *,
    json: dict | None = None,
) -> tuple[dict, int]:
    """Like `call`, but returns ``(body, status_code)``.

    Useful for endpoints whose find-or-create semantics share a happy-path
    body shape across 200 (existing) and 201 (created) — the bundled
    ``qiita submit-bcl-convert`` flow uses it to report whether each of
    the three minted resources was created or reused on retry.
    """
    resp = _request(method, base_url, token, path, json=json)
    return resp.json(), resp.status_code


def write_with_read_etag(
    method: str, base_url: str, token: str, path: str, *, json: dict | None = None
) -> tuple[httpx.Response, httpx.Response]:
    """GET `path` to read its current ETag, then send `method` to it with that
    ETag as the If-Match header and `json` as the body; return both responses.

    A route that requires If-Match exposes the matching value as its GET's
    ETag header, so reading then writing is the only way to mint a valid
    If-Match; pairing them here also keeps the lost-update window small.
    """
    read = _request("GET", base_url, token, path)
    written = _request(
        method,
        base_url,
        token,
        path,
        json=json,
        extra_headers={IF_MATCH_HEADER: read.headers[ETAG_HEADER]},
    )
    return read, written


def patch_with_if_match(base_url: str, token: str, path: str, body: dict) -> dict:
    """PATCH `path` with `body` under the ETag that a GET of it returns
    (`write_with_read_etag`); return the decoded PATCH body."""
    _read, written = write_with_read_etag("PATCH", base_url, token, path, json=body)
    return written.json()


def whoami(base_url: str, token: str) -> dict:
    return call("GET", base_url, token, "/auth/whoami")


def handle_metavar(prefix: str) -> str:
    """How a usage line spells a public handle with `prefix`."""
    return f"{prefix}<n>"


def handle_arg(handle_type: object, prefix: str) -> Callable[[str], str]:
    """argparse `type=` for a public handle: `<prefix><digits>`, checked against the
    handle's model type (`StudyExportEntityId`, ...) so the CLI and the route accept
    the same spellings."""
    adapter = TypeAdapter(handle_type)

    def parse(value: str) -> str:
        try:
            return adapter.validate_python(value)
        except ValidationError:
            raise argparse.ArgumentTypeError(f"expected {prefix}<digits>, got {value!r}") from None

    return parse


study_handle_arg = handle_arg(StudyExportEntityId, STUDY_EXPORT_PREFIX)


def study_handle_or_classic_id_arg(value: str) -> str:
    """argparse `type=` for a study named by its handle (`QS<digits>`) or by a classic
    study id (digits). The server decides whether a classic id is in the legacy range;
    this checks the spelling."""
    if value.isascii() and value.isdigit():
        return value
    try:
        return study_handle_arg(value)
    except argparse.ArgumentTypeError:
        raise argparse.ArgumentTypeError(
            f"expected {STUDY_EXPORT_PREFIX}<digits> or a classic study id, got {value!r}"
        ) from None


biosample_handle_arg = handle_arg(BiosampleExportEntityId, BIOSAMPLE_EXPORT_PREFIX)


def lookup_email_arg(value: str) -> str:
    """argparse `type=` for an email the CLI resolves with
    `lookup_principal_by_email`: a malformed address exits 2 before any
    request is sent."""
    try:
        PrincipalLookupRequest(email=value)
    except ValidationError as exc:
        raise argparse.ArgumentTypeError(f"not an email address: {value!r}") from exc
    return value


def lookup_principal_by_email(base_url: str, token: str, email: str) -> PrincipalLookupResponse:
    """Resolve a user's email to their principal through
    POST /admin/principal/lookup-by-email (see routes/admin.py for who may)."""
    body = PrincipalLookupRequest(email=email).model_dump(mode="json")
    found = call(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}{PATH_ADMIN_PRINCIPAL_LOOKUP_BY_EMAIL}",
        json=body,
    )
    return PrincipalLookupResponse.model_validate(found)


def resolve_owner_idx(
    args: argparse.Namespace,
    base_url: str,
    token: str,
    *,
    attr: str = "owner_idx",
) -> None:
    """If `args.<attr>` is None, fill it with the caller's principal_idx via
    whoami. Used by subcommands that let the user mint a resource for
    themselves without first looking up their own idx. Mutates args in place
    so the subsequent _build_body sees a populated value.
    """
    if getattr(args, attr) is None:
        setattr(args, attr, whoami(base_url, token)["principal_idx"])


def lookup_natural_keys(
    base_url: str, token: str, lookup_path: str, lookup_request: BaseModel
) -> NaturalKeyLookupResponse:
    """POST `lookup_request` to the natural-key lookup route at `lookup_path` and
    return its answer: each value that resolved, and the values that did not."""
    found = call("POST", base_url, token, lookup_path, json=lookup_request.model_dump(mode="json"))
    lookup = NaturalKeyLookupResponse.model_validate(found)
    return lookup


def resolve_study_idx(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    base_url: str,
    token: str,
) -> None:
    """If `args.study_export_id` is set, fill `args.study_idx` with the study that
    it names, resolved through POST /study/lookup. A namespace without that
    attribute is left as it is. A blank export id, or one that names no study,
    exits through `parser.error`.
    """
    if getattr(args, "study_export_id", None) is None:
        return
    if not args.study_export_id.strip():
        parser.error(f"{STUDY_EXPORT_ID_FLAG}: must not be blank")
    # The request strips the id, so the response is keyed on the stripped form.
    lookup_request = StudyLookupRequest(
        key=EXPORT_ENTITY_ID, values=[args.study_export_id], return_key=IDX_KEY
    )
    export_id = lookup_request.values[0]
    lookup = lookup_natural_keys(
        base_url, token, f"{PATH_STUDY_PREFIX}{PATH_STUDY_LOOKUP}", lookup_request
    )
    if export_id not in lookup.resolved:
        parser.error(f"{STUDY_EXPORT_ID_FLAG} {export_id}: no study has this export id")
    args.study_idx = lookup.resolved[export_id]


def parse_json_arg(
    raw: str | None,
    parser: argparse.ArgumentParser,
    *,
    flag: str,
) -> dict | None:
    """Parse a JSON-object string from a CLI flag into a dict, or return None
    when the flag wasn't supplied. Used by subcommands that accept structured
    JSON payloads (extra_metadata, action_context, ...).

    Rejects JSONDecodeError and non-object roots via `parser.error` (exit 2)
    so a malformed paste surfaces as a clean argparse-style failure rather
    than a deeper traceback. `flag` is the originating CLI flag name embedded
    in the error message.
    """
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        parser.error(f"{flag} is not valid JSON: {exc}")
    if not isinstance(parsed, dict):
        parser.error(f"{flag} must be a JSON object; got {type(parsed).__name__}")
    return parsed


def parse_kv_pairs(
    pairs: list[str] | None,
    parser: argparse.ArgumentParser,
    *,
    flag: str,
) -> dict[str, str] | None:
    """Parse a list of "KEY=VALUE" strings (from a repeatable argparse flag)
    into a dict, or return None when the caller didn't supply the flag at all.

    Rejects entries missing '=', entries with an empty key, and duplicate
    keys — silently last-wins would mask typos. Errors via `parser.error`
    (exit 2). `flag` is the originating CLI flag name used in error messages.

    Returning None for the unset case (rather than {}) lets _build_body's
    is-not-None filter drop the field entirely so the wire matches the
    server's default-on-absent semantic.
    """
    if pairs is None:
        return None
    result: dict[str, str] = {}
    for entry in pairs:
        if "=" not in entry:
            parser.error(f"{flag} entry {entry!r} is missing '='; expected KEY=VALUE")
        key, value = entry.split("=", 1)
        if not key:
            parser.error(f"{flag} entry {entry!r} has an empty key")
        if key in result:
            parser.error(f"{flag} key {key!r} repeated; supply each key at most once")
        result[key] = value
    return result


def print_http_status_error(resp: httpx.Response) -> None:
    """Print a non-2xx response to stderr: a stale-scope 403 (flagged by the
    server via `STALE_TOKEN_SCOPE_HEADER`) gets a clean re-login prompt;
    every other status echoes `http error N: body` (`_error_body_text`).
    """
    if resp.status_code == 403 and resp.headers.get(STALE_TOKEN_SCOPE_HEADER):
        print(
            "error: your access token predates a scope your role now grants.\n"
            "Run `qiita login` to mint a fresh token with your full role scopes,"
            " then retry.",
            file=sys.stderr,
        )
        return
    print(f"http error {resp.status_code}: {_error_body_text(resp)}", file=sys.stderr)


def _error_body_text(resp: httpx.Response) -> str:
    """The error body as `rewrite_output` returns it, re-serialized, when an output
    rewriter is installed and the body is JSON; otherwise the body as sent. The token
    is the one the failed request carried."""
    if _output_rewriter is None:
        return resp.text
    try:
        body = resp.json()
        authorization = resp.request.headers.get("Authorization", "")
    except ValueError, RuntimeError:
        return resp.text
    if not isinstance(body, dict | list) or not authorization.startswith(BEARER_PREFIX):
        return resp.text
    rewritten = rewrite_output(body, authorization.removeprefix(BEARER_PREFIX))
    # The separators and ensure_ascii of FastAPI's JSONResponse, so an error the
    # rewrite leaves alone prints as the server sent it.
    return json.dumps(rewritten, separators=(",", ":"), ensure_ascii=False)


def structured_detail_from[M: BaseModel](
    exc: httpx.HTTPStatusError, *, status_code: int, marker_key: str, model: type[M]
) -> M | None:
    """Return the structured refusal that `exc` carries, validated as `model`,
    or None when `exc` is some other error.

    An error answer's `detail` may be a plain string, a list of request-validation
    errors, or a dict that some route sends as a structured refusal. `marker_key`
    is a key that only that dict carries, and it is how the refusal is recognized;
    for example, a 422 `AllOrNothingFailure` is recognized by its "problems" key.
    A dict that holds `marker_key` but does not fit `model` raises ValidationError.
    """
    if exc.response.status_code != status_code:
        return None
    try:
        body = exc.response.json()
    except ValueError:
        return None

    detail = body.get("detail") if isinstance(body, dict) else None
    if not isinstance(detail, dict) or marker_key not in detail:
        return None
    structured = model.model_validate(detail)
    return structured


def exit_with_all_or_nothing_failure(
    failure: AllOrNothingFailure, *, label_for: Callable[[str], str], advice: str
) -> NoReturn:
    """Print `failure`'s message, each problem against `label_for(item_id)`, and
    `advice` to stderr, then exit 1."""
    lines = [f"error: {failure.message}:"]
    lines += [f"  - {label_for(p.item_id)}: {p.message}" for p in failure.problems]
    lines.append(advice)
    print("\n".join(lines), file=sys.stderr)
    sys.exit(1)


def call_all_or_nothing(
    method: str,
    base_url: str,
    token: str,
    path: str,
    *,
    json: dict,
    label_for: Callable[[str], str],
    advice: str,
) -> dict | list:
    """Call a route that refuses a request whole, returning the decoded body.
    A refusal that lists its problems exits as `exit_with_all_or_nothing_failure`
    does, with `label_for` and `advice`; any other non-2xx status raises
    httpx.HTTPStatusError, as `call` does."""
    body = call_with_structured_refusal(
        method,
        base_url,
        token,
        path,
        json=json,
        status_code=422,
        marker_key="problems",
        model=AllOrNothingFailure,
        on_refusal=partial(exit_with_all_or_nothing_failure, label_for=label_for, advice=advice),
    )
    return body


def call_with_structured_refusal[M: BaseModel](
    method: str,
    base_url: str,
    token: str,
    path: str,
    *,
    json: dict,
    status_code: int,
    marker_key: str,
    model: type[M],
    on_refusal: Callable[[M], NoReturn],
    timeout: float = CLI_HTTP_TIMEOUT_SECONDS,
) -> dict | list:
    """Call a route, returning the decoded body of a 2xx answer. A refusal that
    `structured_detail_from` recognizes by `status_code`, `marker_key` and
    `model` goes to `on_refusal`, which reports it and exits; any other non-2xx
    answer raises httpx.HTTPStatusError. `timeout` is as `call` takes it."""
    try:
        body = call(method, base_url, token, path, json=json, timeout=timeout)
    except httpx.HTTPStatusError as exc:
        refusal = structured_detail_from(
            exc, status_code=status_code, marker_key=marker_key, model=model
        )
        if refusal is None:
            raise
        on_refusal(refusal)
    return body


@contextlib.contextmanager
def exit_on_proxy_body_limit(what: str, advice: str | None = None) -> Iterator[None]:
    """Print that `what` is larger than the server accepts, then `advice` if
    given, and exit 1 when a call inside answers 413; any other error passes
    through. For routes that never answer 413 themselves, so that a 413 is the
    proxy's request-body limit."""
    try:
        yield
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code != 413:
            raise
        message = f"error: {what} is larger than the server accepts (HTTP 413)"
        print(message if advice is None else f"{message}; {advice}", file=sys.stderr)
        sys.exit(1)


def validation_messages(exc: ValidationError) -> str:
    """A ValidationError's errors flattened to one stderr line."""
    return "; ".join(f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors())


def print_validation_error(exc: ValidationError) -> None:
    """Print a model's refusal of a body to stderr as one line naming the
    model, in the `invalid <Model>: ...` form `parser.error` callers use."""
    print(f"error: invalid {exc.title}: {validation_messages(exc)}", file=sys.stderr)


def print_request_error(exc: httpx.RequestError) -> None:
    """Print a transport-level failure (no HTTP response at all) to stderr,
    naming the target URL so a wrong --base-url / $QIITA_CONTROL_PLANE_URL
    is easy to spot.
    """
    try:
        target = str(exc.request.url)
    except RuntimeError:
        target = "the control plane"
    print(
        f"error: could not reach {target}: {exc!r}. Is the control plane"
        " running? Check --base-url / $QIITA_CONTROL_PLANE_URL.",
        file=sys.stderr,
    )


# What `rewrite_output` passes a body and the token through before it is printed;
# None prints the body as the route answered it.
_output_rewriter: Callable[[dict | list, str | None], dict | list] | None = None


def set_output_rewriter(
    rewriter: Callable[[dict | list, str | None], dict | list] | None,
) -> None:
    """Install the function `run_http_subcommand` passes each body and the token through."""
    global _output_rewriter
    _output_rewriter = rewriter


def rewrite_output(body: dict | list, token: str | None) -> dict | list:
    """`body` as the installed output rewriter returns it, or unchanged when none is set.
    For a handler that prints a body itself rather than through `run_http_subcommand`."""
    if _output_rewriter is None:
        return body
    return _output_rewriter(body, token)


class CallFailed(Enum):
    """`report_call_errors`'s answer when the call failed and was reported."""

    CALL_FAILED = auto()


CALL_FAILED = CallFailed.CALL_FAILED


def report_call_errors[T](fn: Callable[[], T]) -> T | Literal[CallFailed.CALL_FAILED]:
    """Run `fn`, which calls the control plane, and answer what it returns; when the
    call fails, print one stderr line and answer `CALL_FAILED`. A failed call is an
    HTTPStatusError (a non-2xx response), a RequestError (no response came back at
    all — connection refused, DNS failure, TLS error, timeout), a ValidationError (a
    model `fn` builds or parses refused its input — a request body, or a response
    from a control plane at a different version) or a JSONDecodeError (a response
    body that is not JSON)."""
    try:
        return fn()
    except httpx.HTTPStatusError as exc:
        print_http_status_error(exc.response)
    except httpx.RequestError as exc:
        print_request_error(exc)
    except ValidationError as exc:
        print_validation_error(exc)
    except json.JSONDecodeError as exc:
        print(f"error: the control plane answered a body that is not JSON: {exc}", file=sys.stderr)
    return CALL_FAILED


def run_http_subcommand(
    fn: Callable[[str], dict | list],
    render: Callable[[dict | list], None] | None = None,
) -> int:
    """Token-read + httpx invoke + print, common to every HTTP subcommand.

    `fn` accepts a PAT string and returns the parsed JSON body (a dict for
    most routes, a list for the list endpoints). A RuntimeError from token-read,
    or a failed call (`report_call_errors`), is converted to a stderr message +
    exit code 1.

    The body passes through `rewrite_output` first. By default it is then
    pretty-printed as JSON. A verb whose payload is meant
    to be *read* rather than parsed (e.g. a log tail, whose embedded newlines are
    useless JSON-escaped) passes `render` to print it its own way; `render` owns
    stdout entirely for the success path.
    """
    token = read_token_or_report()
    if token is None:
        return 1
    if render is None:
        return print_call_result(lambda: rewrite_output(fn(token), token))
    body = report_call_errors(lambda: rewrite_output(fn(token), token))
    if body is CALL_FAILED:
        return 1
    render(body)
    return 0


def print_call_result(read: Callable[[], dict | list]) -> int:
    """For a command that reads its token itself (or sends none): run `read`, which
    calls the control plane and returns the body to print, through
    `report_call_errors`, and print the body as JSON. 0, or 1 when the call failed."""
    body = report_call_errors(read)
    if body is CALL_FAILED:
        return 1
    print(json.dumps(body, indent=2))
    return 0


# ---------------------------------------------------------------------------
# Loopback login flow
# ---------------------------------------------------------------------------


class LoopbackResult:
    """Mailbox for the loopback HTTP handler to deposit the captured ot_code.
    The main thread blocks on `event` until the handler fires."""

    # __slots__ strings stay as literals: they're a metaprogramming declaration
    # that must match the bare-identifier attribute accesses below (`self.event`,
    # `result.ot_code`). Promoting them to constants would force `getattr`
    # everywhere, which is strictly worse than dot access.
    __slots__ = ("event", "ot_code")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.ot_code: str | None = None


def loopback_handler_factory(result: LoopbackResult):
    """Build a one-shot http.server handler that captures `?ot_code=<value>`.

    Anything that's not exactly `GET /` (with the right query) is met with a
    short 404 — favicon probes etc. shouldn't end the loop. Once we capture
    a code, we set the event so the main thread can move on.
    """

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 (BaseHTTPRequestHandler convention)
            url = urllib.parse.urlparse(self.path)
            if url.path != "/":
                self.send_error(404, "not found")
                return
            params = urllib.parse.parse_qs(url.query)
            ot_code_values = params.get("ot_code")
            if not ot_code_values:
                # Probably a stray probe (favicon, etc.) — ignore quietly.
                self.send_error(404, "missing ot_code")
                return
            result.ot_code = ot_code_values[0]
            # Signal the main thread *before* writing the response: the event
            # means "ot_code is captured," not "browser has the done-page."
            # If we set it after wfile.write the test client (or a fast user)
            # can return from .read() and check the event before this line
            # runs — a race CI exposes reliably. server.shutdown() in the
            # caller still waits for this handler to finish, so the browser
            # gets the full response either way.
            result.event.set()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(LOOPBACK_DONE_HTML)))
            self.end_headers()
            self.wfile.write(LOOPBACK_DONE_HTML)

        def log_message(self, *args, **kwargs):
            # Stay quiet; the CLI prints its own status.
            pass

    return Handler


def bind_loopback(*, preferred_ports: tuple[int, ...] = ()) -> tuple[LoopbackHTTPServer, int]:
    """Bind a loopback HTTP server.

    AuthRocket realms vary in how strictly they validate `redirect_uri`:
    qiita-dev accepts arbitrary `http://127.0.0.1:<port>` callbacks (so an
    OS-picked free port works), but a stricter realm (e.g. RC/prod) may
    pre-register a fixed set. In the latter case operators populate
    `preferred_ports` with the registered ports; this function tries each
    in turn and falls back to OS-picked when none is preferred or all are
    taken. Returns (server, bound_port).
    """
    for port in preferred_ports:
        try:
            srv = LoopbackHTTPServer((LOOPBACK_HOST, port), http.server.BaseHTTPRequestHandler)
            return srv, port
        except OSError:
            continue
    srv = LoopbackHTTPServer((LOOPBACK_HOST, 0), http.server.BaseHTTPRequestHandler)
    return srv, srv.server_address[1]


def do_login(*, base_url: str, token_file: Path, cli_command: str) -> int:
    """Drive the LoginRocket Web flow end-to-end.

    `cli_command` is the verbatim "re-run this" string embedded in error
    messages (e.g. `"qiita-admin login"` or `"qiita login"`); both
    consumers of this helper pass their own.

    Steps:
      1. Bind localhost loopback HTTP server.
      2. Open browser to {base_url}/api/v1/auth/login?cli=1&port=N.
      3. Wait for the handoff to redirect back with `?ot_code=<value>`.
      4. POST the ot_code to /api/v1/auth/cli-exchange, receive the PAT.
      5. Write PAT to `token_file`, print whoami summary.
    """
    base = base_url.rstrip("/")
    result = LoopbackResult()
    server, port = bind_loopback()
    server.RequestHandlerClass = loopback_handler_factory(result)

    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    login_url = f"{base}{API_PREFIX}/auth/login?cli=1&port={port}"
    print("Opening browser for AuthRocket login...", file=sys.stderr)
    print(f"  If the browser doesn't open, visit: {login_url}", file=sys.stderr)
    try:
        opened = webbrowser.open(login_url)
    except (webbrowser.Error, OSError) as exc:
        # Headless host, no $BROWSER, or a misconfigured handler. The flow
        # still works via paste — but surface the actual exception so a
        # broken BROWSER env or missing binary is diagnosable, not silent.
        print(
            f"  note: couldn't auto-open browser ({type(exc).__name__}: {exc}); use the URL above.",
            file=sys.stderr,
        )
    else:
        if not opened:
            print(
                "  note: webbrowser.open() returned False; use the URL above.",
                file=sys.stderr,
            )

    try:
        if not result.event.wait(timeout=LOGIN_WAIT_TIMEOUT_SECONDS):
            print(
                f"error: timed out after {LOGIN_WAIT_TIMEOUT_SECONDS}s waiting for the"
                f" browser callback. Re-run `{cli_command}`. If the browser"
                " never reached the qiita server, check your QIITA_CONTROL_PLANE_URL.",
                file=sys.stderr,
            )
            return 1
    finally:
        # Stop the loopback server promptly; we don't need it after the
        # event fires (or after timeout — either way we're done).
        server.shutdown()
        server.server_close()

    if result.ot_code is None:
        # Defensive: the handler always assigns ot_code before setting the
        # event, so reaching here means the event was set without the code
        # being populated — a real bug in the handler.
        print("error: loopback fired without capturing an ot_code", file=sys.stderr)
        return 1

    # Exchange the code for the PAT plaintext.
    try:
        resp = httpx.post(
            f"{base}{API_PREFIX}/auth/cli-exchange",
            json={"ot_code": result.ot_code},
            timeout=CLI_HTTP_TIMEOUT_SECONDS,
        )
    except httpx.HTTPError as exc:
        print(f"error: failed to reach control plane at {base}: {exc}", file=sys.stderr)
        return 1
    if resp.status_code == 404:
        print(
            "error: the one-time code was not recognized. It may have"
            f" expired or been used already. Re-run `{cli_command}`.",
            file=sys.stderr,
        )
        return 1
    if resp.status_code != 200:
        print(
            f"error: cli-exchange returned http {resp.status_code}: {resp.text}",
            file=sys.stderr,
        )
        return 1

    body = resp.json()
    pat = body.get("token")
    if not isinstance(pat, str) or not pat:
        print("error: cli-exchange response missing 'token' field", file=sys.stderr)
        return 1

    write_token(token_file, pat)
    return finish_login(base, token_file, pat)


def finish_login(base_url: str, token_file: Path, token: str) -> int:
    """The end of `do_login`, once the token is saved: report who it resolves to,
    and offer the terms of use to a human who has not accepted the current ones.

    A whoami failure is not fatal (the token is saved) and skips the offer; the
    next command's refusal then names the command to run.
    """
    # Report identity via /auth/whoami so the operator sees who they're
    # logged in as without having to chase a separate command.
    try:
        me = whoami(base_url, token)
    except httpx.HTTPError as exc:
        # Token mint succeeded; whoami failure is not fatal.
        print(f"warning: token saved to {token_file} but whoami failed: {exc}", file=sys.stderr)
        return 0

    print(f"Logged in. Token saved to {token_file} (mode 0600).", file=sys.stderr)
    print(json.dumps(me, indent=2))
    if me.get("terms_acceptance") == TermsAcceptanceState.NOT_ACCEPTED:
        # `_terms` imports this module, so it is imported where it is used.
        from . import _terms

        return _terms.accept_current_terms(base_url, token, after_login=token_file)
    return 0


def print_deprecated_read(kind: str, idx: int, reason: str | None) -> None:
    """The stderr line for a read of a deprecated definition's own results, made under
    --include-deprecated."""
    print(
        f"warning: {kind} {idx} is deprecated ({reason}); its own results were read"
        f" under {INCLUDE_DEPRECATED_FLAG}",
        file=sys.stderr,
    )


def print_deprecated_upstream_read(
    kind: str, idx: int, upstream: dict, *, exact: bool = False
) -> None:
    """The stderr line for a read past a deprecated upstream (a `DeprecatedUpstream`
    body): of an active definition, naming the flags that admit its kind
    (`flags_admitting_deprecated_upstream`); or, `exact`, of a deprecated definition
    read alone under `INCLUDE_DEPRECATED_FLAG`, which reads its upstreams as they are."""
    flags = (
        INCLUDE_DEPRECATED_FLAG
        if exact
        else " or ".join(
            flags_admitting_deprecated_upstream(DefinitionKind(upstream["definition_kind"]))
        )
    )
    print(
        f"warning: {kind} {idx} reads {upstream['definition_kind']}"
        f" {upstream['definition_idx']}, which is deprecated"
        f" ({upstream.get('deprecation_reason')}); read under {flags}",
        file=sys.stderr,
    )


def optional_body_fields(
    *,
    include_deprecated: bool = False,
    include_deprecated_upstream: bool = False,
    as_of_event: str | None = None,
) -> dict[str, bool | str]:
    """`include_deprecated`, `include_deprecated_upstream` and `as_of_event` as JSON
    body fields, each sent only when set, so a request without the flags is
    unchanged."""
    fields: dict[str, bool | str] = {}
    if include_deprecated:
        fields["include_deprecated"] = True
    if include_deprecated_upstream:
        fields["include_deprecated_upstream"] = True
    if as_of_event is not None:
        fields["as_of_event"] = as_of_event
    return fields


def optional_query_params(
    *,
    include_deprecated: bool = False,
    include_deprecated_upstream: bool = False,
    as_of_event: str | None = None,
) -> dict[str, str]:
    """`optional_body_fields` in query-parameter form."""
    return {
        key: "true" if value is True else str(value)
        for key, value in optional_body_fields(
            include_deprecated=include_deprecated,
            include_deprecated_upstream=include_deprecated_upstream,
            as_of_event=as_of_event,
        ).items()
    }


def add_as_of_event_argument(parser: argparse.ArgumentParser) -> None:
    """`--as-of-event TOKEN` on a CLI that resolves definition groups."""
    parser.add_argument(
        "--as-of-event",
        metavar="TOKEN",
        help=(
            "Group the definitions under an earlier decision set: the"
            " `decisions.decision_set` an earlier output recorded (sha256:...). Only the"
            " output-equivalence verdicts are as of it; runs, gates, tickets and deprecation"
            " are read as they are now"
        ),
    )
