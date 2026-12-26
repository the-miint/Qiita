"""How the CLIs show and accept Qiita's terms of use: `GET /terms` (no token), the
acceptance (`POST /terms/acceptance`), the offer after a login, and the notice file
an export writes beside its output.

`accept_current_terms` is the one fetch → print → accept sequence, and
`fetch_data_user_notice` the one read of the notice every export writes.
"""

import contextlib
import json
import os
import sys
import tempfile
from pathlib import Path

import httpx
from qiita_common.api_paths import PATH_TERMS_ACCEPTANCE, PATH_TERMS_PREFIX, PATH_TERMS_ROOT
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND, TERMS_SHOW_COMMAND
from qiita_common.models import TermsAcceptanceRequest, TermsAcceptanceResponse, TermsResponse

from . import _common

ACCEPT_PROMPT = "Accept the terms of use and confirm the statement above? [y/N] "

# The data-user notice's file name in the output directory of an export that writes a
# directory of files (`qiita assembly export`, `qiita mask export`), and its suffix
# beside the table of an export that writes one table: after the table's stem for
# `qiita feature-table build|select`, after its whole name for
# `qiita mask syndna-read-count`.
NOTICE_FILENAME = "notice.txt"
NOTICE_SUFFIX = "." + NOTICE_FILENAME


def fetch_terms(base_url: str) -> TermsResponse:
    """GET /terms: the terms' link, version, body, ABS statement and data-user notice.
    Anonymous, so no token is sent. Raises httpx.HTTPStatusError on a non-2xx, and
    ValidationError on a body that is not JSON or not a `TermsResponse`."""
    resp = httpx.get(
        _common._api_url(base_url, f"{PATH_TERMS_PREFIX}{PATH_TERMS_ROOT}"),
        timeout=_common.CLI_HTTP_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return TermsResponse.model_validate_json(resp.content)


def accept_terms(base_url: str, token: str, version: str) -> TermsAcceptanceResponse:
    """POST /terms/acceptance for `version`, the version the user was shown."""
    body = TermsAcceptanceRequest(version=version).model_dump()
    answer = _common.call(
        "POST", base_url, token, f"{PATH_TERMS_PREFIX}{PATH_TERMS_ACCEPTANCE}", json=body
    )
    return TermsAcceptanceResponse.model_validate(answer)


def print_terms(terms: TermsResponse) -> None:
    """Print, to stderr, what a user accepts: the terms' link and version, the command
    that prints their full text, and the access-and-benefit-sharing statement that
    accepting them confirms."""
    print(
        f"Qiita's terms of use (version {terms.version}): {terms.terms_url}\n"
        f"`{TERMS_SHOW_COMMAND}` prints their full text.\n"
        "Accepting them also confirms this statement:\n"
        f"  {terms.abs_statement}",
        file=sys.stderr,
    )


def ask_to_accept() -> bool:
    """Ask on an interactive stdin whether to accept the terms just printed. The
    prompt goes to stderr, so a redirected stdout holds only the command's output.
    On a stdin that is absent or not a terminal it asks nothing, prints the command
    to run and answers False, so a scripted login never waits on input."""
    if sys.stdin is None or not sys.stdin.isatty():
        print(
            f"Qiita refuses your requests until you accept; run `{TERMS_ACCEPT_COMMAND}`.",
            file=sys.stderr,
        )
        return False
    print(ACCEPT_PROMPT, end="", file=sys.stderr, flush=True)
    if sys.stdin.readline().strip().lower() in ("y", "yes"):
        return True
    print(
        f"Not accepted. Qiita refuses your requests until you run `{TERMS_ACCEPT_COMMAND}`.",
        file=sys.stderr,
    )
    return False


def accept_current_terms(base_url: str, token: str, *, after_login: Path | None = None) -> int:
    """Fetch the current terms, print them, and record that the caller accepted the
    version shown; returns the exit status. Each failed call prints one stderr line
    (`_common.report_call_errors`).

    `qiita terms accept` (`after_login` None): running it is the acceptance, so it
    asks nothing, prints the acceptance on stdout, and a failed read of the terms
    exits 1. After a login (`after_login` is the token file just written): it asks
    first (`ask_to_accept`), declining exits 0, and a failed read of the terms warns
    that the token is saved and exits 0, as a failed whoami does there. A refused
    acceptance exits 1 either way.
    """
    terms = _common.report_call_errors(lambda: fetch_terms(base_url))
    if terms is _common.CALL_FAILED:
        if after_login is None:
            return 1
        print(
            f"warning: token saved to {after_login} but the terms of use could not be"
            f" read; run `{TERMS_ACCEPT_COMMAND}` later",
            file=sys.stderr,
        )
        return 0
    print_terms(terms)
    if after_login is not None and not ask_to_accept():
        return 0
    accepted = _common.report_call_errors(lambda: accept_terms(base_url, token, terms.version))
    if accepted is _common.CALL_FAILED:
        return 1
    print(f"Accepted the terms of use, version {accepted.version}.", file=sys.stderr)
    if after_login is None:
        print(json.dumps(accepted.model_dump(mode="json"), indent=2))
    return 0


def data_user_notice_text(terms: TermsResponse) -> str:
    """The notice file written beside an export's output: the notice for data users
    as the terms carry it, then the terms it comes from and the command that prints
    their full text."""
    return (
        f"{terms.data_user_notice}\n\n"
        f"From Qiita's terms of use, version {terms.version}: {terms.terms_url}\n"
        f"`{TERMS_SHOW_COMMAND}` prints their full text.\n"
    )


def fetch_data_user_notice(base_url: str) -> str:
    """`GET /terms`, answered as the notice file's text (`data_user_notice_text`).
    Raises as `fetch_terms` does."""
    return data_user_notice_text(fetch_terms(base_url))


def replace_notice_file(output_dir: Path, text: str) -> Path:
    """Write `text` to `output_dir / NOTICE_FILENAME`, replacing the file there, and
    return its path. The text goes to a uniquely named partial in `output_dir` first
    (`tempfile.mkstemp`), which `os.replace` then renames over the notice, so two
    exports writing into one directory at once do not share a partial, and a reader
    finds the old notice or a complete new one. A failure removes the partial and
    raises OSError, leaving any earlier notice in place."""
    final = output_dir / NOTICE_FILENAME
    fd, partial = tempfile.mkstemp(dir=output_dir, prefix=f".{NOTICE_FILENAME}.", suffix=".partial")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(partial, final)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(partial)
        raise
    return final


def full_terms_text(terms: TermsResponse) -> str:
    """What `qiita terms show` prints: the terms' link and version, their full body,
    then the access-and-benefit-sharing statement and the notice for data users."""
    return (
        f"Qiita's terms of use (version {terms.version}): {terms.terms_url}\n\n"
        f"{terms.terms}\n\n"
        "Accepting them also confirms this statement:\n"
        f"{terms.abs_statement}\n\n"
        "Notice for data users:\n"
        f"{terms.data_user_notice}\n"
    )
