"""How the CLIs show and accept Qiita's terms of use: `GET /terms` (no token), the
acceptance (`POST /terms/acceptance`), the offer after a login, and the notice file
an export writes beside its output.

`accept_current_terms` is the one fetch → print → accept sequence.
"""

import json
import sys
from pathlib import Path

import httpx
from qiita_common.api_paths import PATH_TERMS_ACCEPTANCE, PATH_TERMS_PREFIX, PATH_TERMS_ROOT
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND
from qiita_common.models import TermsAcceptanceRequest, TermsAcceptanceResponse, TermsResponse

from . import _common

ACCEPT_PROMPT = "Accept the terms of use and confirm the statement above? [y/N] "

# The user-CLI command that prints the terms' full text.
TERMS_SHOW_COMMAND = "qiita terms show"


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
    and the terms it comes from."""
    return (
        f"{terms.data_user_notice}\n\n"
        f"From Qiita's terms of use, version {terms.version}: {terms.terms_url}\n"
    )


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
