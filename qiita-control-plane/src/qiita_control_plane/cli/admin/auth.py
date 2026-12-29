"""qiita-admin CLI — login / whoami / token revoke-all subcommands.

`login` stores the admin's token, `whoami` prints the principal it resolves to,
and `token revoke-all` revokes the API tokens of one principal through an admin
route: those of one origin (`--origin`, `revoke-tokens`) or every one (`--all`,
`revoke-all-tokens`).
"""

import argparse
import sys

import httpx
from qiita_common.api_paths import (
    PATH_ADMIN_PREFIX,
    PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS,
    PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS,
    URL_ADMIN_PRINCIPAL_REVOKE_TOKENS,
)
from qiita_common.auth_constants import MSG_PRINCIPAL_NOT_FOUND, TokenOrigin

from .. import _common

# ---------------------------------------------------------------------------
# HTTP subcommand helpers
# ---------------------------------------------------------------------------


def _token_revoke_all(base_url: str, token: str, principal_idx: int) -> dict:
    """Revoke every token of the principal, of every origin."""
    return _common.call(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}"
        f"{PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS.format(principal_idx=principal_idx)}",
    )


def _token_revoke_of_origin(
    base_url: str, token: str, principal_idx: int, origin: TokenOrigin
) -> dict:
    """Revoke the principal's tokens of `origin`.

    A server without the `revoke-tokens` route answers 404 with a body other than
    the route's own principal-not-found one; that case gets a stderr line naming
    the missing route before the 404 itself is reported.
    """
    try:
        return _common.call(
            "POST",
            base_url,
            token,
            f"{PATH_ADMIN_PREFIX}"
            f"{PATH_ADMIN_PRINCIPAL_REVOKE_TOKENS.format(principal_idx=principal_idx)}",
            params={"origin": origin},
        )
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404 and not _is_principal_not_found(exc.response):
            print(
                f"error: the server has no POST {URL_ADMIN_PRINCIPAL_REVOKE_TOKENS}, so it"
                " cannot revoke the tokens of one origin. Nothing was revoked. Upgrade"
                " the server, or pass --all to revoke every token of the principal.",
                file=sys.stderr,
            )
        raise


def _is_principal_not_found(resp: httpx.Response) -> bool:
    """Whether a 404 is the revoke route's own answer for an unknown principal."""
    try:
        body = resp.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get("detail") == MSG_PRINCIPAL_NOT_FOUND


def _handle_whoami(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(lambda t: _common.whoami(args.base_url, t))


def _handle_token_revoke_all(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.all:
        return _common.run_http_subcommand(
            lambda t: _token_revoke_all(args.base_url, t, args.principal_idx)
        )
    return _common.run_http_subcommand(
        lambda t: _token_revoke_of_origin(args.base_url, t, args.principal_idx, args.origin)
    )


def _handle_login(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.do_login(
        base_url=args.base_url,
        token_file=args.token_file,
        cli_command="qiita-admin login",
    )
