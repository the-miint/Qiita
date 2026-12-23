"""qiita-admin CLI — login / whoami / token revoke-all subcommands.

`login` stores the admin's token, `whoami` prints the principal it resolves to,
and `token revoke-all` revokes the API tokens of one principal, every one or
those of one origin (`--origin`), through the admin route.
"""

import argparse

from qiita_common.api_paths import PATH_ADMIN_PREFIX, PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS
from qiita_common.auth_constants import TokenOrigin

from .. import _common

# ---------------------------------------------------------------------------
# HTTP subcommand helpers
# ---------------------------------------------------------------------------


def _token_revoke_all(
    base_url: str, token: str, principal_idx: int, origin: TokenOrigin | None
) -> dict:
    return _common.call(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}"
        f"{PATH_ADMIN_PRINCIPAL_REVOKE_ALL_TOKENS.format(principal_idx=principal_idx)}",
        params=_common.filter_params(origin=origin),
    )


def _handle_whoami(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(lambda t: _common.whoami(args.base_url, t))


def _handle_token_revoke_all(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(
        lambda t: _token_revoke_all(args.base_url, t, args.principal_idx, args.origin)
    )


def _handle_login(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.do_login(
        base_url=args.base_url,
        token_file=args.token_file,
        cli_command="qiita-admin login",
    )
