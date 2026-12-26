"""qiita user CLI — login / whoami / profile / token subcommands.

`login` stores the user's token, `whoami` prints the principal it resolves to,
`profile set` PATCHes only the profile fields given on the command line, and
`token revoke-all --origin` revokes the user's own tokens of one origin.
"""

import argparse

from qiita_common.api_paths import (
    PATH_AUTH_PREFIX,
    PATH_AUTH_TOKEN_REVOKE_ALL,
    PATH_USER_ME,
    PATH_USER_PREFIX,
)
from qiita_common.auth_constants import TokenOrigin
from qiita_common.models import (
    UserUpdate,
)

from .. import _common
from ._helpers import _build_body

# ---------------------------------------------------------------------------
# HTTP helpers (call sites for individual endpoints)
# ---------------------------------------------------------------------------


def _patch_user_me(base_url: str, token: str, updates: dict) -> dict:
    """PATCH /api/v1/user/me with the (already-pruned) updates dict.

    Only the fields the caller actually set are sent; unset ones stay
    absent so the server's `exclude_unset` SET-clause builder never
    UPDATEs a field the user didn't ask about. With an empty dict, the
    route round-trips the current profile — handy as a side-effect
    "show" but argparse requires at least one --flag here so empty
    bodies don't slip through silently.
    """
    return _common.call("PATCH", base_url, token, f"{PATH_USER_PREFIX}{PATH_USER_ME}", json=updates)


def _revoke_own_tokens(base_url: str, token: str, origin: TokenOrigin) -> dict:
    """POST /auth/token/revoke-all?origin=: revoke the caller's tokens of `origin`."""
    return _common.call(
        "POST",
        base_url,
        token,
        f"{PATH_AUTH_PREFIX}{PATH_AUTH_TOKEN_REVOKE_ALL}",
        params={"origin": origin},
    )


# ---------------------------------------------------------------------------
# Subcommand handlers (registered via parser.set_defaults(handler=...))
# ---------------------------------------------------------------------------


def _handle_login(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.do_login(
        base_url=args.base_url,
        token_file=args.token_file,
        cli_command="qiita login",
    )


def _handle_whoami(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(lambda t: _common.whoami(args.base_url, t))


def _handle_profile_set(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    updates = _build_body(UserUpdate, args, parser)
    if not updates:
        parser.error(
            "qiita profile set requires at least one of"
            " --affiliation / --address / --phone / --orcid /"
            " --receive-processing-emails / --no-receive-processing-emails /"
            " --language / --color-scheme / --density /"
            " --show-cli-commands / --no-show-cli-commands"
        )
    return _common.run_http_subcommand(lambda t: _patch_user_me(args.base_url, t, updates))


def _handle_token_revoke_all(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(lambda t: _revoke_own_tokens(args.base_url, t, args.origin))
