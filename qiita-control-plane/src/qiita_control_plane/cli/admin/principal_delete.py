"""qiita-admin CLI — `principal delete` (HTTP, audited)."""

import argparse

from qiita_common.api_paths import PATH_ADMIN_PREFIX, PATH_ADMIN_PRINCIPAL_DELETE

from .. import _common


def _principal_delete(base_url: str, token: str, email: str, reason: str) -> dict:
    """Resolve `email` to its principal, then delete that user's account."""
    found = _common.lookup_principal_by_email(base_url, token, email)
    resp = _common._request(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}"
        f"{PATH_ADMIN_PRINCIPAL_DELETE.format(principal_idx=found.principal_idx)}",
        json={"reason": reason},
    )
    return {"email": email, **resp.json()}


def _handle_principal_delete(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(
        lambda t: _principal_delete(args.base_url, t, args.email, args.reason)
    )
