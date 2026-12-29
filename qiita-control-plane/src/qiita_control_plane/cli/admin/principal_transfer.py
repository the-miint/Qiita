"""qiita-admin CLI — `principal transfer-ownership` (HTTP, audited)."""

import argparse
import sys

from qiita_common.api_paths import (
    PATH_ADMIN_PREFIX,
    PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP,
    PATH_STUDY_LOOKUP,
    PATH_STUDY_PREFIX,
)
from qiita_common.models import ALL_STUDIES, StudyLookupRequest, StudySelection

from .. import _common


def _parse_studies(values: list[str], parser: argparse.ArgumentParser) -> list[str] | None:
    """The study handles --studies names, or None for `all`."""
    if values == [ALL_STUDIES]:
        return None
    if ALL_STUDIES in values:
        parser.error(f"--studies: give `{ALL_STUDIES}` or a list of studies, not both")
    if any(not v.strip() for v in values):
        parser.error("--studies: must not be blank")
    return values


def _resolve_studies(base_url: str, token: str, export_ids: list[str]) -> list[int]:
    """The study_idx of each `QS<n>`; RuntimeError naming every one that is no study's."""
    request = StudyLookupRequest(
        key=_common.EXPORT_ENTITY_ID, values=export_ids, return_key=_common.IDX_KEY
    )
    lookup = _common.lookup_natural_keys(
        base_url, token, f"{PATH_STUDY_PREFIX}{PATH_STUDY_LOOKUP}", request
    )
    unknown = [v for v in request.values if v not in lookup.resolved]
    if unknown:
        raise RuntimeError(f"no study has the export id {', '.join(unknown)}; nothing was moved")
    return [lookup.resolved[v] for v in request.values]


def _principal_transfer_ownership(
    base_url: str,
    token: str,
    *,
    from_email: str,
    to_email: str,
    export_ids: list[str] | None,
    reason: str,
) -> dict:
    """Resolve both users and the studies, then transfer. `export_ids` None is all."""
    source = _common.lookup_principal_by_email(base_url, token, from_email)
    target = _common.lookup_principal_by_email(base_url, token, to_email)
    study_idxs: StudySelection = (
        ALL_STUDIES if export_ids is None else _resolve_studies(base_url, token, export_ids)
    )
    path = PATH_ADMIN_PRINCIPAL_TRANSFER_OWNERSHIP.format(principal_idx=source.principal_idx)
    moved = _common.call(
        "POST",
        base_url,
        token,
        f"{PATH_ADMIN_PREFIX}{path}",
        json={
            "to_principal_idx": target.principal_idx,
            "study_idxs": study_idxs,
            "reason": reason,
        },
        # A user's biosamples can take longer than the default to move, and a client
        # that gave up would report a failure for a transfer that then commits.
        timeout=_common.BULK_READ_HTTP_TIMEOUT_SECONDS,
    )
    return {"from": from_email, "to": to_email, **moved}


def _handle_principal_transfer_ownership(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    export_ids = _parse_studies(args.studies, parser)
    try:
        return _common.run_http_subcommand(
            lambda t: _principal_transfer_ownership(
                args.base_url,
                t,
                from_email=args.from_email,
                to_email=args.to_email,
                export_ids=export_ids,
                reason=args.reason,
            )
        )
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
