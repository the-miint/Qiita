"""qiita user CLI — study subcommands: create, list, get and delete."""

import argparse
import sys
from http import HTTPStatus

import httpx
from qiita_common.api_paths import (
    PATH_STUDY_BY_HANDLE,
    PATH_STUDY_BY_IDX,
    PATH_STUDY_PREFIX,
    PATH_STUDY_PUBLIC,
)
from qiita_common.models import StudyCreate, Tier

from .. import _common
from ._helpers import _build_body


def _post_study(base_url: str, token: str, body: dict, *, owner_email: str | None) -> dict:
    """POST /api/v1/study with the (already-pruned) body. Owner defaults to
    the caller server-side. `owner_email` names a different owner, resolved
    to its principal_idx through the admin lookup route first, so that
    route's guard decides before the create route's on-behalf rule does."""
    if owner_email is not None:
        found = _common.lookup_principal_by_email(base_url, token, owner_email)
        body = {**body, "owner_idx": found.principal_idx}
    return _common.call("POST", base_url, token, PATH_STUDY_PREFIX, json=body)


def _handle_study_create(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Mint a study, owned by the caller unless --owner-email names someone
    else. --extra-metadata is parsed from JSON before Pydantic validation
    so a malformed paste surfaces as a clean argparse exit 2."""
    args.extra_metadata = _common.parse_json_arg(
        args.extra_metadata, parser, flag="--extra-metadata"
    )
    body = _build_body(StudyCreate, args, parser)
    return _common.run_http_subcommand(
        lambda t: _post_study(args.base_url, t, body, owner_email=args.owner_email)
    )


def _list_studies(base_url: str, token: str, args: argparse.Namespace) -> dict:
    """GET /study, following `next_after_study_idx` across pages with --all.
    One page otherwise, cursor included so a caller can ask for the next.

    Defaults to the caller's own and shared studies (min_tier=viewer): on a
    deploy with many public studies, those otherwise bury the handful a
    person actually works on. --min-tier public lists everything readable."""
    min_tier = args.min_tier if args.min_tier is not None else Tier.VIEWER.value
    params: dict = {"limit": args.limit, "min_tier": min_tier}
    if args.query:
        params["q"] = args.query
    if args.after_study_idx is not None:
        params["after_study_idx"] = args.after_study_idx
    studies: list = []
    while True:
        page = _common.call("GET", base_url, token, PATH_STUDY_PREFIX, params=params)
        studies.extend(page["studies"])
        cursor = page["next_after_study_idx"]
        if not args.all_pages or cursor is None:
            return {"studies": studies, "next_after_study_idx": cursor}
        params["after_study_idx"] = cursor


def _list_public_studies(base_url: str, args: argparse.Namespace) -> dict:
    """GET /study/public with no token, following `next_after` across pages with
    --all. One page otherwise, cursor included so a caller can ask for the next."""
    params: dict = {"limit": args.limit}
    if args.after_study_export_id is not None:
        params["after"] = args.after_study_export_id
    studies: list = []
    path = f"{PATH_STUDY_PREFIX}{PATH_STUDY_PUBLIC}"
    while True:
        page = _common.call("GET", base_url, None, path, params=params)
        studies.extend(page["studies"])
        cursor = page["next_after"]
        if not args.all_pages or cursor is None:
            return {"studies": studies, "next_after": cursor}
        params["after"] = cursor


# The flags that only the signed-in list (GET /study) takes, by their dest.
_SIGNED_IN_LIST_FLAGS = {
    "query": "--query",
    "min_tier": "--min-tier",
    "after_study_idx": "--after-study-idx",
}


def _handle_study_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.public:
        given = [flag for dest, flag in _SIGNED_IN_LIST_FLAGS.items() if getattr(args, dest)]
        if given:
            parser.error(f"--public lists every public study; it does not take {', '.join(given)}")
        return _common.print_call_result(
            lambda: _common.rewrite_output(_list_public_studies(args.base_url, args), None)
        )
    if args.after_study_export_id is not None:
        parser.error("--after-study-export-id is the cursor of --public")
    return _common.run_http_subcommand(lambda t: _list_studies(args.base_url, t, args))


def _handle_study_get(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """`study get`. By --study-export-id: GET /study/handle/{handle}, with the token
    when one is set and anonymously otherwise, so a public study's public view needs
    no login (`_read_study_by_handle`). By --study-idx: GET /study/{study_idx}, which
    needs the token."""
    if args.study_export_id is None:
        path = PATH_STUDY_PREFIX + PATH_STUDY_BY_IDX.format(study_idx=args.study_idx)
        return _common.run_http_subcommand(
            lambda token: _common.call("GET", args.base_url, token, path)
        )
    try:
        handle = _common.study_handle_or_classic_id_arg(args.study_export_id.strip())
    except argparse.ArgumentTypeError as exc:
        parser.error(f"{_common.STUDY_EXPORT_ID_FLAG}: {exc}")
    return _read_study_by_handle(args.base_url, handle)


def _read_study_by_handle(base_url: str, handle: str) -> int:
    """GET /study/handle/{handle}, with the token when one is set. When the control
    plane refuses the token itself (401: revoked or expired), read once more without
    it, as the public read needs none, and say so on stderr: signed out, a study only
    signed-in callers can read answers as not found. Any other refusal (403 included)
    is reported as it is."""
    path = PATH_STUDY_PREFIX + PATH_STUDY_BY_HANDLE.format(handle=handle)
    try:
        token = _common.read_optional_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    def _read() -> dict | list:
        nonlocal token
        try:
            body = _common.call("GET", base_url, token, path)
        except httpx.HTTPStatusError as exc:
            if token is None or exc.response.status_code != HTTPStatus.UNAUTHORIZED:
                raise
            print(
                f"warning: the control plane refused your token ({exc.response.status_code});"
                f" reading {handle} signed out, where a study only signed-in callers can"
                " read answers as not found. Run `qiita login` to sign in again.",
                file=sys.stderr,
            )
            token = None
            body = _common.call("GET", base_url, None, path)
        return _common.rewrite_output(body, token)

    return _common.print_call_result(_read)


def _handle_study_delete(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """DELETE /study/{study_idx} — whole-study purge. system_admin only. Passes
    ``force=true`` as a query param when --force is set; the response echoes what
    was removed."""
    params = {"force": "true"} if args.force else None

    def _run(token: str) -> dict:
        _common.resolve_study_idx(args, parser, args.base_url, token)
        path = PATH_STUDY_PREFIX + PATH_STUDY_BY_IDX.format(study_idx=args.study_idx)
        return _common.call("DELETE", args.base_url, token, path, params=params)

    return _common.run_http_subcommand(_run)
