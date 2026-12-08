"""Host-filter profile CLI, shared between `qiita-admin` and `qiita`.

`repoint` drives the system_admin PATCH `/host-filter-profile/{idx}`, and
`mask-successor` the POST `/mask-definition/{idx}/successor` that follows a repoint;
both live under `qiita-admin host-filter-profile`. `list` and `history` read the GETs
and live under `qiita host-filter-profile`; `cli/admin/__init__.py` lists the two
admin verbs among the HTTP commands kept in `qiita-admin` for discoverability.
Everything goes through the routes, so their checks and the change record apply
exactly as for any API caller.
"""

import argparse
import json
import sys

from qiita_common.api_paths import (
    PATH_HOST_FILTER_PROFILE_BY_IDX,
    PATH_HOST_FILTER_PROFILE_CHANGE,
    PATH_HOST_FILTER_PROFILE_PREFIX,
    PATH_HOST_FILTER_PROFILE_ROOT,
    PATH_MASK_DEFINITION_PREFIX,
    PATH_MASK_DEFINITION_SUCCESSOR,
)
from qiita_common.models import Platform

from . import _common

KEEP = object()
"""Leave the profile's second stage as it is: the body omits `minimap2_reference_idx`."""


def _path(sub_path: str, profile_idx: int | None = None) -> str:
    """The post-API_PREFIX path (`_common.call` prepends API_PREFIX)."""
    if profile_idx is not None:
        sub_path = sub_path.format(host_filter_profile_idx=profile_idx)
    return f"{PATH_HOST_FILTER_PROFILE_PREFIX}{sub_path}"


def _list_via_route(base_url: str, token: str, platform: str | None) -> list:
    params = {"platform": platform} if platform is not None else None
    return _common.call("GET", base_url, token, _path(PATH_HOST_FILTER_PROFILE_ROOT), params=params)


def _history_via_route(base_url: str, token: str, profile_idx: int) -> list:
    return _common.call("GET", base_url, token, _path(PATH_HOST_FILTER_PROFILE_CHANGE, profile_idx))


def _repoint_via_route(
    base_url: str,
    token: str,
    *,
    profile_idx: int,
    rype_reference_idx: int,
    minimap2_reference_idx=KEEP,
    reason: str,
) -> dict:
    body = {"rype_reference_idx": rype_reference_idx, "reason": reason}
    if minimap2_reference_idx is not KEEP:
        body["minimap2_reference_idx"] = minimap2_reference_idx
    return _common.call(
        "PATCH", base_url, token, _path(PATH_HOST_FILTER_PROFILE_BY_IDX, profile_idx), json=body
    )


def _mask_successor_via_route(base_url: str, token: str, *, mask_idx: int, body: dict) -> dict:
    return _common.call(
        "POST",
        base_url,
        token,
        f"{PATH_MASK_DEFINITION_PREFIX}{PATH_MASK_DEFINITION_SUCCESSOR}".format(mask_idx=mask_idx),
        json=body,
    )


def _mask_successor_body(args: argparse.Namespace, parser: argparse.ArgumentParser) -> dict:
    """The profile, or both host references: the second stage is never left implied."""
    minimap2_named = args.no_minimap2 or args.minimap2_reference_idx is not None
    if args.profile_idx is not None:
        if minimap2_named:
            parser.error("--profile-idx takes the profile's builds; drop the minimap2 option")
        return {"host_filter_profile_idx": args.profile_idx}
    if not minimap2_named:
        parser.error("with --rype-reference-idx, name --minimap2-reference-idx or --no-minimap2")
    return {
        "host_rype_reference_idx": args.rype_reference_idx,
        "host_minimap2_reference_idx": None if args.no_minimap2 else args.minimap2_reference_idx,
    }


def _minimap2_arg(args: argparse.Namespace):
    """KEEP, None (`--no-minimap2`), or the idx that `--minimap2-reference-idx` names."""
    if args.no_minimap2:
        return None
    if args.minimap2_reference_idx is None:
        return KEEP
    return args.minimap2_reference_idx


def _handle_repoint(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    def _render(body: dict | list) -> None:
        print(json.dumps(body, indent=2))
        if isinstance(body, dict) and body.get("change") is None:
            print(
                f"profile {args.profile_idx} already points there; nothing changed.",
                file=sys.stderr,
            )

    return _common.run_http_subcommand(
        lambda t: _repoint_via_route(
            args.base_url,
            t,
            profile_idx=args.profile_idx,
            rype_reference_idx=args.rype_reference_idx,
            minimap2_reference_idx=_minimap2_arg(args),
            reason=args.reason,
        ),
        render=_render,
    )


def _handle_mask_successor(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    body = _mask_successor_body(args, parser)
    return _common.run_http_subcommand(
        lambda t: _mask_successor_via_route(args.base_url, t, mask_idx=args.mask_idx, body=body)
    )


def _handle_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(lambda t: _list_via_route(args.base_url, t, args.platform))


def _handle_history(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(
        lambda t: _history_via_route(args.base_url, t, args.profile_idx)
    )


def add_admin_host_filter_profile_subparsers(sub) -> None:
    """Register `host-filter-profile repoint / mask-successor` under `qiita-admin`."""
    p_profile = sub.add_parser(
        "host-filter-profile",
        help="Point a host-filter profile at other reference builds, and give its masks"
        " successors on them",
    )
    p_profile_sub = p_profile.add_subparsers(dest="host_filter_profile_cmd", required=True)
    p_repoint = p_profile_sub.add_parser(
        "repoint",
        help=(
            "Point a profile at other host references via PATCH /host-filter-profile/{idx}"
            " (system_admin, mask_definition:lifecycle). Each reference must be active"
            " with its stage's index built. Later submissions mint new masks; masks"
            " already minted keep the builds that they name."
        ),
    )
    p_repoint.add_argument("--profile-idx", type=int, dest="profile_idx", required=True)
    p_repoint.add_argument(
        "--rype-reference-idx", type=int, dest="rype_reference_idx", required=True
    )
    minimap2 = p_repoint.add_mutually_exclusive_group()
    minimap2.add_argument(
        "--minimap2-reference-idx",
        type=int,
        dest="minimap2_reference_idx",
        default=None,
        help="The second stage's reference (default: keep the profile's).",
    )
    minimap2.add_argument(
        "--no-minimap2",
        action="store_true",
        dest="no_minimap2",
        help="Drop the second stage.",
    )
    p_repoint.add_argument("--reason", required=True, help="Why the profile moves.")
    p_repoint.set_defaults(handler=_handle_repoint)
    p_successor = p_profile_sub.add_parser(
        "mask-successor",
        help=(
            "Mint the mask that a submission would now mint for a mask's config on other"
            " host builds, via POST /mask-definition/{idx}/successor (system_admin,"
            " mask_definition:lifecycle): the same params with a repointed profile's"
            " current builds (--profile-idx), or, for a mask minted with explicit host"
            " references, with the references named here. Each build must be active with"
            " its stage's index built."
        ),
    )
    p_successor.add_argument(
        "--mask-idx",
        type=int,
        dest="mask_idx",
        required=True,
        help="The mask on the builds being replaced.",
    )
    builds = p_successor.add_mutually_exclusive_group(required=True)
    builds.add_argument(
        "--profile-idx",
        type=int,
        dest="profile_idx",
        default=None,
        help="A profile repointed away from the mask's builds: the successor takes its"
        " current builds. The profile must be the only one that ever named them.",
    )
    builds.add_argument(
        "--rype-reference-idx",
        type=int,
        dest="rype_reference_idx",
        default=None,
        help="For a mask minted with explicit host references: the successor's rype"
        " reference. Name the second stage too.",
    )
    minimap2 = p_successor.add_mutually_exclusive_group()
    minimap2.add_argument(
        "--minimap2-reference-idx",
        type=int,
        dest="minimap2_reference_idx",
        default=None,
        help="With --rype-reference-idx: the successor's second-stage reference.",
    )
    minimap2.add_argument(
        "--no-minimap2",
        action="store_true",
        dest="no_minimap2",
        help="With --rype-reference-idx: no second stage.",
    )
    p_successor.set_defaults(handler=_handle_mask_successor)


def add_user_host_filter_profile_subparsers(sub) -> None:
    """Register `host-filter-profile list / history` under `qiita`."""
    p_profile = sub.add_parser("host-filter-profile", help="Inspect host-filter profiles")
    p_profile_sub = p_profile.add_subparsers(dest="host_filter_profile_cmd", required=True)
    p_list = p_profile_sub.add_parser(
        "list", help="List host-filter profiles via GET /host-filter-profile."
    )
    p_list.add_argument("--platform", choices=[p.value for p in Platform], default=None)
    p_list.set_defaults(handler=_handle_list)
    p_history = p_profile_sub.add_parser(
        "history",
        help="A profile's repoints, oldest first, via GET /host-filter-profile/{idx}/change.",
    )
    p_history.add_argument("--profile-idx", type=int, dest="profile_idx", required=True)
    p_history.set_defaults(handler=_handle_history)
