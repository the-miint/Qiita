"""Reference-derivation CLI under `qiita reference`.

`derivation` reads GET /reference/{idx}/derivation (`reference:read`): the
reference a derived host reference came from and the flags it excluded.
"""

import argparse
import json
import sys

from qiita_common.api_paths import PATH_REFERENCE_DERIVATION, PATH_REFERENCE_PREFIX

from . import _common


def _derivation_via_route(base_url: str, token: str, reference_idx: int) -> dict:
    path = f"{PATH_REFERENCE_PREFIX}{PATH_REFERENCE_DERIVATION.format(reference_idx=reference_idx)}"
    return _common.call("GET", base_url, token, path)


def _handle_derivation(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    def _render(body: dict | list) -> None:
        print(json.dumps(body, indent=2))
        if isinstance(body, dict):
            print(
                f"reference {body.get('reference_idx')} derived from"
                f" {body.get('source_reference_idx')}, excluding"
                f" {len(body.get('excluded', []))} contig(s).",
                file=sys.stderr,
            )

    return _common.run_http_subcommand(
        lambda t: _derivation_via_route(args.base_url, t, args.reference_idx), render=_render
    )


def add_user_reference_derivation_subparsers(reference_sub) -> None:
    """Register `derivation` under `qiita reference`."""
    p = reference_sub.add_parser(
        "derivation",
        help=(
            "Show where a derived host reference came from and the contigs it excluded"
            " via GET /reference/{idx}/derivation."
        ),
    )
    p.add_argument("--reference-idx", type=int, dest="reference_idx", required=True)
    p.set_defaults(handler=_handle_derivation)
