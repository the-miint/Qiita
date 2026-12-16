"""`qiita-admin reference list`: references with their reference_idx.

The `qiita` CLI names a reference by name and version and prints no reference_idx
(`cli/_reference_handle.py`). The operator's commands and a ticket's context still take
the idx, and this is where an operator reads it: `GET /reference`, printed as the route
answers it.
"""

import argparse

from qiita_common.api_paths import PATH_REFERENCE_PREFIX
from qiita_common.models import ReferenceStatus

from .. import _common


def _handle_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    params = _common.filter_params(
        is_host="true" if args.host else None,
        status=ReferenceStatus.ACTIVE.value if args.active else None,
        name=args.name,
        version=args.version,
    )
    return _common.run_http_subcommand(
        lambda token: _common.call(
            "GET", args.base_url, token, PATH_REFERENCE_PREFIX, params=params or None
        )
    )


def add_reference_list_parser(reference_sub) -> None:
    """Register `list` under `qiita-admin reference`."""
    p = reference_sub.add_parser(
        "list",
        help="List references with their reference_idx via GET /reference.",
    )
    p.add_argument("--host", action="store_true", help="Only host references.")
    p.add_argument("--active", action="store_true", help="Only active references.")
    p.add_argument("--name", help="Only references of this name.")
    p.add_argument("--version", help="Only references of this version.")
    p.set_defaults(handler=_handle_list)
