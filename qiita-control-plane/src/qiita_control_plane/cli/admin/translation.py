"""`qiita-admin translation list`: `GET /admin/translation`, per web-interface
language, the catalog messages with no translation, and against en-US the
placeholder mismatches, the translations that fail to format, and the conversion
changes, printed as the route answers them."""

import argparse

from qiita_common.api_paths import PATH_ADMIN_PREFIX, PATH_ADMIN_TRANSLATION

from .. import _common


def _handle_list(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    return _common.run_http_subcommand(
        lambda token: _common.call(
            "GET", args.base_url, token, f"{PATH_ADMIN_PREFIX}{PATH_ADMIN_TRANSLATION}"
        )
    )


def add_translation_parser(sub) -> None:
    """Register `qiita-admin translation list`."""
    p_translation = sub.add_parser("translation", help="Web interface translations")
    p_translation_sub = p_translation.add_subparsers(dest="translation_cmd", required=True)
    p = p_translation_sub.add_parser(
        "list",
        help=(
            "List, per language, the web interface's messages with no translation and,"
            " against en-US, placeholder mismatches, translations that fail to format,"
            " and conversion changes (GET /admin/translation; wet_lab_admin+, a token"
            " carrying admin:translation_read)"
        ),
    )
    p.set_defaults(handler=_handle_list)
