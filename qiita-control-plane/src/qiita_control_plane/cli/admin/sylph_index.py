"""`qiita-admin sylph-index remove`: delete a sylph database that is no longer current.

Goes through `DELETE /reference/{reference_idx}/sylph-database/{reference_index_idx}`
(`reference:delete`, system_admin), which deletes the row and has the orchestrator
delete the file, and refuses the reference's current database and one an unfinished
ticket reads (`repositories.sylph_index.delete_sylph_database`). A new database is
built with the `build-sylph-index` workflow.
"""

import argparse

from qiita_common.api_paths import PATH_REFERENCE_PREFIX, PATH_REFERENCE_SYLPH_DATABASE_BY_IDX

from .. import _common


def _handle_remove(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    path = PATH_REFERENCE_PREFIX + PATH_REFERENCE_SYLPH_DATABASE_BY_IDX.format(
        reference_idx=args.reference_idx, reference_index_idx=args.reference_index_idx
    )
    return _common.run_http_subcommand(
        lambda token: _common.call("DELETE", args.base_url, token, path)
    )


def add_sylph_index_subparsers(sub) -> None:
    p = sub.add_parser("sylph-index", help="sylph profiling databases")
    p_sub = p.add_subparsers(dest="sylph_index_cmd", required=True)
    p_remove = p_sub.add_parser(
        "remove",
        help=(
            "Delete a sylph database and its file (system_admin, reference:delete)."
            " Refused for the reference's current database and while an unfinished"
            " ticket reads it."
        ),
    )
    p_remove.add_argument("--reference-idx", type=int, required=True)
    p_remove.add_argument(
        "--reference-index-idx",
        type=int,
        required=True,
        help="the database's reference_index_idx (GET /api/v1/reference/{idx}/index)",
    )
    p_remove.set_defaults(handler=_handle_remove)
