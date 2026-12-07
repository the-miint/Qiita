"""Names the control plane and the krepp jobs share."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb

# The workflow context key naming the build (`qiita.reference_index.reference_index_idx`).
REFERENCE_INDEX_IDX_BINDING = "reference_index_idx"

# The key in a krepp row's `params` holding the sha256 of the build's SHA256SUMS file.
SHA256SUMS_SHA256_PARAM = "sha256sums_sha256"

# krepp's own version string as a loaded miint reports it (`miint_versions()`,
# https://the-miint.github.io/duckdb-miint/phylogeny/): the placer version of a krepp
# placement (`qiita_common.placement_constants.PLACER_VERSION_BINDING`).
KREPP_VERSION_SQL = "SELECT version FROM miint_versions() WHERE library = 'krepp-version'"


def linked_krepp_version(conn: duckdb.DuckDBPyConnection) -> str:
    """The version of krepp linked into the miint extension that is loaded on `conn`
    (`KREPP_VERSION_SQL`).

    Reads the result to the end, so it leaves no part-read result on `conn`
    (`qiita_common.duckdb_relation`). Raises unless there is exactly one row."""
    rows = conn.execute(KREPP_VERSION_SQL).fetchall()
    if len(rows) != 1:
        raise RuntimeError(
            f"the loaded miint reports {len(rows)} krepp-version row(s) in miint_versions(),"
            " expected 1"
        )
    return rows[0][0]


# The workflow context key naming the reference whose active krepp build a placement
# uses (`qiita.reference.reference_idx`).
PLACEMENT_REFERENCE_IDX_BINDING = "placement_reference_idx"

# What the control plane binds before the step loop for a placement step: the build
# the ticket is fixed to (`qiita.work_ticket.reference_index_idx`), its folder relative
# to PATH_DERIVED, and the sha256 of its SHA256SUMS, as strings (`params:` values are).
PLACEMENT_BUILD_IDX_BINDING = "placement_build_idx"
PLACEMENT_BUILD_PATH_BINDING = "placement_build_path"
PLACEMENT_BUILD_SUMS_SHA256_BINDING = "placement_build_sums_sha256"
