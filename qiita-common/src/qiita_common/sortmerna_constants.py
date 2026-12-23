"""SortMeRNA index names shared across components.

A `sortmerna` index (`INDEX_TYPE_SORTMERNA`) is a sealed folder (`node_cache.seal`)
holding the index miint's `save_sortmerna_index` builds of a 16S `sequence_reference`.
The `build-sortmerna-index` workflow writes and registers it, and the control plane
binds it to a step that loads it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    import duckdb

# The folder's index directory, as `save_sortmerna_index` writes it: it holds the
# reference FASTA too, so a load names only the directory.
SORTMERNA_INDEX_SUBDIR = "idx"
# SortMeRNA's default seed window length, passed to both the build and the alignment.
SORTMERNA_SEED_WIN_LEN = 18

# Bound by the runner before the step loop of a workflow whose step loads the index.
# All three are strings, as `params:` values are: the folder's path relative to
# PATH_DERIVED, the sha256 of its SHA256SUMS file, and the reference's name and version,
# which the step's messages name the reference by.
SORTMERNA_INDEX_PATH_BINDING = "sortmerna_index_path"
SORTMERNA_INDEX_SUMS_SHA256_BINDING = "sortmerna_index_sums_sha256"
SORTMERNA_REFERENCE_LABEL_BINDING = "sortmerna_reference_label"
# The `build_sortmerna_index` step's output, the meta JSON `register-index` reads.
SORTMERNA_INDEX_META_BINDING = "sortmerna_index_meta"

# The keys of a folder's manifest.json, which its row's params repeat beside the
# SHA256SUMS hash (`SHA256SUMS_SHA256_PARAM`) and the build ticket
# (`INDEX_BUILD_TICKET_PARAM`).
SORTMERNA_SEED_WIN_LEN_PARAM = "seed_win_len"
SORTMERNA_VERSION_PARAM = "sortmerna_version"


def sortmerna_build_mismatch(built: Mapping, wanted: Mapping) -> str | None:
    """None when `built` (what an index records of its build) records the SortMeRNA
    version and seed length of `wanted`; otherwise what differs, as a clause a refusal
    completes ("the SortMeRNA index of … was <clause>")."""
    keys = (SORTMERNA_VERSION_PARAM, SORTMERNA_SEED_WIN_LEN_PARAM)
    if all(built.get(key) == wanted[key] for key in keys):
        return None
    return (
        f"built by SortMeRNA {built.get(SORTMERNA_VERSION_PARAM)} at seed length"
        f" {built.get(SORTMERNA_SEED_WIN_LEN_PARAM)}; the loaded miint runs SortMeRNA"
        f" {wanted[SORTMERNA_VERSION_PARAM]} at seed length"
        f" {wanted[SORTMERNA_SEED_WIN_LEN_PARAM]}"
    )


_SORTMERNA_VERSION_SQL = "SELECT version FROM miint_versions() WHERE library = 'sortmerna'"


def linked_sortmerna_version(conn: duckdb.DuckDBPyConnection) -> str:
    """The SortMeRNA linked into the miint loaded on `conn`. Raises unless
    `miint_versions()` reports exactly one."""
    rows = conn.execute(_SORTMERNA_VERSION_SQL).fetchall()
    if len(rows) != 1:
        raise RuntimeError(
            f"the loaded miint reports {len(rows)} sortmerna row(s) in miint_versions(), expected 1"
        )
    return rows[0][0]
