"""A `sortmerna` index folder (`qiita_common.sortmerna_constants`) as the jobs read it.

A private helper, not a native job: it exports neither `Inputs` nor `execute`.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from qiita_common.duckdb_miint import linked_library_version
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_SUBDIR,
    SORTMERNA_LIBRARY,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
    sortmerna_build_mismatch,
)

from ..node_cache import MANIFEST, materialize_for


def build_fields(conn: duckdb.DuckDBPyConnection) -> dict:
    """What a folder's manifest records of the build, for the SortMeRNA loaded on `conn`
    (`loadable_index` says why)."""
    return {
        SORTMERNA_SEED_WIN_LEN_PARAM: SORTMERNA_SEED_WIN_LEN,
        SORTMERNA_VERSION_PARAM: linked_library_version(conn, SORTMERNA_LIBRARY),
    }


def build_mismatch(folder: Path, wanted: dict) -> str | None:
    """`sortmerna_build_mismatch` of what the manifest of `folder` records against
    `wanted`."""
    return sortmerna_build_mismatch(json.loads((folder / MANIFEST).read_text()), wanted)


def loadable_index(
    conn: duckdb.DuckDBPyConnection, *, index_path: str, index_sums_sha256: str, reference: str
) -> Path:
    """The index directory of the sealed folder `index_path` (relative to PATH_DERIVED,
    named by `index_sums_sha256`), read through the node cache. `reference` names the
    folder's reference in a refusal, which a user may read.

    Raises ValueError unless the folder records the SortMeRNA loaded on `conn` and
    SORTMERNA_SEED_WIN_LEN. The index format is SortMeRNA's own, so an index another
    SortMeRNA built may not load, or may not find the same reads; a miint update that
    changes SortMeRNA's version means building the index again."""
    folder = materialize_for(
        index_path, index_sums_sha256, what=f"the SortMeRNA index of reference {reference}"
    )
    mismatch = build_mismatch(folder, build_fields(conn))
    if mismatch is not None:
        raise ValueError(
            f"the SortMeRNA index of reference {reference} was {mismatch}. Ask a"
            " system_admin to run build-sortmerna-index on it again."
        )
    return folder / SORTMERNA_INDEX_SUBDIR
