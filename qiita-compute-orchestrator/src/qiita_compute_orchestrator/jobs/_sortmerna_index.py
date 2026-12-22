"""A `sortmerna` index folder (`qiita_common.sortmerna_constants`) as the jobs read it.

A private helper, not a native job: it exports neither `Inputs` nor `execute`.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_SUBDIR,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
)

from ..node_cache import MANIFEST, materialize_for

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


def build_fields(conn: duckdb.DuckDBPyConnection) -> dict:
    """What a folder's manifest records of the build, for the SortMeRNA loaded on `conn`
    (`loadable_index` says why)."""
    return {
        SORTMERNA_SEED_WIN_LEN_PARAM: SORTMERNA_SEED_WIN_LEN,
        SORTMERNA_VERSION_PARAM: linked_sortmerna_version(conn),
    }


def recorded_build(folder: Path, wanted: dict) -> dict | None:
    """What the manifest of `folder` records of each key of `wanted`, or None when it
    records `wanted` exactly."""
    manifest = json.loads((folder / MANIFEST).read_text())
    built = {key: manifest.get(key) for key in wanted}
    return None if built == wanted else built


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
    wanted = build_fields(conn)
    built = recorded_build(folder, wanted)
    if built is not None:
        raise ValueError(
            f"the SortMeRNA index of reference {reference} was built by SortMeRNA"
            f" {built[SORTMERNA_VERSION_PARAM]} at seed length"
            f" {built[SORTMERNA_SEED_WIN_LEN_PARAM]}; this step runs SortMeRNA"
            f" {wanted[SORTMERNA_VERSION_PARAM]} at seed length"
            f" {wanted[SORTMERNA_SEED_WIN_LEN_PARAM]}. Build it again with the"
            " build-sortmerna-index workflow."
        )
    return folder / SORTMERNA_INDEX_SUBDIR
