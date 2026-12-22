"""Native job: build the SortMeRNA index of a 16S `sequence_reference`.

The reference's sequence chunks stream from the data plane
(`open_reference_chunk_stream`) and are written, one record per feature, to a FASTA in
the workspace, from which miint's `save_sortmerna_index` builds the index into the
folder's `SORTMERNA_INDEX_SUBDIR`. The folder (`derived_store.sortmerna_index_relpath`)
is sealed (`node_cache.seal`) with what `_sortmerna_index.build_fields` records, written
beside its final path and renamed onto it once whole, and made read-only.

An index is built on the platform that loads it (duckdb-miint's docs/alignment_reference.md,
`save_sortmerna_index`, says why): this job runs on the compute nodes, as the denoise
step does.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.chunking import reassemble_chunks_expr
from qiita_common.models import (
    INDEX_BUILD_TICKET_PARAM,
    INDEX_TYPE_SORTMERNA,
    SHA256SUMS_SHA256_PARAM,
)
from qiita_common.parquet import validate_parquet_path
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_META_BINDING,
    SORTMERNA_INDEX_SUBDIR,
    SORTMERNA_SEED_WIN_LEN,
)

from ..config import get_settings
from ..data_plane_client import open_reference_chunk_stream
from ..derived_store import relative_path_under, sortmerna_index_relpath
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import default_threads, make_read_only, seal
from ..publish import published
from ._sortmerna_index import build_fields, recorded_build

YAML_STEP_NAME = "build_sortmerna_index"

# DuckDB only stages the reference and writes its FASTA; SortMeRNA's build shares the
# process (the step's resources in workflows/build-sortmerna-index say what it takes).
_DUCKDB_FALLBACK_MEMORY_GB = 2
_SORTMERNA_RESERVE_GB = 1


class Inputs(BaseModel):
    """`reference_idx` and `work_ticket_idx` are framework-injected scope scalars."""

    reference_idx: int
    work_ticket_idx: int


def _run_sortmerna_build(conn: duckdb.DuckDBPyConnection, fasta: Path, index_dir: Path) -> None:
    """Seam around the miint call that writes the index of `fasta` into `index_dir`,
    isolated so unit tests can stub it."""
    rows = conn.execute(
        f"SELECT success FROM save_sortmerna_index('{validate_parquet_path(fasta)}',"
        f" '{validate_parquet_path(index_dir)}', seed_win_len := {SORTMERNA_SEED_WIN_LEN})"
    ).fetchall()
    if rows != [(True,)]:
        raise RuntimeError(f"save_sortmerna_index returned {rows}")


def _sealed_earlier(folder: Path, fields: dict, threads: int) -> str:
    """The SHA256SUMS hash of the folder an earlier attempt of this ticket sealed, which
    register-index may already have recorded, so it is kept rather than rebuilt. Sealing
    it again hashes every file, and raises if one changed."""
    built = recorded_build(folder, fields)
    if built is not None:
        raise ValueError(
            f"an earlier attempt of this ticket built its SortMeRNA index with {built};"
            f" this attempt's miint has {fields}. Submit a new build-sortmerna-index ticket."
        )
    sums_sha256, _ = seal(folder, fields, threads=threads)
    return sums_sha256


async def _build(
    conn: duckdb.DuckDBPyConnection,
    *,
    reference_idx: int,
    fasta: Path,
    out_dir: Path,
    fields: dict,
    threads: int,
) -> str:
    """Build and seal the folder at `out_dir`; return its SHA256SUMS hash."""
    # One record per feature, its chunks reassembled, in feature order, so a build of
    # one reference writes the same FASTA bytes.
    async with open_reference_chunk_stream(
        conn, reference_idx=reference_idx, feature_idx=None
    ) as rel:
        ((n,),) = conn.execute(
            f"COPY (SELECT feature_idx AS read_id, {reassemble_chunks_expr()} AS sequence1"
            f" FROM {rel} GROUP BY feature_idx ORDER BY read_id)"
            f" TO '{validate_parquet_path(fasta)}' (FORMAT FASTA)"
        ).fetchall()
    if n == 0:
        raise ValueError("the reference has no sequence chunks to index")
    with published(out_dir) as (partial,):
        partial.mkdir()
        _run_sortmerna_build(conn, fasta, partial / SORTMERNA_INDEX_SUBDIR)
        sums_sha256, _ = seal(partial, fields, threads=threads)
        make_read_only(partial)
    return sums_sha256


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    workspace = workspace.resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    relpath = sortmerna_index_relpath(inputs.reference_idx, inputs.work_ticket_idx)
    out_dir = relative_path_under(get_settings().path_derived, relpath)
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    threads = default_threads()

    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(
            conn,
            duckdb_tmp,
            memory_gb=resolve_duckdb_memory_gb(
                _DUCKDB_FALLBACK_MEMORY_GB, threads=threads, reserve_gb=_SORTMERNA_RESERVE_GB
            ),
            threads=threads,
        )
        fields = build_fields(conn)
        if out_dir.exists():
            sums_sha256 = _sealed_earlier(out_dir, fields, threads)
        else:
            sums_sha256 = await _build(
                conn,
                reference_idx=inputs.reference_idx,
                fasta=workspace / "reference.fasta",
                out_dir=out_dir,
                fields=fields,
                threads=threads,
            )

    meta = {
        "index_type": INDEX_TYPE_SORTMERNA,
        "fs_path": relpath,
        "params": {
            **fields,
            SHA256SUMS_SHA256_PARAM: sums_sha256,
            INDEX_BUILD_TICKET_PARAM: inputs.work_ticket_idx,
        },
    }
    meta_path = workspace / "sortmerna_index_meta.json"
    meta_path.write_text(json.dumps(meta))
    return {SORTMERNA_INDEX_META_BINDING: meta_path}
