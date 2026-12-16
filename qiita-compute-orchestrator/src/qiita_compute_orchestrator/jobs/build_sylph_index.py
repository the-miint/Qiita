"""Native job: build a sylph two-stage `.syl2db` database for a reference, one genome
per `genome_idx`, with miint's `sylph_index_create`: the format its `two_stage`
parameter recommends for a large reference of typical-size microbial genomes
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).

The reference's genome map (`(feature_idx, genome_idx)` pairs) streams from the data
plane (`open_reference_genome_map_stream`) and is checked against the pair count and
checksum Postgres holds (`qiita_common.genome_map`). The exclusion set is staged by the
control plane before the step runs, which says which moment it is taken at; the map is
streamed at each attempt, so a redrive builds from the map as it is then (it changes
only when the reference's genome links are repaired) and the set its first dispatch
took. The
reference's sequence chunks stream whole from the data plane
(`open_reference_chunk_stream`).

The database is built from the 64 KB chunk rows as the lake stores them, not from
reassembled contigs. `sylph_index_create` joins the rows that share a contig name in
`order_by` order, and reads one genome's rows at a time
(https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create), so
`read_id = feature_idx` with `order_by := 'chunk_index'` rebuilds each contig. The one
difference from a whole-contig build is which contig names the genome
(`first_contig_name`): every contig's first piece has `chunk_index` 0, so all of a
genome's contigs tie for the lowest value and miint's tie rule for `order_by` picks one
(same link). Nothing reads that name: a genome is identified by `genome_name`, its
`genome_idx`.

Each thread of the build reads one genome's rows at a time (same link), so the source
is read once per genome: it is a set of Parquet files in the workspace clustered by
`genome_idx` (`_SOURCE_ROW_GROUP_ROWS` has what clustering measured), and a stream, read
once, cannot be the source (duckdb-miint#581 asks for a source read once, grouped by
genome). It is written in two passes (`_write_source`), because one
`ORDER BY genome_idx` over a whole reference's chunks ran out of memory (see
`_MAX_SOURCE_BUCKETS`).

A feature in the map with no streamed chunk refuses the build, since its genome would be
built without it. A streamed feature outside the map (no genome, or excluded) is left
out. When the control plane staged a genome set (a genome-subset derived reference's),
the map keeps only the pairs of those genomes.

The database is written beside `sylph_index_path`, outside the workspace, and renamed
onto it once it is whole, so a killed build leaves no file at that path.
`register-index` records it from the meta JSON this returns, whose params carry the
build's `work_ticket_idx` (`SYLPH_BUILD_TICKET_PARAM`).
"""

from __future__ import annotations

import json
import resource
import shutil
from pathlib import Path

import duckdb
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pydantic import BaseModel
from qiita_common import genome_map
from qiita_common.models import INDEX_TYPE_SYLPH
from qiita_common.parquet import (
    PARQUET_COMPRESSION_INTERMEDIATE,
    PARQUET_OPTS_INTERMEDIATE,
    RowGroupBuffer,
    validate_parquet_path,
)
from qiita_common.sylph_constants import (
    SYLPH_BUILD_TICKET_PARAM,
    SYLPH_PARAM_C,
    SYLPH_PARAM_K,
    SYLPH_PROFILE_C,
    SYLPH_PROFILE_K,
)

from ..config import get_settings
from ..data_plane_client import open_reference_chunk_stream, open_reference_genome_map_stream
from ..derived_store import sylph_index_path
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
    stream_on_probe_side,
)
from ..publish import published
from ._inputs import require_inputs
from ._sql_anomaly import anomaly

YAML_STEP_NAME = "build_sylph_index"

# Not measured. DuckDB sorts each bucket of the reference's chunks and serves sylph's
# per-genome reads; `_SYLPH_RESERVE_GB` is held back from DuckDB for the sketches sylph
# holds until its write (miint's memory note:
# https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create) and, during
# the split before the build, for the split's buffers (`_SPLIT_BUFFER_BYTES`).
_DUCKDB_MEMORY_GB = 16
_DUCKDB_THREADS = 16
_SYLPH_RESERVE_GB = 16

# Passed explicitly, at sylph's defaults, so the `params` recorded on the
# reference_index row are the ones the database was built with
# (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create). `K` and
# `C` are also what `sylph-profile` needs a database built at (`SYLPH_PROFILE_K`).
K = SYLPH_PROFILE_K
C = SYLPH_PROFILE_C
SCREEN_C = 3000
MIN_SPARSE_KMERS = 50

_STREAMED_MAP = "sylph_streamed_genome_map"
_MAP_TABLE = "sylph_genome_map"
_SOURCE_VIEW = "sylph_source"
SOURCE_DIR = "sylph_source"
# The subdirectories of `SOURCE_DIR`: each bucket's file as the split writes it, and as
# the build reads it.
SPLIT_SUBDIR = "split"
SORTED_SUBDIR = "sorted"

# The source is split into at most this many buckets of consecutive `genome_idx` (equal
# genome counts), and each bucket is sorted on its own. One `ORDER BY genome_idx` over
# all of web-of-life 3-rc4's chunks ran out of memory in SLURM allocations of 64 GB and
# 128 GB (DuckDB's `failed to pin block`, with 35.3 GiB and 94.9 GiB in use; 2026-12-14).
# The local measurements below are of a 3000-genome reference of 6.73 Gbp (106,552
# chunks) at `memory_limit` 2 GB and 10 threads. That sort ran out of memory the same
# way. `_write_source` at this module's settings (`_SPLIT_BATCH_ROWS`,
# `_SPLIT_BUFFER_BYTES`), its chunks read from a Parquet view and from a registered Arrow
# stream of 2048-row batches, finished at:
#
#   buckets  source   time  peak RSS  pyarrow peak
#   1024     view     38 s   8.8 GB    5.35 GB
#   1024     stream   44 s  12.4 GB    8.69 GB
#   256      view     34 s  10.0 GB    6.01 GB
#   256      stream   41 s  15.8 GB    9.56 GB
#
# The whole reference is under `_SPLIT_BUFFER_BYTES`, so most of it was buffered at once;
# a larger reference holds at most that much.
_MAX_SOURCE_BUCKETS = 1024
# Open files beyond the buckets' split files, for what else the process holds while they
# are open: DuckDB's spill files, the data plane's stream, logs. Not measured.
_OPEN_FILE_HEADROOM = 256
# Rows per record batch read from the join, each up to `qiita_common.chunking.CHUNK_SIZE`
# bytes. With a 256 MB split buffer and the stream, the split and sorts peaked at 9.3 GB
# RSS with 256-row batches and 12.2 GB with 1024-row ones.
_SPLIT_BATCH_ROWS = 256
# Arrow data buffered across all buckets before their row groups are written, shared
# equally (`RowGroupBuffer` says why it buffers): half of the reserve held back from
# DuckDB, which the split runs inside. DuckDB's GB, which the reserve is counted in, is
# decimal (`qiita_common.parquet`).
_SPLIT_BUFFER_BYTES = _SYLPH_RESERVE_GB * 1000**3 // 2
# Rows per row group of the sorted files. The build from 32 or 1024 zstd files with
# 256-row groups took 74 and 73 s at 3.47 and 3.91 GB peak RSS, and from one file with
# 16,384-row groups 160 s at 7.26 GB (10 threads, `memory_limit` 8 GB), with the same
# profiles. From this module's 256 snappy files it took 31 s at 1.72 GB.
_SOURCE_ROW_GROUP_ROWS = 256


class Inputs(BaseModel):
    """Typed input contract for build_sylph_index.

    `sylph_excluded_feature_path` is `(feature_idx BIGINT)`, the resolved exclusion set
    across every reference. `sylph_genome_path` is `(genome_idx BIGINT)`, the genomes the
    database holds, with no rows when it holds every genome of the map
    (`qiita_control_plane.runner._reference.SYLPH_GENOME_BINDING`). `reference_idx` and
    `work_ticket_idx` are framework-injected scope scalars."""

    reference_idx: int
    work_ticket_idx: int
    sylph_excluded_feature_path: Path
    sylph_genome_path: Path


def _raise_open_file_limit(needed: int) -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= needed:
        return
    if hard != resource.RLIM_INFINITY and hard < needed:
        raise RuntimeError(
            f"splitting the sylph source needs {needed} open files; the hard limit is {hard}"
        )
    resource.setrlimit(resource.RLIMIT_NOFILE, (needed, hard))


def _bucket_file(directory: Path, bucket: int) -> Path:
    return directory / f"{bucket:05d}.parquet"


def _write_source(
    conn: duckdb.DuckDBPyConnection, chunks: str, source_dir: Path, n_genomes: int
) -> None:
    """Write `chunks` joined to the genome map into Parquet files under
    `source_dir / SORTED_SUBDIR`, one per bucket of consecutive `genome_idx`, each sorted
    by `genome_idx`.

    Pass 1 reads the join one record batch at a time and appends each bucket's rows to
    that bucket's file. Pass 2 sorts each bucket's file and deletes it; a bucket of one
    genome, as every bucket is when there are no more genomes than buckets, is moved
    as it is. A join with no rows writes one empty file, so the build's check names the
    features with no chunks. The files are `PARQUET_OPTS_INTERMEDIATE` (snappy): the
    build reads each one once per genome it holds.

    Pass 1 is not DuckDB's `COPY … (PARTITION_BY (bucket))`: on the local reference at
    `memory_limit` 2 GB, read from Parquet, with `partitioned_write_flush_threshold`
    lowered from its default 524,288 rows (about 32 GB of chunks per open partition) to
    256, it ran out of memory at 10 threads and 32 buckets and at 4 threads and 256
    buckets."""
    buckets = min(n_genomes, _MAX_SOURCE_BUCKETS)
    _raise_open_file_limit(buckets + _OPEN_FILE_HEADROOM)
    split_dir = source_dir / SPLIT_SUBDIR
    sorted_dir = source_dir / SORTED_SUBDIR
    split_dir.mkdir(parents=True)
    sorted_dir.mkdir()

    writers: dict[int, tuple[Path, pq.ParquetWriter, RowGroupBuffer]] = {}
    # The reader is closed inside the chunk stream's block, however the split ends: one
    # left open makes the stream's unregister fail (`qiita_common.duckdb_relation`).
    with (
        stream_on_probe_side(conn),
        conn.sql(
            "WITH bucketed AS (SELECT feature_idx, genome_idx,"
            f" (dense_rank() OVER (ORDER BY genome_idx) - 1) * {buckets} // {n_genomes}"
            f" AS bucket FROM {_MAP_TABLE})"
            " SELECT b.bucket, b.genome_idx, c.feature_idx AS read_id, c.chunk_index,"
            " c.chunk_data AS sequence1"
            f" FROM {chunks} c JOIN bucketed b ON c.feature_idx = b.feature_idx"
        ).to_arrow_reader(_SPLIT_BATCH_ROWS) as reader,
    ):
        columns = [name for name in reader.schema.names if name != "bucket"]
        schema = reader.schema.remove(reader.schema.get_field_index("bucket"))
        threshold = _SPLIT_BUFFER_BYTES // buckets
        try:
            for batch in reader:
                order = pc.sort_indices(batch.column("bucket"))
                runs = pc.run_end_encode(batch.column("bucket").take(order))
                rows = batch.select(columns)
                start = 0
                for bucket, end in zip(
                    runs.values.to_pylist(), runs.run_ends.to_pylist(), strict=True
                ):
                    if bucket not in writers:
                        split = _bucket_file(split_dir, bucket)
                        writer = pq.ParquetWriter(
                            split, schema, compression=PARQUET_COMPRESSION_INTERMEDIATE
                        )
                        writers[bucket] = (
                            split,
                            writer,
                            RowGroupBuffer(writer, threshold=threshold),
                        )
                    # `take` copies, so a buffered bucket does not hold the whole batch.
                    writers[bucket][2].add(rows.take(order.slice(start, end - start)))
                    start = end
            for _, _, buffer in writers.values():
                buffer.flush()
        finally:
            for _, writer, _ in writers.values():
                writer.close()
        if not writers:
            pq.write_table(
                schema.empty_table(),
                _bucket_file(sorted_dir, 0),
                compression=PARQUET_COMPRESSION_INTERMEDIATE,
            )

    for bucket in sorted(writers):
        split = writers[bucket][0]
        if buckets == n_genomes:
            split.rename(_bucket_file(sorted_dir, bucket))
            continue
        conn.execute(
            f"COPY (SELECT * FROM read_parquet('{validate_parquet_path(split)}')"
            " ORDER BY genome_idx)"
            f" TO '{validate_parquet_path(_bucket_file(sorted_dir, bucket))}'"
            f" ({PARQUET_OPTS_INTERMEDIATE}, ROW_GROUP_SIZE {_SOURCE_ROW_GROUP_ROWS})"
        )
        split.unlink()


def _run_sylph_index_create(conn: duckdb.DuckDBPyConnection, source: str, output_path: str) -> None:
    """Seam around miint's `sylph_index_create`, so unit tests can stub the build."""
    conn.execute(
        "SELECT * FROM sylph_index_create(?, ?, genome_id := 'genome_idx',"
        f" order_by := 'chunk_index', k := {K}, c := {C}, two_stage := true,"
        f" screen_c := {SCREEN_C}, min_sparse_kmers := {MIN_SPARSE_KMERS})",
        [source, output_path],
    ).fetchall()


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)
    workspace.mkdir(parents=True, exist_ok=True)
    out_path = sylph_index_path(
        get_settings().path_derived, inputs.reference_idx, inputs.work_ticket_idx
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # `two_stage := true` sets the format whatever the suffix of the partial it is
    # written to (https://the-miint.github.io/duckdb-miint/profiling/#sylph_index_create).
    source_dir = workspace / SOURCE_DIR
    source_sql = validate_parquet_path(source_dir / SORTED_SUBDIR / "*.parquet")
    excluded_sql = validate_parquet_path(inputs.sylph_excluded_feature_path)
    genome_sql = validate_parquet_path(inputs.sylph_genome_path)

    try:
        with (
            published(out_path) as (partial_path,),
            duckdb_tmp_dir(workspace) as duckdb_tmp,
            open_miint_conn() as conn,
        ):
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, reserve_gb=_SYLPH_RESERVE_GB
                ),
                threads=_DUCKDB_THREADS,
            )
            # One row per pair: a feature in two genomes is two rows, and is sketched
            # into both.
            async with open_reference_genome_map_stream(
                conn, reference_idx=inputs.reference_idx
            ) as (rel, minted):
                conn.execute(
                    f"CREATE TEMP TABLE {_STREAMED_MAP} AS SELECT feature_idx, genome_idx"
                    f" FROM {rel}"
                )
            [(rows, checksum)] = conn.execute(
                genome_map.fingerprint_sql(
                    _STREAMED_MAP, feature="feature_idx", genome="genome_idx"
                )
            ).fetchall()
            differs = genome_map.mismatch(minted, rows, checksum)
            if differs is not None:
                raise ValueError(
                    f"reference {inputs.reference_idx}'s genome map in the lake {differs};"
                    " the feature_genome mirror is out of step with Postgres"
                    " (`qiita-admin reference feature-genome-sync --execute`)"
                )
            [(subset,)] = conn.execute(
                f"SELECT EXISTS (FROM read_parquet('{genome_sql}'))"
            ).fetchall()
            conn.execute(
                f"CREATE TEMP TABLE {_MAP_TABLE} AS SELECT m.feature_idx, m.genome_idx"
                f" FROM {_STREAMED_MAP} m"
                f" ANTI JOIN read_parquet('{excluded_sql}') x ON m.feature_idx = x.feature_idx"
                + (
                    f" SEMI JOIN read_parquet('{genome_sql}') g ON m.genome_idx = g.genome_idx"
                    if subset
                    else ""
                )
            )
            [(n_genomes,)] = conn.execute(
                f"SELECT count(DISTINCT genome_idx) FROM {_MAP_TABLE}"
            ).fetchall()
            if not n_genomes:
                raise ValueError(
                    f"reference {inputs.reference_idx}: no (feature, genome) pair is left"
                    " after the exclusion set, so there is no genome to build"
                )

            async with open_reference_chunk_stream(
                conn, reference_idx=inputs.reference_idx, feature_idx=None
            ) as rel:
                _write_source(conn, rel, source_dir, n_genomes)
            n, first = anomaly(
                conn,
                f"SELECT feature_idx FROM {_MAP_TABLE}"
                f" ANTI JOIN read_parquet('{source_sql}') s ON feature_idx = s.read_id"
                " ORDER BY 1",
            )
            if n:
                raise ValueError(
                    f"reference {inputs.reference_idx}: {n} feature(s) of the genome map"
                    f" streamed no sequence chunks (e.g. {first}); their genomes would be"
                    " built without them"
                )

            conn.execute(
                f"CREATE TEMP VIEW {_SOURCE_VIEW} AS SELECT * FROM read_parquet('{source_sql}')"
            )
            _run_sylph_index_create(conn, _SOURCE_VIEW, str(partial_path))
    except BaseException:
        # The job's own error is the one raised; a failed cleanup would replace it.
        shutil.rmtree(source_dir, ignore_errors=True)
        raise
    # A whole-reference copy; nothing reads it after the build.
    shutil.rmtree(source_dir)

    meta = {
        "index_type": INDEX_TYPE_SYLPH,
        "fs_path": str(out_path),
        "params": {
            SYLPH_PARAM_K: K,
            SYLPH_PARAM_C: C,
            SYLPH_BUILD_TICKET_PARAM: inputs.work_ticket_idx,
            "two_stage": True,
            "screen_c": SCREEN_C,
            "min_sparse_kmers": MIN_SPARSE_KMERS,
        },
    }
    meta_path = workspace / "sylph_index_meta.json"
    meta_path.write_text(json.dumps(meta))
    return {"sylph_index_meta": meta_path}
