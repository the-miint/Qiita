"""Native job: place each MAG once more, as its kept contigs joined into one query,
on the same build as `contig_place` (`_placement`).

A MAG's contigs are dropped where JEST failed them (`jest_filter`'s `filter.parquet`;
a contig the index did not place is never dropped), unless the cap at the ticket's
`cap_fraction` applies (`qiita_common.placement_constants.cap_applied_sql`), in which
case none is. The
contigs kept are joined in `feature_idx` order with `NJOIN_GAP_BASES` N between two
of them, one query per MAG, and the queries go to one `place_krepp` call. The
contigs are streamed from the lake again, not read from another step's files.

Outputs:

- `njoin_placements`: `njoin_placements.parquet`, every candidate edge of every
  placed MAG, `genome_idx` then `place_krepp`'s columns.
- `njoin_status`: `njoin_status.parquet`, one row per MAG: `genome_idx`,
  `n_contigs` and `query_bp` (the contigs in its query, and their bases, N
  excluded), `cap_applied`, `placed`, `jest_consensus_edge` (NULL when JEST gave it
  none).
- `njoin_info`: `njoin_info.json`, `contig_place`'s `placement_info.json` with this step's
  `place_krepp` settings and krepp version added; the step refuses when its loaded
  krepp is not the one `contig_place` placed with.
"""

from __future__ import annotations

import json
from pathlib import Path

from pydantic import BaseModel, field_validator
from qiita_common.assembly_constants import KIND_MAG
from qiita_common.parquet import validate_parquet_path
from qiita_common.placement_constants import (
    JEST_CONSENSUS_FILE,
    JEST_FILTER_FILE,
    NJOIN_GAP_BASES,
    cap_applied_sql,
    require_cap_fraction,
)

from ..miint import (
    PARQUET_OPTS_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import default_threads
from ._placement import (
    CANDIDATE_COLUMNS,
    DUCKDB_CAP_GB,
    DUCKDB_MEMORY_GB,
    open_build,
    place,
    place_krepp_settings,
    placer_krepp_version,
    stage_contigs,
)

YAML_STEP_NAME = "njoin_place"

NJOIN_PLACEMENTS_FILE = "njoin_placements.parquet"
NJOIN_STATUS_FILE = "njoin_status.parquet"
NJOIN_INFO_FILE = "njoin_info.json"


# place_krepp's `batch_size` for the joined queries: one MAG per batch, so each thread
# takes a whole MAG. Not measured with batching; without it (the krepp before miint's
# batch options, 142 joined MAGs of one assembly run on w43_r0-25, 8 threads, cold cache,
# 230G step) the placement took 4,179.1 s at 189.56 GiB peak RSS. The workflow's
# resources for this step rest on that measurement.
BATCH_SIZE = 1


class Inputs(BaseModel):
    """As `contig_place.Inputs`, with `contig_place`'s `contig_status` and
    `placement_info` and `jest_filter`'s `jest_result` in place of the export."""

    prep_sample_idx: int
    work_ticket_idx: int
    assembly_processing_idx: int
    placement_build_idx: str
    placement_build_path: str
    placement_build_sums_sha256: str
    contig_status: Path
    jest_result: Path
    placement_info: Path
    cap_fraction: float

    @field_validator("cap_fraction")
    @classmethod
    def _cap_fraction_in_range(cls, value: float) -> float:
        return require_cap_fraction(value)

    batch_size: int | None = BATCH_SIZE
    batch_bases: int | None = None


def _sql_path(path: Path) -> str:
    return f"'{validate_parquet_path(path)}'"


# A MAG's bases in contigs JEST failed; 0, not NULL, when it failed none.
_FAILED_BASES = "coalesce(sum(bp) FILTER (jest_failed), 0)"


def select_kept(conn, cap_fraction: float) -> None:
    """`mag`: one row per MAG, with whether the cap at `cap_fraction` applies. `kept`:
    the MAG contigs in its joined query. Reads `status` (contig_place's) and
    `jest_filter`."""
    conn.execute(
        f"""
        CREATE TEMP TABLE mag_contig AS
        SELECT s.feature_idx, s.genome_idx, s.bp,
               s.placed AND NOT coalesce(f.jest_pass, false) AS jest_failed
        FROM status s LEFT JOIN jest_filter f USING (feature_idx)
        WHERE s.kind = '{KIND_MAG}'
        """
    )
    conn.execute(
        f"""
        CREATE TEMP TABLE mag AS
        SELECT genome_idx,
               {cap_applied_sql(_FAILED_BASES, "sum(bp)", cap_fraction)} AS cap_applied
        FROM mag_contig GROUP BY genome_idx
        """
    )
    conn.execute(
        """
        CREATE TEMP TABLE kept AS
        SELECT c.feature_idx, c.genome_idx, c.bp
        FROM mag_contig c JOIN mag m USING (genome_idx)
        WHERE m.cap_applied OR NOT c.jest_failed
        """
    )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    build = open_build(
        inputs.placement_build_idx,
        inputs.placement_build_path,
        inputs.placement_build_sums_sha256,
    )
    info = json.loads(inputs.placement_info.read_text())
    if info["reference_index_idx"] != build.reference_index_idx:
        raise RuntimeError(
            f"contig_place placed on build {info['reference_index_idx']}, this step was"
            f" given build {build.reference_index_idx}"
        )
    settings = place_krepp_settings(inputs.batch_size, inputs.batch_bases)
    threads = default_threads()
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(
            conn,
            duckdb_tmp,
            memory_gb=resolve_duckdb_memory_gb(
                DUCKDB_MEMORY_GB, threads=threads, cap_gb=DUCKDB_CAP_GB
            ),
            threads=threads,
        )
        placer = placer_krepp_version(conn)
        if placer != info["placer_krepp_version"]:
            raise RuntimeError(
                f"contig_place placed with krepp {info['placer_krepp_version']!r}; the miint"
                f" loaded here links {placer!r}, and one placement run uses one krepp"
            )
        await stage_contigs(
            conn,
            prep_sample_idx=inputs.prep_sample_idx,
            processing_idx=inputs.assembly_processing_idx,
            table="contig",
        )
        conn.execute(
            "CREATE TEMP TABLE status AS SELECT * FROM read_parquet(?)",
            [str(inputs.contig_status)],
        )
        conn.execute(
            "CREATE TEMP TABLE jest_filter AS SELECT * FROM read_parquet(?)",
            [str(inputs.jest_result / JEST_FILTER_FILE)],
        )
        conn.execute(
            "CREATE TEMP TABLE consensus AS SELECT * FROM read_parquet(?)",
            [str(inputs.jest_result / JEST_CONSENSUS_FILE)],
        )
        select_kept(conn, inputs.cap_fraction)
        conn.execute(
            f"""
            CREATE TEMP TABLE joined AS
            SELECT k.genome_idx AS read_id,
                   string_agg(c.sequence1, repeat('N', {NJOIN_GAP_BASES})
                              ORDER BY k.feature_idx) AS sequence1
            FROM kept k JOIN contig c ON c.read_id = k.feature_idx
            GROUP BY k.genome_idx
            """
        )
        place(
            conn,
            query_table="joined",
            index_dir=build.index_dir,
            settings=settings,
            out_table="placed",
        )
        conn.execute(
            f"COPY (SELECT read_id AS genome_idx, {', '.join(CANDIDATE_COLUMNS)} FROM placed"
            f") TO {_sql_path(workspace / NJOIN_PLACEMENTS_FILE)}"
            f" ({PARQUET_OPTS_TRANSFER})"
        )
        conn.execute(
            f"""
            COPY (
                WITH joined_size AS (
                    SELECT genome_idx, count(*) AS n_contigs, sum(bp) AS query_bp
                    FROM kept GROUP BY genome_idx)
                SELECT m.genome_idx, coalesce(j.n_contigs, 0) AS n_contigs,
                       coalesce(j.query_bp, 0) AS query_bp, m.cap_applied,
                       p.genome_idx IS NOT NULL AS placed,
                       c.jest_consensus_edge
                FROM mag m
                LEFT JOIN joined_size j USING (genome_idx)
                LEFT JOIN (SELECT DISTINCT read_id AS genome_idx FROM placed) p USING (genome_idx)
                LEFT JOIN consensus c USING (genome_idx))
            TO {_sql_path(workspace / NJOIN_STATUS_FILE)} ({PARQUET_OPTS_TRANSFER})
            """
        )

    info["njoin_place_krepp_settings"] = settings
    info["cap_fraction"] = inputs.cap_fraction
    (workspace / NJOIN_INFO_FILE).write_text(json.dumps(info, sort_keys=True))
    return {
        "njoin_placements": workspace / NJOIN_PLACEMENTS_FILE,
        "njoin_status": workspace / NJOIN_STATUS_FILE,
        "njoin_info": workspace / NJOIN_INFO_FILE,
    }
