"""Native job: place every contig of every subject of an assembly run on its own, with
krepp, on the build the ticket is fixed to (`_placement`).

Reads the run's membership export (`export-assembly-membership`: feature_idx, kind,
bin_id, genome_idx) and the run's contigs from the lake. The two must name the same
contigs: the Postgres copy keeps rows the lake has replaced
(`repositories.assembly.ASSEMBLY_MEMBERSHIP_ROWS_SQL` in the control plane), so a
mismatch, or a contig the export puts in two subjects, fails the step. The subjects
are `_assembly_subjects`'. All subject contigs go to one `place_krepp` call.

Outputs:

- `placements`: `placements.parquet`, every candidate edge of every placed contig,
  `feature_idx` then `place_krepp`'s columns.
- `contig_status`: `contig_status.parquet`, one row per subject contig:
  `feature_idx`, `genome_idx`, `kind`, `bp`, `placed`, `n_candidates`.
- `jest_inputs`: a directory with the build's `labelled.nwk` and `null.txt`, and
  `settings.json` (the JEST alphas, `qiita_common.placement_constants`), for the JEST
  container, which reads only files.
- `placement_info`: `placement_info.json`, what `placement_load` records in
  `placement_run` about this placement: the build, both krepp versions, the
  `place_krepp` settings, the sha256 of the null, and the membership fingerprint
  (`qiita_common.placement_constants.MEMBERSHIP_FINGERPRINT_SQL`) of the export,
  which the check above has matched to the lake's contigs.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from pydantic import BaseModel
from qiita_common.parquet import validate_parquet_path
from qiita_common.placement_constants import (
    JEST_POST_ALPHA,
    JEST_PRE_ALPHA,
    MEMBERSHIP_FINGERPRINT_SQL,
)

from ..krepp_build import JEST_LABELLED_TREE, JEST_NULL
from ..miint import (
    PARQUET_OPTS_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import default_threads, sha256_file
from ._assembly_subjects import subject_contig_predicate
from ._placement import (
    CANDIDATE_COLUMNS,
    open_build,
    place,
    place_krepp_settings,
    placer_krepp_version,
    stage_contigs,
)

YAML_STEP_NAME = "contig_place"

PLACEMENTS_FILE = "placements.parquet"
CONTIG_STATUS_FILE = "contig_status.parquet"
JEST_INPUTS_DIR = "jest_inputs"
JEST_SETTINGS_FILE = "settings.json"
PLACEMENT_INFO_FILE = "placement_info.json"

# DuckDB's memory_limit off SLURM; under SLURM `resolve_duckdb_memory_gb` sizes it to
# the allocation. The krepp index is memory-mapped by krepp, outside DuckDB's limit.
_DUCKDB_MEMORY_GB = 8


# place_krepp's `batch_bases` for one sample's contigs. Measured on w43_r0-25 (2,869
# contigs, 221.3 Mbp, 8 threads, cold cache, node-local index, 230G step): 1,689.6 s
# and 205 GiB step max with batch_bases 1,000,000, against 3,847.7 s with the
# defaults, where 1-3 of 8 threads were busy; the same placement in a 160G step
# stalled reading the index from disk. The workflow's resources for this step rest on
# these numbers.
BATCH_BASES = 1_000_000


class Inputs(BaseModel):
    """`prep_sample_idx` and `work_ticket_idx` are injected scope scalars; the build
    bindings come from the control plane's pre-loop resolver; `batch_size` and
    `batch_bases` are `place_krepp`'s (None: miint's default)."""

    prep_sample_idx: int
    work_ticket_idx: int
    assembly_processing_idx: int
    placement_build_idx: str
    placement_build_path: str
    placement_build_sums_sha256: str
    assembly_membership: Path
    batch_size: int | None = None
    batch_bases: int | None = BATCH_BASES


def _sql_path(path: Path) -> str:
    return f"'{validate_parquet_path(path)}'"


def check_membership(conn) -> None:
    """Refuse unless the export (`membership`) and the lake (`contig`) name the same
    contigs, each in one subject."""
    doubled = conn.execute(
        "SELECT feature_idx FROM membership GROUP BY feature_idx HAVING count(*) > 1"
        " ORDER BY feature_idx LIMIT 5"
    ).fetchall()
    if doubled:
        raise RuntimeError(
            "the membership export puts contigs in more than one subject, e.g."
            f" feature_idx {[r[0] for r in doubled]}"
        )
    only_export = conn.execute(
        "SELECT feature_idx FROM membership ANTI JOIN contig ON read_id = feature_idx"
        " ORDER BY feature_idx LIMIT 5"
    ).fetchall()
    only_lake = conn.execute(
        "SELECT read_id FROM contig ANTI JOIN membership ON read_id = feature_idx"
        " ORDER BY read_id LIMIT 5"
    ).fetchall()
    if only_export or only_lake:
        raise RuntimeError(
            "the membership export and the lake's contigs for this run differ:"
            f" in the export only, e.g. {[r[0] for r in only_export]};"
            f" in the lake only, e.g. {[r[0] for r in only_lake]}"
        )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    build = open_build(
        inputs.placement_build_idx,
        inputs.placement_build_path,
        inputs.placement_build_sums_sha256,
    )
    settings = place_krepp_settings(inputs.batch_size, inputs.batch_bases)
    threads = default_threads()
    with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
        apply_duckdb_settings(
            conn,
            duckdb_tmp,
            memory_gb=resolve_duckdb_memory_gb(_DUCKDB_MEMORY_GB, threads=threads),
            threads=threads,
        )
        placer = placer_krepp_version(conn)
        await stage_contigs(
            conn,
            prep_sample_idx=inputs.prep_sample_idx,
            processing_idx=inputs.assembly_processing_idx,
            table="contig",
        )
        conn.execute(
            "CREATE TEMP TABLE membership AS"
            " SELECT feature_idx, kind, bin_id, genome_idx FROM read_parquet(?)",
            [str(inputs.assembly_membership)],
        )
        check_membership(conn)
        (fingerprint,) = conn.execute(
            f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM membership"
        ).fetchone()
        conn.execute(
            "CREATE TEMP TABLE subject_contig AS"
            " SELECT m.feature_idx, m.genome_idx, m.kind, length(c.sequence1)::BIGINT AS bp"
            " FROM membership m JOIN contig c ON c.read_id = m.feature_idx"
            f" WHERE {subject_contig_predicate('m.kind', 'length(c.sequence1)')}"
        )
        conn.execute(
            "CREATE TEMP VIEW query AS SELECT c.read_id, c.sequence1 FROM contig c"
            " SEMI JOIN subject_contig s ON c.read_id = s.feature_idx"
        )
        place(
            conn,
            query_table="query",
            index_dir=build.index_dir,
            settings=settings,
            out_table="placed",
        )
        conn.execute(
            f"COPY (SELECT read_id AS feature_idx, {', '.join(CANDIDATE_COLUMNS)} FROM placed"
            f" ORDER BY feature_idx, edge_num) TO {_sql_path(workspace / PLACEMENTS_FILE)}"
            f" ({PARQUET_OPTS_TRANSFER})"
        )
        conn.execute(
            "COPY (SELECT s.feature_idx, s.genome_idx, s.kind, s.bp,"
            " coalesce(p.n, 0) > 0 AS placed, coalesce(p.n, 0)::INTEGER AS n_candidates"
            " FROM subject_contig s"
            " LEFT JOIN (SELECT read_id, count(*) AS n FROM placed GROUP BY read_id) p"
            "   ON p.read_id = s.feature_idx"
            f" ORDER BY s.feature_idx) TO {_sql_path(workspace / CONTIG_STATUS_FILE)}"
            f" ({PARQUET_OPTS_TRANSFER})"
        )

    jest_dir = workspace / JEST_INPUTS_DIR
    jest_dir.mkdir()
    for rel in (JEST_LABELLED_TREE, JEST_NULL):
        shutil.copyfile(build.folder / rel, jest_dir / Path(rel).name)
    (jest_dir / JEST_SETTINGS_FILE).write_text(
        json.dumps({"pre_alpha": JEST_PRE_ALPHA, "post_alpha": JEST_POST_ALPHA})
    )
    info = {
        "reference_index_idx": build.reference_index_idx,
        "build_label": build.build_label,
        "build_krepp_version": build.build_krepp_version,
        "placer_krepp_version": placer,
        "place_krepp_settings": settings,
        "jest_null_sha256": sha256_file(build.folder / JEST_NULL),
        "membership_fingerprint": fingerprint,
    }
    (workspace / PLACEMENT_INFO_FILE).write_text(json.dumps(info, sort_keys=True))
    return {
        "placements": workspace / PLACEMENTS_FILE,
        "contig_status": workspace / CONTIG_STATUS_FILE,
        "jest_inputs": jest_dir,
        "placement_info": workspace / PLACEMENT_INFO_FILE,
    }
