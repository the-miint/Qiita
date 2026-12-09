"""Native job: place every contig of every subject of an assembly run on its own, with
krepp, on the build the ticket is fixed to (`_placement`), refusing unless the loaded
krepp is the placer version the placement was minted for, and the build's JEST nulls
were made by the JEST that placements run (JEST_VERSION).

Reads the run's membership export (`export-assembly-membership`: feature_idx, kind,
bin_id, genome_idx) and the run's contigs from the lake. A contig in one and not
the other, or one the export puts in two subjects, fails the step (the export's
docstring, `actions.library.export_assembly_membership` in the control plane, says
why the two can differ). All subject contigs (`_assembly_subjects`)
go to one `place_krepp` call.

Outputs:

- `placements`: `placements.parquet`, every candidate edge of every placed contig,
  `feature_idx` then `place_krepp`'s columns.
- `contig_status`: `contig_status.parquet`, one row per subject contig:
  `feature_idx`, `genome_idx`, `kind`, `bp`, `placed`, `n_candidates`.
- `jest_inputs`: a directory with the build's JEST files (`krepp_build.JEST_FILES`:
  `labelled.nwk` and the two nulls), hard links to the build's master copy, and
  `settings.json` (the JEST alphas the placement was minted for, and the nulls' trial
  count from the build's manifest), for the JEST image.
- `placement_info`: `placement_info.json`, what the later steps check and
  `placement_load` records in `placement_run` about this placement: the build, the
  minted settings the runner bound to this step (`_placement.CONTIG_PLACE_SETTINGS`), the
  `place_krepp` batching arguments, and the membership fingerprint
  (`qiita_common.placement_constants.MEMBERSHIP_FINGERPRINT_SQL`) of the export, which
  the export action has checked equals the lake membership's.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
from pathlib import Path

from pydantic import BaseModel
from qiita_common.parquet import validate_parquet_path
from qiita_common.placement_constants import (
    JEST_SETTINGS_FILE,
    JEST_VERSION,
    MEMBERSHIP_FINGERPRINT_SQL,
)

from ..krepp_build import JEST_FILES, MANIFEST_JEST_NULL_TRIALS_KEY, MANIFEST_JEST_VERSION_KEY
from ..miint import (
    PARQUET_OPTS_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ..node_cache import MANIFEST, default_threads
from ._assembly_subjects import subject_contig_predicate
from ._placement import (
    CANDIDATE_COLUMNS,
    CONTIG_PLACE_SETTINGS,
    DUCKDB_CAP_GB,
    DUCKDB_MEMORY_GB,
    open_build,
    place,
    place_krepp_batch_settings,
    require_placer_version,
    stage_contigs,
)

YAML_STEP_NAME = "contig_place"

PLACEMENTS_FILE = "placements.parquet"
CONTIG_STATUS_FILE = "contig_status.parquet"
JEST_INPUTS_DIR = "jest_inputs"
PLACEMENT_INFO_FILE = "placement_info.json"


# place_krepp's `batch_bases` for one assembly run's contigs. Measured on w43_r0-25 (2,869
# contigs, 221.3 Mbp, 8 threads, cold cache, node-local index, 230G step): 1,689.6 s
# and 205 GiB step max with batch_bases 1,000,000, against 3,847.7 s with the
# defaults, where 1-3 of 8 threads were busy; the same placement in a 160G step
# stalled reading the index from disk. The workflow's resources for this step rest on
# these numbers.
BATCH_BASES = 1_000_000


class Inputs(BaseModel):
    """`prep_sample_idx` and `work_ticket_idx` are injected scope scalars; the build
    bindings, `placer_version` and the JEST settings come from the control plane's
    pre-loop resolver and mint; `batch_size` and `batch_bases` are `place_krepp`'s
    (None: miint's default)."""

    prep_sample_idx: int
    work_ticket_idx: int
    assembly_processing_idx: int
    placer_version: str
    jest_version: str
    jest_pre_alpha: float
    jest_post_alpha: float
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
    # Checked before placing: the jest_filter step runs JEST_VERSION on the build's
    # nulls, and a null another JEST made, or a build whose manifest records no JEST
    # version, would fail it, or be read under another JEST's rules, after the placement
    # ran.
    manifest = json.loads((build.folder / MANIFEST).read_text())
    made_by = manifest.get(MANIFEST_JEST_VERSION_KEY)
    if made_by != JEST_VERSION:
        made = (
            f"its {MANIFEST} records no JEST version ({MANIFEST_JEST_VERSION_KEY!r})"
            if made_by is None
            else f"its JEST nulls were made by JEST {made_by}"
        )
        raise RuntimeError(
            f"build {build.reference_index_idx}: {made}, and placements run JEST"
            f" {JEST_VERSION}; register a new build from it (from_build_label;"
            " docs/runbooks/krepp-index.md) and activate it"
        )
    batch_settings = place_krepp_batch_settings(inputs.batch_size, inputs.batch_bases)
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
        require_placer_version(conn, inputs.placer_version)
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
            " SELECT feature_idx, genome_idx, kind, bp FROM ("
            "   SELECT m.feature_idx, m.genome_idx, m.kind, length(c.sequence1) AS bp"
            "   FROM membership m JOIN contig c ON c.read_id = m.feature_idx)"
            f" WHERE {subject_contig_predicate('kind', 'bp')}"
        )
        conn.execute(
            "CREATE TEMP VIEW query AS SELECT c.read_id, c.sequence1 FROM contig c"
            " SEMI JOIN subject_contig s ON c.read_id = s.feature_idx"
        )
        place(
            conn,
            query_table="query",
            index_dir=build.index_dir,
            batch_settings=batch_settings,
            out_table="placed",
        )
        conn.execute(
            f"COPY (SELECT read_id AS feature_idx, {', '.join(CANDIDATE_COLUMNS)} FROM placed"
            f") TO {_sql_path(workspace / PLACEMENTS_FILE)}"
            f" ({PARQUET_OPTS_TRANSFER})"
        )
        conn.execute(
            "COPY (SELECT s.feature_idx, s.genome_idx, s.kind, s.bp,"
            " coalesce(p.n, 0) > 0 AS placed, coalesce(p.n, 0)::INTEGER AS n_candidates"
            " FROM subject_contig s"
            " LEFT JOIN (SELECT read_id, count(*) AS n FROM placed GROUP BY read_id) p"
            "   ON p.read_id = s.feature_idx"
            f") TO {_sql_path(workspace / CONTIG_STATUS_FILE)}"
            f" ({PARQUET_OPTS_TRANSFER})"
        )

    jest_dir = workspace / JEST_INPUTS_DIR
    # A retry writes the directory again from the build.
    shutil.rmtree(jest_dir, ignore_errors=True)
    jest_dir.mkdir()
    # Hard links, not copies, of the nulls (jest_nulls.sh has their size): a container
    # step reads only paths under its inputs. They link to the master copy, not to a
    # node's copy (PATH_NODE_LOCAL), because os.link needs one filesystem: PATH_DERIVED
    # and PATH_SCRATCH are one (docs/architecture/storage.md), the node cache is not.
    # JEST does not change the nulls that it reads (the image's %test, jest_smoke.py,
    # checks it).
    for rel in JEST_FILES:
        try:
            os.link(build.master / rel, jest_dir / Path(rel).name)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            raise RuntimeError(
                f"cannot hard-link {build.master / rel} into {jest_dir}: PATH_DERIVED and"
                " PATH_SCRATCH must be one filesystem (docs/architecture/storage.md)"
            ) from exc
    (jest_dir / JEST_SETTINGS_FILE).write_text(
        json.dumps(
            {
                "pre_alpha": inputs.jest_pre_alpha,
                "post_alpha": inputs.jest_post_alpha,
                "trials": manifest[MANIFEST_JEST_NULL_TRIALS_KEY],
            }
        )
    )
    info = {
        "reference_index_idx": build.reference_index_idx,
        **{key: getattr(inputs, key) for key in CONTIG_PLACE_SETTINGS},
        "placer_batch_settings": batch_settings,
        "membership_fingerprint": fingerprint,
    }
    (workspace / PLACEMENT_INFO_FILE).write_text(json.dumps(info, sort_keys=True))
    return {
        "placements": workspace / PLACEMENTS_FILE,
        "contig_status": workspace / CONTIG_STATUS_FILE,
        "jest_inputs": jest_dir,
        "placement_info": workspace / PLACEMENT_INFO_FILE,
    }
