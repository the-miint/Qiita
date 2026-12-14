"""Native job: stage a genome-subset derived reference's lake rows from its source.

A genome-subset derived reference holds the members of its source linked to one of the
genomes its derivation names (`qiita.reference_derivation_to_genome`). The control
plane's derive-genome-subset-membership step has already written its Postgres
membership and hands this job the roster (`derivation_roster`, `(feature_idx,
excluded)` for every member of the source). This job stages, for register-files:

  - `reference_membership.parquet` — the kept features.
  - `reference_taxonomy.parquet`  — the source's lineage of each, re-keyed to the
    derived reference (`_derived_taxonomy`); not staged when the source has no
    taxonomy.

No sequences are staged: the lake's `reference_sequences` and
`reference_sequence_chunks` are keyed by `feature_idx` alone, so the source's rows
already hold them (`reference_derive` says the same of a host derivation). Not carried
over: the source's phylogeny, placements, annotations and indexes.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.parquet import validate_parquet_path

from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    resolve_duckdb_memory_gb,
)
from ._derivation_roster import load_roster
from ._derived_taxonomy import write_derived_taxonomy
from ._inputs import require_inputs
from ._reference_staging import (
    REFERENCE_MEMBERSHIP_FILE,
    REFERENCE_TAXONOMY_FILE,
    write_reference_membership,
)

YAML_STEP_NAME = "reference_subset_derive"

# Off-SLURM fallbacks; under SLURM the limit tracks the cgroup. Not measured: the job
# holds one row per source feature and one taxonomy row per feature.
_DUCKDB_MEMORY_GB = 4
_DUCKDB_MEMORY_CAP_GB = 8
_DUCKDB_THREADS = 2


class Inputs(BaseModel):
    """Typed input contract for reference_subset_derive.

    `derivation_roster` is derive-genome-subset-membership's output.
    `source_reference_idx` comes from the ticket's context; `reference_idx` (the
    derived reference) is a framework-injected scope scalar."""

    derivation_roster: Path
    source_reference_idx: int
    reference_idx: int


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)

    # A directory holding only the staged tables: register-files registers every
    # Parquet file and Parquet directory under `staging_dir`, and the workspace also
    # holds DuckDB's spill directory.
    staging = workspace / "staging"
    staging.mkdir(parents=True)
    membership_out = validate_parquet_path(staging / REFERENCE_MEMBERSHIP_FILE)
    taxonomy_out = validate_parquet_path(staging / REFERENCE_TAXONOMY_FILE)

    success = False
    try:
        with duckdb_tmp_dir(workspace) as duckdb_tmp, duckdb.connect() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, cap_gb=_DUCKDB_MEMORY_CAP_GB
                ),
                threads=_DUCKDB_THREADS,
            )
            load_roster(conn, inputs.derivation_roster)
            if not conn.execute("SELECT EXISTS (FROM kept)").fetchone()[0]:
                raise ValueError(f"derivation roster {inputs.derivation_roster} keeps nothing")
            conn.execute(
                "CREATE TEMP TABLE derived AS"
                " SELECT feature_idx, feature_idx AS source_feature_idx FROM kept"
            )
            write_reference_membership(
                conn, inputs.reference_idx, "SELECT feature_idx FROM derived", membership_out
            )
            await write_derived_taxonomy(
                conn,
                source_reference_idx=inputs.source_reference_idx,
                reference_idx=inputs.reference_idx,
                out=taxonomy_out,
                source_may_have_none=True,
            )
        success = True
    finally:
        # A partial staging must not be registered.
        if not success:
            shutil.rmtree(staging, ignore_errors=True)

    return {"staging_dir": staging}
