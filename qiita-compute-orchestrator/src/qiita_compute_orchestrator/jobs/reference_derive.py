"""Native job: stage a derived host reference's lake rows from its source.

A derived reference is its source minus the contigs its derivation excluded
(`qiita.reference_derivation`), with a masked copy in place of each contig whose
flag masks regions of it. The control plane's derive-host-membership step has
already written the Postgres membership of the kept members and hands this job the
roster (`derivation_roster`); `reference_mask` made the masked copies, mint-features
minted them (`manifest`, `feature_map`, `masked_sequence_chunks`) and
write-membership added them. This job stages, for register-files:

  - `reference_membership.parquet` — the kept features and the masked copies.
  - `reference_taxonomy.parquet`  — the source's lineage of each, re-keyed to the
    derived reference; a masked copy carries the lineage of the contig it was made
    from.
  - `reference_sequences.parquet` and `reference_sequence_chunks/` — the masked
    copies' sequences only, and only when there are any.

The kept features' sequences are not staged. The lake's `reference_sequences` and
`reference_sequence_chunks` are keyed by `feature_idx` alone, so the source's rows
already hold them and the derived reference needs no copy (staging them would only
have register-files replace the source's rows with identical ones). The index
builders' copy of the chunks is `reference_derive_chunks`'s output, which
register-files never sees. Not carried over: the source's phylogeny, placements and
annotations. Host filtering reads none of them.
"""

from __future__ import annotations

import logging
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
from ._derivation_roster import load_derivation_roster, load_derived_features
from ._derived_taxonomy import write_derived_taxonomy
from ._feature_load import write_feature_sequence_chunks, write_feature_sequences
from ._inputs import require_inputs
from ._reference_staging import (
    REFERENCE_MEMBERSHIP_FILE,
    REFERENCE_SEQUENCE_CHUNKS_DIR,
    REFERENCE_SEQUENCES_FILE,
    REFERENCE_TAXONOMY_FILE,
    write_reference_membership,
)

_LOG = logging.getLogger(__name__)

YAML_STEP_NAME = "reference_derive"

# Off-SLURM fallbacks; under SLURM the limit tracks the cgroup. Unmeasured starting
# points: the job holds one row per source feature, so they are small.
_DUCKDB_MEMORY_GB = 2
_DUCKDB_MEMORY_CAP_GB = 4
_DUCKDB_THREADS = 2


class Inputs(BaseModel):
    """Typed input contract for reference_derive.

    `derivation_roster` is derive-host-membership's output; `manifest` and
    `masked_sequence_chunks` are reference_mask's, and `feature_map` mint-features'.
    `source_reference_idx` comes from the ticket's context; `reference_idx` (the
    derived reference) is a framework-injected scope scalar."""

    derivation_roster: Path
    manifest: Path
    feature_map: Path
    masked_sequence_chunks: Path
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
    sequences_out = validate_parquet_path(staging / REFERENCE_SEQUENCES_FILE)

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
            load_derivation_roster(conn, inputs.derivation_roster)
            load_derived_features(conn, inputs.manifest, inputs.feature_map)
            write_reference_membership(
                conn, inputs.reference_idx, "SELECT feature_idx FROM derived", membership_out
            )
            await write_derived_taxonomy(
                conn,
                source_reference_idx=inputs.source_reference_idx,
                reference_idx=inputs.reference_idx,
                out=taxonomy_out,
                source_may_have_none=False,
            )
            if conn.execute("SELECT EXISTS (FROM id_map)").fetchone()[0]:
                write_feature_sequences(conn, sequences_out)
                write_feature_sequence_chunks(
                    conn, inputs.masked_sequence_chunks, staging / REFERENCE_SEQUENCE_CHUNKS_DIR
                )
        success = True
    finally:
        # A partial staging must not be registered.
        if not success:
            shutil.rmtree(staging, ignore_errors=True)

    return {"staging_dir": staging}
