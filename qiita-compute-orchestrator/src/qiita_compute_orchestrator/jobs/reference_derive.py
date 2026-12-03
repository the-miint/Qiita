"""Native job: stage a derived host reference's lake rows from its source.

A derived reference is its source minus the contigs its derivation excluded
(`qiita.reference_derivation`). Its features are the source's own `feature_idx`s, so
nothing is hashed or minted: the control plane's derive-host-membership step has
already written its Postgres membership and hands this job the roster
(`derivation_roster`). This job stages, for register-files:

  - `reference_membership.parquet` — the kept features.
  - `reference_taxonomy.parquet`  — the source's lineage of each kept feature,
    re-keyed to the derived reference.

Nothing else is staged. The lake's `reference_sequences` and
`reference_sequence_chunks` are keyed by `feature_idx` alone, so the source's rows
already hold these features' sequences and the derived reference needs no copy
(staging them would only have register-files replace the source's rows with
identical ones). The index builders' copy of the kept chunks is
`reference_derive_chunks`'s output, which register-files never sees. Not carried
over: the source's phylogeny, placements and annotations. Host filtering reads none
of them.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.parquet import validate_parquet_path
from qiita_common.taxonomy import rank_columns_sql

from ..data_plane_client import open_reference_taxonomy_stream
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    resolve_duckdb_memory_gb,
)
from ._derivation_roster import load_derivation_roster
from ._reference_staging import (
    REFERENCE_MEMBERSHIP_FILE,
    REFERENCE_TAXONOMY_FILE,
    write_reference_membership,
    write_reference_taxonomy,
)
from ._sql_anomaly import anomaly, warn_anomaly

_LOG = logging.getLogger(__name__)

YAML_STEP_NAME = "reference_derive"

# Off-SLURM fallbacks; under SLURM the limit tracks the cgroup. Unmeasured starting
# points: the job holds one row per source feature, so they are small.
_DUCKDB_MEMORY_GB = 2
_DUCKDB_MEMORY_CAP_GB = 4
_DUCKDB_THREADS = 2


class Inputs(BaseModel):
    """Typed input contract for reference_derive.

    `derivation_roster` is derive-host-membership's output. `source_reference_idx`
    comes from the ticket's context; `reference_idx` (the derived reference) and
    `work_ticket_idx` are framework-injected scope scalars."""

    derivation_roster: Path
    source_reference_idx: int
    reference_idx: int
    work_ticket_idx: int


async def _write_taxonomy(conn: duckdb.DuckDBPyConnection, inputs: Inputs, out: str) -> None:
    """One taxonomy row per kept feature, carrying the source's lineage.

    A kept feature the visible view hides (a global exclusion) is recorded
    unclassified, with a warning, as reference_load records a feature with no
    supplied lineage. The base table is not Flight-readable, so its lineage cannot be
    copied: lifting the exclusion later restores it in the source, not here. A host
    reference's taxonomy is not read by host filtering, so this costs no filtering."""
    async with open_reference_taxonomy_stream(
        conn, reference_idx=inputs.source_reference_idx
    ) as rel:
        conn.execute(f"CREATE TEMP TABLE source_taxonomy AS SELECT * FROM {rel}")
    source = f"reference {inputs.source_reference_idx}"
    if not conn.execute("SELECT EXISTS (FROM source_taxonomy)").fetchone()[0]:
        raise ValueError(f"{source} streamed no taxonomy; every host reference is loaded with one")
    n, first = anomaly(
        conn,
        "SELECT feature_idx FROM source_taxonomy ANTI JOIN roster USING (feature_idx) ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{source} streamed taxonomy for {n} feature(s) not in the roster (the lake and"
            f" Postgres disagree about its members), e.g. {first}"
        )
    n, first = anomaly(
        conn,
        "SELECT feature_idx FROM source_taxonomy GROUP BY 1 HAVING count(*) > 1 ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{source} streamed more than one taxonomy row for {n} feature(s), e.g. {first}"
        )
    warn_anomaly(
        _LOG,
        conn,
        "SELECT feature_idx FROM kept ANTI JOIN source_taxonomy USING (feature_idx) ORDER BY 1",
        f"kept feature(s) have no visible taxonomy in {source}; recording as unclassified"
        " (NULL ranks)",
    )
    write_reference_taxonomy(
        conn,
        inputs.reference_idx,
        f"SELECT k.feature_idx, {rank_columns_sql(alias='t')}, t.ncbi_taxon_id"
        " FROM kept k LEFT JOIN source_taxonomy t USING (feature_idx)",
        out,
    )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    if not inputs.derivation_roster.exists():
        raise FileNotFoundError(f"derivation_roster not found: {inputs.derivation_roster}")

    # A directory holding only the two staged files: register-files registers every
    # Parquet file and Parquet directory under `staging_dir`
    # (`runner._reconstruct._staged_register_files`), and the workspace also holds
    # DuckDB's spill directory.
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
            load_derivation_roster(conn, inputs.derivation_roster)
            write_reference_membership(
                conn, inputs.reference_idx, "SELECT feature_idx FROM kept", membership_out
            )
            await _write_taxonomy(conn, inputs, taxonomy_out)
        success = True
    finally:
        # A partial staging must not be registered.
        if not success:
            shutil.rmtree(staging, ignore_errors=True)

    return {"staging_dir": staging}
