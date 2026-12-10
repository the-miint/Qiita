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
from qiita_common.taxonomy import rank_columns_sql

from ..data_plane_client import open_reference_taxonomy_stream
from ..miint import (
    apply_duckdb_settings,
    duckdb_tmp_dir,
    resolve_duckdb_memory_gb,
)
from ._derivation_roster import load_derivation_roster, load_derived_features
from ._feature_load import write_feature_sequence_chunks, write_feature_sequences
from ._inputs import require_inputs
from ._reference_staging import (
    REFERENCE_MEMBERSHIP_FILE,
    REFERENCE_SEQUENCE_CHUNKS_DIR,
    REFERENCE_SEQUENCES_FILE,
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


async def _write_taxonomy(conn: duckdb.DuckDBPyConnection, inputs: Inputs, out: str) -> None:
    """One taxonomy row per derived feature, carrying the source's lineage of the
    contig it is (or was masked from).

    A kept feature the visible view hides (a global exclusion) is recorded
    unclassified, with a warning, as reference_load records a feature with no
    supplied lineage. The base table is not Flight-readable, so its lineage cannot be
    copied: lifting the exclusion later restores it in the source, not here. A host
    reference's taxonomy is not read by host filtering, so this costs no filtering."""
    async with open_reference_taxonomy_stream(
        conn, reference_idx=inputs.source_reference_idx
    ) as rel:
        conn.execute(f"CREATE TEMP TABLE streamed_taxonomy AS SELECT * FROM {rel}")
    source = f"reference {inputs.source_reference_idx}"
    # A source's lake taxonomy can repeat a feature's identical row, once per FASTA
    # header that collapsed onto the feature (measured 2026-12-10 on
    # HPRCr2-hg38-T2TCHM13v2.0-gencode49 v1.0: 11,801 features, up to 32 rows each,
    # none with two lineages). Identical rows are one lineage; rows that differ are
    # refused below.
    warn_anomaly(
        _LOG,
        conn,
        "SELECT feature_idx FROM streamed_taxonomy GROUP BY 1 HAVING count(*) > 1 ORDER BY 1",
        f"feature(s) have repeated taxonomy rows in {source}; identical ones are kept once",
    )
    conn.execute("CREATE TEMP TABLE source_taxonomy AS SELECT DISTINCT * FROM streamed_taxonomy")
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
            f"{source} streamed more than one lineage for {n} feature(s), e.g. {first}"
        )
    warn_anomaly(
        _LOG,
        conn,
        "SELECT source_feature_idx FROM derived"
        " ANTI JOIN source_taxonomy t ON t.feature_idx = derived.source_feature_idx ORDER BY 1",
        f"feature(s) have no visible taxonomy in {source}; recording as unclassified (NULL ranks)",
    )
    write_reference_taxonomy(
        conn,
        inputs.reference_idx,
        f"SELECT d.feature_idx, {rank_columns_sql(alias='t')}, t.ncbi_taxon_id"
        " FROM derived d LEFT JOIN source_taxonomy t ON t.feature_idx = d.source_feature_idx",
        out,
    )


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
            await _write_taxonomy(conn, inputs, taxonomy_out)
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
