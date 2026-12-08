"""What a reference's staged lake rows look like, shared by the two jobs that stage
them: `reference_load` (a reference ingested from FASTA) and `reference_derive` (a
host reference derived from another, which stages sequences only for the contigs
it masks).

register-files names each DuckLake table after the staged file, so the file names
here are the table names, and the writers here fix each table's column names and
order: both jobs write through them, so the two cannot stage them differently.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

import duckdb
from qiita_common.taxonomy import rank_columns_sql

from ..miint import PARQUET_OPTS_AT_REST

REFERENCE_MEMBERSHIP_FILE = "reference_membership.parquet"
REFERENCE_TAXONOMY_FILE = "reference_taxonomy.parquet"
REFERENCE_SEQUENCES_FILE = "reference_sequences.parquet"
# A directory of `part_*.parquet` files; register-files takes a top-level directory
# as a multi-file table named after it.
REFERENCE_SEQUENCE_CHUNKS_DIR = "reference_sequence_chunks"


def write_reference_membership(
    conn: duckdb.DuckDBPyConnection, reference_idx: int, features_sql: str, out: str
) -> None:
    """One `(reference_idx, feature_idx)` row per row of `features_sql` (a query
    returning each feature once) — the DuckLake membership table. Postgres holds the
    same rows in `qiita.reference_membership`, written by a control-plane primitive.
    `out` is a path already checked by `validate_parquet_path`."""
    conn.execute(
        "COPY ("
        f"  SELECT CAST({int(reference_idx)} AS BIGINT) AS reference_idx, feature_idx"
        f"  FROM ({features_sql})"
        "  ORDER BY feature_idx"
        f") TO '{out}' ({PARQUET_OPTS_AT_REST})"
    )


def write_reference_taxonomy(
    conn: duckdb.DuckDBPyConnection, reference_idx: int, lineages_sql: str, out: str
) -> None:
    """One `reference_taxonomy` row per row of `lineages_sql` (a query returning each
    feature once, with `feature_idx`, the eight rank columns and `ncbi_taxon_id`; NULL
    ranks record a feature as unclassified). `out` is a path already checked by
    `validate_parquet_path`."""
    conn.execute(
        "COPY ("
        f"  SELECT CAST({int(reference_idx)} AS BIGINT) AS reference_idx, feature_idx,"
        f"         {rank_columns_sql()}, ncbi_taxon_id"
        f"  FROM ({lineages_sql})"
        "  ORDER BY feature_idx"
        f") TO '{out}' ({PARQUET_OPTS_AT_REST})"
    )
