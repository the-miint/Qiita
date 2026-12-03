"""What a reference's staged lake rows look like, shared by the two jobs that stage
them: `reference_load` (a reference ingested from FASTA) and `reference_derive` (a
host reference derived from another).

register-files names each DuckLake table after the staged file, so the file names
here are the table names, and the writers here fix each table's column names and
order: both jobs write through them, so the two cannot stage them differently. The
two anomaly helpers are how both report rows that break an expectation.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

import logging

import duckdb
from qiita_common.taxonomy import rank_columns_sql

from ..miint import PARQUET_OPTS_AT_REST

REFERENCE_MEMBERSHIP_FILE = "reference_membership.parquet"
REFERENCE_TAXONOMY_FILE = "reference_taxonomy.parquet"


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


def anomaly(
    conn: duckdb.DuckDBPyConnection, sql: str, params: list | None = None
) -> tuple[int, list]:
    """How many rows `sql` returns, and its first five (each row's first column), for a
    refusal or warning that says both how many and which."""
    params = params or []
    (n,) = conn.execute(f"SELECT count(*) FROM ({sql})", params).fetchone()
    if not n:
        return 0, []
    return n, [r[0] for r in conn.execute(f"{sql} LIMIT 5", params).fetchall()]


def warn_anomaly(
    log: logging.Logger,
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    describe: str,
    params: list | None = None,
) -> None:
    """Emit a loud WARNING (never a raise) on the calling job's `log` with the count and
    first five rows of `sql`, when it returns any.

    For anomalies that real corpora carry and that the load must survive. The
    WARNING goes through the launcher's step-log handler to the step's stderr
    narrative (the SLURM job log), the loudest channel this architecture offers
    today."""
    n, first = anomaly(conn, sql, params)
    if n:
        log.warning("%d %s (e.g. %s)", n, describe, first)
