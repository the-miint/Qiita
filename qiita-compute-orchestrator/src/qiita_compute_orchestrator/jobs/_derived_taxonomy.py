"""The taxonomy copy both derive jobs (`reference_derive`, `reference_subset_derive`)
stage: each derived feature's lineage, read from the source reference's lake taxonomy.

A private shared helper, not a native job: it exports neither `Inputs` nor
`execute`, and its leading underscore exempts it from the boot-time job scan.
"""

from __future__ import annotations

import logging

import duckdb
from qiita_common.taxonomy import rank_columns_sql

from ..data_plane_client import open_reference_taxonomy_stream
from ._reference_staging import write_reference_taxonomy
from ._sql_anomaly import anomaly, warn_anomaly

_LOG = logging.getLogger(__name__)


async def write_derived_taxonomy(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_reference_idx: int,
    reference_idx: int,
    out: str,
    source_may_have_none: bool,
) -> bool:
    """One taxonomy row per derived feature (`derived`: `feature_idx,
    source_feature_idx`), carrying the source's lineage of the contig it is (or, in a
    host derivation, was masked from). Needs `roster`, every member of the source.
    Returns whether it wrote `out`.

    A source that streams no taxonomy (one loaded without any) is refused, unless
    `source_may_have_none`: then no file is written, so the derived reference has no
    taxonomy either, as a load without one has none.

    A kept feature the visible view hides (a global exclusion) is recorded
    unclassified, with a warning, as reference_load records a feature with no
    supplied lineage. The base table is not Flight-readable, so its lineage cannot be
    copied: lifting the exclusion later restores it in the source, not here."""
    async with open_reference_taxonomy_stream(conn, reference_idx=source_reference_idx) as rel:
        conn.execute(f"CREATE TEMP TABLE streamed_taxonomy AS SELECT * FROM {rel}")
    source = f"reference {source_reference_idx}"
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
        if source_may_have_none:
            _LOG.info("%s has no taxonomy; the derived reference gets none", source)
            return False
        raise ValueError(f"{source} streamed no taxonomy to copy")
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
        reference_idx,
        f"SELECT d.feature_idx, {rank_columns_sql(alias='t')}, t.ncbi_taxon_id"
        " FROM derived d LEFT JOIN source_taxonomy t ON t.feature_idx = d.source_feature_idx",
        out,
    )
    return True
