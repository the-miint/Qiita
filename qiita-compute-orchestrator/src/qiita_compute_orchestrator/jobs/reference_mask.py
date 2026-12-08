"""Native job: mask regions of a derived host reference's contigs with Ns.

A host contig flag can mask regions of its contig instead of leaving it out
(`qiita.host_contig_flag_mask_interval`): a contig that is host sequence apart from a
stretch of a virus keeps its host sequence. The masked contig is new sequence, so it
is a feature of its own, minted and stored like any loaded sequence; the source's
feature is left untouched, and the derived reference holds the masked one in its
place. This job reads the roster's masked rows (`derivation_roster`), streams those
contigs from the source, and writes what `hash_sequences` writes for an upload, so
mint-features, write-membership and the staging jobs take it unchanged:

  - `manifest.parquet` — `(read_id, sequence_hash, sequence_length_bp,
    source_feature_idx)`, one row per masked contig. `read_id` is the name the
    masked copy is listed under; `source_feature_idx` the contig it was made from,
    whose taxonomy it inherits.
  - `masked_sequence_chunks/part_00000.parquet` — `(sequence_hash, chunk_index,
    chunk_data)`.

A derivation that masks nothing writes both with no rows.

The flag's intervals are counted on the strand of the FASTA the curator hashed,
which the flag records as `oriented_sequence_hash`. The source stores whichever strand
the first load of those bytes held, so the stored contig is compared with that hash:
equal, the intervals apply as they are; equal to its reverse complement, they are
reversed onto the stored strand; neither, or a length other than the one recorded,
and the job refuses, since the curator's coordinates would land on other sequence.
The masked contig is stored on the source's strand.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
from pydantic import BaseModel
from qiita_common.chunking import (
    canonical_sequence_hash_expr,
    oriented_sequence_hash_expr,
    reassemble_chunks_expr,
    sequence_split_expr,
)
from qiita_common.parquet import validate_parquet_path

from ..data_plane_client import open_reference_chunk_stream
from ..miint import (
    PARQUET_OPTS_CHUNKED_TRANSFER,
    PARQUET_OPTS_TRANSFER,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
    resolve_duckdb_memory_gb,
)
from ._derivation_roster import load_derivation_roster
from ._sql_anomaly import anomaly

YAML_STEP_NAME = "reference_mask"

# Off-SLURM fallbacks; under SLURM the limit tracks the cgroup. Unmeasured starting
# points: the job holds the masked contigs whole, at most a few chromosomes.
_DUCKDB_MEMORY_GB = 4
_DUCKDB_MEMORY_CAP_GB = 12
_DUCKDB_THREADS = 2

MANIFEST_FILE = "manifest.parquet"
CHUNKS_DIR = "masked_sequence_chunks"


class Inputs(BaseModel):
    """Typed input contract for reference_mask.

    `derivation_roster` is derive-host-membership's output. `source_reference_idx`
    comes from the ticket's context."""

    derivation_roster: Path
    source_reference_idx: int


async def _load_stored_contigs(conn: duckdb.DuckDBPyConnection, inputs: Inputs) -> None:
    """The masked contigs as the source stores them, whole, as `stored`; refuses one
    the source streamed no chunks for."""
    features = [r[0] for r in conn.execute("SELECT feature_idx FROM masked ORDER BY 1").fetchall()]
    async with open_reference_chunk_stream(
        conn, reference_idx=inputs.source_reference_idx, feature_idx=features
    ) as rel:
        conn.execute(
            "CREATE TEMP TABLE stored AS"
            f" SELECT feature_idx, {reassemble_chunks_expr()} AS sequence"
            f" FROM {rel} SEMI JOIN masked USING (feature_idx) GROUP BY feature_idx"
        )
    n, first = anomaly(conn, "SELECT feature_idx FROM masked ANTI JOIN stored USING (feature_idx)")
    if n:
        raise ValueError(
            f"{n} masked feature(s) of reference {inputs.source_reference_idx} streamed no"
            f" sequence chunks, e.g. {first}"
        )


def _orient(conn: duckdb.DuckDBPyConnection) -> None:
    """`oriented`: each masked contig with its stored sequence and whether the flag's
    hash names its reverse complement. Refuses a contig whose length or both strands
    disagree with what the flag recorded."""
    conn.execute(
        "CREATE TEMP TABLE oriented AS"
        " SELECT m.feature_idx, m.contig_name, m.sequence_length_bp, s.sequence,"
        "   CASE"
        f"     WHEN {oriented_sequence_hash_expr('s.sequence')}::VARCHAR"
        "          = m.oriented_sequence_hash THEN false"
        "     WHEN"
        f"     {oriented_sequence_hash_expr('sequence_dna_reverse_complement(s.sequence)')}"
        "          ::VARCHAR = m.oriented_sequence_hash THEN true"
        "   END AS reversed"
        " FROM masked m JOIN stored s USING (feature_idx)"
    )
    n, first = anomaly(
        conn,
        "SELECT contig_name FROM oriented WHERE length(sequence) <> sequence_length_bp ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{n} masked contig(s) are stored at a length other than the one flagged,"
            f" e.g. {first}; the flag was made from another sequence"
        )
    n, first = anomaly(conn, "SELECT contig_name FROM oriented WHERE reversed IS NULL ORDER BY 1")
    if n:
        raise ValueError(
            f"{n} masked contig(s) match neither strand of the sequence they were flagged"
            f" from, e.g. {first}; their intervals cannot be placed"
        )


def _mask(conn: duckdb.DuckDBPyConnection) -> None:
    """`masked_sequences`: each contig with its intervals replaced by Ns, on the stored
    strand, and its canonical hash. A sequence is cut into the pieces between and
    over its intervals and put back together in order, so it is copied once however
    many intervals it has."""
    conn.execute(
        "CREATE TEMP TABLE masked_sequences AS"
        f" SELECT *, {canonical_sequence_hash_expr('sequence')} AS sequence_hash FROM ("
        " WITH flagged AS ("
        "   SELECT o.feature_idx, unnest(m.mask_start_bps) AS start_bp,"
        "          unnest(m.mask_stop_bps) AS stop_bp"
        "   FROM oriented o JOIN masked m USING (feature_idx)),"
        # On the stored strand: a reversed contig's interval [a, b) is [L - b, L - a).
        " intervals AS ("
        "   SELECT f.feature_idx,"
        "     CASE WHEN o.reversed THEN o.sequence_length_bp - f.stop_bp ELSE f.start_bp END"
        "       AS start_bp,"
        "     CASE WHEN o.reversed THEN o.sequence_length_bp - f.start_bp ELSE f.stop_bp END"
        "       AS stop_bp"
        "   FROM flagged f JOIN oriented o USING (feature_idx)),"
        # Each interval, with the unmasked stretch before it.
        " gaps AS ("
        "   SELECT feature_idx, start_bp, stop_bp,"
        "     coalesce(lag(stop_bp) OVER (PARTITION BY feature_idx ORDER BY start_bp), 0)"
        "       AS kept_from"
        "   FROM intervals),"
        " pieces AS ("
        "   SELECT g.feature_idx, g.start_bp AS position,"
        "     substr(o.sequence, g.kept_from + 1, g.start_bp - g.kept_from)"
        "       || repeat('N', g.stop_bp - g.start_bp) AS piece"
        "   FROM gaps g JOIN oriented o USING (feature_idx)"
        "   UNION ALL"
        "   SELECT o.feature_idx, o.sequence_length_bp AS position,"
        "     substr(o.sequence, max(g.stop_bp) + 1) AS piece"
        "   FROM oriented o JOIN gaps g USING (feature_idx)"
        "   GROUP BY o.feature_idx, o.sequence_length_bp, o.sequence)"
        " SELECT p.feature_idx, o.contig_name, o.sequence_length_bp,"
        "   string_agg(p.piece, '' ORDER BY p.position) AS sequence"
        " FROM pieces p JOIN oriented o USING (feature_idx)"
        " GROUP BY p.feature_idx, o.contig_name, o.sequence_length_bp)"
    )
    # A mask over bases that are already N changes nothing: the curator's coordinates
    # are not where they meant them to be.
    n, first = anomaly(
        conn,
        "SELECT m.contig_name FROM masked_sequences m JOIN stored s USING (feature_idx)"
        " WHERE m.sequence = s.sequence ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"masking {n} contig(s) changes nothing (their intervals are already N), e.g. {first}"
        )
    n, first = anomaly(
        conn,
        "SELECT min(contig_name) FROM masked_sequences GROUP BY sequence_hash"
        " HAVING count(*) > 1 ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{n} masked sequence(s) come from more than one contig, e.g. {first};"
            " a reference holds one copy of a sequence"
        )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    if not inputs.derivation_roster.exists():
        raise FileNotFoundError(f"derivation_roster not found: {inputs.derivation_roster}")
    workspace.mkdir(parents=True, exist_ok=True)
    manifest_path = workspace / MANIFEST_FILE
    chunks_dir = workspace / CHUNKS_DIR
    chunks_dir.mkdir()
    manifest_out = validate_parquet_path(manifest_path)
    chunks_out = validate_parquet_path(chunks_dir / "part_00000.parquet")

    success = False
    try:
        with duckdb_tmp_dir(workspace) as duckdb_tmp, open_miint_conn() as conn:
            apply_duckdb_settings(
                conn,
                duckdb_tmp,
                memory_gb=resolve_duckdb_memory_gb(
                    _DUCKDB_MEMORY_GB, threads=_DUCKDB_THREADS, cap_gb=_DUCKDB_MEMORY_CAP_GB
                ),
                threads=_DUCKDB_THREADS,
            )
            load_derivation_roster(conn, inputs.derivation_roster)
            if conn.execute("SELECT EXISTS (FROM masked)").fetchone()[0]:
                await _load_stored_contigs(conn, inputs)
                _orient(conn)
                _mask(conn)
            else:
                conn.execute(
                    "CREATE TEMP TABLE masked_sequences (feature_idx BIGINT, contig_name VARCHAR,"
                    " sequence_length_bp BIGINT, sequence VARCHAR, sequence_hash UUID)"
                )
            conn.execute(
                "COPY (SELECT contig_name AS read_id, sequence_hash, sequence_length_bp,"
                "   feature_idx AS source_feature_idx FROM masked_sequences ORDER BY read_id)"
                f" TO '{manifest_out}' ({PARQUET_OPTS_TRANSFER})"
            )
            conn.execute(
                "COPY (SELECT sequence_hash, c.chunk_index, c.chunk_data FROM ("
                f"   SELECT sequence_hash, UNNEST({sequence_split_expr('sequence')}) AS c"
                "   FROM masked_sequences))"
                f" TO '{chunks_out}' ({PARQUET_OPTS_CHUNKED_TRANSFER})"
            )
        success = True
    finally:
        if not success:
            manifest_path.unlink(missing_ok=True)
            shutil.rmtree(chunks_dir, ignore_errors=True)

    return {"manifest": manifest_path, "masked_sequence_chunks": chunks_dir}
