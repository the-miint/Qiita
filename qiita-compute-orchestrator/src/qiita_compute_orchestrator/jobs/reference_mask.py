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
    source_feature_idx)`, one row per masked contig. `read_id` is the accession the
    masked copy is listed under; `source_feature_idx` the contig it was made from,
    whose taxonomy it inherits.
  - `masked_sequence_chunks/part_00000.parquet` — `(sequence_hash, chunk_index,
    chunk_data)`.

A derivation that masks nothing writes both with no rows.

Which strand the intervals are on. A feature is keyed by a strand-folded hash, so
the source stores whichever strand the first load of those bytes held, and the
curator may have counted the intervals on the other one. The flag records the md5
of the sequence the curator's FASTA held (`oriented_sequence_hash`, built by
`qiita_common.chunking.oriented_sequence_hash_expr`) and its length. The stored
contig is compared with that hash: equal, the intervals apply as they are; equal to
its reverse complement, each interval [a, b) is [L - b, L - a) on the stored strand;
neither, or a length other than the one recorded, and the job refuses, since the
curator's coordinates would land on other sequence. The masked contig is stored on
the source's strand.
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
from ._inputs import require_inputs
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
    features = [r[0] for r in conn.execute("SELECT feature_idx FROM masked").fetchall()]
    async with open_reference_chunk_stream(
        conn, reference_idx=inputs.source_reference_idx, feature_idx=features
    ) as rel:
        conn.execute(
            "CREATE TEMP TABLE stored AS"
            f" SELECT feature_idx, {reassemble_chunks_expr()} AS sequence"
            f" FROM {rel} GROUP BY feature_idx"
        )
    n, first = anomaly(conn, "SELECT feature_idx FROM masked ANTI JOIN stored USING (feature_idx)")
    if n:
        raise ValueError(
            f"{n} masked feature(s) of reference {inputs.source_reference_idx} streamed no"
            f" sequence chunks, e.g. {first}"
        )


def _orient(conn: duckdb.DuckDBPyConnection) -> None:
    """`oriented`: each masked contig with its intervals, its stored length and
    `flagged_on_other_strand`, true when the flag's hash names the stored bytes'
    reverse complement (the bytes stay in `stored`). Refuses a contig whose length or
    both strands disagree with what the flag recorded."""
    reverse = "sequence_dna_reverse_complement(s.sequence)"
    conn.execute(
        "CREATE TEMP TABLE oriented AS"
        " SELECT m.feature_idx, m.accession, m.sequence_length_bp, m.mask_intervals,"
        "   length(s.sequence) AS stored_length_bp,"
        "   CASE"
        f"     WHEN {oriented_sequence_hash_expr('s.sequence')} = m.oriented_sequence_hash"
        "       THEN false"
        f"     WHEN {oriented_sequence_hash_expr(reverse)} = m.oriented_sequence_hash THEN true"
        "   END AS flagged_on_other_strand"
        " FROM masked m JOIN stored s USING (feature_idx)"
    )
    n, first = anomaly(
        conn,
        "SELECT accession FROM oriented WHERE stored_length_bp <> sequence_length_bp ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{n} masked contig(s) are stored at a length other than the one flagged,"
            f" e.g. {first}; the flag was made from another sequence"
        )
    n, first = anomaly(
        conn, "SELECT accession FROM oriented WHERE flagged_on_other_strand IS NULL ORDER BY 1"
    )
    if n:
        raise ValueError(
            f"{n} masked contig(s) match neither strand of the sequence they were flagged"
            f" from, e.g. {first}; their intervals cannot be placed"
        )


def _mask(conn: duckdb.DuckDBPyConnection) -> None:
    """`masked_sequences`: each contig with its intervals replaced by Ns, on the stored
    strand, and its canonical hash. Each interval becomes one piece, the unmasked
    stretch before it followed by its Ns, and the last also takes the stretch after
    it; the pieces are put back together in order, so a sequence is copied once
    however many intervals it has. Assembled in SQL because miint has no
    interval-masking scalar (duckdb-miint#543)."""
    conn.execute(
        "CREATE TEMP TABLE masked_sequences AS"
        f" SELECT *, {canonical_sequence_hash_expr('sequence')} AS sequence_hash FROM ("
        " WITH flagged AS ("
        "   SELECT feature_idx, flagged_on_other_strand, sequence_length_bp,"
        "     unnest(mask_intervals, recursive := true)"
        "   FROM oriented),"
        " intervals AS ("
        "   SELECT feature_idx,"
        "     CASE WHEN flagged_on_other_strand THEN sequence_length_bp - stop_bp"
        "       ELSE start_bp END AS start_bp,"
        "     CASE WHEN flagged_on_other_strand THEN sequence_length_bp - start_bp"
        "       ELSE stop_bp END AS stop_bp"
        "   FROM flagged),"
        " gaps AS ("
        "   SELECT feature_idx, start_bp, stop_bp,"
        "     coalesce(lag(stop_bp) OVER w, 0) AS kept_from,"
        "     stop_bp = max(stop_bp) OVER (PARTITION BY feature_idx) AS is_last"
        "   FROM intervals"
        "   WINDOW w AS (PARTITION BY feature_idx ORDER BY start_bp)),"
        " pieces AS ("
        "   SELECT g.feature_idx, g.start_bp,"
        "     substr(s.sequence, g.kept_from + 1, g.start_bp - g.kept_from)"
        "       || repeat('N', g.stop_bp - g.start_bp)"
        "       || CASE WHEN g.is_last THEN substr(s.sequence, g.stop_bp + 1) ELSE '' END"
        "       AS piece"
        "   FROM gaps g JOIN stored s USING (feature_idx))"
        " SELECT p.feature_idx, o.accession, o.sequence_length_bp,"
        "   string_agg(p.piece, '' ORDER BY p.start_bp) AS sequence"
        " FROM pieces p JOIN oriented o USING (feature_idx)"
        " GROUP BY p.feature_idx, o.accession, o.sequence_length_bp)"
    )
    # Bases already N under every interval: the mask would change nothing, so the
    # intervals are not on the stretch the flag was meant to mask. Compared by the
    # hash a load mints, which ignores case: chunks stored before loads upper-cased
    # them may hold `n` where the copy holds `N`.
    n, first = anomaly(
        conn,
        "SELECT m.accession FROM masked_sequences m JOIN stored s USING (feature_idx)"
        f" WHERE m.sequence_hash = {canonical_sequence_hash_expr('s.sequence')} ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"masking {n} contig(s) changes nothing (their intervals are already N), e.g. {first}"
        )
    n, first = anomaly(
        conn,
        "SELECT min(accession) FROM masked_sequences GROUP BY sequence_hash"
        " HAVING count(*) > 1 ORDER BY 1",
    )
    if n:
        raise ValueError(
            f"{n} masked sequence(s) come from more than one contig, e.g. {first};"
            " a reference holds one copy of a sequence"
        )


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    require_inputs(inputs)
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
            else:
                # No ticket for no features: the steps below then write no rows.
                conn.execute("CREATE TEMP TABLE stored (feature_idx BIGINT, sequence VARCHAR)")
            _orient(conn)
            _mask(conn)
            conn.execute(
                "COPY (SELECT accession AS read_id, sequence_hash, sequence_length_bp,"
                "   feature_idx AS source_feature_idx FROM masked_sequences)"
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
