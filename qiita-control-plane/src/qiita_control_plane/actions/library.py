"""Named primitives composed by workflows.

A workflow YAML entry like

    - action: mint-features
      inputs: [manifest]
      outputs: [feature_map]

resolves through the LIBRARY dict at the bottom of this module. The
runner looks up the name and invokes the callable with paths into the
shared workspace; the runner and the dispatch handler agree on a
Parquet-everywhere on-disk format so DuckDB reads stream chunked and
Python never holds a full mapping in memory.

Library callables take the asyncpg pool plus the input paths they need;
status-state guards are the caller's responsibility because routes
return HTTPException on bad state and workflow runners want to handle
it differently.
"""

import asyncio
import contextlib
import dataclasses
import itertools
import json
import logging
from collections.abc import Awaitable, Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import duckdb
import pyarrow as pa
import pyarrow.flight as _flight
import pyarrow.parquet as pq
from pydantic import TypeAdapter
from qiita_common.actions import MINT_FEATURES_OUTPUT_BASENAME
from qiita_common.api_paths import URL_ALIGNMENT_DEFINITION_ABANDON_PLAN, LibraryPrimitive
from qiita_common.assembly_constants import (
    CONTIG_ATTRIBUTE_REPRESENTATIVE_SQL,
    CONTIG_ATTRIBUTES_FILE,
    contig_attribute_join,
    contig_attribute_projection,
    register_contig_attribute_table,
)
from qiita_common.data_plane_errors import is_data_plane_busy, is_data_plane_status
from qiita_common.flight_stream import counted_doget
from qiita_common.models import (
    GENOME_SUBSET,
    INDEX_TYPE_KREPP,
    INDEX_TYPE_RYPE_ROUTER,
    FeatureHashEntry,
    GenomeSource,
    PlacementRunKey,
    QcCheckResult,
    ReadMaskBucket,
    ReadMaskReason,
    ReferenceIndexState,
    ReferenceStatus,
    read_mask_reason_sql_list,
)
from qiita_common.models.ena_import import FailedRunOutcome, RunOutcome, StoredRunOutcome
from qiita_common.parquet import (
    PARQUET_COMPRESSION_INTERMEDIATE,
    PARQUET_OPTS_TRANSFER,
    RowGroupBuffer,
    validate_parquet_path,
)
from qiita_common.placement_constants import MEMBERSHIP_FINGERPRINT_SQL
from qiita_common.qc_reasons import load_qc_reasons
from qiita_common.taxonomy import TAXONOMY_SOURCE_TABLE, genome_lineage_select_sql

from ..auth.tickets import run_signed_flight_call, sign_action, sign_ticket
from ..miint import converted_batches, duckdb_connect, run_on_connection
from ..problem_list import MAX_REPORTED_IDS, capped
from ..repositories import require_transaction
from ..repositories.alignment_definition import (
    ALIGNMENT_SAMPLE_COMPLETED,
    ALIGNMENT_SAMPLE_INVALIDATED,
)
from ..repositories.amplicon import assert_pool_samples_completed, close_amplicon_samples
from ..repositories.assembly import (
    ASSEMBLY_MEMBER_GENOME_SQL,
    assembly_genome_source_id,
    insert_assembly_membership_rows,
    upsert_assembly_sample_completed,
)
from ..repositories.block import (
    BLOCK_ABANDONED,
    BLOCK_COMPLETED,
    BLOCK_FAILED,
    BLOCK_PENDING,
    BLOCK_PROCESSING,
    MASK_SAMPLE_COMPLETED,
    MASK_SAMPLE_INVALIDATED,
    AlignmentSampleInvalidated,
    MaskSampleInvalidated,
    fetch_block_members,
    finalize_alignment_sample,
    finalize_mask_sample,
    has_incomplete_covering_alignment_block,
    has_incomplete_covering_block,
    lock_alignment_sample,
    lock_mask_sample,
    lock_mask_sample_gate_advisory,
    set_block_state,
    upsert_mask_sample_completed,
)
from ..repositories.exported_identifier import mint_processing_exported_identifiers
from ..repositories.prep_sample_qc_check import upsert_qc_checks
from ..repositories.reference_derivation import (
    DERIVATION_ROSTER_SQL,
    SNAPSHOT_EXCLUDES_MEMBER_SQL,
    SUBSET_KEEPS_MEMBER_SQL,
    SUBSET_ROSTER_SQL,
)
from ..repositories.reference_exclusion import resolve_excluded_features
from ..repositories.reference_index import activate_krepp_build
from ..repositories.reference_membership import (
    GENOME_MAP_PAIRS_SQL,
    count_reference_shards,
)
from ..repositories.sequence_range import (
    lock_prep_sample_range,
    release_sequence_range_minted_by,
)
from ..repositories.sequenced_sample import (
    fetch_empty_ingest_tickets,
    set_sequenced_sample_download_failure,
    set_sequenced_sample_reads_source,
)
from ..repositories.sylph import complete_sylph_sample
from ..repositories.syndna_read_count import (
    fetch_mask_syndna_reference,
    fetch_syndna_inserts,
    replace_syndna_read_counts,
)
from ..shard_planner import _SHARD_COUNT, LineageItem, tile_by_lineage
from .reference import IllegalStatusTransition, transition_reference_status

_log = logging.getLogger(__name__)

# Chunk size for batch processing. Array params avoid the Postgres $65535
# scalar parameter limit, but large arrays increase memory pressure and
# transaction duration. 10K is a pragmatic default; feature minting uses
# `_MINT_CHUNK_SIZE` below.
_CHUNK_SIZE = 10_000

# `mint_features` reads its manifest, and `_mint_chunk` looks up and inserts
# qiita.feature, in batches of this many hashes, each statement with this timeout in
# place of the pool's default `command_timeout` (`db.get_pool`). The lookup probes
# the `sequence_hash` unique index once per hash, at random positions. Measured on
# the live DB on 2026-11-25 (qiita.feature 48.7 M rows, its index 1980 MB,
# shared_buffers 128 MB): 10,000 random hashes took 10,871 ms, 10,746 of the
# buffers read from disk, which reached the pool default. 2,000 is a fifth of that
# batch; neither 2,000 nor 60 s has been measured itself.
_MINT_CHUNK_SIZE = 2_000
_MINT_STATEMENT_TIMEOUT_SECONDS = 60.0

# The annotation_map columns that `mint_annotation_features` copies from each batch's
# RETURNING rows.
_ANNOTATION_MAP_COLUMNS = (
    "annotation_idx",
    "feature_idx",
    "parent_feature_idx",
    "position",
    "stop_position",
    "annotation_type",
    "strand",
)

# Unmatched genome-map read_ids named in `_check_genome_map`'s error and warning.
_GENOME_MAP_UNMATCHED_EXAMPLES = 5

# How many conflicting features a refused genome map names, and the most characters
# their listing may take: the runner stores a failure reason cut at
# `step_progress.FAILURE_REASON_MAX_CHARS`, and the message's own text takes about
# 500 characters.
_GENOME_LINK_CONFLICT_EXAMPLES = 20
_GENOME_LINK_CONFLICT_EXAMPLE_CHARS = 1400

# Held for the whole of `_associate_genomes`, from the conflict check to the last link
# written, so two loads sharing an unlinked sequence under different names cannot both
# pass the check. Distinct from every key in `repositories`' registry.
_GENOME_LINK_ADVISORY_LOCK_KEY = 4_310_290_151

# How often a load waiting on that lock asks for it again. The wait has no bound: a
# second load waits for the first to finish its links. It polls with
# `pg_try_advisory_lock` because a blocking `pg_advisory_lock` is a statement under the
# pool's `command_timeout` (`db.get_pool`), which would end the wait early.
_GENOME_LINK_LOCK_POLL_SECONDS = 1.0

# Files library actions write into their attempt's directory; MINT_FEATURES' is
# `qiita_common.actions.MINT_FEATURES_OUTPUT_BASENAME`. runner._reconstruct rebuilds
# each bound one on resume without re-running the action. Each action has a directory
# of its own (`qiita_common.workspace.step_attempt_dir`, by step name), so a name
# needs to be distinct only from the other files of its action.
#
# mint-annotation-features writes two: the sequence_hash → feature_idx map it mints
# through (an intermediate, never bound), and the minted annotation_idx for each
# interval keyed by the annotation's NATURAL key (parent + window + type + strand).
# reference_load joins the second to put annotation_idx on every lake row, which is
# what lets a lake row point back at its Postgres claim.
MINT_ANNOTATION_FEATURES_OUTPUT_BASENAME = "annotation_feature_map.parquet"
MINT_ANNOTATION_MAP_OUTPUT_BASENAME = "annotation_map.parquet"
MINT_GENE_FEATURES_OUTPUT_BASENAME = "gene_feature_map.parquet"
SUBJECT_GENOME_MAP_OUTPUT_BASENAME = "subject_genome_map.parquet"
DERIVATION_ROSTER_OUTPUT_BASENAME = "derivation_roster.parquet"
ASSEMBLY_MEMBERSHIP_OUTPUT_BASENAME = "assembly_membership.parquet"

# GFF3 attributes carrying cross-references into an annotation authority, in the two
# spellings the common annotators use (`Dbxref` is GFF3-spec and what NCBI emits;
# `db_xref` is the GenBank-derived spelling prokka copies). Each holds a COMMA-SEPARATED
# list — in NCBI's E. coli RefSeq, 4816 features carry three of them and 4161 carry five,
# across six systems — which is why qiita.annotation_to_term is many-to-many.
_GFF_XREF_KEYS = ("Dbxref", "db_xref")
# GFF3 attributes that carry a human-readable meaning, best first. `product` is the real
# one but sits on only about half the rows of a RefSeq file (genes have none, only their
# CDS children do), so a term's `definition` stays NULLABLE and this is a best-effort.
_GFF_DEFINITION_KEYS = ("product", "Name", "gene")


# =============================================================================
# Internal per-chunk helpers
# =============================================================================


async def _mint_chunk(
    conn: asyncpg.Connection,
    entries: list[FeatureHashEntry],
) -> tuple[dict[UUID, int], int, int]:
    """Upsert features for one chunk; returns (mapping, minted, reused)."""
    hashes = [e.sequence_hash for e in entries]

    existing = await conn.fetch(
        "SELECT feature_idx, sequence_hash FROM qiita.feature"
        " WHERE sequence_hash = ANY($1::uuid[])",
        hashes,
        timeout=_MINT_STATEMENT_TIMEOUT_SECONDS,
    )
    existing_map = {row["sequence_hash"]: row["feature_idx"] for row in existing}

    novel = [h for h in hashes if h not in existing_map]
    new_map: dict[UUID, int] = {}
    concurrent_reused = 0
    if novel:
        new_rows = await conn.fetch(
            "INSERT INTO qiita.feature (sequence_hash)"
            " SELECT unnest($1::uuid[])"
            " ON CONFLICT (sequence_hash) DO NOTHING"
            " RETURNING feature_idx, sequence_hash",
            novel,
            timeout=_MINT_STATEMENT_TIMEOUT_SECONDS,
        )
        new_map = {row["sequence_hash"]: row["feature_idx"] for row in new_rows}

        # Concurrent inserts: ON CONFLICT DO NOTHING means some rows may
        # not RETURN. Re-look-up missing ones and count them as reused.
        still_missing = [h for h in novel if h not in new_map]
        if still_missing:
            extra = await conn.fetch(
                "SELECT feature_idx, sequence_hash FROM qiita.feature"
                " WHERE sequence_hash = ANY($1::uuid[])",
                still_missing,
                timeout=_MINT_STATEMENT_TIMEOUT_SECONDS,
            )
            for row in extra:
                existing_map[row["sequence_hash"]] = row["feature_idx"]
            concurrent_reused = len(extra)

    mapping = {**existing_map, **new_map}

    unmapped = set(hashes) - set(mapping.keys())
    if unmapped:
        raise RuntimeError(f"Failed to resolve feature_idx for {len(unmapped)} hashes")

    return mapping, len(new_map), len(existing_map) + concurrent_reused


def _append_arrow(con: duckdb.DuckDBPyConnection, table: str, batch: pa.Table) -> None:
    """Append `batch` to `con`'s `table` in one Arrow insert, matching columns by name; a
    column that `table` lacks raises. Measured on DuckDB 2.0.0 (macOS), 2,000 rows into a
    two-column table: a per-row `executemany` took 350 ms, this append 1.1 ms (median
    of 5)."""
    con.register("_append_batch", batch)
    try:
        con.execute(f"INSERT INTO {table} BY NAME SELECT * FROM _append_batch")
    finally:
        con.unregister("_append_batch")


def _feature_map_batch(mapping: dict[UUID, int]) -> pa.Table:
    return pa.table(
        {
            "sequence_hash": pa.array([h.bytes for h in mapping], pa.uuid()),
            "feature_idx": pa.array(list(mapping.values()), pa.int64()),
        }
    )


async def upsert_genomes(
    conn: asyncpg.Connection,
    sources: list[str],
    source_ids: list[str],
    prep_sample_idxs: list[int | None],
) -> list[int]:
    """Upsert one batch of qiita.genome rows; return their genome_idx, positionally
    aligned with the input lists (so a caller can stamp them straight onto whatever
    it is linking).

    Row i is `(sources[i], source_ids[i])` originating at `prep_sample_idxs[i]` —
    NULL for external genomes, the qiita-origin sample for `source='qiita'`, which
    `genome_qiita_origin_check` enforces as a biconditional. DO UPDATE guarantees
    RETURNING fires for every row even when the genome already exists, and keeps
    prep_sample_idx current on re-ingest.

    Every producer of qiita.genome rows mints them here, because the dedupe below
    is subtle and having it twice is how two copies would drift. What is NOT shared
    is where the resulting edge is written: a sequence's link goes to
    `qiita.feature_genome` (`_write_genome_associations`), an assembly's to
    `assembly_membership.genome_idx`, and those two must stay apart —
    `test_assembly_genome_mint` states why and pins it.
    """
    if not sources:
        return []

    # Dedupe to one row per (source, source_id) before the upsert. A genome (a
    # binned MAG or a circular isolate) maps to many features — its contigs — all
    # sharing that genome's source_id, and a single sample's assembly can yield MANY
    # such genomes (each bin its own (source, source_id)). So a given (source,
    # source_id) recurs across the batch once per contig of that genome, and
    # Postgres refuses to let one INSERT ... ON CONFLICT DO UPDATE touch the same
    # conflict target twice ("cannot affect row a second time"). The dict keeps the
    # last prep_sample_idx per key (consistent for valid input — a genome has one
    # origin sample, already vetted by _validate_genome_map on the reference path
    # and true by construction on the assembly one).
    genome_prep = {
        (s, sid): prep for s, sid, prep in zip(sources, source_ids, prep_sample_idxs, strict=True)
    }

    genome_rows = await conn.fetch(
        "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
        " SELECT unnest($1::text[]), unnest($2::text[]), unnest($3::bigint[])"
        " ON CONFLICT (source, source_id)"
        " DO UPDATE SET source = EXCLUDED.source,"
        "               prep_sample_idx = EXCLUDED.prep_sample_idx"
        " RETURNING genome_idx, source, source_id",
        [s for s, _ in genome_prep],
        [sid for _, sid in genome_prep],
        list(genome_prep.values()),
    )
    genome_map = {(row["source"], row["source_id"]): row["genome_idx"] for row in genome_rows}
    return [genome_map[(s, sid)] for s, sid in zip(sources, source_ids, strict=True)]


async def _write_genome_associations(
    conn: asyncpg.Connection,
    feat_idxs: list[int],
    sources: list[str],
    source_ids: list[str],
    prep_sample_idxs: list[int | None],
) -> None:
    """Batch upsert genomes and write feature_genome junction rows.

    All four lists are positionally aligned: row i links feat_idxs[i] to
    (sources[i], source_ids[i]) with originating prep_sample_idxs[i].

    **Links sequences to their genomes in qiita.feature_genome**, minting the
    genomes first. The assembly path mints genomes through the same
    `upsert_genomes` but records its edge on `assembly_membership.genome_idx`
    instead. Why the two cannot share this
    junction is stated and pinned in `test_assembly_genome_mint`.
    """
    if not feat_idxs:
        return

    genome_idxs = await upsert_genomes(conn, sources, source_ids, prep_sample_idxs)
    await conn.execute(
        "INSERT INTO qiita.feature_genome (feature_idx, genome_idx)"
        " SELECT unnest($1::bigint[]), unnest($2::bigint[])"
        " ON CONFLICT DO NOTHING",
        feat_idxs,
        genome_idxs,
    )


def _validate_genome_map(duck: duckdb.DuckDBPyConnection, genome_map_path: Path) -> bool:
    """Fail-fast validation of the whole genome map before any DB write.

    Returns whether the map carries a `prep_sample_idx` column — external-only
    maps may omit it (treated as all-NULL). Raises ValueError if any
    `genome_source` is outside the GenomeSource vocabulary, or if the
    qiita-origin rule is violated (prep_sample_idx set iff genome_source='qiita').
    Also requires a non-NULL `read_id` on every row. Scans only, so a
    genome-scale map is never materialized.
    """
    columns = {
        c[0]
        for c in duck.execute(
            "SELECT * FROM read_parquet(?) LIMIT 0", [str(genome_map_path)]
        ).description
    }
    missing = {"read_id", "genome_source", "genome_source_id"} - columns
    if missing:
        raise ValueError(f"genome_map is missing required column(s): {sorted(missing)}")
    null_read_ids = duck.execute(
        "SELECT count(*) FROM read_parquet(?) WHERE read_id IS NULL", [str(genome_map_path)]
    ).fetchone()[0]
    if null_read_ids:
        raise ValueError(f"genome_map has {null_read_ids} row(s) with a NULL read_id")
    has_prep = "prep_sample_idx" in columns
    prep_expr = "prep_sample_idx" if has_prep else "CAST(NULL AS BIGINT)"
    combos = duck.execute(
        f"SELECT DISTINCT genome_source, (({prep_expr}) IS NOT NULL) AS has_prep"
        " FROM read_parquet(?)",
        [str(genome_map_path)],
    ).fetchall()

    allowed = {s.value for s in GenomeSource}
    bad_vocab = {src for src, _ in combos if src not in allowed}
    if bad_vocab:
        raise ValueError(
            "genome_map has genome_source value(s) outside the allowed "
            f"vocabulary {sorted(allowed)}: {sorted(str(s) for s in bad_vocab)}"
        )
    # Reached only when every source is valid (so no NULL sources here).
    bad_origin = sorted({src for src, has in combos if (src == GenomeSource.QIITA.value) != has})
    if bad_origin:
        raise ValueError(
            "genome_map violates the qiita-origin rule (prep_sample_idx is set "
            f"iff genome_source='qiita'); offending source(s): {bad_origin}"
        )
    return has_prep


def _check_genome_map(genome_map_path: Path, manifest_path: Path, scope: str) -> bool:
    """Validate the genome map and its read_id overlap with the FASTA manifest;
    returns whether it carries `prep_sample_idx`.

    No overlap raises. Partial overlap only warns, since a map may legitimately
    cover a subset of the reads (e.g. amplicon mixed with full genomes).
    Blocking; the caller runs it off the event loop.
    """
    with duckdb_connect() as duck:
        duck.execute(f"SET temp_directory='{validate_parquet_path(manifest_path.parent)}'")
        has_prep = _validate_genome_map(duck, genome_map_path)
        map_read_ids, unmatched = duck.execute(
            "SELECT count(*), count(*) FILTER (WHERE m.read_id IS NULL)"
            " FROM read_parquet(?) AS g"
            " LEFT JOIN read_parquet(?) AS m ON g.read_id = m.read_id",
            [str(genome_map_path), str(manifest_path)],
        ).fetchone()
        if map_read_ids == 0:
            raise ValueError("genome map has no rows, so no genome would be associated")
        if not unmatched:
            return has_prep
        examples = ", ".join(
            read_id
            for (read_id,) in duck.execute(
                "SELECT g.read_id FROM read_parquet(?) AS g"
                " ANTI JOIN read_parquet(?) AS m ON g.read_id = m.read_id"
                " ORDER BY g.read_id LIMIT ?",
                [str(genome_map_path), str(manifest_path), _GENOME_MAP_UNMATCHED_EXAMPLES],
            ).fetchall()
        )
    if unmatched == map_read_ids:
        raise ValueError(
            f"genome map: none of its {map_read_ids} read_id(s) is a sequence ID in the "
            f"reference FASTA (e.g. {examples}), so no genome would be associated"
        )
    _log.warning(
        "%s: %d of %d genome-map read_id(s) are not sequence IDs in the reference FASTA "
        "and get no genome association (e.g. %s)",
        scope,
        unmatched,
        map_read_ids,
        examples,
    )
    return has_prep


class GenomeLinkConflict(ValueError):
    """A genome map names an already-linked sequence only under genome names it is not
    linked to. Raised before any link of the map is written."""


async def _refuse_genome_link_conflicts(
    pool: asyncpg.Pool,
    duck: duckdb.DuckDBPyConnection,
    load_sql: str,
    load_params: list[str],
) -> None:
    """Raise `GenomeLinkConflict` when some sequence of this load already has
    `qiita.feature_genome` links and none of them names a genome this load gives it.

    `qiita.feature_genome` is shared by every reference: `feature_idx` is the sequence's
    content hash, so a second reference holding the same sequence links it again, and
    every reference's genome map returns every genome the sequence is linked to. A
    second name for one organism (`G000006865` beside `GCA_G000006865`) therefore splits
    each read on that sequence between two rows of a feature table. A sequence may still
    belong to two genomes (a plasmid): a load that names one genome the sequence already
    has passes, and can add others. A load that resumes after a partial write also
    passes, since the links it wrote name its own genomes.

    The load's links are staged into a temporary table on one connection and compared
    there, so a genome-scale map is never held in Python.
    """
    batches = converted_batches(
        duck,
        f"SELECT DISTINCT feature_idx, genome_source, genome_source_id, read_id FROM ({load_sql})",
        load_params,
        _CHUNK_SIZE,
        pa.RecordBatch.to_pydict,
    )
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "CREATE TEMP TABLE genome_link_load (feature_idx BIGINT NOT NULL,"
            " source TEXT NOT NULL, source_id TEXT NOT NULL, read_id TEXT NOT NULL)"
            " ON COMMIT DROP"
        )
        async for cols in batches:
            await conn.execute(
                "INSERT INTO genome_link_load"
                " SELECT * FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[])",
                cols["feature_idx"],
                cols["genome_source"],
                cols["genome_source_id"],
                cols["read_id"],
            )
        await conn.execute("CREATE INDEX ON genome_link_load (feature_idx)")
        await conn.execute("ANALYZE genome_link_load")
        rows = await conn.fetch(
            "WITH linked AS ("
            "  SELECT fg.feature_idx, g.source, g.source_id"
            "  FROM qiita.feature_genome fg JOIN qiita.genome g USING (genome_idx)"
            "  WHERE EXISTS (SELECT 1 FROM genome_link_load l"
            "                WHERE l.feature_idx = fg.feature_idx)"
            "), conflicting AS ("
            "  SELECT DISTINCT l.feature_idx FROM genome_link_load l"
            "  WHERE EXISTS (SELECT 1 FROM linked k WHERE k.feature_idx = l.feature_idx)"
            "  AND NOT EXISTS (SELECT 1 FROM genome_link_load l2 JOIN linked k"
            "                  ON k.feature_idx = l2.feature_idx AND k.source = l2.source"
            "                  AND k.source_id = l2.source_id"
            "                  WHERE l2.feature_idx = l.feature_idx)"
            ")"
            " SELECT count(*) OVER () AS total, c.feature_idx,"
            "  (SELECT min(l.read_id) FROM genome_link_load l"
            "   WHERE l.feature_idx = c.feature_idx) AS read_id,"
            "  (SELECT array_agg(DISTINCT l.source || ':' || l.source_id)"
            "   FROM genome_link_load l WHERE l.feature_idx = c.feature_idx) AS loaded,"
            "  (SELECT array_agg(DISTINCT k.source || ':' || k.source_id)"
            "   FROM linked k WHERE k.feature_idx = c.feature_idx) AS existing"
            " FROM conflicting c ORDER BY c.feature_idx LIMIT $1",
            _GENOME_LINK_CONFLICT_EXAMPLES,
        )
    if rows:
        raise GenomeLinkConflict(_genome_link_conflict_message(rows))


def _genome_link_conflict_message(rows: list) -> str:
    """The refusal for `rows`, each with `total`, `read_id`, `loaded` and `existing`.

    The examples take at most `_GENOME_LINK_CONFLICT_EXAMPLE_CHARS`; the first is
    always listed, cut to that length if it is longer on its own."""
    listed: list[str] = []
    for r in rows:
        example = (
            f"{r['read_id']}: map says {sorted(r['loaded'])},"
            f" already linked to {sorted(r['existing'])}"
        )
        if not listed:
            listed.append(example[:_GENOME_LINK_CONFLICT_EXAMPLE_CHARS])
            continue
        if sum(len(e) + 2 for e in listed) + len(example) > _GENOME_LINK_CONFLICT_EXAMPLE_CHARS:
            break
        listed.append(example)
    examples = "; ".join(listed)
    return (
        f"genome_map links {rows[0]['total']} sequence(s) that are already linked to"
        f" genomes only under other genome names, which would give each a second genome"
        f" in every reference that holds it and split its reads between them. Rename"
        f" them in the genome map to the names they already carry, or, if the new names"
        f" are intended (a sequence shared by two organisms), load again with"
        f" --allow-genome-conflicts and --reference-idx set to the reference_idx this"
        f" load printed. First {len(listed)}, by FASTA header: {examples}"
    )


async def _associate_genomes(
    pool: asyncpg.Pool,
    manifest_path: Path,
    genome_map_path: Path,
    feature_map_path: Path,
    *,
    has_prep: bool,
    allow_genome_conflicts: bool = False,
) -> None:
    """Write qiita.feature_genome (and qiita.genome) rows for `genome_map_path`.

    DuckDB JOINs the manifest (read_id → sequence_hash) against genome_map
    (read_id → genome_source, genome_source_id[, prep_sample_idx]) on read_id,
    and against the already-written feature_map (sequence_hash → feature_idx) on
    sequence_hash — so feature_idx is resolved set-side in DuckDB rather than
    from an in-memory Python mapping. Rows whose read_id isn't in the manifest
    are dropped by the INNER JOIN (see `_check_genome_map`). Streamed in
    `_CHUNK_SIZE` batches so a genome-scale map never materializes in Python.

    `has_prep` is `_check_genome_map`'s result; `mint_features` runs that check
    before minting. Unless `allow_genome_conflicts`, `_refuse_genome_link_conflicts`
    runs before the first link is written.
    """
    with duckdb_connect() as duck:
        prep_select = "g.prep_sample_idx" if has_prep else "CAST(NULL AS BIGINT) AS prep_sample_idx"
        sources = [str(manifest_path), str(genome_map_path), str(feature_map_path)]
        joined = (
            "SELECT fm.feature_idx, g.genome_source, g.genome_source_id, {prep}, m.read_id"
            " FROM read_parquet(?) AS m"
            " JOIN read_parquet(?) AS g USING (read_id)"
            " JOIN read_parquet(?) AS fm USING (sequence_hash)"
        )
        # A session lock on a connection of its own: the check and each batch of
        # links commit in transactions of their own, which a transaction lock
        # cannot span. When an unlock does not run (a cancel), the pool's reset of
        # the released connection frees it; an integration test pins that.
        async with pool.acquire() as lock_conn:
            waited = False
            while not await lock_conn.fetchval(
                "SELECT pg_try_advisory_lock($1)", _GENOME_LINK_ADVISORY_LOCK_KEY
            ):
                if not waited:
                    _log.info("waiting for another reference load to finish its genome links")
                    waited = True
                await asyncio.sleep(_GENOME_LINK_LOCK_POLL_SECONDS)
            try:
                if not allow_genome_conflicts:
                    await _refuse_genome_link_conflicts(
                        pool, duck, joined.format(prep=prep_select), sources
                    )
                batches = converted_batches(
                    duck,
                    joined.format(prep=prep_select),
                    sources,
                    _CHUNK_SIZE,
                    pa.RecordBatch.to_pydict,
                )
                async for cols in batches:
                    async with pool.acquire() as conn, conn.transaction():
                        await _write_genome_associations(
                            conn,
                            cols["feature_idx"],
                            cols["genome_source"],
                            cols["genome_source_id"],
                            cols["prep_sample_idx"],
                        )
            finally:
                await lock_conn.execute(
                    "SELECT pg_advisory_unlock($1)", _GENOME_LINK_ADVISORY_LOCK_KEY
                )


async def _write_membership_rows(
    conn: asyncpg.Connection,
    reference_idx: int,
    feature_idxs: list[int],
    accessions: list[str | None],
) -> int:
    """INSERT ... RETURNING for one chunk; returns count of newly-linked rows.

    `accessions[i]` is the representative source accession (FASTA-header
    read_id) for `feature_idxs[i]`, stored on the membership row so a reference
    names each feature by its own header — the same feature bytes can carry a
    different accession in a different reference.

    Wraps asyncpg.ForeignKeyViolationError into a ValueError so the public
    `write_membership` surfaces a structured error instead of letting the
    asyncpg exception leak to callers.
    """
    if not feature_idxs:
        return 0
    try:
        rows = await conn.fetch(
            "INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
            " SELECT $1, m.feature_idx, m.accession"
            " FROM unnest($2::bigint[], $3::text[]) AS m(feature_idx, accession)"
            " ON CONFLICT DO NOTHING"
            " RETURNING feature_idx",
            reference_idx,
            feature_idxs,
            accessions,
        )
    except asyncpg.ForeignKeyViolationError as exc:
        raise ValueError("One or more feature_idx values do not exist in qiita.feature") from exc
    return len(rows)


def _do_action(
    action_type: str,
    data_plane_url: str,
    token: bytes,
    timeout_seconds: float | None = None,
) -> list:
    """Synchronous gRPC DoAction against the data plane. Every CP-side DoAction
    primitive differs only by action name, so they share this one
    client-open/call/collect body: the single place the Flight client is
    constructed, hence the single place to add TLS or error mapping later.

    Blocking, so callers reach it off the event loop through
    `auth.tickets.run_signed_flight_call`, which also mints the token on the
    worker rather than before the hop.

    `timeout_seconds` bounds the Flight call: a hung-but-reachable data plane
    raises FlightTimedOutError (a FlightError subclass) instead of blocking
    forever. The exclusion sync passes it because it makes the call load-bearing
    under a global advisory lock — see sync_reference_exclusion_data.

    A busy refusal is re-raised as FlightUnavailableError with its text intact, so
    the primitives' documented "raises FlightError on data-plane failure" holds for
    it too; pyarrow raises it as ArrowInvalid (see `qiita_common.data_plane_errors`)."""
    options = (
        _flight.FlightCallOptions(timeout=timeout_seconds) if timeout_seconds is not None else None
    )
    try:
        with _flight.FlightClient(data_plane_url) as client:
            return list(client.do_action(_flight.Action(action_type, token), options=options))
    except pa.ArrowInvalid as exc:
        if not is_data_plane_busy(exc):
            raise
        raise _flight.FlightUnavailableError(str(exc)) from exc


# =============================================================================
# Public primitives — exposed through LIBRARY by name
# =============================================================================


async def mint_features(
    pool: asyncpg.Pool,
    manifest_path: Path,
    output_dir: Path,
    genome_map_path: Path | None = None,
    output_basename: str = MINT_FEATURES_OUTPUT_BASENAME,
    scope: str = "mint-features",
    allow_genome_conflicts: bool = False,
) -> tuple[Path, int, int]:
    """Mint feature_idx values for sequence hashes in a manifest Parquet file.

    `manifest_path` points to a Parquet file with a `sequence_hash` column
    (UUIDs). The function streams it via DuckDB in `_MINT_CHUNK_SIZE` batches,
    upserts qiita.feature per batch, and writes a `feature_map.parquet` into
    `output_dir` with columns (sequence_hash UUID, feature_idx BIGINT).

    Streaming is deliberate: this primitive runs in-process on the control
    plane's single event loop, so it must never materialize the whole hash
    set (a genome-scale reference is tens of millions of rows). Each batch is
    bounded, the per-batch upsert `await`s, and the manifest read
    (`converted_batches`), the per-batch feature_map insert and the final Parquet
    write run in a worker thread (`run_on_connection`).
    Mirrors the streaming contract `write_membership` already follows.

    Returns (feature_map_path, minted, reused). `minted` counts novel
    rows inserted; `reused` counts pre-existing rows. Idempotent:
    qiita.feature uses ON CONFLICT DO NOTHING, so resubmitting after a
    partial-batch failure converges, and the feature_map is de-duplicated to
    one row per sequence_hash (identical sequences validly repeat in a
    manifest under distinct read_ids).

    Reference-agnostic — the mint operation does not touch any reference
    table.

    If `genome_map_path` is supplied, qiita.feature_genome rows are also
    written for each entry in that Parquet. Schema:
    `(read_id TEXT, genome_source TEXT, genome_source_id TEXT)`, JOINed on the
    manifest's read_id. `_check_genome_map` runs before anything is minted: a map
    matching no read_id raises ValueError, and a partial match logs a warning
    tagged with `scope`. A map that names an already-linked sequence only under other
    genome names raises `GenomeLinkConflict` before any link is written, unless
    `allow_genome_conflicts`.
    """
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")
    if genome_map_path is not None and not genome_map_path.exists():
        raise FileNotFoundError(f"Genome map not found: {genome_map_path}")
    has_prep = False
    if genome_map_path is not None:
        has_prep = await asyncio.to_thread(_check_genome_map, genome_map_path, manifest_path, scope)
    output_dir.mkdir(parents=True, exist_ok=True)
    feature_map_path = output_dir / output_basename

    total_minted = 0
    total_reused = 0
    # Two connections: `read_conn` streams the manifest while `write_conn`
    # holds the feature_map temp table and the final COPY. Separate so the
    # open manifest reader and the per-batch INSERTs don't contend on one
    # connection's single in-flight query. `temp_directory` lets write_conn
    # spill the temp table to the per-attempt workspace under memory pressure
    # rather than growing unbounded in the CP's RAM.
    read_conn = duckdb_connect()
    write_conn = duckdb_connect()
    try:
        # ROW_GROUP_SIZE_BYTES in PARQUET_OPTS_TRANSFER requires
        # preserve_insertion_order=false (DuckDB errors at bind time
        # otherwise). The COPY's explicit ORDER BY still clusters each row
        # group tightly by feature_idx — which is what row-group pushdown reads.
        write_conn.execute("SET preserve_insertion_order=false")
        write_conn.execute(f"SET temp_directory='{validate_parquet_path(output_dir)}'")
        write_conn.execute("CREATE TEMP TABLE feature_map (sequence_hash UUID, feature_idx BIGINT)")

        # No ORDER BY on the read: minting is order-independent (per-hash
        # upsert), and an ORDER BY would force a full blocking sort before the
        # first batch, defeating the streaming. The output is separately
        # ordered by feature_idx at COPY time.
        batches = converted_batches(
            read_conn,
            "SELECT sequence_hash FROM read_parquet(?)",
            [str(manifest_path)],
            _MINT_CHUNK_SIZE,
            lambda batch: [
                FeatureHashEntry(sequence_hash=h) for h in batch.column("sequence_hash").to_pylist()
            ],
        )
        async for entries in batches:
            async with pool.acquire() as conn, conn.transaction():
                chunk_mapping, minted, reused = await _mint_chunk(conn, entries)
            total_minted += minted
            total_reused += reused
            # `chunk_mapping` is keyed by unique sequence_hash, so within-batch
            # duplicates collapse here; cross-batch duplicates are collapsed by
            # SELECT DISTINCT at COPY time below.
            if chunk_mapping:
                await run_on_connection(
                    write_conn,
                    lambda: _append_arrow(
                        write_conn, "feature_map", _feature_map_batch(chunk_mapping)
                    ),
                )

        out = validate_parquet_path(feature_map_path)
        # DISTINCT + sort + Parquet encode. An empty manifest yields zero rows and a
        # valid empty Parquet here.
        await run_on_connection(
            write_conn,
            write_conn.execute,
            "COPY (SELECT DISTINCT sequence_hash, feature_idx FROM feature_map "
            f"      ORDER BY feature_idx) TO '{out}' ({PARQUET_OPTS_TRANSFER})",
        )
    finally:
        read_conn.close()
        write_conn.close()

    if genome_map_path is not None:
        await _associate_genomes(
            pool,
            manifest_path,
            genome_map_path,
            feature_map_path,
            has_prep=has_prep,
            allow_genome_conflicts=allow_genome_conflicts,
        )

    return feature_map_path, total_minted, total_reused


async def mint_annotation_features(
    pool: asyncpg.Pool,
    reference_idx: int,
    annotation_manifest_path: Path,
    feature_map_path: Path,
    output_dir: Path,
) -> tuple[Path, Path, int, int]:
    """Mint the identifiers an annotated interval needs, and record the reference's
    claim on them.

    Three things get minted or resolved here, and they are different kinds of identity:

    * a **feature_idx** per interval, from the canonical hash of its EXTRACTED
      sub-sequence. This is the identity of the interval's BYTES. Two occurrences with
      byte-identical bases legitimately share one — a bacterial 16S occurs in 5-7
      identical copies — and an insert also ingested standalone deduplicates onto the
      same feature_idx lake-wide, for free.
    * an **annotation_idx** per interval, minted against the annotation's NATURAL key
      (parent + window + type + strand). This is the identity of the OCCURRENCE, and it
      is what the lake rows and the term links point at. Deliberately not the GFF3 `ID`,
      which the spec permits to repeat across the lines of a discontinuous feature (NCBI's
      E. coli RefSeq has 20 such repeats) and which may be absent entirely.
    * an **annotation_term_idx** per (system, system_id) cross-reference. This is the
      identity of the MEANING — '16S rRNA / RF00177' — shared across every occurrence and
      every reference that observes it.

    The step's OUTPUT is `annotation_map.parquet` — natural key → annotation_idx, with
    the interval's feature_idx and its parent's alongside — which `reference_load` joins
    so that every lake row carries the annotation_idx of its Postgres claim.
    (`mint_features` writes its usual sequence_hash → feature_idx map on the way, into the
    same workspace; it is an intermediate of the mint, not a consumed artifact.)

    **Why the claim rows must exist at all.** Annotated intervals are deliberately NOT in
    reference_membership (membership is what gets INDEXED, and reads align to the parent,
    never to the bare insert), so without a claim row `delete_reference_cascade` cannot
    see them and every annotated feature would survive `DELETE /reference/{idx}` forever
    while the data plane deleted its lake rows. Full rationale in the
    `20260713020000_reference_annotation.sql` migration header.

    `feature_map_path` is the SEQUENCE side's map, read only to resolve each interval's
    `parent_feature_idx` — the manifest carries the parent's `sequence_hash`, so this is
    a fixed-width UUID join rather than one through a VARCHAR read_id.

    Deliberately no `genome_map_path`: an interval is not a genome.

    Returns (annotation_map_path, minted, reused). Idempotent for the same reasons
    `mint_features` is — every write below upserts.
    """
    annotation_feature_map_path, minted, reused = await mint_features(
        pool,
        annotation_manifest_path,
        output_dir,
        output_basename=MINT_ANNOTATION_FEATURES_OUTPUT_BASENAME,
    )
    annotation_map_path = await _write_annotation_claims(
        pool,
        reference_idx,
        annotation_manifest_path=annotation_manifest_path,
        annotation_feature_map_path=annotation_feature_map_path,
        feature_map_path=feature_map_path,
        output_dir=output_dir,
    )
    await _write_annotation_terms(
        pool,
        reference_idx,
        annotation_manifest_path=annotation_manifest_path,
        feature_map_path=feature_map_path,
    )
    return annotation_map_path, minted, reused


async def _write_annotation_claims(
    pool: asyncpg.Pool,
    reference_idx: int,
    *,
    annotation_manifest_path: Path,
    annotation_feature_map_path: Path,
    feature_map_path: Path,
    output_dir: Path,
) -> Path:
    """UPSERT one `qiita.reference_annotation` row per interval and write the resulting
    natural-key → annotation_idx map to `annotation_map.parquet`.

    The UPSERT is `ON CONFLICT (natural key) DO UPDATE`, not `DO NOTHING`: a re-ingest of
    the same reference must return the EXISTING annotation_idx for every row, and
    `DO NOTHING` returns nothing for the rows that conflicted — which would silently leave
    them out of the map and out of the lake.

    A row whose interval or parent cannot be resolved off the feature maps is a hard
    error, not a skip: it would mean the GFF named a sequence the FASTA never hashed,
    which `hash_sequences` already rejects — reaching here means the manifests disagree,
    and the honest outcome is a failed ticket rather than a silently under-claimed
    reference that later leaks features on delete.

    **The zero-annotation early-out is not an optimization, it is the common path.** Every
    reference-add reaches here, and almost none carry a GFF3. The join below would
    hash-build `feature_map.parquet` as its build side — the WHOLE reference, even against
    an empty annotation manifest — inside the control-plane process, on the event loop.
    Measured: ~200 ms and ~1 GB of un-spillable RSS at 20M features. The `count(*)` that
    avoids it is a Parquet footer read, sub-millisecond at any scale.

    Streaming + `to_thread` for the same reason `mint_features` does it: this runs
    in-process on the CP's single event loop, and the `--gff` contract advertises a
    genome's gene coordinates — a eukaryotic GFF3 is millions of rows, not the handful a
    plasmid map carries.
    """
    out_path = output_dir / MINT_ANNOTATION_MAP_OUTPUT_BASENAME
    read_conn = duckdb_connect()
    write_conn = duckdb_connect()
    try:
        # ROW_GROUP_SIZE_BYTES in PARQUET_OPTS_TRANSFER requires preserve_insertion_order=false —
        # DuckDB errors at BIND time otherwise, so this fires on the zero-annotation
        # write too (i.e. on every reference-add, GFF3 or not). Same rule as
        # mint_features' write connection; the COPY's explicit ORDER BY is what actually
        # clusters the row groups.
        write_conn.execute("SET preserve_insertion_order=false")
        write_conn.execute(
            "CREATE TABLE annotation_map ("
            "  annotation_idx BIGINT, feature_idx BIGINT, parent_feature_idx BIGINT,"
            "  position BIGINT, stop_position BIGINT,"
            "  annotation_type VARCHAR, strand VARCHAR"
            ")"
        )

        # Footer-only count first: on the no-GFF path this is the entire cost. The empty
        # map is still WRITTEN — reference_load binds it unconditionally, so an absent
        # file is a FileNotFoundError, not an absent annotation set.
        [(expected,)] = read_conn.execute(
            "SELECT count(*) FROM read_parquet(?)", [str(annotation_manifest_path)]
        ).fetchall()
        if expected == 0:
            _copy_annotation_map(write_conn, out_path)
            return out_path

        read_conn.execute("SET preserve_insertion_order=false")
        batches = converted_batches(
            read_conn,
            "SELECT afm.feature_idx, "
            "       fm.feature_idx AS parent_feature_idx, "
            "       am.position, am.stop_position, am.annotation_type, am.strand, "
            "       am.annotation_id, am.score, am.phase "
            "FROM read_parquet(?) am "
            "JOIN read_parquet(?) afm ON afm.sequence_hash = am.sequence_hash "
            "JOIN read_parquet(?) fm ON fm.sequence_hash = am.parent_sequence_hash",
            [
                str(annotation_manifest_path),
                str(annotation_feature_map_path),
                str(feature_map_path),
            ],
            _CHUNK_SIZE,
            pa.RecordBatch.to_pydict,
        )

        resolved = 0
        async for cols in batches:
            resolved += len(cols["feature_idx"])
            async with pool.acquire() as conn, conn.transaction():
                rows = await conn.fetch(
                    "INSERT INTO qiita.reference_annotation"
                    " (reference_idx, feature_idx, parent_feature_idx, position,"
                    "  stop_position, annotation_type, strand, annotation_id, score, phase)"
                    " SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::bigint[],"
                    "                          $5::bigint[], $6::text[], $7::text[],"
                    "                          $8::text[], $9::double precision[],"
                    "                          $10::smallint[])"
                    " ON CONFLICT ON CONSTRAINT reference_annotation_natural_key"
                    " DO UPDATE SET annotation_id = EXCLUDED.annotation_id,"
                    "               score = EXCLUDED.score,"
                    "               phase = EXCLUDED.phase"
                    " RETURNING annotation_idx, feature_idx, parent_feature_idx, position,"
                    "           stop_position, annotation_type, strand",
                    reference_idx,
                    cols["feature_idx"],
                    cols["parent_feature_idx"],
                    cols["position"],
                    cols["stop_position"],
                    cols["annotation_type"],
                    cols["strand"],
                    cols["annotation_id"],
                    cols["score"],
                    cols["phase"],
                )
            await run_on_connection(
                write_conn,
                lambda: _append_arrow(
                    write_conn,
                    "annotation_map",
                    pa.table({c: [r[c] for r in rows] for c in _ANNOTATION_MAP_COLUMNS}),
                ),
            )

        # An unresolvable interval (or parent) means the manifests disagree — the join
        # dropped a row. Fail rather than under-claim: an unclaimed annotated feature is
        # exactly the leak the claim table exists to close.
        if resolved != expected:
            raise ValueError(
                f"reference {reference_idx}: resolved {resolved} annotation claim(s) from "
                f"{expected} annotation(s) — an interval's feature_idx or its parent's "
                "could not be resolved from the feature maps"
            )
        await run_on_connection(write_conn, _copy_annotation_map, write_conn, out_path)
    finally:
        read_conn.close()
        write_conn.close()
    return out_path


def _copy_annotation_map(write_conn: duckdb.DuckDBPyConnection, out_path: Path) -> None:
    out = validate_parquet_path(out_path)
    write_conn.execute(
        f"COPY (SELECT * FROM annotation_map ORDER BY annotation_idx) "
        f"TO '{out}' ({PARQUET_OPTS_TRANSFER})"
    )


async def _links_exist(conn: asyncpg.Connection, reference_idx: int) -> bool:
    """Does this reference already have ANY annotation-term link? Distinguishes a re-run
    (every link already present, so `ON CONFLICT DO NOTHING` writes zero) from a genuinely
    unresolvable batch (a first run that wrote zero because nothing joined)."""
    return bool(
        await conn.fetchval(
            "SELECT EXISTS ("
            "  SELECT 1 FROM qiita.annotation_to_term l"
            "  JOIN qiita.reference_annotation ra ON ra.annotation_idx = l.annotation_idx"
            "  WHERE ra.reference_idx = $1)",
            reference_idx,
        )
    )


def _exploded_xref_cte() -> str:
    """CTE projecting one row per (annotation, cross-reference) pair out of the manifest.

    A GFF3 packs the cross-references of one feature into a single COMMA-SEPARATED
    attribute value (`Dbxref=ASAP:ABE-0000006,ECOCYC:EG11277,GeneID:944742`), so the
    unnest here is what turns one interval into the several terms it actually asserts —
    the thing a single annotation → term FK could not have represented.

    Each entry splits on its FIRST colon only: the system itself may contain one
    (`UniProtKB/Swiss-Prot:P0AD86` is system `UniProtKB/Swiss-Prot`, id `P0AD86`).
    """
    xref = ", ".join(f"am.attributes['{k}']" for k in _GFF_XREF_KEYS)
    definition = ", ".join(f"am.attributes['{k}']" for k in _GFF_DEFINITION_KEYS)
    return (
        "WITH raw AS ("
        "  SELECT fm.feature_idx AS parent_feature_idx, "
        "         am.position, am.stop_position, am.annotation_type, am.strand, "
        f"        coalesce({definition}) AS definition, "
        f"        unnest(str_split(coalesce({xref}), ',')) AS entry "
        "  FROM read_parquet(?) am "
        "  JOIN read_parquet(?) fm ON fm.sequence_hash = am.parent_sequence_hash "
        f" WHERE coalesce({xref}) IS NOT NULL"
        "), "
        "exploded AS ("
        "  SELECT parent_feature_idx, position, stop_position, annotation_type, strand, "
        "         definition, "
        "         trim(split_part(entry, ':', 1)) AS system, "
        # Everything AFTER the first colon — `split_part(.., 2)` would truncate an id
        # that itself contains one, and a system like UniProtKB/Swiss-Prot pairs with ids
        # that do.
        "         trim(substr(entry, strpos(entry, ':') + 1)) AS system_id "
        "  FROM raw "
        "  WHERE strpos(entry, ':') > 1"
        ") "
    )


def _term_grain_sql() -> str:
    """One row per DISTINCT (system, system_id) — the grain of `qiita.annotation_term`.

    **This grain is load-bearing, not a tidy-up.** Postgres raises `cardinality_violation`
    ("ON CONFLICT DO UPDATE command cannot affect row a second time") if a single INSERT
    proposes two rows with the same conflict key. Cross-references are cited by many
    annotations at once — an NCBI `gene` line and its `CDS` child both carry the same
    `GeneID:` — so a projection at the ANNOTATION grain hands the term UPSERT the same
    (system, system_id) twice and raises on any real GFF3.

    `max(definition)` collapses the group and is NOT arbitrary: within a batch the same
    accession is cited by rows that disagree about whether they carry a `product` at all
    (a RefSeq gene has none, its CDS child does), and `max` ignores NULLs — so the row
    that knows the meaning wins over the row that doesn't. The cross-BATCH case is
    handled by the coalesce in the UPSERT's DO UPDATE.
    """
    return (
        _exploded_xref_cte() + "SELECT system, system_id, max(definition) AS definition "
        "FROM exploded GROUP BY system, system_id"
    )


def _link_grain_sql() -> str:
    """One row per (annotation, term) link — the grain of `qiita.annotation_to_term`.

    Safe to leave at the annotation grain (unlike the term insert above) because the link
    INSERT is `ON CONFLICT DO NOTHING`, which tolerates duplicate proposed rows rather
    than raising.
    """
    return (
        _exploded_xref_cte()
        + "SELECT DISTINCT parent_feature_idx, position, stop_position, annotation_type, "
        "       strand, system, system_id FROM exploded"
    )


async def _write_annotation_terms(
    pool: asyncpg.Pool,
    reference_idx: int,
    *,
    annotation_manifest_path: Path,
    feature_map_path: Path,
) -> int:
    """UPSERT `qiita.annotation_term` and link it to each occurrence via
    `qiita.annotation_to_term`.

    A term is GLOBAL, deduplicated on (system, system_id) across every reference — the
    same way qiita.feature is global across every reference. '16S rRNA / RF00177' means
    the same thing whichever collection observed it, so the second reference to mention it
    reuses the first one's annotation_term_idx rather than minting a parallel row.

    `definition` is filled in on first sight and never overwritten with a NULL, because
    the row that teaches us the meaning may not be the first row that cites the
    accession (a RefSeq gene carries the xref but no `product`; its CDS child carries
    both).

    **Two passes, at two different grains, and they may not be merged.** The terms go in
    first, one row per (system, system_id) — see `_term_grain_sql`, where the grain is
    what keeps Postgres from raising `cardinality_violation` on a single UPSERT that
    proposes the same accession twice. The links follow, one row per (annotation, term),
    and can only be resolved once the terms they point at exist.

    Returns the number of (annotation, term) links written or already present.
    """
    read_conn = duckdb_connect()
    try:
        [(expected,)] = read_conn.execute(
            "SELECT count(*) FROM read_parquet(?)", [str(annotation_manifest_path)]
        ).fetchall()
        if expected == 0:
            return 0

        read_conn.execute("SET preserve_insertion_order=false")
        params = [str(annotation_manifest_path), str(feature_map_path)]

        # PASS 1 — the terms themselves.
        terms = converted_batches(
            read_conn, _term_grain_sql(), params, _CHUNK_SIZE, pa.RecordBatch.to_pydict
        )
        async for cols in terms:
            async with pool.acquire() as conn, conn.transaction():
                await conn.execute(
                    "INSERT INTO qiita.annotation_term (system, system_id, definition)"
                    " SELECT * FROM unnest($1::text[], $2::text[], $3::text[])"
                    " ON CONFLICT ON CONSTRAINT annotation_term_identity"
                    # Never overwrite a known meaning with a NULL: across batches, the row
                    # that carries the `product` may arrive after the row that doesn't.
                    " DO UPDATE SET definition ="
                    "     coalesce(qiita.annotation_term.definition, EXCLUDED.definition)",
                    cols["system"],
                    cols["system_id"],
                    cols["definition"],
                )

        # PASS 2 — the links, now that every term they name is resolvable.
        links = converted_batches(
            read_conn, _link_grain_sql(), params, _CHUNK_SIZE, pa.RecordBatch.to_pydict
        )
        linked = 0
        async for cols in links:
            async with pool.acquire() as conn, conn.transaction():
                # Resolve BOTH sides by their natural keys in one statement: the
                # occurrence by (reference, parent, window, type, strand) and the term by
                # (system, system_id). Nothing is carried across statements, so a retry
                # of this batch is a no-op rather than a duplicate-link risk.
                #
                # An INNER JOIN on both sides, so a link whose annotation or term cannot
                # be resolved is DROPPED rather than written half-formed — which is why
                # the caller asserts the count below rather than trusting it.
                written = int(
                    (
                        await conn.execute(
                            "INSERT INTO qiita.annotation_to_term"
                            " (annotation_idx, annotation_term_idx)"
                            " SELECT ra.annotation_idx, t.annotation_term_idx"
                            " FROM unnest($2::bigint[], $3::bigint[], $4::bigint[],"
                            "             $5::text[], $6::text[], $7::text[], $8::text[])"
                            "   AS i(parent_feature_idx, position, stop_position,"
                            "        annotation_type, strand, system, system_id)"
                            " JOIN qiita.reference_annotation ra"
                            "   ON ra.reference_idx = $1"
                            "  AND ra.parent_feature_idx = i.parent_feature_idx"
                            "  AND ra.position = i.position"
                            "  AND ra.stop_position = i.stop_position"
                            "  AND ra.annotation_type = i.annotation_type"
                            "  AND ra.strand = i.strand"
                            " JOIN qiita.annotation_term t"
                            "   ON t.system = i.system AND t.system_id = i.system_id"
                            " ON CONFLICT DO NOTHING",
                            reference_idx,
                            cols["parent_feature_idx"],
                            cols["position"],
                            cols["stop_position"],
                            cols["annotation_type"],
                            cols["strand"],
                            cols["system"],
                            cols["system_id"],
                        )
                    ).split()[-1]
                )
                # A re-ingest legitimately writes 0 (ON CONFLICT DO NOTHING), so only the
                # FIRST-run shortfall is detectable here — but a natural-key spelling that
                # drifts from the UPSERT's would silently resolve NOTHING on a first run,
                # leaving a reference whose annotations cite no terms at all. Catch that.
                proposed = len(cols["system"])
                if written == 0 and not await _links_exist(conn, reference_idx):
                    raise ValueError(
                        f"reference {reference_idx}: {proposed} annotation-term link(s) "
                        "resolved to nothing — the natural key used to look up an annotation "
                        "no longer matches the one it was minted against"
                    )
                linked += written
        return linked
    finally:
        read_conn.close()


# The join behind write-membership: reduce feature_map (sequence_hash ->
# feature_idx) + manifest (read_id -> sequence_hash) to one (feature_idx,
# accession) per feature. `min(read_id)` picks the lex-smallest FASTA header
# when identical bytes repeat under several headers — deterministic, and the
# same representative hash_sequences' DISTINCT-ON keeps for the stored chunks.
# feature_map's sequence_hashes ARE a subset of the manifest's today
# (mint_features derives feature_map FROM the manifest). The join is a LEFT JOIN
# from feature_map anyway, so if that invariant ever breaks (a filtered manifest,
# a reordered step, a future caller) the membership row is still written with a
# NULL accession — a silent DROPPED row (which would surface much later as a
# feature absent from shard planning and every membership-scoped DoGet) is the
# far worse failure. accession is nullable by design, so NULL is a legal value.
MEMBERSHIP_ACCESSION_JOIN_SQL = (
    "SELECT fm.feature_idx, min(m.read_id) AS accession"
    " FROM read_parquet(?) AS fm"
    " LEFT JOIN read_parquet(?) AS m ON fm.sequence_hash = m.sequence_hash"
    " GROUP BY fm.feature_idx"
)

# The two numbers the collapse report compares, from ONE scan of one narrow
# column. Manifest-only on purpose: it is the only form both callers can answer.
# `write_membership`'s join count would do for a reference, but
# `write_assembly_membership`'s is one row per (contig, bin) placement rather
# than per feature, so a shared helper cannot take a caller's count and mean the
# same thing by it.
MANIFEST_COLLAPSE_COUNTS_SQL = (
    "SELECT count(*) AS records, count(DISTINCT sequence_hash) AS features FROM read_parquet(?)"
)

# The manifest read_ids sharing one canonical hash, most-collapsed first — the
# diagnostic behind the collapse warning, run only once the counts disagree. The
# tiebreaker reads the list's own first element rather than adding a
# `min(read_id)` aggregate: `list(... ORDER BY read_id)` has already put it
# there, and every group ties at two members when the collapse is strand pairs.
MANIFEST_COLLAPSED_RECORDS_SQL = (
    "SELECT list(read_id ORDER BY read_id) AS read_ids"
    " FROM read_parquet(?)"
    " GROUP BY sequence_hash HAVING count(*) > 1"
    " ORDER BY count(*) DESC, read_ids[1]"
    " LIMIT ?"
)


def _warn_on_collapsed_records(scope: str, manifest_path: Path) -> int:
    """Warn when a manifest holds more records than it does distinct canonical
    hashes; return how many records were absorbed. `scope` names the thing being
    loaded, and leads the message.

    `canonical_sequence_hash_expr` folds case and strand, so two records that are
    one sequence in two cases, or exact reverse complements, mint a single
    feature_idx and only one of them is stored — `hash_sequences` and
    `assembly_hash` both keep the lex-smallest read_id via `DISTINCT ON
    (sequence_hash)`. The absorbed record leaves no other trace: the manifest is
    a workflow artifact and the dropped bytes never reach the lake.

    Reports that records share a hash, not why: the manifest carries
    `(read_id, sequence_hash, sequence_length_bp)` and no sequence, and an exact
    duplicate and a reverse-complement pair agree on both hash and length.
    Reading the submitted sequences is what separates them. For an assembly that
    also covers one contig placed in several bins, which repeats a hash under
    several synthetic read_ids and loses nothing (measured 0 across the deploy's
    assemblies, 2026-08-26). It warns rather than raising for the same reason:
    every one of those shapes is a valid submission.

    Blocking, and opens its own connection — the caller runs it off the event
    loop, after releasing its pooled one. `count(DISTINCT sequence_hash)` is the
    class of hash build `mint_annotation_features` measured at ~1 GB of RSS at
    20M features, so the connection gets a spill directory rather than relying on
    the aggregate staying small.
    """
    with duckdb_connect() as duck:
        duck.execute(f"SET temp_directory='{validate_parquet_path(manifest_path.parent)}'")
        records, features = duck.execute(
            MANIFEST_COLLAPSE_COUNTS_SQL, [str(manifest_path)]
        ).fetchone()
        collapsed = records - features
        if collapsed == 0:
            return 0
        # One past the cap, so a group beyond it is what marks the list truncated —
        # the record count alone cannot say, since a group of three contributes two
        # to `collapsed`.
        groups = duck.execute(
            MANIFEST_COLLAPSED_RECORDS_SQL,
            [str(manifest_path), MAX_REPORTED_IDS + 1],
        ).fetchall()
    elided = " (truncated)" if len(groups) > MAX_REPORTED_IDS else ""
    listed = "; ".join(", ".join(read_ids) for (read_ids,) in groups[:MAX_REPORTED_IDS])
    _log.warning(
        "%s: %s submitted record(s) collapsed to %s feature(s) — %s record(s) are absent. "
        "Records sharing a canonical hash: %s%s",
        scope,
        records,
        features,
        collapsed,
        listed,
        elided,
    )
    return collapsed


async def write_membership(
    pool: asyncpg.Pool,
    reference_idx: int,
    manifest_path: Path,
    feature_map_path: Path,
) -> tuple[int, int]:
    """Link already-minted feature_idx values to a reference, tagging each with
    its representative source accession.

    `feature_map_path` is a Parquet with `(sequence_hash, feature_idx)` (the
    output of `mint_features`); `manifest_path` is the hash_sequences manifest
    `(read_id, sequence_hash, ...)`. DuckDB joins them on `sequence_hash` and
    reduces to one `(feature_idx, accession)` per feature via
    `MEMBERSHIP_ACCESSION_JOIN_SQL`, read chunked via the Arrow reader and
    bulk-inserted into qiita.reference_membership — never materializing the
    full list in Python.

    Returns (linked, already_linked). Idempotent. Raises ValueError if any
    feature_idx is missing from qiita.feature (FK violation surfaced as a
    structured error).

    Reports a canonical-hash collapse (`_warn_on_collapsed_records`) from the
    manifest it already holds: one row per distinct read_id — `hash_sequences`
    groups by it, and `stage_local_fasta` rejects a repeated FASTA header, so one
    row is one submitted record on that path. `hash_sequences` is where the drop
    happens and would report it from its own SLURM allocation; reporting here
    instead puts the warning in the control plane's journal beside the rest of
    the load, and gives it a reference to name.
    """
    for label, path in [("manifest", manifest_path), ("feature_map", feature_map_path)]:
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")

    total_linked = 0
    total_seen = 0
    async with pool.acquire() as conn:
        with duckdb_connect() as duck:
            batches = converted_batches(
                duck,
                MEMBERSHIP_ACCESSION_JOIN_SQL,
                [str(feature_map_path), str(manifest_path)],
                _CHUNK_SIZE,
                pa.RecordBatch.to_pydict,
            )
            async for cols in batches:
                async with conn.transaction():
                    chunk_linked = await _write_membership_rows(
                        conn, reference_idx, cols["feature_idx"], cols["accession"]
                    )
                total_linked += chunk_linked
                total_seen += len(cols["feature_idx"])
    # Outside the pool and the reader: a report-only aggregate has no claim on a
    # pooled connection, and `mint_features` sets the precedent for keeping a
    # blocking DuckDB step off the loop the CP also serves its API from.
    await asyncio.to_thread(_warn_on_collapsed_records, f"reference {reference_idx}", manifest_path)
    return total_linked, total_seen - total_linked


async def write_shard_assignment(
    pool: asyncpg.Pool,
    reference_idx: int,
    shards: Sequence[Sequence[int]],
) -> int:
    """Record a shard planner's output onto qiita.reference_membership.shard_id.

    `shards[i]` is the list of feature_idx assigned to shard `i`; each listed
    feature's membership row for this reference is stamped with that shard index.
    A feature present in no shard list keeps `shard_id NULL` (e.g. a deferred
    16S / no-genome feature the current sharding pass does not cover).

    Clear-first: as the first statement in the transaction it NULLs every
    membership row's shard_id for this reference, then sets the new layout. So a
    re-plan that DROPS a feature (present before, absent now) leaves it NULL
    instead of carrying a stale shard_id from the prior plan — the persisted
    assignment always reflects exactly the passed `shards`.

    In the SAME transaction it also DELETEs this reference's per-shard
    `reference_index` rows (`shard_id IS NOT NULL`). Those rows are keyed on
    (reference_idx, index_type, fs_path) with a generation-independent fs_path, so
    a re-plan that reshuffles the lineage tiling would otherwise leave STALE
    prior-generation index rows on the books — and finalize_shard's completeness
    gate counts them, so a stale count could flip the reference `active` with the
    CURRENT generation's shards still unbuilt. Clearing them here re-scopes the
    gate to the current generation; the fanned-out build children re-register their
    rows as they actually complete. The whole-reference `rype_router` row
    (shard_id NULL) is owned by the parent's build_routing_index and is untouched.

    Idempotent and replay-safe: clear-then-set over one transaction, so
    re-running the same assignment sets the same values without error. Scoped to
    `reference_idx`, so a feature shared across references (same feature_idx) is
    stamped only for this reference's membership row. Batched in `_CHUNK_SIZE`
    slices so a GG2-scale reference doesn't send one giant array. Returns the
    total number of membership rows updated to a non-NULL shard (feature_idx
    values not in this reference's membership match nothing and are not counted;
    the clear-first NULLing is not counted).
    """
    total_updated = 0
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "UPDATE qiita.reference_membership SET shard_id = NULL WHERE reference_idx = $1",
            reference_idx,
        )
        # Generation-scope the completeness gate: drop this reference's per-shard
        # index rows so finalize_shard cannot mistake a stale prior-generation
        # count for the current one (see the docstring). Router row (shard_id NULL)
        # is left for the parent's build_routing_index to own.
        await conn.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1 AND shard_id IS NOT NULL",
            reference_idx,
        )
        # Flatten to a (feature_idx, shard_id) pair stream and apply one
        # set-based UPDATE...FROM unnest per _CHUNK_SIZE slice — a handful of
        # round-trips instead of one per shard. `itertools.islice` keeps only a
        # slice in memory at a time (the generator never materializes all pairs).
        # Each feature appears in exactly one shard because _compute_shards dedups
        # a many-to-many feature (shared plasmid) to its lowest shard_id, so no
        # pair targets a row twice. RETURNING preserves the count.
        pair_stream = (
            (feature_idx, shard_id)
            for shard_id, feature_idxs in enumerate(shards)
            for feature_idx in feature_idxs
        )
        while batch := list(itertools.islice(pair_stream, _CHUNK_SIZE)):
            rows = await conn.fetch(
                "UPDATE qiita.reference_membership rm SET shard_id = t.shard_id"
                " FROM unnest($1::bigint[], $2::int[]) AS t(feature_idx, shard_id)"
                " WHERE rm.reference_idx = $3 AND rm.feature_idx = t.feature_idx"
                " RETURNING rm.feature_idx",
                [feature_idx for feature_idx, _ in batch],
                [shard_id for _, shard_id in batch],
                reference_idx,
            )
            total_updated += len(rows)
    return total_updated


# Reads go through the exclusion-aware view; register-files still writes the raw
# base. `qiita_common.taxonomy` carries why, alongside the reduction that depends
# on it.
_REFERENCE_TAXONOMY_TABLE = TAXONOMY_SOURCE_TABLE


def _do_get_reference_taxonomy(data_plane_url: str, ticket_bytes: bytes, out_path: Path) -> Path:
    """Synchronous Flight DoGet of a reference's taxonomy rows, streamed to a
    Parquet at `out_path` (one row per feature: feature_idx + the eight rank
    columns). Runs in a thread executor (pyarrow.flight is sync); isolated as a
    module function so plan_shards's DB test can stub the whole seam.

    Streams via `.to_reader()` (not `read_all()`) so a GG2-scale taxonomy never
    fully materializes in memory. The writer is created from the stream schema
    up front, so an empty stream still writes a valid, correctly-typed Parquet
    (a reference with no taxonomy loaded → every genome sorts as unclassified)."""
    with (
        _flight.FlightClient(data_plane_url) as client,
        counted_doget(client, ticket_bytes, name=out_path.name) as reader,
    ):
        writer = pq.ParquetWriter(
            str(out_path), reader.schema, compression=PARQUET_COMPRESSION_INTERMEDIATE
        )
        try:
            for batch in reader:
                writer.write_batch(batch)
        finally:
            writer.close()
    return out_path


# The cursor that `_export_query_to_parquet` declares, one per transaction, and the
# statement that reads it in `_CHUNK_SIZE` batches.
_EXPORT_CURSOR = "qiita_export"
_EXPORT_FETCH_SQL = f"FETCH {_CHUNK_SIZE} FROM {_EXPORT_CURSOR}"


def _export_cursor_statement(sql: str) -> str:
    """The `DECLARE` that `_export_query_to_parquet` runs `sql` through. `sql` is
    interpolated, not bound: it is a module-level query constant, never request input.

    A SQL-level cursor rather than asyncpg's `conn.cursor()`. asyncpg's cursor is a
    protocol-level portal (Bind, then Execute with a row count), which Postgres plans
    as a plain query; a `DECLARE`d cursor is planned to return its first rows early
    (`cursor_tuple_fraction`,
    https://www.postgresql.org/docs/17/runtime-config-query.html#GUC-CURSOR-TUPLE-FRACTION).
    Where the plain plan ends in a blocking node, a HashAggregate or a full Sort, the
    portal's first fetch runs the whole query, and that fetch has to finish inside
    the pool's `command_timeout` (`db.get_pool`). Each `FETCH` here is its own
    statement under that timeout.

    Measured on the live DB on 2026-12-02 with the de novo genome-map export
    (`ASSEMBLY_MEMBER_GENOME_SQL`), 479 prep_samples, 1,600,032 rows, with
    qiita.assembly_membership (4.6 GB) dropped from the DB VM's page cache: through
    the portal, a Seq Scan and HashAggregate, the first fetch took 31.87 s of 32.46 s
    in total; through `DECLARE`, an Index Scan on the primary key and an Incremental
    Sort, the slowest fetch took 2.79 s. The whole export took 174.27 s through
    `DECLARE`, against 32.46 s through the portal. Warm, the first fetch took
    3.07 s through the portal and 0.02 s through `DECLARE`. Only that query was
    measured.
    """
    return f"DECLARE {_EXPORT_CURSOR} NO SCROLL CURSOR FOR {sql}"


async def _export_query_to_parquet(
    pool: asyncpg.Pool,
    *,
    sql: str,
    params: tuple,
    schema: pa.Schema,
    sink: Path | pa.NativeFile,
    compression: str = PARQUET_COMPRESSION_INTERMEDIATE,
) -> None:
    """`_export_query_to_parquet_on`, on a connection of its own from `pool`."""
    async with pool.acquire() as conn:
        await _export_query_to_parquet_on(
            conn, sql=sql, params=params, schema=schema, sink=sink, compression=compression
        )


async def _export_query_to_parquet_on(
    conn: asyncpg.Connection,
    *,
    sql: str,
    params: tuple,
    schema: pa.Schema,
    sink: Path | pa.NativeFile,
    compression: str = PARQUET_COMPRESSION_INTERMEDIATE,
) -> None:
    """Stream a query's rows to a Parquet at `sink` in `_CHUNK_SIZE` batches, on
    `conn`, in a transaction of its own (a savepoint when the caller holds one).

    A server-side cursor inside one transaction (`_export_cursor_statement` says why
    it is a SQL-level `DECLARE`), never `fetch()`-all: a GG2-scale
    reference has millions of members, and the point of this shape is that this
    process never holds the whole ROW SET. A `Path` sink also never holds the whole
    output; an in-memory sink holds the encoded body by construction, which is the
    trade its callers make deliberately.

    `schema` names the columns AND their order — each batch is read by name out of
    the records, so the query's own column order does not have to match. Creating the
    writer up front is what makes an EMPTY result still produce a valid, correctly
    typed Parquet rather than a zero-byte file `read_parquet` chokes on; every caller
    below depends on that.

    Cursor batches go through `RowGroupBuffer` rather than one row group per fetch.
    **It is a trade, not a free win**, measured through this function on two genome
    maps (buffered vs one row group per fetch):

    * 392,122 pairs — 3.48 MB body / ~100 MB peak, against 4.87 MB / ~40 MB.
      60 MB of Arrow to save 1.4 MB of wire.
    * 10,000,000 pairs — 80.6 MB body / ~379 MB peak, against 124.2 MB / ~324 MB.
      55 MB of Arrow to save 43.6 MB of wire.

    The memory cost is capped by the threshold while the wire saving keeps
    scaling, which is why the larger map is where this pays and the smaller one is
    where it is close to a wash.

    `sink` is a filesystem path for the workspace Parquets a compute job reads, or
    an in-memory `pa.BufferOutputStream` for the ones served as a REST body — one
    cursor loop for both, so the file a job consumes and the body a client consumes
    cannot be built two different ways. `compression` defaults to the intermediate
    codec, the right trade for a file read once by the next pipeline phase; the wire
    bodies pass the other one. `qiita_common.parquet` argues that split, once.
    """
    # Each batch's conversion and any row-group write (`add`, `flush`) and the
    # writer's close run in this export's one worker thread, so the event loop the
    # control plane serves from is free while they run; only the cursor's statements
    # are awaited on the loop. One worker runs them in submission order: if the
    # export is cancelled while a batch is in the thread, the close queues behind it
    # rather than running beside it. Not `miint.run_on_connection`'s gate and
    # interrupt: a pyarrow conversion or write has nothing to interrupt, and the
    # order of one private worker is all the close needs. A second cancellation
    # during the awaited close returns before it runs; `shutdown(wait=False)` leaves
    # the queued close to run (its default `cancel_futures=False`), after the task.
    loop = asyncio.get_running_loop()
    worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="parquet-export")
    writer = pq.ParquetWriter(
        str(sink) if isinstance(sink, Path) else sink, schema, compression=compression
    )
    try:
        buffer = RowGroupBuffer(writer)

        def add(batch: list[asyncpg.Record]) -> None:
            buffer.add(
                pa.table({name: [r[name] for r in batch] for name in schema.names}, schema=schema)
            )

        async with conn.transaction():
            await conn.execute(_export_cursor_statement(sql), *params)
            # Prepared here, not through `conn.fetch`: asyncpg's statement cache is
            # keyed by query text, and `_EXPORT_FETCH_SQL`'s text is the same for every
            # export, so a cached FETCH keeps the first export's columns and the next
            # export of a different shape fails to decode.
            fetch = await conn.prepare(_EXPORT_FETCH_SQL)
            while batch := await fetch.fetch():
                await loop.run_in_executor(worker, add, batch)
        await loop.run_in_executor(worker, buffer.flush)
    finally:
        try:
            await loop.run_in_executor(worker, writer.close)
        finally:
            worker.shutdown(wait=False)


async def export_member_genome(pool: asyncpg.Pool, reference_idx: int, out_path: Path) -> None:
    """Stream this reference's (feature_idx, genome_idx) pairs from Postgres to a
    Parquet at `out_path`. The INNER JOIN to feature_genome drops features with no
    genome, which is deliberate: no-genome features (16S / deferred) never enter a
    shard and keep shard_id NULL.

    The row set is `GENOME_MAP_PAIRS_SQL`, shared verbatim with the REST genome
    map: the compute side consumes this Parquet and a client consumes that map,
    so which features have genomes cannot be allowed to differ between them.
    """
    await _export_query_to_parquet(
        pool,
        sql="SELECT rm.feature_idx, fg.genome_idx" + GENOME_MAP_PAIRS_SQL,
        params=(reference_idx,),
        schema=pa.schema([("feature_idx", pa.int64()), ("genome_idx", pa.int64())]),
        sink=out_path,
    )


async def export_assembly_member_genome(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: list[int],
    processing_idx: int,
    out_path: Path,
) -> None:
    """Stream one assembly run's `(prep_sample_idx, feature_idx, genome_idx)` triples
    for a whole cohort from Postgres to a Parquet at `out_path`. The de novo arm's
    counterpart to `export_member_genome`.

    **Three columns, where the reference map has two.** A contig is content-addressed,
    so two cohort samples that assembled byte-identical contigs share one
    `feature_idx` under two genomes; the sample is what tells those rows apart, and a
    consumer joins on the pair. `qiita_common.analytic.reconcile` carries what goes
    wrong without it.

    DISTINCT for the reason `fetch_assembly_genome_map` is, and with the same limit:
    it collapses exact repeats, not a contig that belongs to two genomes of one run.

    The row set is `ASSEMBLY_GENOME_MAP_PAIRS_SQL`, shared verbatim with the REST map
    the client-side recipe reads, so the two drivers cannot disagree about which
    contigs have a genome. `fetch_assembly_run_genome` selects through the same
    predicate for the per-genome quality join, one projection up — that shares which
    GENOMES exist, not which contigs. That row set admits MAG and LCG rows only, so a
    contig can be absent from this map and present in `qiita.assembly_membership`.

    An empty result is a valid answer with two causes rather than one: a cohort that
    assembled nothing, and a cohort whose contigs are all UNBINNED (no circular
    contig, and no refined bin clearing DAS_Tool's threshold — a legitimate success).
    Both degrade to the reference arm.
    """
    await _export_query_to_parquet(
        pool,
        sql=ASSEMBLY_MEMBER_GENOME_SQL,
        params=(prep_sample_idx, processing_idx),
        schema=pa.schema(
            [
                ("prep_sample_idx", pa.int64()),
                ("feature_idx", pa.int64()),
                ("genome_idx", pa.int64()),
            ]
        ),
        sink=out_path,
    )


def _genome_lineages(con: duckdb.DuckDBPyConnection) -> list[LineageItem]:
    """Reduce the DuckDB `member_genome` (feature_idx, genome_idx) + `taxonomy`
    relations to one LineageItem per genome, using the shared reduction in
    `qiita_common.taxonomy` — which is the single definition of *which* member speaks
    for a genome, and says why there.

    The only thing left here is the tiler's own convention: a genome with no
    classified member reduces to NULL, and the tiler wants `''` (unclassified, which
    sorts first). Nothing else about the reduction lives in this module."""
    rows = con.execute(
        genome_lineage_select_sql(member_genome="member_genome", taxonomy="taxonomy")
    ).fetchall()
    return [LineageItem(item_id=genome_idx, lineage=lineage or "") for genome_idx, lineage in rows]


def _compute_shards(
    con: duckdb.DuckDBPyConnection, *, num_shards: int = _SHARD_COUNT
) -> list[list[int]]:
    """Given a DuckDB connection with `member_genome` + `taxonomy` relations,
    return `shards[k]` = the feature_idxs assigned to shard `k`: reduce to one
    lineage per genome, tile lineage-sorted (`tile_by_lineage`), then expand each
    genome back to ITS features via a DuckDB join (keeping the fan-out in DuckDB,
    not Python). Every genome-bearing member feature lands in exactly one shard: a
    feature shared across genomes (a plasmid → one feature_idx under several
    genome_idx) is deduped to its lowest shard_id so the lists stay disjoint. A
    no-genome feature is absent from `member_genome` and so from every shard. A
    zero-genome reference yields `[]`; a shard whose every feature migrated to a
    lower shard drops out, so `len(shards)` is the non-empty shard count (each
    returned shard is non-empty, positions contiguous)."""
    shards = tile_by_lineage(_genome_lineages(con), num_shards)
    if not shards:
        return []
    con.execute("CREATE OR REPLACE TEMP TABLE shard_map (genome_idx BIGINT, shard_id INTEGER)")
    # One vectorized insert via a registered Arrow table, not a row-by-row
    # executemany (genome count is GG2-scale). The pre-created typed shard_map +
    # INSERT...SELECT pins the column types (BIGINT/INTEGER) regardless of Arrow.
    shard_pairs = pa.table(
        {
            "genome_idx": pa.array(
                [genome_idx for genomes in shards for genome_idx in genomes], pa.int64()
            ),
            "shard_id": pa.array(
                [k for k, genomes in enumerate(shards) for _ in genomes], pa.int32()
            ),
        }
    )
    con.register("shard_pairs", shard_pairs)
    con.execute("INSERT INTO shard_map SELECT genome_idx, shard_id FROM shard_pairs")
    con.unregister("shard_pairs")
    # feature_genome is many-to-many (a plasmid can be shared across genomes), so
    # a feature can map to genomes tiled into different shards. Reduce each feature
    # to ONE deterministic home (its lowest shard_id) BEFORE bucketing — a feature
    # needs exactly one index home, and reference_membership.shard_id is a single
    # column, so a double-write would non-deterministically pick a shard and inflate
    # write_shard_assignment's count. A shard whose every feature migrated to a
    # lower shard drops out entirely; the ORDER BY re-buckets the survivors into
    # contiguous positions, so `len()` reflects the non-empty shard count and the
    # fan-out never dispatches an empty child.
    rows = con.execute(
        "WITH feature_shard AS ("
        "  SELECT mg.feature_idx, min(sm.shard_id) AS shard_id"
        "    FROM member_genome mg"
        "    JOIN shard_map sm USING (genome_idx)"
        "   GROUP BY mg.feature_idx"
        ")"
        " SELECT shard_id, list(feature_idx ORDER BY feature_idx) AS features"
        "  FROM feature_shard"
        " GROUP BY shard_id"
        " ORDER BY shard_id"
    ).fetchall()
    return [features for _shard_id, features in rows]


async def plan_shards(
    pool: asyncpg.Pool,
    reference_idx: int,
    *,
    signing_key: bytes,
    data_plane_url: str,
    workspace: Path,
    num_shards: int = _SHARD_COUNT,
) -> int:
    """Assign this reference's genome-bearing features to `num_shards`
    lineage-sorted shards, persisting the result onto
    reference_membership.shard_id. Returns N, the number of shards actually
    produced (at most `min(num_shards, genome_count)` — fewer if deduping a
    shared feature to its lowest shard empties a higher one; 0 for a reference
    with no genomes — nothing to shard).

    The cross-store assembly stays off the CP event loop's Python heap: the
    (feature_idx, genome_idx) map streams from Postgres to a Parquet in chunks,
    the taxonomy streams from the data plane (DoGet) to a Parquet, and the
    lineage reduce + genome→feature expansion run in a local in-memory DuckDB
    over those two Parquets. Only the final shard lists (feature_idx arrays)
    materialize in Python, handed to `write_shard_assignment`.

    Idempotent / re-plan-safe: write_shard_assignment clears-first, so a re-plan
    that drops a genome leaves its features NULL. DoGet is read-only, so a resume
    re-materializes the same inputs."""
    workspace.mkdir(parents=True, exist_ok=True)
    member_parquet = workspace / "member_genome.parquet"
    taxonomy_parquet = workspace / "taxonomy.parquet"

    await export_member_genome(pool, reference_idx, member_parquet)

    await run_signed_flight_call(
        lambda: sign_ticket(
            table=_REFERENCE_TAXONOMY_TABLE,
            filter={"reference_idx": [reference_idx]},
            secret=signing_key,
        ),
        lambda ticket: _do_get_reference_taxonomy(data_plane_url, ticket, taxonomy_parquet),
    )

    # Validate the inlined read paths (fail-fast escaping contract), consistent
    # with every other read_parquet/COPY target in the codebase.
    member_sql = validate_parquet_path(member_parquet)
    taxonomy_sql = validate_parquet_path(taxonomy_parquet)
    with duckdb_connect() as con:
        con.execute(
            "CREATE TABLE member_genome AS"
            f" SELECT feature_idx, genome_idx FROM read_parquet('{member_sql}')"
        )
        con.execute(f"CREATE TABLE taxonomy AS SELECT * FROM read_parquet('{taxonomy_sql}')")
        feature_shards = _compute_shards(con, num_shards=num_shards)

    await write_shard_assignment(pool, reference_idx, feature_shards)
    return len(feature_shards)


# DuckDB JOIN that resolves each assembly contig to its bin + feature_idx.
# bin_map (read_id -> kind, bin_id) x manifest (read_id -> sequence_hash) x
# feature_map (sequence_hash -> feature_idx). The read_id is assembly_hash's
# synthetic per-contig id, unique across that job's scan, so the join is 1:1 per
# contig. INNER JOINs by construction: every bin_map read_id is a manifest read_id
# (both from the same assembly_hash scan) and every manifest hash was minted by
# mint-features, so no contig is dropped. Exposed as a module constant so the join
# is unit-testable against Parquet fixtures without a Postgres pool.
# The synthetic read_id is `kind:bin_id:sequence_index`
# (`assembly_hash._READ_ID_EXPR`), so two IDENTICAL contigs at different positions in
# ONE bin arrive as two read_ids resolving to one feature_idx — the same
# `(kind, bin_id, feature_idx)` twice. `insert_assembly_membership_rows` upserts with
# DO UPDATE, and Postgres refuses to let one statement touch a conflict target twice
# (`cardinality_violation`).
#
# So: GROUP BY, spelled as the conflict target itself rather than `ALL`, because
# that is what `insert_assembly_membership_rows` requires of its caller and a
# widened SELECT list must not silently widen it. The attribute
# columns can differ between two rows the key collapses (a bin holding duplicate
# identical contigs is exactly that case), so carrying them through a DISTINCT
# would emit one row per variant and hand the upsert the same target twice:
# SQLSTATE 21000, the failure that function's docstring names. Aggregating to one
# representative contig id and joining the attributes onto THAT keeps all four
# values from the same contig, where a per-column aggregate would mix them.
#
# The attribute join is LEFT: a contig absent from the sidecar stores NULLs. The
# same row shape is written on the DuckLake side by
# `qiita_compute_orchestrator.jobs.assembly_load._write_assembly_membership`, and
# the two must produce the same rows from the same inputs.
#
# They do NOT converge the same way on a re-run. This side upserts and COALESCEs,
# so a replay whose genomes_dir has no sidecar keeps the attributes an earlier
# pass stored; the lake side is replace-keyed on (prep_sample_idx,
# processing_idx) in `flight_service::registration::REPLACE_KEY_TABLES`, so the same replay
# supersedes that run's lake rows with the NULLs it just computed. Postgres is
# the authority for these four columns; the lake copy reflects the LAST run.
ASSEMBLY_MEMBERSHIP_JOIN_SQL = (
    "WITH member AS ("
    "  SELECT bm.kind AS kind, bm.bin_id AS bin_id, fm.feature_idx AS feature_idx,"
    f"    {CONTIG_ATTRIBUTE_REPRESENTATIVE_SQL}"
    "  FROM read_parquet(?) AS bm"
    "  JOIN read_parquet(?) AS m ON bm.read_id = m.read_id"
    "  JOIN read_parquet(?) AS fm ON m.sequence_hash = fm.sequence_hash"
    "  GROUP BY bm.kind, bm.bin_id, fm.feature_idx"
    ")"
    " SELECT mb.kind, mb.bin_id, mb.feature_idx,"
    f"   {contig_attribute_projection('a')}"
    " FROM member mb" + contig_attribute_join("mb")
)


async def write_assembly_membership(
    pool: asyncpg.Pool,
    prep_sample_idx: int,
    processing_idx: int,
    bin_map_path: Path,
    manifest_path: Path,
    feature_map_path: Path,
    genomes_dir: Path,
) -> int:
    """Link a prep_sample's assembly-run contigs to qiita.assembly_membership, and
    mint the qiita.genome each of their subjects is.

    The assembly analog of `write_membership`. DuckDB JOINs `bin_map`
    (read_id -> kind, bin_id) against `manifest` (read_id -> sequence_hash) and
    the already-minted `feature_map` (sequence_hash -> feature_idx), resolving
    each contig set-side to `(kind, bin_id, feature_idx)`; the stream is read in
    `_CHUNK_SIZE` batches and bulk-inserted into qiita.assembly_membership with
    `(prep_sample_idx, processing_idx)` stamped from this run. Never materializes
    the whole mapping in Python — same streaming contract mint_features /
    write_membership follow. DuckDB does hold the grouped set (the constant's
    GROUP BY is a blocking operator), which is bounded by contig count rather than
    read count and spills if it has to.

    `genomes_dir` is the assemble step's output, read only for the per-contig
    attribute sidecar beside the two FASTAs; the attributes are LEFT JOINed on, so
    a run without one writes the same rows with NULLs.

    **The genome mint rides the same batch rather than taking a second pass**, which
    is what makes the row and its genome one INSERT: this loop already holds
    `(kind, bin_id)` per contig, and that plus the run IS the genome's identity
    (`assembly_genome_source_id`). One genome per refined bin, per LCG contig, per
    unbinned contig. A bin's contigs can span batches; the upsert re-resolves the
    same `(source, source_id)` and returns the same genome_idx, so that is a
    no-op rather than a duplicate.

    Returns the number of rows written or re-stamped — NOT a novelty count. The
    insert DO UPDATEs the genome (a replay over rows a backfill created must not
    leave them NULL), so `RETURNING` fires for a conflicting row too and a
    from-the-start retry reports its full row count rather than zero. The collapse
    report below reads the manifest, not this. Raises ValueError (a violation
    surfaced structured) if any feature_idx or genome_idx is missing.

    Reports a canonical-hash collapse through the same helper `write_membership`
    uses: `assembly_hash` writes this manifest in the same
    `(read_id, sequence_hash, sequence_length_bp)` shape and drops the losing
    contig's bytes with the same `DISTINCT ON (sequence_hash)`. The helper reads
    the manifest rather than this stream's row count because the stream is one
    row per (contig, bin) placement, not per feature — so a contig in several
    bins repeats a hash here under several synthetic read_ids and is counted as a
    collapse, having lost nothing. Measured 0 across the deploy's assemblies,
    2026-08-26.
    """
    for label, path in [
        ("bin_map", bin_map_path),
        ("manifest", manifest_path),
        ("feature_map", feature_map_path),
    ]:
        if not path.exists():
            raise FileNotFoundError(f"{label} not found: {path}")
    # The DIRECTORY must exist even though the sidecar inside it need not: an
    # absent sidecar means "assembled before it existed" and stores NULLs, so
    # without this a mis-bound genomes_dir would take that path silently and
    # write a run's worth of NULL attributes with no signal.
    if not genomes_dir.is_dir():
        raise FileNotFoundError(f"genomes_dir not found: {genomes_dir}")

    total_written = 0
    async with pool.acquire() as conn:
        with duckdb_connect() as duck:
            await run_on_connection(
                duck, register_contig_attribute_table, duck, genomes_dir / CONTIG_ATTRIBUTES_FILE
            )

            def _with_source_ids(batch: pa.RecordBatch) -> dict[str, list[Any]]:
                cols = batch.to_pydict()
                cols["source_id"] = [
                    assembly_genome_source_id(
                        prep_sample_idx=prep_sample_idx,
                        processing_idx=processing_idx,
                        kind=kind,
                        bin_id=bin_id,
                    )
                    for kind, bin_id in zip(cols["kind"], cols["bin_id"], strict=True)
                ]
                return cols

            batches = converted_batches(
                duck,
                ASSEMBLY_MEMBERSHIP_JOIN_SQL,
                [str(bin_map_path), str(manifest_path), str(feature_map_path)],
                _CHUNK_SIZE,
                _with_source_ids,
            )
            async for cols in batches:
                source_ids = cols["source_id"]
                # One transaction over both writes: a genome with no row pointing at
                # it is unreachable (nothing else records which run minted it), and a
                # row whose genome vanished is the NULL the column comment warns about.
                async with conn.transaction():
                    genome_idxs = await upsert_genomes(
                        conn,
                        [GenomeSource.QIITA.value] * len(source_ids),
                        source_ids,
                        [prep_sample_idx] * len(source_ids),
                    )
                    written = await insert_assembly_membership_rows(
                        conn,
                        prep_sample_idx=prep_sample_idx,
                        processing_idx=processing_idx,
                        kinds=cols["kind"],
                        bin_ids=cols["bin_id"],
                        feature_idxs=cols["feature_idx"],
                        genome_idxs=genome_idxs,
                        raw_names=cols["raw_name"],
                        circularities=cols["circularity"],
                        depths=cols["depth"],
                        mults=cols["mult"],
                    )
                total_written += written
    await asyncio.to_thread(
        _warn_on_collapsed_records,
        f"assembly run (prep_sample {prep_sample_idx}, processing {processing_idx})",
        manifest_path,
    )
    return total_written


async def mint_gene_features(
    pool: asyncpg.Pool, gene_manifest_path: Path, output_dir: Path
) -> tuple[Path, int, int]:
    """Mint a feature_idx for each called gene from the canonical hash of its bytes,
    as `mint_annotation_features` does for an annotated interval: identical genes
    share one feature_idx lake-wide, and the bytes are not stored (a reader cuts them
    from the contig). `gene_manifest_path` is a Parquet with a `sequence_hash`
    column, the gene-calling step's gene rows. Writes the sequence_hash ->
    feature_idx map under `MINT_GENE_FEATURES_OUTPUT_BASENAME`."""
    return await mint_features(
        pool,
        gene_manifest_path,
        output_dir,
        output_basename=MINT_GENE_FEATURES_OUTPUT_BASENAME,
        scope=LibraryPrimitive.MINT_GENE_FEATURES,
    )


async def _require_run_membership_with_genomes(
    pool: asyncpg.Pool, primitive: str, prep_sample_idx: int, processing_idx: int
) -> None:
    """Raise unless the run has membership rows and every one has a genome: a row
    without one (written before genomes were minted, which `backfill/assembly_genome.py`
    fills) would leave its contig's subject unnamed downstream."""
    async with pool.acquire() as conn:
        missing, total = await conn.fetchrow(
            "SELECT count(*) FILTER (WHERE genome_idx IS NULL), count(*)"
            " FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND processing_idx = $2",
            prep_sample_idx,
            processing_idx,
        )
    if total == 0 or missing:
        raise RuntimeError(
            f"{primitive}: assembly run (prep_sample {prep_sample_idx},"
            f" processing {processing_idx}) has {total} membership row(s), {missing}"
            " without a genome_idx"
        )


async def export_subject_genome_map(
    pool: asyncpg.Pool, prep_sample_idx: int, processing_idx: int, output_dir: Path
) -> Path:
    """One assembly run's subjects and their genomes, `(kind, bin_id, genome_idx)`,
    from qiita.assembly_membership, as a Parquet under
    `SUBJECT_GENOME_MAP_OUTPUT_BASENAME`: how a job, which has no database access,
    names a subject by its genome. `write_assembly_membership` mints the genomes;
    Postgres holds one genome per subject of a run.

    Raises as `_require_run_membership_with_genomes` says.
    """
    await _require_run_membership_with_genomes(
        pool, "export-subject-genome-map", prep_sample_idx, processing_idx
    )
    out = output_dir / SUBJECT_GENOME_MAP_OUTPUT_BASENAME
    await _export_query_to_parquet(
        pool,
        sql=(
            "SELECT DISTINCT kind, bin_id, genome_idx FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND processing_idx = $2"
        ),
        params=(prep_sample_idx, processing_idx),
        schema=pa.schema(
            [("kind", pa.string()), ("bin_id", pa.string()), ("genome_idx", pa.int64())]
        ),
        sink=out,
    )
    return out


# One batch of `derive_host_membership`'s copy. It selects the next $4 members of
# source $2 with a feature_idx greater than $3, and inserts into derived reference
# $1's membership the ones that its snapshot does not exclude. It returns the largest
# feature_idx in the batch, excluded members included, so the next batch starts after
# it; NULL when no member is left.
#
# Measured on the live DB on 2026-12-10 for the first
# derive of `HPRCr2-hg38-T2TCHM13v2.0-gencode49` v1.0 (555,777 members): selecting a
# batch with its snapshot check took 3 ms, and the foreign-key lookups of 10,000 of
# its members in qiita.feature took 126 ms. The insert's own writes are not measured;
# the whole copy in one statement ran past the 10 s `command_timeout`.
_DERIVE_MEMBERSHIP_BATCH_SIZE = _CHUNK_SIZE
_DERIVE_MEMBERSHIP_BATCH_SQL = (
    "WITH batch AS ("
    "  SELECT m.feature_idx, m.accession,"
    f"        {SNAPSHOT_EXCLUDES_MEMBER_SQL} AS excluded"
    "  FROM qiita.reference_membership m"
    "  WHERE m.reference_idx = $2 AND m.feature_idx > $3"
    "  ORDER BY m.feature_idx LIMIT $4),"
    " copied AS ("
    "  INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
    "  SELECT $1, feature_idx, accession FROM batch WHERE NOT excluded"
    "  ON CONFLICT DO NOTHING)"
    " SELECT max(feature_idx) FROM batch"
)


async def derive_host_membership(
    pool: asyncpg.Pool, reference_idx: int, source_reference_idx: int, output_dir: Path
) -> Path:
    """Copy a derived host reference's Postgres membership from its source, minus the
    features its derivation snapshotted, and write the source's roster — one row per
    source member, `DERIVATION_ROSTER_SQL` says which columns — under
    `DERIVATION_ROSTER_OUTPUT_BASENAME` for the jobs that copy the lake rows and mask
    contigs. A masked contig is left out here like any flagged one: write-membership
    adds the masked copy once it is minted.

    Reads the snapshot, never the source's current flags, so a replay writes what the
    first run wrote however the flags have changed since. Raises when
    `reference_idx` has no derivation or names another source, when it is not in
    `loading`, when the source is not an active host reference, or when the
    membership afterwards is not exactly the source's minus the snapshot, so a wrong
    membership fails this step before any index is built from it."""
    scope = f"derive-host-membership: reference {reference_idx}"
    async with pool.acquire() as conn, conn.transaction():
        recorded = await conn.fetchval(
            "SELECT source_reference_idx FROM qiita.reference_derivation WHERE reference_idx = $1",
            reference_idx,
        )
        if recorded is None:
            raise RuntimeError(f"{scope} has no derivation")
        if recorded != source_reference_idx:
            raise RuntimeError(
                f"{scope} is derived from reference {recorded}, not {source_reference_idx}"
            )
        # FOR SHARE on both: the delete gate's FOR UPDATE waits for this copy.
        status = await conn.fetchval(
            "SELECT status FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
            reference_idx,
        )
        if status != ReferenceStatus.LOADING:
            raise RuntimeError(
                f"{scope} is {status!r}; its membership is copied in"
                f" {ReferenceStatus.LOADING.value!r}"
            )
        source = await conn.fetchrow(
            "SELECT is_host, status FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
            source_reference_idx,
        )
        if not source["is_host"] or source["status"] != ReferenceStatus.ACTIVE:
            raise RuntimeError(
                f"{scope}: source reference {source_reference_idx} is not an active host"
                f" reference (is_host={source['is_host']}, status={source['status']!r})"
            )
        # In batches of the source's members, each its own statement under the pool's
        # `command_timeout` (`_DERIVE_MEMBERSHIP_BATCH_SQL` carries the measurements).
        after = 0
        while (
            last := await conn.fetchval(
                _DERIVE_MEMBERSHIP_BATCH_SQL,
                reference_idx,
                source_reference_idx,
                after,
                _DERIVE_MEMBERSHIP_BATCH_SIZE,
            )
        ) is not None:
            after = last
        # The check runs as one statement: over two sides of 555,777 members each it
        # took 1.25 s on the live DB on 2026-12-10, under the pool's 10 s
        # `command_timeout`.
        missing, unexpected = await conn.fetchrow(
            "WITH expected AS ("
            "  SELECT m.feature_idx, m.accession FROM qiita.reference_membership m"
            "  WHERE m.reference_idx = $2"
            f"    AND NOT {SNAPSHOT_EXCLUDES_MEMBER_SQL}),"
            " actual AS ("
            "  SELECT feature_idx, accession FROM qiita.reference_membership"
            "  WHERE reference_idx = $1)"
            " SELECT (SELECT count(*) FROM (TABLE expected EXCEPT TABLE actual) e),"
            "        (SELECT count(*) FROM (TABLE actual EXCEPT TABLE expected) a)",
            reference_idx,
            source_reference_idx,
        )
        if missing or unexpected:
            raise RuntimeError(
                f"{scope}: membership is not the source's minus the snapshot"
                f" ({missing} expected row(s) missing, {unexpected} unexpected)"
            )
    output_dir.mkdir(parents=True, exist_ok=True)
    out = output_dir / DERIVATION_ROSTER_OUTPUT_BASENAME
    await _export_query_to_parquet(
        pool,
        sql=DERIVATION_ROSTER_SQL,
        params=(reference_idx, source_reference_idx),
        schema=pa.schema(
            [
                ("feature_idx", pa.int64()),
                ("excluded", pa.bool_()),
                ("accession", pa.string()),
                ("oriented_sequence_hash", pa.uuid()),
                ("sequence_length_bp", pa.int64()),
                (
                    "mask_intervals",
                    pa.list_(pa.struct([("start_bp", pa.int64()), ("stop_bp", pa.int64())])),
                ),
            ]
        ),
        sink=out,
    )
    return out


# One batch of `derive_genome_subset_membership`'s copy: as `_DERIVE_MEMBERSHIP_BATCH_SQL`
# (whose measurements bound the batch size), inserting the members of source $2 that
# genome-subset derived reference $1 keeps. Returns the batch's largest feature_idx
# (NULL when no member is left), its member count and how many of them it keeps.
_DERIVE_SUBSET_MEMBERSHIP_BATCH_SQL = (
    "WITH batch AS ("
    "  SELECT m.feature_idx, m.accession,"
    f"        {SUBSET_KEEPS_MEMBER_SQL} AS kept"
    "  FROM qiita.reference_membership m"
    "  WHERE m.reference_idx = $2 AND m.feature_idx > $3"
    "  ORDER BY m.feature_idx LIMIT $4),"
    " copied AS ("
    "  INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
    "  SELECT $1, feature_idx, accession FROM batch WHERE kept"
    "  ON CONFLICT DO NOTHING)"
    " SELECT max(feature_idx), count(*), count(*) FILTER (WHERE kept) FROM batch"
)


async def derive_genome_subset_membership(
    pool: asyncpg.Pool, reference_idx: int, source_reference_idx: int, output_dir: Path
) -> Path:
    """Copy a genome-subset derived reference's Postgres membership from its source: the
    members linked to a genome its derivation snapshotted (`SUBSET_KEEPS_MEMBER_SQL`).
    Writes the roster, `(feature_idx, excluded)` for each source member
    (`SUBSET_ROSTER_SQL`), under `DERIVATION_ROSTER_OUTPUT_BASENAME` for the job that
    stages the lake rows.

    Reads the snapshot, so a replay writes what the first run wrote. Raises when
    `reference_idx` has no genome-subset derivation or names another source, when it is
    not in `loading`, when the source is not an active reference outside the host
    references, when the subset keeps no member or every member, or when the membership
    afterwards does not hold exactly the members the subset keeps."""
    scope = f"derive-genome-subset-membership: reference {reference_idx}"
    async with pool.acquire() as conn, conn.transaction():
        derivation = await conn.fetchrow(
            "SELECT source_reference_idx, method FROM qiita.reference_derivation"
            " WHERE reference_idx = $1",
            reference_idx,
        )
        if derivation is None or derivation["method"] != GENOME_SUBSET:
            raise RuntimeError(f"{scope} has no genome-subset derivation")
        if derivation["source_reference_idx"] != source_reference_idx:
            raise RuntimeError(
                f"{scope} is derived from reference {derivation['source_reference_idx']},"
                f" not {source_reference_idx}"
            )
        # FOR SHARE on both: the delete gate's FOR UPDATE waits for this copy.
        status = await conn.fetchval(
            "SELECT status FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
            reference_idx,
        )
        if status != ReferenceStatus.LOADING:
            raise RuntimeError(
                f"{scope} is {status!r}; its membership is copied in"
                f" {ReferenceStatus.LOADING.value!r}"
            )
        source = await conn.fetchrow(
            "SELECT is_host, status FROM qiita.reference WHERE reference_idx = $1 FOR SHARE",
            source_reference_idx,
        )
        if source["is_host"] or source["status"] != ReferenceStatus.ACTIVE:
            raise RuntimeError(
                f"{scope}: source reference {source_reference_idx} is not an active reference"
                f" outside the host references (is_host={source['is_host']},"
                f" status={source['status']!r})"
            )
        after, members, kept = 0, 0, 0
        while True:
            last, batch_members, batch_kept = await conn.fetchrow(
                _DERIVE_SUBSET_MEMBERSHIP_BATCH_SQL,
                reference_idx,
                source_reference_idx,
                after,
                _DERIVE_MEMBERSHIP_BATCH_SIZE,
            )
            if last is None:
                break
            after, members, kept = last, members + batch_members, kept + batch_kept
        if kept == 0:
            raise RuntimeError(f"{scope}: the subset keeps none of the source's members")
        if kept == members:
            raise RuntimeError(
                f"{scope}: the subset keeps every member of the source; it would copy it unchanged"
            )
        # Every kept member was inserted or was there already (a replay), so a count
        # equal to the kept members' is that set and nothing else.
        held = await conn.fetchval(
            "SELECT count(*) FROM qiita.reference_membership WHERE reference_idx = $1",
            reference_idx,
        )
        if held != kept:
            raise RuntimeError(
                f"{scope}: membership holds {held} feature(s); the subset keeps {kept}"
            )
    output_dir.mkdir(parents=True, exist_ok=True)
    out = output_dir / DERIVATION_ROSTER_OUTPUT_BASENAME
    await _export_query_to_parquet(
        pool,
        sql=SUBSET_ROSTER_SQL,
        params=(reference_idx, source_reference_idx),
        schema=pa.schema([("feature_idx", pa.int64()), ("excluded", pa.bool_())]),
        sink=out,
    )
    return out


async def lake_membership_fingerprint(
    *, prep_sample_idx: int, processing_idx: int, signing_key: bytes, data_plane_url: str
) -> str | None:
    """The fingerprint (`qiita_common.placement_constants.MEMBERSHIP_FINGERPRINT_SQL`) of
    one assembly run's lake `assembly_membership`, from the data plane's
    `membership_fingerprint` DoAction; None when the lake holds no row of the run.
    Raises pyarrow.flight.FlightError on transport / data-plane failure."""
    results = await run_signed_flight_call(
        lambda: sign_action(
            action="membership_fingerprint",
            payload={"prep_sample_idx": prep_sample_idx, "processing_idx": processing_idx},
            secret=signing_key,
        ),
        lambda token: _do_action("membership_fingerprint", data_plane_url, token),
    )
    if not results:
        raise RuntimeError("membership_fingerprint DoAction returned no result")
    return json.loads(results[0].body.to_pybytes())["membership_fingerprint"]


def _parquet_membership_fingerprint(path: Path) -> str:
    """`MEMBERSHIP_FINGERPRINT_SQL` over a membership Parquet's rows; blocking."""
    with duckdb_connect() as conn:
        return conn.execute(
            f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM read_parquet(?)", [str(path)]
        ).fetchone()[0]


async def export_assembly_membership(
    pool: asyncpg.Pool,
    prep_sample_idx: int,
    processing_idx: int,
    output_dir: Path,
    *,
    signing_key: bytes,
    data_plane_url: str,
) -> Path:
    """One assembly run's membership rows, `(feature_idx, kind, bin_id, genome_idx)`,
    from qiita.assembly_membership, as a Parquet under
    `ASSEMBLY_MEMBERSHIP_OUTPUT_BASENAME`: which subject each contig of the run belongs
    to, for a job that has no database access.

    Postgres keeps a row the lake's copy has since replaced
    (`repositories.assembly.ASSEMBLY_MEMBERSHIP_ROWS_SQL`). A placement records the
    fingerprint of these rows, and the lake's `_current` macros compare it with the
    fingerprint of the lake's rows, so the export is refused unless the two
    fingerprints are equal: the rows are the lake's, kind and bin_id included.

    Raises as `_require_run_membership_with_genomes` says, and when the fingerprints
    differ.
    """
    await _require_run_membership_with_genomes(
        pool, "export-assembly-membership", prep_sample_idx, processing_idx
    )
    out = output_dir / ASSEMBLY_MEMBERSHIP_OUTPUT_BASENAME
    await _export_query_to_parquet(
        pool,
        sql=(
            "SELECT feature_idx, kind, bin_id, genome_idx FROM qiita.assembly_membership"
            " WHERE prep_sample_idx = $1 AND processing_idx = $2"
        ),
        params=(prep_sample_idx, processing_idx),
        schema=pa.schema(
            [
                ("feature_idx", pa.int64()),
                ("kind", pa.string()),
                ("bin_id", pa.string()),
                ("genome_idx", pa.int64()),
            ]
        ),
        sink=out,
    )
    exported = await asyncio.to_thread(_parquet_membership_fingerprint, out)
    lake = await lake_membership_fingerprint(
        prep_sample_idx=prep_sample_idx,
        processing_idx=processing_idx,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )
    if lake is None:
        raise RuntimeError(
            f"export-assembly-membership: assembly run (prep_sample {prep_sample_idx},"
            f" processing {processing_idx}) has no membership rows in the lake"
        )
    if exported != lake:
        raise RuntimeError(
            f"export-assembly-membership: assembly run (prep_sample {prep_sample_idx},"
            f" processing {processing_idx}): the Postgres membership's fingerprint is"
            f" {exported}, the lake's is {lake}; the two disagree on which contigs the run"
            " holds or which subject one belongs to"
        )
    return out


async def register_index(
    pool: asyncpg.Pool,
    reference_idx: int,
    index_type: str,
    fs_path: str,
    params: dict[str, Any],
    shard_id: int | None = None,
    state: ReferenceIndexState = ReferenceIndexState.ACTIVE,
) -> int:
    """Record a built search index (e.g. a rype `.ryxdi`) for a reference in
    qiita.reference_index. `fs_path` is the on-disk location; `params` is the
    build configuration (k, w, bucket_name, ...) stored as JSONB — the
    authoritative manifest lives inside the index artifact itself.

    `shard_id` is recorded verbatim: None for an unsharded whole-reference index
    (host `rype`/`minimap2`), or the shard's index (0..N-1) for a sharded
    analysis index that writes one row per shard.

    `state` defaults to what every index type but krepp is: a served index. A krepp
    build is registered `ReferenceIndexState.REGISTERED`, with a path relative to
    PATH_DERIVED (NODE_CACHED_INDEX_TYPES), and only activation serves it.

    Returns the reference_index_idx. Idempotent on
    (reference_idx, index_type, fs_path): a workflow retried from the start
    re-runs this primitive, and re-inserting would otherwise duplicate the
    row (the table has no UNIQUE on that triple, by design, so growth can
    append generations). The conditional INSERT + fallback SELECT returns the
    existing row's id instead. `shard_id` is deliberately NOT part of that key:
    each shard's `fs_path` is already shard-distinct (the per-aligner shard root
    encodes the shard, e.g. `.../minimap2-shards/{shard_id}.mmi`,
    `.../bowtie2-shards/{shard_id}/index`),
    so distinct shards never collide and re-registering the same shard dedups on
    path exactly like the unsharded case — a future sharded-index builder must
    preserve that shard->path bijection. This guards the sequential re-run path;
    truly concurrent registrations of the same reference are not expected (one
    workflow runs per reference at a time).

    For krepp the existing row is returned only when it is the same build: its
    `params` equal these (they carry the build's `SHA256SUMS` hash) and it is
    still `registered` or `active`. A folder edited after registration, or one
    registered again after its build was retired or removed, raises ValueError —
    a rebuild takes a new folder name.
    """
    if index_type == INDEX_TYPE_KREPP and state != ReferenceIndexState.REGISTERED:
        raise ValueError(
            f"a krepp build is registered in state {ReferenceIndexState.REGISTERED.value},"
            f" not {state.value}; only activation moves it on"
        )
    row = await pool.fetchrow(
        "INSERT INTO qiita.reference_index"
        " (reference_idx, index_type, fs_path, params, shard_id, state)"
        " SELECT $1, $2, $3, $4::jsonb, $5, $6"
        " WHERE NOT EXISTS ("
        "   SELECT 1 FROM qiita.reference_index"
        "   WHERE reference_idx = $1 AND index_type = $2 AND fs_path = $3)"
        " RETURNING reference_index_idx",
        reference_idx,
        index_type,
        fs_path,
        json.dumps(params),
        shard_id,
        state.value,
    )
    if row is not None:
        return row["reference_index_idx"]
    existing = await pool.fetchrow(
        "SELECT reference_index_idx, params, state FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND fs_path = $3",
        reference_idx,
        index_type,
        fs_path,
    )
    if index_type == INDEX_TYPE_KREPP:
        if json.loads(existing["params"]) != params:
            raise ValueError(
                f"reference {reference_idx} already has a krepp build at {fs_path!r}"
                f" (reference_index_idx {existing['reference_index_idx']}) with different"
                " params; the folder changed after it was registered. Register the new"
                " build under a new folder name."
            )
        if existing["state"] not in (ReferenceIndexState.REGISTERED, ReferenceIndexState.ACTIVE):
            raise ValueError(
                f"the krepp build at {fs_path!r} (reference_index_idx"
                f" {existing['reference_index_idx']}) is {existing['state']}; a build is not"
                " registered again after it has been retired or removed. Register it under"
                " a new folder name."
            )
    return existing["reference_index_idx"]


async def activate_krepp_build_of_reference(
    pool: asyncpg.Pool, reference_idx: int, reference_index_idx: int
) -> None:
    """Make a registered krepp build of the ticket's reference its active build
    (`repositories.reference_index.activate_krepp_build` says what is refused and how
    the previous active build is retired). Raises when the row is not a krepp build of
    this reference."""
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT reference_idx, index_type FROM qiita.reference_index"
            " WHERE reference_index_idx = $1",
            reference_index_idx,
        )
        if row is None or row["index_type"] != INDEX_TYPE_KREPP:
            raise ValueError(f"reference_index_idx {reference_index_idx} is not a krepp build")
        if row["reference_idx"] != reference_idx:
            raise ValueError(
                f"krepp build {reference_index_idx} belongs to reference {row['reference_idx']},"
                f" not {reference_idx}"
            )
        await activate_krepp_build(conn, reference_index_idx)


async def finalize_shard(
    pool: asyncpg.Pool,
    reference_idx: int,
    expected_index_types: Sequence[str],
) -> dict[str, Any]:
    """Terminal step of each shard's build ticket: count-based, fail-closed
    completion of a sharded reference.

    Derives N = the number of shards from `reference_membership` (COUNT(DISTINCT
    shard_id) over the non-NULL rows — no `shard_count` column to keep in sync),
    then, for each expected `index_type` (the build_* subset this reference was
    sharded for), counts registered shard rows in `reference_index`. Iff every
    expected type has a registered row for all N shards AND the ONE
    whole-reference `rype_router` row is registered (shard_id NULL), it does the
    guarded `indexing -> active` transition so `active` guarantees a
    fully-index-complete AND routable sharded reference (the consumer needs no
    coverage check). A single still-missing shard, or a missing router, leaves the
    reference honestly in `indexing` (fail-closed) — this primitive NEVER
    transitions to `failed` (the FSM's only exit from `failed` is `-> pending`, a
    full-ingest restart — wrong blast radius; an operator redrives the failed
    shard / router ticket instead).

    The router is checked SEPARATELY from `expected_index_types` (which is the
    per-shard set): it is whole-reference, built once by the parent reference-add
    ticket, not per shard. Both the child shard `finalize-shard` calls and the
    parent's own `finalize-shard` (after it registers the router) converge on this
    check — whichever completes the full set (all N shards for every expected type
    + the router) last flips `active`.

    Race-safe: register_index rows are dedup'd on (reference_idx, index_type,
    fs_path) and committed before each ticket's own finalize_shard, so the last
    finalize in wall-clock time observes every sibling's rows; the guarded
    UPDATE (transition_reference_status) lets exactly one racer flip `active`,
    and a finalize that finds the reference already `active` treats the
    IllegalStatusTransition as idempotent success.

    Returns a JSON-able summary: `activated` (whether the reference is now
    active), the derived `expected_shards` N, and per-type `registered_shards`.
    """
    async with pool.acquire() as conn, conn.transaction():
        n = await count_reference_shards(conn, reference_idx)
        registered: dict[str, int] = {}
        for index_type in expected_index_types:
            registered[index_type] = await conn.fetchval(
                "SELECT count(DISTINCT shard_id) FROM qiita.reference_index"
                " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NOT NULL",
                reference_idx,
                index_type,
            )
        # The whole-reference rype_router (shard_id NULL) — built once by the
        # parent, not per shard. Required for `active`: without it the sharded
        # aligners can't route a read to its shard(s), so the reference is not
        # actually alignable.
        router_present = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM qiita.reference_index"
            " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NULL)",
            reference_idx,
            INDEX_TYPE_RYPE_ROUTER,
        )
        # Fail-closed: require at least one expected type AND at least one shard
        # AND the router, so a degenerate call (no expected types → registered={}
        # → all([]) is vacuously True) can NEVER flip `active` with zero indexes.
        # `active` must always mean "every expected index is built for all N shards
        # and the whole-reference router is registered".
        complete = (
            n > 0
            and bool(registered)
            and all(count >= n for count in registered.values())
            and router_present
        )
        activated = False
        if complete:
            try:
                await transition_reference_status(conn, reference_idx, ReferenceStatus.ACTIVE)
                activated = True
            except IllegalStatusTransition:
                # A sibling finalize already flipped `active` (or the reference
                # is otherwise past `indexing`) — idempotent success, not a fault.
                current = await conn.fetchval(
                    "SELECT status FROM qiita.reference WHERE reference_idx = $1",
                    reference_idx,
                )
                activated = current == ReferenceStatus.ACTIVE.value
                if not activated:
                    raise
    return {
        "reference_idx": reference_idx,
        "expected_shards": n,
        "registered_shards": registered,
        "router_present": bool(router_present),
        "activated": activated,
    }


def _both_mates(predicate: str) -> str:
    """`COUNT(*) + COUNT(right_trim2)` under `predicate` — the both-mates total."""
    return f"count(*) FILTER (WHERE {predicate}) + count(right_trim2) FILTER (WHERE {predicate})"


def _read_mask_counts(read_mask_path: Path) -> tuple[int, int, int, int]:
    """Derive the four per-stage both-mates (`*_r1r2`) read counts from a
    read_mask Parquet, returning (raw, biological, quality_filtered, spikein).

    The mask has one row per read (a single-end read or a paired-end pair), so a
    bare COUNT(*) would silently HALVE paired-end totals — the persisted columns
    are `_r1r2` (both mates; a PE pair counts as 2). The mask records its layout
    per row: `right_trim2` is non-NULL (0 or more) for paired-end and NULL for
    single-end, so `COUNT(right_trim2)` is the R2 count and
    `COUNT(*) + COUNT(right_trim2)` is the both-mates total — correct for SE
    (no R2), PE, and a mix, with no SE/PE branching.

    Buckets come from `READ_MASK_BUCKET` (qiita-common), a WHITELIST: `raw` is
    every row; `biological` is `pass` + the `host_*` hits (a human read is still a
    biological read); `spikein` is disjoint from biological (a spike-in is added in
    the lab); `quality_filtered` is the `pass` SUBSET of biological, the rows the
    read_masked macro surfaces. `qc_*` and `twist_no_adaptor` count toward `raw`
    only.

    The predicate used to be `reason NOT LIKE 'qc_%'` — fail-OPEN, so any new
    reason was counted as biological by default. Deriving it from the enum makes an
    unclassified reason a test failure instead of a silently wrong metric.

    `quality_filtered <= biological` and `biological + spikein <= raw` hold by
    construction (each step only ever overrides `pass`), satisfying the
    sequenced_sample monotonic CHECK.

    The data plane's `mask_metrics_counts` (Rust) is the block-path twin of this
    function and MUST bucket identically. That is pinned by
    `tests/test_read_mask_counts.py::test_rust_reason_lists_match_the_python_bucket_map`,
    which compares the Rust consts to `read_mask_reason_sql_list` — not by the block
    e2e test, whose fixture emits no `spikein_syndna`/`host_minimap2` rows."""
    biological = f"reason IN ({read_mask_reason_sql_list(ReadMaskBucket.BIOLOGICAL)})"
    spikein = f"reason IN ({read_mask_reason_sql_list(ReadMaskBucket.SPIKEIN)})"
    quality_filtered = f"reason = '{ReadMaskReason.PASS.value}'"
    path_sql = validate_parquet_path(read_mask_path)
    with duckdb_connect() as duck:
        raw, bio, qf, spike = duck.execute(
            "SELECT "
            "  count(*) + count(right_trim2), "
            f"  {_both_mates(biological)}, "
            f"  {_both_mates(quality_filtered)}, "
            f"  {_both_mates(spikein)} "
            f"FROM read_parquet('{path_sql}')"
        ).fetchone()
    return raw, bio, qf, spike


async def _update_sequenced_sample_read_counts(
    conn: asyncpg.Connection | asyncpg.Pool,
    prep_sample_idx: int,
    *,
    raw: int | None,
    biological: int | None,
    quality_filtered: int | None,
    spikein: int | None,
) -> int | None:
    """Write the four per-stage both-mates (`*_r1r2`) read counts onto the 1:1
    sequenced_sample row for `prep_sample_idx`; return its idx, or None if no such
    row exists. All four None returns the row to "not yet masked"; a mix of set and
    None is refused, since no masking run leaves a partial set.

    Idempotent — a retried workflow overwrites with the same counts. Accepts a pool
    or a connection so it composes standalone or inside a transaction. The DB CHECK
    (quality_filtered <= biological and biological + spikein <= raw) enforces the
    bucket invariants at write time."""
    counts = (raw, biological, quality_filtered, spikein)
    if any(c is None for c in counts) and not all(c is None for c in counts):
        raise ValueError(
            f"read counts for prep_sample_idx={prep_sample_idx} must be all set or all "
            f"None; got raw={raw}, biological={biological}, "
            f"quality_filtered={quality_filtered}, spikein={spikein}"
        )
    return await conn.fetchval(
        "UPDATE qiita.sequenced_sample"
        " SET raw_read_count_r1r2 = $2,"
        "     biological_read_count_r1r2 = $3,"
        "     quality_filtered_read_count_r1r2 = $4,"
        "     spikein_read_count_r1r2 = $5"
        " WHERE prep_sample_idx = $1"
        " RETURNING idx",
        prep_sample_idx,
        raw,
        biological,
        quality_filtered,
        spikein,
    )


async def persist_read_metrics(
    pool: asyncpg.Pool,
    prep_sample_idx: int,
    read_mask_path: Path,
) -> int:
    """Persist the three per-stage read counts onto the 1:1
    sequenced_sample row for `prep_sample_idx`, deriving them from the
    `read_mask` Parquet, and return its idx.

    The counts are the both-mates (`*_r1r2`) totals computed from the mask's
    per-read `reason` (see `_read_mask_counts`): raw = all reads, biological =
    reads that passed QC (pass + host hits), quality_filtered = pass reads. The
    DB CHECK enforces quality_filtered <= biological <= raw, which holds by
    construction (host_* only overrides pass), so a garbled mask fails loudly at
    write time rather than persisting silently.

    Fail-fast (loud) when no sequenced_sample row exists for the prep_sample: a
    sequenced prep_sample reaches read-metric persistence only after pooling
    created its 1:1 sequenced_sample, so a miss is a real ordering bug, not a
    benign skip. The UPDATE is idempotent — a workflow retried from the start
    re-runs this primitive and overwrites with the same counts (the
    set_updated_at trigger bumps updated_at / the ETag, which is correct: the
    row did change)."""
    if not read_mask_path.exists():
        raise FileNotFoundError(f"read_mask parquet not found: {read_mask_path}")
    (
        raw_read_count_r1r2,
        biological_read_count_r1r2,
        quality_filtered_read_count_r1r2,
        spikein_read_count_r1r2,
    ) = _read_mask_counts(read_mask_path)
    ss_idx = await _update_sequenced_sample_read_counts(
        pool,
        prep_sample_idx,
        raw=raw_read_count_r1r2,
        biological=biological_read_count_r1r2,
        quality_filtered=quality_filtered_read_count_r1r2,
        spikein=spikein_read_count_r1r2,
    )
    if ss_idx is None:
        raise RuntimeError(
            f"no sequenced_sample row for prep_sample_idx={prep_sample_idx}; "
            "read-metric persistence requires the sample to be pooled "
            "(its 1:1 sequenced_sample created) before fastq-to-parquet runs"
        )
    return ss_idx


async def persist_ena_run_outcomes(
    pool: asyncpg.Pool, sequenced_pool_idx: int, run_outcomes_path: Path, *, work_ticket_idx: int
) -> int:
    """Record each run in `run_outcomes_path` on its sequenced_sample: a stored run's
    download source and integrity check, or a failed run's failure, releasing the range
    `work_ticket_idx` minted for a failed run (no reads were stored). Raises if one is
    not in the pool. Returns the number of failed runs."""
    if not run_outcomes_path.exists():
        raise FileNotFoundError(f"run_outcomes file not found: {run_outcomes_path}")
    outcomes = TypeAdapter(list[RunOutcome]).validate_json(run_outcomes_path.read_bytes())
    failed = [o for o in outcomes if isinstance(o, FailedRunOutcome)]
    stored = [o for o in outcomes if isinstance(o, StoredRunOutcome)]
    async with pool.acquire() as conn, conn.transaction():
        for f in sorted(failed, key=lambda f: f.prep_sample_idx):
            await release_sequence_range_minted_by(
                conn, prep_sample_idx=f.prep_sample_idx, work_ticket_idx=work_ticket_idx
            )
        strangers = [
            f"{f.ena_run_accession} (prep_sample {f.prep_sample_idx})"
            for f in failed
            if not await set_sequenced_sample_download_failure(
                conn,
                sequenced_pool_idx=sequenced_pool_idx,
                prep_sample_idx=f.prep_sample_idx,
                ena_run_accession=f.ena_run_accession,
                failure_reason=f.failure_reason,
                failure_type=f.failure_type,
            )
        ] + [
            f"{s.ena_run_accession} (prep_sample {s.prep_sample_idx})"
            for s in stored
            if not await set_sequenced_sample_reads_source(
                conn,
                sequenced_pool_idx=sequenced_pool_idx,
                prep_sample_idx=s.prep_sample_idx,
                ena_run_accession=s.ena_run_accession,
                reads_source=s.reads_source,
                download_integrity_check=s.download_integrity_check,
            )
        ]
        if strangers:
            raise RuntimeError(
                f"persist-ena-run-outcomes: not runs of sequenced_pool {sequenced_pool_idx}: "
                + ", ".join(strangers)
            )
    return len(failed)


def syndna_read_counts(alignment_path: Path, *, prep_sample_idx: int) -> dict[int, int]:
    """Count the reads aligned to each SynDNA insert in the read-mask `syndna` step's
    alignment output: `parent_feature_idx` → number of distinct `sequence_idx`.

    The file is the step's mapped-primary alignment, ungated — the identity and
    aligned-fraction cut decides which reads the MASK calls spike-in, not which reads
    this count includes (`jobs/syndna.py` writes both). An insert no read hit is
    absent here; the caller zero-fills against the reference.

    Raises when a row belongs to another sample: the file is one ticket's output, so a
    foreign `prep_sample_idx` means the wrong file was handed in.
    """
    path_sql = validate_parquet_path(alignment_path)
    with duckdb_connect() as duck:
        foreign = duck.execute(
            f"SELECT DISTINCT prep_sample_idx FROM read_parquet('{path_sql}')"
            " WHERE prep_sample_idx IS DISTINCT FROM ?",
            [prep_sample_idx],
        ).fetchall()
        if foreign:
            raise ValueError(
                f"{alignment_path} holds rows for prep_sample_idx"
                f" {sorted(r[0] for r in foreign)}, expected only {prep_sample_idx}"
            )
        rows = duck.execute(
            "SELECT parent_feature_idx, count(DISTINCT sequence_idx)"
            f" FROM read_parquet('{path_sql}') GROUP BY parent_feature_idx"
        ).fetchall()
    return {int(feature_idx): int(n) for feature_idx, n in rows}


async def _mask_syndna_inserts(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, mask_idx: int
) -> tuple[int, list[int]] | None:
    """The mask's SynDNA reference_idx and the feature_idx of each of its inserts, or
    None when the mask carries no SynDNA reference. Raises when the reference has no
    members: no count could describe it."""
    mask = await fetch_mask_syndna_reference(pool_or_conn, mask_idx)
    if mask is None or mask["reference_idx"] is None:
        return None
    reference_idx = mask["reference_idx"]
    inserts = [r["feature_idx"] for r in await fetch_syndna_inserts(pool_or_conn, reference_idx)]
    if not inserts:
        raise ValueError(f"SynDNA reference {reference_idx} has no members")
    return reference_idx, inserts


async def persist_syndna_read_count(
    pool: asyncpg.Pool,
    *,
    mask_idx: int,
    prep_sample_idx: int,
    alignment_path: Path,
) -> int:
    """Write this sample's per-insert SynDNA read counts under `mask_idx` into
    `qiita.syndna_read_count`, one row per insert of the mask's SynDNA reference
    (zeros included); return the number of rows written.

    The reference comes from the mask's own params, not the ticket's action_context,
    so the admin backfill — which has only the mask and the file — resolves it the
    same way.

    Raises, writing nothing, when the mask has no SynDNA reference, the reference has
    no members, or the alignment names a feature outside the reference: each means
    the counts would not be the ones the mask describes.
    """
    if not alignment_path.exists():
        raise FileNotFoundError(f"syndna alignment parquet not found: {alignment_path}")
    syndna = await _mask_syndna_inserts(pool, mask_idx)
    if syndna is None:
        raise ValueError(f"mask {mask_idx} has no SynDNA reference; nothing to count against")
    reference_idx, inserts = syndna
    counted = syndna_read_counts(alignment_path, prep_sample_idx=prep_sample_idx)
    outside = sorted(set(counted) - set(inserts))
    if outside:
        raise ValueError(
            f"{alignment_path} aligns reads to feature_idx {outside[:5]}, which are not"
            f" members of SynDNA reference {reference_idx}"
        )
    async with pool.acquire() as conn, conn.transaction():
        return await replace_syndna_read_counts(
            conn,
            mask_idx=mask_idx,
            prep_sample_idx=prep_sample_idx,
            counts={f: counted.get(f, 0) for f in inserts},
        )


async def persist_qc_report(
    pool: asyncpg.Pool,
    prep_sample_idx: int,
    raw_qc_report: dict[str, Any],
    filtered_qc_report: dict[str, Any] | None = None,
) -> int:
    """Persist the fastqc-equivalent QC reports onto the 1:1 sequenced_sample
    row for `prep_sample_idx` and return its idx.

    The reports are the qc_report.json documents the runner read from the
    qc_report_raw / qc_report_filtered step sidecars; they are stored verbatim as
    JSONB (raw -> raw_qc_report, filtered -> filtered_qc_report). A workflow with
    no filtered report passes none, which stores SQL NULL so the row always
    describes the latest run. The pool-level merged report aggregates them on read.

    Fail-fast (loud) when no sequenced_sample row exists for the prep_sample —
    same ordering invariant as persist_read_metrics: a sequenced prep_sample
    reaches QC-report persistence only after pooling created its 1:1
    sequenced_sample, so a miss is a real ordering bug, not a benign skip. The
    UPDATE is idempotent — a workflow retried from the start overwrites with the
    same reports."""
    ss_idx = await pool.fetchval(
        "UPDATE qiita.sequenced_sample"
        " SET raw_qc_report = $2::jsonb,"
        "     filtered_qc_report = $3::jsonb"
        " WHERE prep_sample_idx = $1"
        " RETURNING idx",
        prep_sample_idx,
        json.dumps(raw_qc_report),
        None if filtered_qc_report is None else json.dumps(filtered_qc_report),
    )
    if ss_idx is None:
        raise RuntimeError(
            f"no sequenced_sample row for prep_sample_idx={prep_sample_idx}; "
            "QC-report persistence requires the sample to be pooled "
            "(its 1:1 sequenced_sample created) before fastq-to-parquet runs"
        )
    return ss_idx


class QcProducer(StrEnum):
    """Which gate a workflow's QC check rows are counted under."""

    NONE = "none"
    MASK = "mask"
    ALIGNMENT = "alignment"


async def persist_qc_checks(
    pool: asyncpg.Pool,
    *,
    work_ticket_idx: int,
    prep_sample_idx: int,
    qc_checks_path: Path,
    expected_producer: QcProducer,
) -> int:
    """Upsert the checks in `qc_checks_path` for `prep_sample_idx` under the producer the
    workflow declares, taken from the ticket, with the `data_type` check's metrics; nothing is
    written if any entry is bad (`upsert_qc_checks` refuses metrics that do not match their
    check) or the ticket lost its producer."""
    if not qc_checks_path.exists():
        raise FileNotFoundError(f"qc_checks file not found: {qc_checks_path}")
    checks = TypeAdapter(list[QcCheckResult]).validate_json(qc_checks_path.read_bytes())
    allowed = load_qc_reasons()
    problems = [] if checks else ["qc_checks is empty"]
    seen: set[str] = set()
    for c in checks:
        if c.prep_sample_idx != prep_sample_idx:
            problems.append(
                f"{c.check}: prep_sample_idx {c.prep_sample_idx}, expected {prep_sample_idx}"
            )
        if c.check in seen:
            problems.append(f"{c.check}: duplicate check")
        seen.add(c.check)
        if c.reason is not None and c.reason not in allowed[c.check]:
            problems.append(f"{c.check}: reason {c.reason!r} is not listed in qc_reasons.yml")
    if problems:
        raise ValueError(f"invalid qc_checks: {'; '.join(capped(problems, MAX_REPORTED_IDS))}")
    async with pool.acquire() as conn, conn.transaction():
        ticket = await conn.fetchrow(
            "SELECT mask_idx, alignment_idx FROM qiita.work_ticket WHERE work_ticket_idx = $1",
            work_ticket_idx,
        )
        if ticket is None:
            raise RuntimeError(f"no work_ticket row for work_ticket_idx={work_ticket_idx}")
        # Checks exist only for a sequenced prep_sample (ordering invariant, as persist_qc_report).
        if not await conn.fetchval(
            "SELECT idx FROM qiita.sequenced_sample WHERE prep_sample_idx = $1", prep_sample_idx
        ):
            raise RuntimeError(f"no sequenced_sample row for prep_sample_idx={prep_sample_idx}")
        producer = {"mask_idx": None, "alignment_idx": None}
        if expected_producer is not QcProducer.NONE:
            column = f"{expected_producer}_idx"
            if ticket[column] is None:
                raise RuntimeError(
                    f"persist-qc-checks requires work_ticket {work_ticket_idx} to carry a "
                    f"{column}; the column is NULL (the definition was removed by hand mid-flight)"
                )
            producer[column] = ticket[column]
        return await upsert_qc_checks(
            conn,
            work_ticket_idx=work_ticket_idx,
            **producer,
            checks=checks,
        )


async def register_files(
    *,
    staging_dir: str,
    files: dict[str, str],
    work_ticket_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> list[str]:
    """Register Parquet files in DuckLake via the data plane's DoAction.

    Signs the Ed25519 action token, calls Flight in a thread (FlightClient
    is synchronous), and returns the list of registered permanent paths.
    Status-state guards live in the caller; reference-add typically
    requires status='loading' before invoking.

    `work_ticket_idx` rides in the signed payload so the data plane can mint a
    unique, ticket-traceable lake filename per file — the producer reuses fixed
    basenames across loads, so the bare name would collide with an
    already-registered file in the same per-table dir.

    Some registrations REPLACE rows an earlier load wrote rather than appending
    (the data plane's `REPLACE_KEY_TABLES`, and `read` re-registered by the same
    ticket — see the data plane's `register_files`). Those per-table counts come back in
    `replaced` — non-zero entries only, the data plane drops the rest — and
    logging them here is what records the delete.

    Raises pyarrow.flight.FlightError on transport / data-plane failure.
    """
    results = await run_signed_flight_call(
        lambda: sign_action(
            action="register_files",
            payload={
                "staging_dir": staging_dir,
                "files": files,
                "work_ticket_idx": work_ticket_idx,
            },
            secret=signing_key,
        ),
        lambda token: _do_action("register_files", data_plane_url, token),
    )
    if not results:
        return []
    result_body = json.loads(results[0].body.to_pybytes())
    replaced = result_body.get("replaced") or {}
    if replaced:
        _log.info(
            "register_files replaced rows an earlier load wrote (work_ticket_idx=%s): %s",
            work_ticket_idx,
            replaced,
        )
    return result_body.get("registered", [])


# The DoAction names the wrappers below sign, and the label their refusals carry.
DELETE_REFERENCE_ACTION = "delete_reference"
DELETE_POOL_READS_ACTION = "delete_pool_reads"
DELETE_ALIGNMENT_BLOCK_ACTION = "delete_alignment_block"
DELETE_ALIGNMENT_SAMPLE_ACTION = "delete_alignment_sample"
SYNC_REFERENCE_EXCLUSION_ACTION = "sync_reference_exclusion"
SYNC_FEATURE_GENOME_ACTION = "sync_feature_genome"
MINT_PHYLOGENY_EDGE_ID_ACTION = "mint_phylogeny_edge_id"
CURRENT_PLACEMENT_RUNS_ACTION = "current_placement_runs"


async def delete_reference_data(
    *,
    reference_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict:
    """Delete a reference's DuckLake rows via the data plane's DoAction.

    Signs a `delete_reference` action token carrying only `reference_idx` and
    returns the data plane's per-table delete counts. The data plane computes
    which features are orphaned (owned by no other reference) from its own
    DuckLake `reference_membership` — shared features keep their sequences.

    Idempotent: a reference whose data never loaded deletes zero rows. Raises
    pyarrow.flight.FlightError on transport / data-plane failure, DataPlaneRefused
    when the data plane refuses."""
    with data_plane_refusal(DELETE_REFERENCE_ACTION):
        results = await run_signed_flight_call(
            lambda: sign_action(
                action=DELETE_REFERENCE_ACTION,
                payload={"reference_idx": reference_idx},
                secret=signing_key,
            ),
            lambda token: _do_action(DELETE_REFERENCE_ACTION, data_plane_url, token),
        )
    if not results:
        return {}
    return json.loads(results[0].body.to_pybytes())


async def delete_pool_reads_data(
    *,
    prep_sample_idxs: list[int],
    signing_key: bytes,
    data_plane_url: str,
) -> dict:
    """Delete a sequenced_pool's `read` / `read_mask` DuckLake rows via the data
    plane's DoAction.

    Signs a `delete_pool_reads` action token carrying the pool's prep_sample set
    (its reads/masks are keyed by `prep_sample_idx`; the data plane has no
    run/pool column to expand from) and returns the data plane's per-table delete
    counts. The set is exclusive to the pool — its prep_samples belong to no
    other pool — so the delete cannot touch another pool's reads.

    Idempotent: an empty set short-circuits without a Flight call (returns `{}`);
    a pool whose reads were never written deletes zero rows. Raises
    pyarrow.flight.FlightError on transport / data-plane failure, DataPlaneRefused
    when the data plane refuses."""
    if not prep_sample_idxs:
        return {}
    with data_plane_refusal(DELETE_POOL_READS_ACTION):
        results = await run_signed_flight_call(
            lambda: sign_action(
                action=DELETE_POOL_READS_ACTION,
                payload={"prep_sample_idxs": prep_sample_idxs},
                secret=signing_key,
            ),
            lambda token: _do_action(DELETE_POOL_READS_ACTION, data_plane_url, token),
        )
    if not results:
        return {}
    return json.loads(results[0].body.to_pybytes())


# Fixed advisory-lock key that serializes every reference-exclusion sync (see
# sync_reference_exclusion_data). Chosen distinct from the sweepers' keys
# (notify=…147, cli-login=…148) so it never blocks them.
_EXCLUSION_SYNC_ADVISORY_LOCK_KEY = 4_310_290_149
# The two bounds on the lock; `_sync_lake_mirror` says what each one does.
_EXCLUSION_SYNC_DO_ACTION_TIMEOUT_S = 30.0
_EXCLUSION_SYNC_LOCK_TIMEOUT_MS = 90_000


async def sync_reference_exclusion_data(
    *,
    pool: asyncpg.Pool,
    dest: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Re-materialize the resolved blocklist onto the data plane's lake mirror.

    Resolves the GLOBAL blocklist to its excluded feature_idx set (direct feature
    blocks plus every feature of a blocked genome, via
    ``repositories.reference_exclusion.resolve_excluded_features``), streams that
    set to a single-column (``feature_idx``) Parquet at `dest` on the shared
    scratch tree, and signs a ``sync_reference_exclusion`` DoAction so the data
    plane REPLACES its ``reference_exclusion`` mirror wholesale from the file.
    Returns the data plane's loaded feature_count.

    `dest` must live under the shared PATH_SCRATCH tree (the data plane
    re-validates it under its scratch root before reading). The set is tiny by
    design (a curated blocklist). The `feature_idx` list is resolved fully into
    memory by `resolve_excluded_features` and then written in `_CHUNK_SIZE` Arrow
    batches — the chunking bounds the Arrow allocation, not the Python-list peak.
    That is fine at the intended scale; if a single genome block ever expanded to
    a very large feature set (via `feature_genome`), switch the resolve to a
    server-side cursor like `export_member_genome`.

    Serialized by `_sync_lake_mirror`'s advisory lock. Without it a stale snapshot
    committed after a fresher one would let a blocked feature re-appear in the
    ``*_visible`` views until the next mutation (fail-open).

    Wholesale full-replace ⇒ idempotent + replay-safe: re-running converges to
    the same mirror. Meant to fire on every blocklist mutation AND after a
    reference load completes (a new assembly of an already-blocked genome mints
    fresh feature_idx that the re-resolve then catches). An EMPTY blocklist still
    writes a valid zero-row Parquet and still calls the DoAction — so the replace
    CLEARS the mirror (re-enabling everything) rather than leaving stale
    exclusions behind. Raises as `_sync_lake_mirror` does."""

    async def write_rows(conn: asyncpg.Connection, dest: Path) -> None:
        feature_idxs = await resolve_excluded_features(conn)
        await asyncio.to_thread(write_exclusion_parquet, feature_idxs, dest)

    return await _sync_lake_mirror(
        pool,
        _EXCLUSION_SYNC,
        dest=dest,
        write_rows=write_rows,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )


def write_exclusion_parquet(feature_idxs: list[int], dest: Path) -> None:
    """The resolved blocklist as a one-column Parquet at `dest`, written in
    `_CHUNK_SIZE` batches. The writer is created up front so an empty blocklist still
    writes a valid, typed Parquet (mirrors export_member_genome)."""
    writer = pq.ParquetWriter(
        str(dest),
        pa.schema([("feature_idx", pa.int64())]),
        compression=PARQUET_COMPRESSION_INTERMEDIATE,
    )
    try:
        for start in range(0, len(feature_idxs), _CHUNK_SIZE):
            chunk = feature_idxs[start : start + _CHUNK_SIZE]
            writer.write_table(pa.table({"feature_idx": pa.array(chunk, pa.int64())}))
    finally:
        writer.close()


class MirrorSyncNoAnswer(RuntimeError):
    """A mirror sync's DoAction answered no body: the data plane did not say what it
    loaded."""


class DataPlaneRefused(RuntimeError):
    """The data plane refused a DoAction: it answered a status that pyarrow raises as
    an `ArrowException` other than a `FlightError` (`qiita_common.data_plane_errors`,
    `DATA_PLANE_STATUS_SIGNATURES`). `data_plane_refusal` raises this in its place,
    cause chained. A retry of the same request is refused again."""


class MirrorSyncRefused(DataPlaneRefused):
    """The data plane refused a mirror sync's DoAction (`DataPlaneRefused`)."""


@contextlib.contextmanager
def data_plane_refusal(
    action: str, error: type[DataPlaneRefused] = DataPlaneRefused
) -> Iterator[None]:
    """Raise `error` for a data-plane refusal of `action` inside the block: an
    `ArrowException` carrying a status the server sent (`is_data_plane_status`). A
    `FlightError` passes unchanged, since every concrete one is also an
    `ArrowException`, and so does an Arrow error the client raised on its own side
    (an unparseable data-plane URL)."""
    try:
        yield
    except _flight.FlightError:
        raise
    except pa.ArrowException as exc:
        if not is_data_plane_status(exc):
            raise
        raise error(f"{action} was refused: {exc}") from exc


@dataclasses.dataclass(frozen=True, slots=True)
class _MirrorSync:
    """One lake mirror's sync settings: its DoAction, the advisory-lock key that
    serializes its syncs, the two bounds on that lock (see `_sync_lake_mirror`), and
    the key of the loaded count in the DoAction's answer."""

    action: str
    lock_key: int
    lock_timeout_ms: int
    do_action_timeout_s: float
    answer_key: str


_EXCLUSION_SYNC = _MirrorSync(
    action=SYNC_REFERENCE_EXCLUSION_ACTION,
    lock_key=_EXCLUSION_SYNC_ADVISORY_LOCK_KEY,
    lock_timeout_ms=_EXCLUSION_SYNC_LOCK_TIMEOUT_MS,
    do_action_timeout_s=_EXCLUSION_SYNC_DO_ACTION_TIMEOUT_S,
    answer_key="feature_count",
)


# How far past a mirror's `lock_timeout` its lock statement's own timeout sits, so
# Postgres's LockNotAvailableError ends the wait first. A margin, not a measurement.
_MIRROR_SYNC_LOCK_WAIT_MARGIN_S = 30.0


async def _sync_lake_mirror(
    pool: asyncpg.Pool,
    spec: _MirrorSync,
    *,
    dest: Path,
    write_rows: Callable[[asyncpg.Connection, Path], Awaitable[None]],
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Replace one lake mirror wholesale: under `spec`'s transaction-scoped advisory
    lock, `write_rows` writes the Postgres rows to a Parquet at `dest` on the
    lock-holding connection, and a signed `spec.action` DoAction replaces the mirror
    from it. Returns the count the data plane loaded.

    The lock is held across the read, the write and the DoAction. A mirror is a
    wholesale replace from a snapshot, which is not commutative: two concurrent syncs
    could commit at the data plane out of the order they read Postgres, and the
    older snapshot would win. The lock is blocking, not a try-lock, because every
    sync must complete; syncs then commit in the order they took it, each reading
    the committed state, so the last one reflects Postgres. It is a database lock,
    so it serializes a multi-instance control plane, and it admits one writer of the
    fixed `dest` at a time.

    Both ends are bounded so a hung data plane cannot hold the lock forever: the
    holder's DoAction times out after `spec.do_action_timeout_s` (a FlightError),
    and a waiter gives up after `spec.lock_timeout_ms` rather than queue without
    end. The lock timeout is above the DoAction's, so back-to-back syncs queue.

    A failed sync raises one of `MIRROR_SYNC_FAILURES`: pyarrow.flight.FlightError on a transport or
    data-plane failure, MirrorSyncRefused when the data plane refuses the DoAction,
    asyncpg.LockNotAvailableError when another sync holds the lock past
    `spec.lock_timeout_ms`, and MirrorSyncNoAnswer when the data plane answers no
    body. Any other error (a local I/O or Postgres error, an Arrow error the client
    raised) propagates as it is."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(f"SET LOCAL lock_timeout = '{spec.lock_timeout_ms}ms'")
        # The pool's `command_timeout` (`db.get_pool`) cancels this wait with a
        # TimeoutError when it is shorter than `lock_timeout` (asyncpg 0.31.0, measured),
        # so the statement's own timeout sits past it and Postgres ends the wait.
        await conn.execute(
            "SELECT pg_advisory_xact_lock($1)",
            spec.lock_key,
            timeout=spec.lock_timeout_ms / 1000 + _MIRROR_SYNC_LOCK_WAIT_MARGIN_S,
        )
        dest.parent.mkdir(parents=True, exist_ok=True)
        await write_rows(conn, dest)
        with data_plane_refusal(spec.action, MirrorSyncRefused):
            results = await run_signed_flight_call(
                lambda: sign_action(
                    action=spec.action, payload={"dest": str(dest)}, secret=signing_key
                ),
                lambda token: _do_action(
                    spec.action, data_plane_url, token, spec.do_action_timeout_s
                ),
            )
    if not results:
        raise MirrorSyncNoAnswer(f"{spec.action} returned no result body")
    return json.loads(results[0].body.to_pybytes())[spec.answer_key]


# The sync failures `_sync_lake_mirror` reports, which its callers map or swallow as
# one set; any other error it propagates is a fault of ours.
MIRROR_SYNC_FAILURES: tuple[type[Exception], ...] = (
    _flight.FlightError,
    asyncpg.LockNotAvailableError,
    MirrorSyncRefused,
    MirrorSyncNoAnswer,
)


# Serializes every `feature_genome` mirror sync (`_sync_lake_mirror` says why).
# Distinct from the other keys.
_FEATURE_GENOME_SYNC_ADVISORY_LOCK_KEY = 4_310_290_150
# The mirror is the whole of `qiita.feature_genome` (298,423 rows on the deploy,
# 2026-12-07), so its replace gets a longer bound than the blocklist's; a bound, not
# a measurement.
_FEATURE_GENOME_SYNC_DO_ACTION_TIMEOUT_S = 120.0
_FEATURE_GENOME_SYNC_LOCK_TIMEOUT_MS = 180_000
_FEATURE_GENOME_SCHEMA = pa.schema([("feature_idx", pa.int64()), ("genome_idx", pa.int64())])
_FEATURE_GENOME_SYNC = _MirrorSync(
    action=SYNC_FEATURE_GENOME_ACTION,
    lock_key=_FEATURE_GENOME_SYNC_ADVISORY_LOCK_KEY,
    lock_timeout_ms=_FEATURE_GENOME_SYNC_LOCK_TIMEOUT_MS,
    do_action_timeout_s=_FEATURE_GENOME_SYNC_DO_ACTION_TIMEOUT_S,
    answer_key="row_count",
)


async def sync_feature_genome_data(
    *,
    pool: asyncpg.Pool,
    dest: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Replace the data plane's `feature_genome` mirror with the whole of
    `qiita.feature_genome`, and return the row count the data plane loaded.

    Writes every `(feature_idx, genome_idx)` row to a Parquet at `dest`, under the
    shared PATH_SCRATCH tree, and signs a `sync_feature_genome` DoAction that replaces
    the mirror from it in one lake transaction, under `_sync_lake_mirror`'s lock. The
    rows are written by `_export_query_to_parquet_on`, off the event loop. Raises as
    `_sync_lake_mirror` does."""

    async def write_rows(conn: asyncpg.Connection, dest: Path) -> None:
        await _export_query_to_parquet_on(
            conn,
            sql="SELECT feature_idx, genome_idx FROM qiita.feature_genome",
            params=(),
            schema=_FEATURE_GENOME_SCHEMA,
            sink=dest,
        )

    return await _sync_lake_mirror(
        pool,
        _FEATURE_GENOME_SYNC,
        dest=dest,
        write_rows=write_rows,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )


def feature_genome_sync_dest(staging_root: Path) -> Path:
    """The Parquet under the shared scratch staging root that a `feature_genome` sync
    writes and the data plane reads. One fixed path: the sync's advisory lock admits
    one writer at a time."""
    return staging_root / "feature_genome" / "feature_genome.parquet"


# An UPDATE rewrites every DuckLake data file it touches, and this one covers a
# whole reference's phylogeny rows — the trees it has to cover run to a few hundred
# thousand nodes. This is a bound, not a measurement: nothing has been timed at that
# size. A timeout surfaces as a 502 the caller may re-issue, which is safe because
# the second call re-reads the counts before writing.
_MINT_PHYLOGENY_EDGE_ID_DO_ACTION_TIMEOUT_S = 300.0


async def mint_phylogeny_edge_id_data(
    *,
    reference_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, int]:
    """Give one reference's phylogeny rows the edge numbering placement joins on.

    Why the column can be NULL and what depends on it: see "Edge numbering
    (`edge_id`)" in `docs/architecture/reference-data.md`.

    Signs a ``mint_phylogeny_edge_id`` DoAction. The data plane mints only when the
    reference's whole tree carries NULL, so a partly numbered tree comes back
    untouched rather than half-written. Returns its counts verbatim —
    ``reference_idx``, ``phylogeny_rows``, ``already_numbered_rows``,
    ``minted_rows``; the caller decides which combinations are errors. Raises
    pyarrow.flight.FlightError on transport / data-plane failure, DataPlaneRefused
    when the data plane refuses, and RuntimeError when the data plane answers with no
    result body."""
    with data_plane_refusal(MINT_PHYLOGENY_EDGE_ID_ACTION):
        results = await run_signed_flight_call(
            lambda: sign_action(
                action=MINT_PHYLOGENY_EDGE_ID_ACTION,
                payload={"reference_idx": reference_idx},
                secret=signing_key,
            ),
            lambda token: _do_action(
                MINT_PHYLOGENY_EDGE_ID_ACTION,
                data_plane_url,
                token,
                _MINT_PHYLOGENY_EDGE_ID_DO_ACTION_TIMEOUT_S,
            ),
        )
    if not results:
        raise RuntimeError(
            f"mint_phylogeny_edge_id for reference {reference_idx} returned no result"
            " body, so what it changed is unknown"
        )
    return json.loads(results[0].body.to_pybytes())


# The Postgres subjects `fill_lake_genome_idx` reads, in its staged file's column order.
_LAKE_GENOME_SUBJECT_SCHEMA = pa.schema(
    [
        ("prep_sample_idx", pa.int64()),
        ("processing_idx", pa.int64()),
        ("kind", pa.string()),
        ("bin_id", pa.string()),
        ("genome_idx", pa.int64()),
    ]
)


async def lake_genome_unfilled_runs(
    *, signing_key: bytes, data_plane_url: str
) -> list[dict[str, int]]:
    """The assembly runs whose lake `assembly_membership` or `bin_quality` rows carry a
    NULL `genome_idx`, each `{prep_sample_idx, processing_idx, membership_rows,
    bin_quality_rows, bin_quality_without_subject}`: the data plane's
    read-only ``lake_genome_unfilled`` DoAction. Raises pyarrow.flight.FlightError on
    transport / data-plane failure, and RuntimeError on an answer with no body."""
    results = await run_signed_flight_call(
        lambda: sign_action(action="lake_genome_unfilled", payload={}, secret=signing_key),
        lambda token: _do_action("lake_genome_unfilled", data_plane_url, token),
    )
    if not results:
        raise RuntimeError("lake_genome_unfilled returned no result body")
    return json.loads(results[0].body.to_pybytes())["runs"]


async def fill_lake_genome_idx_data(
    pool: asyncpg.Pool,
    *,
    runs: list[tuple[int, int]],
    dest: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> dict:
    """Stage the Postgres subjects of `runs` (`(prep_sample_idx, processing_idx)`
    pairs) with their `genome_idx` at `dest`, on the shared scratch tree, and sign a
    ``fill_lake_genome_idx`` DoAction that fills the lake copy's NULL `genome_idx`, in
    `assembly_membership` and `bin_quality`, from them, for `runs` only (the data
    plane's `fill_lake_genome_idx` says what it refuses: a planned run left with a NULL
    row, one with no stamped Postgres row included).
    Returns its answer, `{filled: [{prep_sample_idx, processing_idx, membership_rows,
    bin_quality_rows}], membership_rows, bin_quality_rows}`.

    The subjects are every distinct stamped `(prep_sample_idx, processing_idx, kind,
    bin_id, genome_idx)` of those runs, superseded rows included: the data plane
    fills only rows the lake still holds."""
    await _export_query_to_parquet(
        pool,
        sql=(
            "SELECT DISTINCT am.prep_sample_idx, am.processing_idx, am.kind, am.bin_id,"
            " am.genome_idx FROM qiita.assembly_membership am"
            " JOIN unnest($1::bigint[], $2::bigint[]) AS r(prep_sample_idx, processing_idx)"
            "   USING (prep_sample_idx, processing_idx)"
            " WHERE am.genome_idx IS NOT NULL"
        ),
        params=([ps for ps, _ in runs], [proc for _, proc in runs]),
        schema=_LAKE_GENOME_SUBJECT_SCHEMA,
        sink=dest,
    )
    results = await run_signed_flight_call(
        lambda: sign_action(
            action="fill_lake_genome_idx",
            payload={
                "dest": str(dest),
                "runs": [{"prep_sample_idx": ps, "processing_idx": proc} for ps, proc in runs],
            },
            secret=signing_key,
        ),
        lambda token: _do_action("fill_lake_genome_idx", data_plane_url, token),
    )
    if not results:
        raise RuntimeError("fill_lake_genome_idx returned no result body")
    return json.loads(results[0].body.to_pybytes())


async def sync_reference_exclusion(
    pool: asyncpg.Pool,
    *,
    dest: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Workflow-primitive wrapper around `sync_reference_exclusion_data`.

    The runner dispatches the `sync-reference-exclusion` action step near the end of
    every reference-load workflow (reference-add, local-reference-add,
    host-reference-add, local-host-reference-add), followed only by
    `sync-feature-genome`, so a reference load that adds a
    fresh assembly of an already-blocked genome — minting new feature_idx the
    standing lake mirror can't know about — re-resolves the whole blocklist and
    REPLACES the mirror wholesale. `dest` is the per-attempt
    workspace Parquet the runner supplies (under the shared PATH_SCRATCH tree the
    data plane re-validates). Mirrors the delete_read_mask_block ->
    delete_read_mask_block_data primitive/signer split: the pool-positional
    primitive is the runner-facing entry, the `_data` signer does the work.

    Returns `{synced_feature_count, synced}`. A sync failure (`MIRROR_SYNC_FAILURES`:
    a data-plane failure or refusal, no answer, or a concurrent-sync lock timeout) is
    caught and logged, NOT raised: this runs at the end of the workflow, and by the time
    it runs the reference is `indexing` (host / mid-fan-out) or `active`, so letting
    a failed sync propagate would drive the workflow-level `failure_status` PATCH
    and clobber a fully-loaded, index-registered reference to `failed` (on the
    sharded path it would even fail the still-running shard children). The mirror
    sync is status-neutral, idempotent, and separately reconcilable, so its failure
    must not fail the load. The (bounded, fail-OPEN) cost — a fresh assembly of an
    already-blocked genome staying visible until the mirror is refreshed — is
    reconciled out of band by the next blocklist mutation's sync or an operator
    `POST /reference/exclusion/sync`. Any other error (a bug of ours) still
    propagates. NOTE the swallow means a `/run` redrive does NOT re-attempt the sync
    (the step records COMPLETED) — reconciliation is the out-of-band paths above,
    by design. Contrast `sync_reference_exclusion_data` / the admin route, which
    DO surface the failure (502/503) because there the caller — not a half-built
    reference — bears it."""
    synced = await _post_load_sync(
        sync_reference_exclusion_data(
            pool=pool, dest=dest, signing_key=signing_key, data_plane_url=data_plane_url
        ),
        mirror="reference-exclusion",
        consequence="the data-plane mirror may be stale",
        recovery="the next blocklist mutation or POST /reference/exclusion/sync",
    )
    return {"synced_feature_count": synced, "synced": synced is not None}


async def _post_load_sync(
    sync: Awaitable[int], *, mirror: str, consequence: str, recovery: str
) -> int | None:
    """The count a reference load's mirror sync loaded, or None when the sync failed
    (`MIRROR_SYNC_FAILURES`), which is logged and swallowed: `sync_reference_exclusion`
    says why a step near the end of the load must not fail it. Any other error
    propagates."""
    try:
        return await sync
    except MIRROR_SYNC_FAILURES as exc:
        _log.warning(
            "post-load %s mirror sync failed (%s: %s); the reference load is"
            " unaffected, but %s until it is synced: %s.",
            mirror,
            type(exc).__name__,
            exc,
            consequence,
            recovery,
        )
        return None


async def sync_feature_genome(
    pool: asyncpg.Pool,
    *,
    dest: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Workflow-primitive wrapper around `sync_feature_genome_data`, the tail step of
    every reference-load workflow, after `sync-reference-exclusion`: the load wrote
    `qiita.feature_genome` links, and the reference genome map is served from the
    lake mirror. Returns `{synced_row_count, synced}`. A sync failure
    (`MIRROR_SYNC_FAILURES`) is logged and swallowed, for the reasons
    `sync_reference_exclusion` gives; the cost here is that a genome map read before
    the next sync is refused when the route's pair count or checksum no longer
    matches the mirror's rows. The operator recovery is
    `POST /reference/feature-genome/sync`."""
    synced = await _post_load_sync(
        sync_feature_genome_data(
            pool=pool, dest=dest, signing_key=signing_key, data_plane_url=data_plane_url
        ),
        mirror="feature_genome",
        consequence="its genome map is refused",
        recovery="POST /reference/feature-genome/sync",
    )
    return {"synced_row_count": synced, "synced": synced is not None}


async def mask_metrics_data(
    *,
    mask_idx: int,
    prep_sample_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, int]:
    """Aggregate a sample's per-stage read counts for one mask from the DuckLake
    `read_mask` table via the data plane's `mask_metrics` DoAction.

    Returns `{raw, biological, quality_filtered, spikein, row_count}` — the
    both-mates (`*_r1r2`) totals `sequenced_sample` stores plus `row_count` (one
    per read/pair) the reconcile count-assertion checks against `sequence_range`.
    The buckets are produced by the data plane's `mask_metrics_counts`, the Rust
    twin of `_read_mask_counts`; the two must agree (pinned by
    `tests/test_read_mask_counts.py::test_rust_reason_lists_match_the_python_bucket_map`).
    Unlike the per-sample path's local-parquet `_read_mask_counts`, this reads the
    PERSISTED table because a block-masked sample's rows are written by several
    blocks. Raises pyarrow.flight.FlightError on transport / data-plane failure,
    RuntimeError on an empty result."""
    results = await run_signed_flight_call(
        lambda: sign_action(
            action="mask_metrics",
            payload={"mask_idx": mask_idx, "prep_sample_idx": prep_sample_idx},
            secret=signing_key,
        ),
        lambda token: _do_action("mask_metrics", data_plane_url, token),
    )
    if not results:
        raise RuntimeError("mask_metrics DoAction returned no result")
    return json.loads(results[0].body.to_pybytes())


async def current_placement_runs(
    *,
    processing_idxs: list[int],
    signing_key: bytes,
    data_plane_url: str,
) -> list[PlacementRunKey]:
    """The current runs of the placements `processing_idxs` names (placed over the
    membership the lake holds now), from the data plane's `current_placement_runs`
    DoAction. Raises pyarrow.flight.FlightError on transport / data-plane failure,
    DataPlaneRefused when the data plane refuses."""
    with data_plane_refusal(CURRENT_PLACEMENT_RUNS_ACTION):
        results = await run_signed_flight_call(
            lambda: sign_action(
                action=CURRENT_PLACEMENT_RUNS_ACTION,
                payload={"processing_idxs": processing_idxs},
                secret=signing_key,
            ),
            lambda token: _do_action(CURRENT_PLACEMENT_RUNS_ACTION, data_plane_url, token),
        )
    if not results:
        raise RuntimeError("current_placement_runs DoAction returned no result")
    return [
        PlacementRunKey.model_validate(run)
        for run in json.loads(results[0].body.to_pybytes())["runs"]
    ]


async def delete_read_mask_block_data(
    *,
    mask_idx: int,
    members: list[dict[str, int]],
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Delete one block's exact `read_mask` footprint via the `delete_read_mask_block`
    DoAction, returning the rows-deleted count.

    `members` is the block's cover-map as `{prep_sample_idx, sequence_idx_start,
    sequence_idx_stop}` dicts (from `block_member`). The data plane deletes the
    rows for `mask_idx` whose `(prep_sample_idx, sequence_idx)` fall in those
    sub-ranges — exact by construction (per-member OR), so a split sample's
    sibling-block rows survive. This is the idempotent-block-replace step run
    immediately before register-files.

    Idempotent: a fresh block (no rows yet) deletes 0 and still succeeds; an empty
    `members` list short-circuits without a Flight call (an empty block is a
    control-plane bug the runner never dispatches, guarded here too). Raises
    pyarrow.flight.FlightError on transport / data-plane failure."""
    if not members:
        return 0
    results = await run_signed_flight_call(
        lambda: sign_action(
            action="delete_read_mask_block",
            payload={"mask_idx": mask_idx, "members": members},
            secret=signing_key,
        ),
        lambda token: _do_action("delete_read_mask_block", data_plane_url, token),
    )
    if not results:
        return 0
    return json.loads(results[0].body.to_pybytes()).get("rows_deleted", 0)


async def delete_alignment_block_data(
    *,
    alignment_idx: int,
    members: list[dict[str, int]],
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Delete one block's exact `alignment` footprint via the
    `delete_alignment_block` DoAction, returning the rows-deleted count. The
    alignment twin of `delete_read_mask_block_data`.

    `members` is the block's cover-map as `{prep_sample_idx, sequence_idx_start,
    sequence_idx_stop}` dicts (from `block_member`). The data plane deletes the
    rows for `alignment_idx` whose `(prep_sample_idx, sequence_idx)` fall in those
    sub-ranges — exact by construction (per-member OR) and feature_idx-agnostic
    (all of a read's alignment rows go, since a read produces multiple rows via
    cross-shard + PE multiplicity), so a split sample's sibling-block rows survive.
    This is the idempotent-block-replace step run immediately before register-files.

    Idempotent: a fresh block (no rows yet) deletes 0 and still succeeds; an empty
    `members` list short-circuits without a Flight call (an empty block is a
    control-plane bug the runner never dispatches, guarded here too). Raises
    pyarrow.flight.FlightError on transport / data-plane failure."""
    if not members:
        return 0
    results = await run_signed_flight_call(
        lambda: sign_action(
            action=DELETE_ALIGNMENT_BLOCK_ACTION,
            payload={"alignment_idx": alignment_idx, "members": members},
            secret=signing_key,
        ),
        lambda token: _do_action(DELETE_ALIGNMENT_BLOCK_ACTION, data_plane_url, token),
    )
    if not results:
        return 0
    return json.loads(results[0].body.to_pybytes()).get("rows_deleted", 0)


async def delete_alignment_sample_data(
    *,
    alignment_idx: int,
    prep_sample_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> int:
    """Delete one `(alignment_idx, prep_sample_idx)` pair's alignment rows via the
    `delete_alignment_sample` DoAction, returning the rows-deleted count. The
    per-sample twin of `delete_alignment_block_data`.

    Signs an action token carrying that pair and nothing else — the data plane's
    payload rejects any extra field. What the pair selects, and why it rather than
    the block, is on the Rust `delete_alignment_sample`.
    Idempotent: a fresh sample (no rows yet) deletes 0 and still succeeds. Raises
    pyarrow.flight.FlightError on transport / data-plane failure."""
    results = await run_signed_flight_call(
        lambda: sign_action(
            action=DELETE_ALIGNMENT_SAMPLE_ACTION,
            payload={"alignment_idx": alignment_idx, "prep_sample_idx": prep_sample_idx},
            secret=signing_key,
        ),
        lambda token: _do_action(DELETE_ALIGNMENT_SAMPLE_ACTION, data_plane_url, token),
    )
    if not results:
        return 0
    return json.loads(results[0].body.to_pybytes()).get("rows_deleted", 0)


async def _finalize_sample_metrics(
    conn: asyncpg.Connection,
    *,
    prep_sample_idx: int,
    mask_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> None:
    """Roll a finalized sample's per-stage read counts onto its sequenced_sample,
    with the fail-loud count assertion. The block-compute analog of
    `persist_read_metrics`, but sourced from the DuckLake `mask_metrics` aggregate
    (across all the sample's blocks) rather than a single local parquet.

    Count assertion: the total `read_mask` rows for `(prep_sample, mask)`
    must equal the sample's `sequence_range` count (`stop - start + 1`, one per
    read/pair). This runs only once the finalize gate has confirmed every covering
    block completed, so a mismatch is a real cover-map / masking defect (the
    blocks did not fully tile the sample) — raise, don't persist a wrong count.
    The UPDATE mirrors persist_read_metrics; the DB CHECK
    (quality_filtered <= biological <= raw) holds by construction."""
    counts = await mask_metrics_data(
        mask_idx=mask_idx,
        prep_sample_idx=prep_sample_idx,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )
    expected = await conn.fetchval(
        "SELECT sequence_idx_stop - sequence_idx_start + 1"
        "  FROM qiita.sequence_range WHERE prep_sample_idx = $1",
        prep_sample_idx,
    )
    if expected is None:
        raise RuntimeError(
            f"no sequence_range for prep_sample_idx={prep_sample_idx}; a sequenced "
            "sample reconciled from a block must have a minted read range"
        )
    if counts["row_count"] != expected:
        raise RuntimeError(
            f"read_mask row count {counts['row_count']} != sequence_range count "
            f"{expected} for (prep_sample={prep_sample_idx}, mask={mask_idx}); the "
            "block cover-map does not fully tile the sample's reads (a planning or "
            "masking defect) — refusing to finalize a partially-masked sample"
        )
    ss_idx = await _update_sequenced_sample_read_counts(
        conn,
        prep_sample_idx,
        raw=counts["raw"],
        biological=counts["biological"],
        quality_filtered=counts["quality_filtered"],
        # The block workflow (read-mask-block) is qc -> host_filter only: it runs
        # no syndna step, so a block mask never carries a spike-in. The data plane
        # still emits the key; `.get` keeps this honest if an older DP is deployed.
        spikein=counts.get("spikein", 0),
    )
    if ss_idx is None:
        raise RuntimeError(
            f"no sequenced_sample row for prep_sample_idx={prep_sample_idx}; "
            "block reconcile requires the sample to be pooled (its 1:1 "
            "sequenced_sample created) before masking"
        )


async def delete_read_mask_block(
    pool: asyncpg.Pool,
    *,
    block_idx: int,
    mask_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Idempotent block replace: delete this block's exact `read_mask` footprint
    before register-files re-writes it, so a block re-run never double-counts.

    Reads the block's cover-map (`block_member`) and asks the data plane to delete
    the `read_mask` rows for `mask_idx` whose `(prep_sample_idx, sequence_idx)`
    fall in the members' sub-ranges. The delete is exact by construction (per-member
    OR residual), so a sample split across several blocks keeps its sibling blocks'
    rows — only THIS block's footprint goes.

    On a fresh block this deletes 0 rows (nothing registered yet); on a re-run
    (retry, or an operator-resubmitted block covering the same footprint) it clears
    the prior rows so the subsequent register-files leaves exactly one copy and the
    reconcile count-assertion holds. Read-only on Postgres — the delete lands in
    DuckLake. Returns the rows-deleted count for the workflow log."""
    members = [
        {
            "prep_sample_idx": prep_sample_idx,
            "sequence_idx_start": min_seq,
            "sequence_idx_stop": max_seq,
        }
        for prep_sample_idx, min_seq, max_seq in await fetch_block_members(pool, block_idx)
    ]
    if not members:
        raise RuntimeError(
            f"block {block_idx} has no block_member rows; a block must carry its "
            "cover-map (materialized at plan time) before any step runs"
        )
    rows_deleted = await delete_read_mask_block_data(
        mask_idx=mask_idx,
        members=members,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )
    return {"block_idx": block_idx, "rows_deleted": rows_deleted}


async def reconcile_block(
    pool: asyncpg.Pool,
    *,
    block_idx: int,
    mask_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Terminal step of the bulk-block read-mask workflow: mark this block done,
    then finalize each sample it covers whose LAST covering block just completed.

    In one transaction (the whole reconcile is atomic):

    1. Flip this block to 'completed' — its `read_mask` rows are registered
       (register-files ran before this step).
    2. For each covered sample, in a stable prep_sample_idx order (deadlock-free):
       take the `mask_sample` gate row's `FOR UPDATE` lock (serializes concurrent
       block finalizers of the same sample), skip if already 'completed'
       (idempotent / lost the race), skip if any covering block is not yet
       'completed' (a sibling still owes reads), else roll the per-stage counts
       onto `sequenced_sample` (with the count assertion) and flip the gate to
       'completed'.

    The lock is held across the metrics DoAction so the check-and-flip is atomic;
    a block is a long SLURM job, so this per-sample lock hold is rare and cheap.
    Idempotent: a re-run flips nothing new (its block is already completed and its
    samples already finalized). Returns a summary of the samples this block
    finalized."""
    finalized: list[int] = []
    async with pool.acquire() as conn, conn.transaction():
        # This block's work is done; count it as completed BEFORE the per-sample
        # gate check below (same txn — the UPDATE is visible to our own SELECTs).
        # Guarded so the bool is meaningful, but we proceed regardless: a re-run
        # where it is already completed still (idempotently) finalizes its samples.
        await set_block_state(
            conn,
            block_idx=block_idx,
            new_state=BLOCK_COMPLETED,
            expected_states=[BLOCK_PENDING, BLOCK_PROCESSING, BLOCK_FAILED],
        )
        for prep_sample_idx, _min_seq, _max_seq in await fetch_block_members(conn, block_idx):
            state = await lock_mask_sample(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
            if state is None:
                raise RuntimeError(
                    f"mask_sample gate row missing for (mask={mask_idx}, "
                    f"prep_sample={prep_sample_idx}); it must be materialized PENDING "
                    "at plan time before any block runs"
                )
            if state == MASK_SAMPLE_COMPLETED:
                # Already finalized (idempotent re-run, or a concurrent block
                # finalizer won this sample's race) — nothing to do.
                continue
            if state == MASK_SAMPLE_INVALIDATED:
                # The pair was withdrawn. Skipped BEFORE _finalize_sample_metrics,
                # which writes this sample's counts onto sequenced_sample: those
                # counts would describe a pass-set no consumer may read. The
                # withdrawal stands until someone restores the pair.
                raise MaskSampleInvalidated(mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
            if await has_incomplete_covering_block(
                conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx
            ):
                # A sibling block still owes this sample reads — do not finalize a
                # partially-masked sample (the export gate depends on this).
                continue
            await _finalize_sample_metrics(
                conn,
                prep_sample_idx=prep_sample_idx,
                mask_idx=mask_idx,
                signing_key=signing_key,
                data_plane_url=data_plane_url,
            )
            await finalize_mask_sample(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
            finalized.append(prep_sample_idx)
    return {"block_idx": block_idx, "finalized_samples": finalized}


async def finalize_mask_sample_gate(
    pool: asyncpg.Pool,
    *,
    mask_idx: int,
    prep_sample_idx: int,
) -> dict[str, int]:
    """Terminal step of the per-sample read-mask workflow: record this sample's
    masking as completed in the qiita.mask_sample gate.

    The per-sample twin of `reconcile_block`'s gate flip. Per-sample masking is
    atomic per ticket (one ticket produces the whole mask, made durable by the
    preceding register-files step), so there is no partial state to model — the gate
    goes straight to 'completed' via an idempotent upsert. Runs AFTER register-files
    so the gate never reads 'completed' before the masked reads are in DuckLake. A
    workflow retried from the start re-runs this and re-affirms 'completed'. What the
    write refuses: `_complete_mask_sample_gate`."""
    async with pool.acquire() as conn, conn.transaction():
        await _complete_mask_sample_gate(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
    return {"mask_idx": mask_idx, "prep_sample_idx": prep_sample_idx}


async def _complete_mask_sample_gate(
    conn: asyncpg.Connection,
    *,
    mask_idx: int,
    prep_sample_idx: int,
) -> None:
    """Write the `(mask_idx, prep_sample_idx)` gate row to 'completed' on the caller's
    transaction.

    `mask_idx` is a config hash shared with the block path, so a sample can (in the
    pathological cross-path case) be masked by BOTH a per-sample ticket and an
    in-flight block under the SAME mask_idx. Blindly upserting to 'completed' would
    stomp the block's legitimate 'pending' gate row and make `reconcile_block`
    short-circuit (it reads 'completed' as "already finalized"), silently dropping
    the block's per-sample finalize over a now-double-written read_mask footprint. So
    refuse loudly when a covering block is still masking this footprint — the block
    path owns that gate.

    The check (`has_incomplete_covering_block`) and the write
    (`upsert_mask_sample_completed`) are made atomic w.r.t. the concurrent block
    planner by a `(mask_idx, prep_sample)` advisory lock held across both: without
    it, this path and a block plan could each read "no conflict" before either
    writes, and both would proceed (the cross-path double-mask). With the lock,
    whichever runs second sees the other's committed state and refuses here (or the
    planner raises `BlockMaskResubmitError`).

    Raises `MaskSampleInvalidated` when the row was withdrawn (see
    `upsert_mask_sample_completed`)."""
    # Serialize against the block planner's create_mask_sample_pending for this
    # footprint (contract: see lock_mask_sample_gate_advisory). Held to commit.
    await lock_mask_sample_gate_advisory(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
    if await has_incomplete_covering_block(
        conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx
    ):
        raise RuntimeError(
            f"refusing to finalize the mask_sample gate for (mask={mask_idx}, "
            f"prep_sample={prep_sample_idx}): a covering block is still masking the "
            "same footprint under this mask_idx (cross-path double-mask). The block "
            "path owns this gate."
        )
    await upsert_mask_sample_completed(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)


async def complete_empty_mask_sample_in_tx(
    conn: asyncpg.Connection,
    *,
    mask_idx: int,
    prep_sample_idx: int,
    current_work_ticket_idx: int | None,
) -> int | None:
    """Record a prep_sample that ingest found empty as masked under `mask_idx`, on the
    caller's transaction, and return the ingest ticket that shows it was found empty.
    Write nothing and return None when no ingest shows that: it has none, or its
    newest did not end that way (`fetch_empty_ingest_tickets`, which defines
    `current_work_ticket_idx`).

    There are no reads to mask, so the pass-set is empty and complete: the gate goes
    to 'completed' like any other finished mask, and consumers serve an empty
    pass-set. The rows a finished mask would leave are written too, so a reader sees
    the prep_sample like any other: all-zero read counts on its sequenced_sample,
    and a zero per insert when the mask carries a SynDNA reference (the SynDNA
    export refuses a completed prep_sample that has no count rows).

    The record is read here, on the write's own transaction and under the
    prep_sample's range lock (`lock_prep_sample_range`), so no caller writes the gate
    without it and no range lands between the read and the commit. Raises
    `MaskSampleInvalidated` when the gate row was withdrawn; the count writes go with
    the caller's rollback. A prep_sample that later gains reads loses this record
    (`clear_empty_mask_completions`)."""
    require_transaction(conn)
    # The gate lock, then the range lock, before any row write: the order the block
    # planner takes them in, so the writers of this prep_sample queue rather than
    # deadlock.
    await lock_mask_sample_gate_advisory(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
    await lock_prep_sample_range(conn, prep_sample_idx=prep_sample_idx)
    proof = (
        await fetch_empty_ingest_tickets(
            conn,
            prep_sample_idxs=[prep_sample_idx],
            current_work_ticket_idx=current_work_ticket_idx,
        )
    ).get(prep_sample_idx)
    if proof is None:
        return None
    ss_idx = await _update_sequenced_sample_read_counts(
        conn, prep_sample_idx, raw=0, biological=0, quality_filtered=0, spikein=0
    )
    if ss_idx is None:
        raise RuntimeError(
            f"no sequenced_sample row for prep_sample_idx={prep_sample_idx}; a prep_sample "
            "recorded as masked must be pooled (its 1:1 sequenced_sample created)"
        )
    syndna = await _mask_syndna_inserts(conn, mask_idx)
    if syndna is not None:
        _reference_idx, inserts = syndna
        await replace_syndna_read_counts(
            conn,
            mask_idx=mask_idx,
            prep_sample_idx=prep_sample_idx,
            counts=dict.fromkeys(inserts, 0),
        )
    await _complete_mask_sample_gate(conn, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx)
    return proof


async def complete_empty_mask_sample(
    pool: asyncpg.Pool,
    *,
    mask_idx: int,
    prep_sample_idx: int,
    current_work_ticket_idx: int | None,
) -> int | None:
    """`complete_empty_mask_sample_in_tx` in a transaction of its own."""
    async with pool.acquire() as conn, conn.transaction():
        return await complete_empty_mask_sample_in_tx(
            conn,
            mask_idx=mask_idx,
            prep_sample_idx=prep_sample_idx,
            current_work_ticket_idx=current_work_ticket_idx,
        )


async def clear_empty_mask_completions(conn: asyncpg.Connection, *, prep_sample_idx: int) -> int:
    """Undo `complete_empty_mask_sample_in_tx` for a prep_sample that is gaining reads,
    on the caller's transaction; return the number of gate rows removed.

    Run where a sequence_range is minted, on the mint's transaction. Until then the
    prep_sample had no reads, so each 'completed' gate row it holds is an empty
    completion, and left in place it would keep serving an empty pass-set over reads
    that now exist. Its SynDNA zeros under those masks go with it, and its read
    counts return to unset; masking the new reads writes all three again. An
    'invalidated' row stays: a withdrawal stands until someone restores it.

    Only reads arriving remove the record. A newer ingest that fails or has not yet
    finished leaves a record written while an older ingest was the newest; the newer
    ingest removes it here once it mints a range.

    Takes `lock_prep_sample_range`, which says why."""
    require_transaction(conn)
    await lock_prep_sample_range(conn, prep_sample_idx=prep_sample_idx)
    cleared = [
        r["mask_idx"]
        for r in await conn.fetch(
            "DELETE FROM qiita.mask_sample WHERE prep_sample_idx = $1 AND state = $2"
            " RETURNING mask_idx",
            prep_sample_idx,
            MASK_SAMPLE_COMPLETED,
        )
    ]
    if cleared:
        await conn.execute(
            "DELETE FROM qiita.syndna_read_count"
            " WHERE prep_sample_idx = $1 AND mask_idx = ANY($2::bigint[])",
            prep_sample_idx,
            cleared,
        )
        await _update_sequenced_sample_read_counts(
            conn, prep_sample_idx, raw=None, biological=None, quality_filtered=None, spikein=None
        )
    return len(cleared)


async def finalize_assembly_sample_gate(
    pool: asyncpg.Pool,
    *,
    processing_idx: int,
    prep_sample_idx: int,
) -> dict[str, int]:
    """Terminal step of the long-read-assembly workflow: record this sample's
    assembly as completed in the qiita.assembly_sample gate.

    The row is already 'pending' — the runner materialized it when it minted this
    run's processing_idx — and the write is an idempotent upsert, so a workflow
    retried from the start re-affirms 'completed'. The exception is a pair someone
    withdrew mid-run: `upsert_assembly_sample_completed` raises
    `AssemblySampleInvalidated` rather than re-completing it, and the dispatch arm
    in `runner/_reconstruct.py` turns that into a BAD_INPUT step failure. Where the
    entry sits in the step list, and why, is on the workflow YAML entry that
    declares it; the gate's state contract lives on
    `repositories.assembly.fetch_assembly_sample_state`.
    """
    async with pool.acquire() as conn, conn.transaction():
        await upsert_assembly_sample_completed(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )
    return {"processing_idx": processing_idx, "prep_sample_idx": prep_sample_idx}


async def finalize_alignment_sample_gate(
    pool: asyncpg.Pool,
    *,
    alignment_idx: int,
    prep_sample_idx: int,
) -> dict[str, int]:
    """Terminal step of a prep_sample-scoped alignment workflow (align-denovo):
    record this sample's alignment as completed in the qiita.alignment_sample gate.

    The per-sample twin of `reconcile_alignment_block`'s gate flip, and it needs none
    of that primitive's block bookkeeping: one ticket aligns the whole sample, so
    there is no covering set to wait on and no count to reconcile. The row is already
    'pending' — the runner materialized it when it minted this run's alignment_idx —
    and a workflow retried from the start re-affirms 'completed'. Runs AFTER
    register-files so the gate never reads 'completed' before the rows are in DuckLake.

    Unlike the mask gate's per-sample twin there is no cross-path refusal to make: the
    two mints hash disjoint key sets (see `_build_denovo_alignment_params` in
    `runner/_alignment.py`), so no block can hold this identity's gate row and there is
    nothing for this write to stomp.

    Takes the row's FOR UPDATE lock across the check-and-flip, which is what
    `finalize_alignment_sample` requires of its caller. A missing row is a bug in the
    submit path, not a state to create here: the gate is keyed on an identity that
    only the pre-loop resolver mints."""
    async with pool.acquire() as conn, conn.transaction():
        state = await lock_alignment_sample(
            conn, alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
        )
        if state is None:
            raise RuntimeError(
                f"alignment_sample gate row missing for (alignment={alignment_idx}, "
                f"prep_sample={prep_sample_idx}); it must be materialized PENDING when "
                "the runner mints the alignment identity, before any step runs"
            )
        await finalize_alignment_sample(
            conn, alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
        )
    return {"alignment_idx": alignment_idx, "prep_sample_idx": prep_sample_idx}


async def _refuse_abandoned_block(pool_or_conn: asyncpg.Pool | asyncpg.Connection, block_idx: int):
    """Raise when abandon-plan has given up on this block. Its ticket's /run is
    refused too (routes/work_ticket.py); this is the check at the steps that write."""
    state = await pool_or_conn.fetchval(
        "SELECT state FROM qiita.block WHERE block_idx = $1", block_idx
    )
    if state == BLOCK_ABANDONED:
        raise RuntimeError(
            f"block {block_idx} was abandoned ({URL_ALIGNMENT_DEFINITION_ABANDON_PLAN});"
            " its prep_samples are re-planned under new blocks, so it must not write"
        )


async def delete_alignment_block(
    pool: asyncpg.Pool,
    *,
    block_idx: int,
    alignment_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Idempotent block replace: delete this block's exact `alignment` footprint
    before register-files re-writes it, so a block re-run never double-counts. The
    alignment twin of `delete_read_mask_block`.

    Reads the block's cover-map (`block_member`) and asks the data plane to delete
    the `alignment` rows for `alignment_idx` whose `(prep_sample_idx, sequence_idx)`
    fall in the members' sub-ranges. The delete is exact by construction (per-member
    OR residual) and feature_idx-agnostic — it clears ALL of a read's alignment rows
    (a read produces multiple rows via cross-shard + PE multiplicity) — so a sample
    split across several blocks keeps its sibling blocks' rows; only THIS block's
    footprint goes.

    On a fresh block this deletes 0 rows (nothing registered yet); on a re-run
    (retry, or an operator-resubmitted block covering the same footprint) it clears
    the prior rows so the subsequent register-files leaves exactly one copy. There
    is no reconcile count-assertion for alignment (rows are not 1:1 with reads), but
    the delete-then-register discipline keeps a retried block from accumulating
    duplicate alignment rows. Read-only on Postgres — the delete lands in DuckLake.
    Returns the rows-deleted count for the workflow log.

    Refuses an 'abandoned' block: abandon-plan purged its footprint and cleared its
    prep_samples' gates, so a re-plan may already have registered rows over the same
    ranges, and this delete would remove them."""
    await _refuse_abandoned_block(pool, block_idx)
    members = [
        {
            "prep_sample_idx": prep_sample_idx,
            "sequence_idx_start": min_seq,
            "sequence_idx_stop": max_seq,
        }
        for prep_sample_idx, min_seq, max_seq in await fetch_block_members(pool, block_idx)
    ]
    if not members:
        raise RuntimeError(
            f"block {block_idx} has no block_member rows; a block must carry its "
            "cover-map (materialized at plan time) before any step runs"
        )
    rows_deleted = await delete_alignment_block_data(
        alignment_idx=alignment_idx,
        members=members,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )
    return {"block_idx": block_idx, "rows_deleted": rows_deleted}


async def delete_alignment_sample(
    *,
    alignment_idx: int,
    prep_sample_idx: int,
    signing_key: bytes,
    data_plane_url: str,
) -> dict[str, Any]:
    """Idempotent sample replace: run before register-files re-writes this
    sample's alignment rows, so a re-run never double-counts. The per-sample twin
    of `delete_alignment_block`.

    Takes no `pool`: the caller supplies both identifiers, so unlike the block
    twin there is no `block_member` lookup to do. Like it, this touches only
    DuckLake — the Postgres `alignment_sample` gate row is the terminal step's to
    flip, not a mid-workflow replace's.

    Returns the rows-deleted count for the workflow log."""
    rows_deleted = await delete_alignment_sample_data(
        alignment_idx=alignment_idx,
        prep_sample_idx=prep_sample_idx,
        signing_key=signing_key,
        data_plane_url=data_plane_url,
    )
    return {"prep_sample_idx": prep_sample_idx, "rows_deleted": rows_deleted}


async def reconcile_alignment_block(
    pool: asyncpg.Pool,
    *,
    block_idx: int,
    alignment_idx: int,
) -> dict[str, Any]:
    """Terminal step of the `align` workflow: mark this block done, then finalize
    each sample it covers whose LAST covering block just completed. The alignment
    twin of `reconcile_block`, keyed on `alignment_idx` not `mask_idx`.

    In one transaction (the whole reconcile is atomic):

    1. Flip this block to 'completed' — its `alignment` rows are registered
       (register-files ran before this step).
    2. For each covered sample, in a stable prep_sample_idx order (deadlock-free):
       take the `alignment_sample` gate row's `FOR UPDATE` lock (serializes
       concurrent block finalizers of the same sample), skip if already 'completed'
       (idempotent / lost the race), skip if any covering block is not yet
       'completed' (a sibling still owes alignments), else flip the gate to
       'completed'.

    **No count-assertion, no metrics rollup** (unlike `reconcile_block`): alignment
    rows are NOT 1:1 with reads — a read routed to K shards emits K rows, and a
    paired-end read emits one row per mate — so "row count == read count" does not
    hold and completion is purely "every covering block done". This is also why the
    primitive needs no data-plane hop (no `signing_key`/`data_plane_url`): it only
    touches Postgres gate rows.

    Idempotent: a re-run flips nothing new (its block is already completed and its
    samples already finalized). Returns a summary of the samples this block
    finalized."""
    finalized: list[int] = []
    async with pool.acquire() as conn, conn.transaction():
        await _refuse_abandoned_block(conn, block_idx)
        # This block's work is done; count it as completed BEFORE the per-sample
        # gate check below (same txn — the UPDATE is visible to our own SELECTs).
        # We proceed regardless of the guarded bool: a re-run where it is already
        # completed still (idempotently) finalizes its samples.
        await set_block_state(
            conn,
            block_idx=block_idx,
            new_state=BLOCK_COMPLETED,
            expected_states=[BLOCK_PENDING, BLOCK_PROCESSING, BLOCK_FAILED],
        )
        for prep_sample_idx, _min_seq, _max_seq in await fetch_block_members(conn, block_idx):
            state = await lock_alignment_sample(
                conn, alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
            )
            if state is None:
                raise RuntimeError(
                    f"alignment_sample gate row missing for (alignment={alignment_idx}, "
                    f"prep_sample={prep_sample_idx}); it must be materialized PENDING "
                    "at plan time before any block runs"
                )
            if state == ALIGNMENT_SAMPLE_COMPLETED:
                # Already finalized (idempotent re-run, or a concurrent block
                # finalizer won this sample's race) — nothing to do.
                continue
            if state == ALIGNMENT_SAMPLE_INVALIDATED:
                # The pair was withdrawn; the withdrawal stands until someone
                # restores it.
                raise AlignmentSampleInvalidated(
                    alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
                )
            if await has_incomplete_covering_alignment_block(
                conn, alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
            ):
                # A sibling block still owes this sample alignments — do not
                # finalize a partially-aligned sample.
                continue
            await finalize_alignment_sample(
                conn, alignment_idx=alignment_idx, prep_sample_idx=prep_sample_idx
            )
            finalized.append(prep_sample_idx)
    return {"block_idx": block_idx, "finalized_samples": finalized}


# =============================================================================
# Name → callable lookup for the workflow runner
# =============================================================================
#
# Heterogeneous signatures by design — each primitive takes what it
# needs. The runner unpacks workflow-step inputs into the right kwargs
# at dispatch time. Adding a primitive here is a contract change visible
# to every workflow YAML; do it deliberately.


async def mint_amplicon_identifiers(
    pool: asyncpg.Pool,
    *,
    processing_idx: int,
    asv_counts_path: Path,
    created_by_idx: int,
) -> int:
    """Mint the QM identifier of every processed sample in an amplicon run, and
    return how many samples it covers.

    The samples are the ones denoise counted ASVs for (`asv_counts`), which is the
    sample set amplicon_load wrote to `amplicon_membership`: membership is that
    file joined to the feature map, and the join drops no row. Read from the
    denoise output rather than the staged membership because register-files moves
    staged files into the lake, so after it runs there is no staged copy left.

    Refuses unless every sample's `amplicon_sample` gate is 'completed'
    (`assert_pool_samples_completed`), so a handle is never minted before
    `finalize-amplicon-sample` has closed the sample — the workflow orders finalize
    before this mint."""
    with duckdb_connect() as duck:
        prep_sample_idxs = [
            row[0]
            for row in duck.execute(
                "SELECT DISTINCT prep_sample_idx FROM read_parquet(?) ORDER BY 1",
                [str(asv_counts_path)],
            ).fetchall()
        ]
    if not prep_sample_idxs:
        return 0
    async with pool.acquire() as conn, conn.transaction():
        await assert_pool_samples_completed(
            conn, processing_idx=processing_idx, prep_sample_idxs=prep_sample_idxs
        )
        await mint_processing_exported_identifiers(
            conn,
            processing_idx=processing_idx,
            prep_sample_idxs=prep_sample_idxs,
            created_by_idx=created_by_idx,
        )
    return len(prep_sample_idxs)


async def finalize_amplicon_sample(
    pool: asyncpg.Pool,
    *,
    processing_idx: int,
    prep_sample_idxs: list[int],
    asv_counts_path: Path,
) -> tuple[int, int]:
    """Close an amplicon ticket's share of the qiita.amplicon_sample gate from
    denoise's `asv_counts` (one row per counted (prep_sample, ASV)), and return how
    many samples were written (completed, no_data). `prep_sample_idxs` is the
    ticket's pool population, the rows `close_amplicon_samples` may close.

    Runs after register-files, so 'completed' never names a sample whose ASVs did
    not land. Read from the denoise output for the reason on
    `mint_amplicon_identifiers`: after register-files no staged copy is left."""
    with duckdb_connect() as duck:
        completed = [
            r[0]
            for r in duck.execute(
                "SELECT DISTINCT prep_sample_idx FROM read_parquet(?)",
                [str(asv_counts_path)],
            ).fetchall()
        ]
    async with pool.acquire() as conn, conn.transaction():
        return await close_amplicon_samples(
            conn,
            processing_idx=processing_idx,
            prep_sample_idxs=prep_sample_idxs,
            completed_prep_sample_idxs=completed,
        )


async def finalize_sylph_sample_gate(
    pool: asyncpg.Pool, *, processing_idx: int, prep_sample_idx: int
) -> dict[str, int]:
    """Terminal step of the sylph-profile workflow: record this prep_sample's profile as
    completed in the qiita.sylph_sample gate. Runs after register-files, so the gate
    never reads 'completed' before the rows are in the lake. The row is 'pending' from
    the runner's mint; a missing row raises (`complete_sylph_sample`)."""
    async with pool.acquire() as conn, conn.transaction():
        await complete_sylph_sample(
            conn, processing_idx=processing_idx, prep_sample_idx=prep_sample_idx
        )
    return {"processing_idx": processing_idx, "prep_sample_idx": prep_sample_idx}


LIBRARY: dict[str, Callable[..., Awaitable[Any]]] = {
    LibraryPrimitive.MINT_FEATURES: mint_features,
    LibraryPrimitive.MINT_ANNOTATION_FEATURES: mint_annotation_features,
    LibraryPrimitive.WRITE_MEMBERSHIP: write_membership,
    LibraryPrimitive.WRITE_ASSEMBLY_MEMBERSHIP: write_assembly_membership,
    LibraryPrimitive.MINT_GENE_FEATURES: mint_gene_features,
    LibraryPrimitive.EXPORT_SUBJECT_GENOME_MAP: export_subject_genome_map,
    LibraryPrimitive.DERIVE_HOST_MEMBERSHIP: derive_host_membership,
    LibraryPrimitive.DERIVE_GENOME_SUBSET_MEMBERSHIP: derive_genome_subset_membership,
    LibraryPrimitive.EXPORT_ASSEMBLY_MEMBERSHIP: export_assembly_membership,
    LibraryPrimitive.ACTIVATE_KREPP_BUILD: activate_krepp_build_of_reference,
    LibraryPrimitive.REGISTER_FILES: register_files,
    LibraryPrimitive.REGISTER_INDEX: register_index,
    LibraryPrimitive.PLAN_SHARDS: plan_shards,
    LibraryPrimitive.FINALIZE_SHARD: finalize_shard,
    LibraryPrimitive.PERSIST_READ_METRICS: persist_read_metrics,
    LibraryPrimitive.PERSIST_ENA_RUN_OUTCOMES: persist_ena_run_outcomes,
    LibraryPrimitive.PERSIST_SYNDNA_READ_COUNT: persist_syndna_read_count,
    LibraryPrimitive.PERSIST_QC_REPORT: persist_qc_report,
    LibraryPrimitive.PERSIST_QC_CHECKS: persist_qc_checks,
    LibraryPrimitive.DELETE_READ_MASK_BLOCK: delete_read_mask_block,
    LibraryPrimitive.RECONCILE_BLOCK: reconcile_block,
    LibraryPrimitive.FINALIZE_MASK_SAMPLE: finalize_mask_sample_gate,
    LibraryPrimitive.FINALIZE_ASSEMBLY_SAMPLE: finalize_assembly_sample_gate,
    LibraryPrimitive.FINALIZE_ALIGNMENT_SAMPLE: finalize_alignment_sample_gate,
    LibraryPrimitive.DELETE_ALIGNMENT_BLOCK: delete_alignment_block,
    LibraryPrimitive.DELETE_ALIGNMENT_SAMPLE: delete_alignment_sample,
    LibraryPrimitive.RECONCILE_ALIGNMENT_BLOCK: reconcile_alignment_block,
    LibraryPrimitive.SYNC_REFERENCE_EXCLUSION: sync_reference_exclusion,
    LibraryPrimitive.SYNC_FEATURE_GENOME: sync_feature_genome,
    LibraryPrimitive.MINT_AMPLICON_IDENTIFIERS: mint_amplicon_identifiers,
    LibraryPrimitive.FINALIZE_AMPLICON_SAMPLE: finalize_amplicon_sample,
    LibraryPrimitive.FINALIZE_SYLPH_SAMPLE: finalize_sylph_sample_gate,
}
