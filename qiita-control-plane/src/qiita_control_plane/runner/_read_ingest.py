"""Runner read-ingest and staged-read bindings."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import asyncpg
import duckdb
from qiita_common.actions import BCL_CONVERT_SAMPLE_MAP_KEY, GOLAY_DEMUX_BARCODE_MAP_KEY
from qiita_common.analytic import LENGTH_COLUMNS
from qiita_common.api_paths import (
    compute_reads_staging_path,
)
from qiita_common.backend_failure import StepNoData
from qiita_common.flight_constants import REFERENCE_SEQUENCES_TABLE
from qiita_common.flight_stream import counted_doget, read_all_counted
from qiita_common.models import ScopeTargetKind
from qiita_common.parquet import PARQUET_COMPRESSION_INTERMEDIATE, validate_parquet_path
from qiita_common.qc_metrics import DATA_TYPE_THRESHOLD_KINDS
from qiita_common.work_ticket_constants import ENA_RUN_ACCESSIONS_KEY

import qiita_control_plane.runner as _runner_pkg

from ..auth.tickets import run_signed_flight_call, sign_action, sign_ticket
from ..block_read import READ_MASKED_TABLE
from ..host_filter_resolver import is_control_sample
from ..miint import connect_with_miint_staged
from ..preflight import AmpliconBarcode, AmpliconPreflightError, amplicon_barcode_from_blob
from ..problem_list import capped
from ..repositories.block import MASK_SAMPLE_COMPLETED, fetch_mask_sample_state
from ..repositories.prep_sample import fetch_biosample_idx_for_prep_sample
from ..repositories.sequenced_sample import (
    fetch_empty_ingest_tickets,
    fetch_sequenced_pool_ena_run_roster,
    fetch_sequenced_pool_item_prep_sample_idxs,
)
from ..repositories.sequencing_run import fetch_sequenced_pool_preflight, lock_sequencing_run
from ._upload import _submission_bad_input, _submission_dp_fetch_failure

_log = logging.getLogger(__name__)

# =============================================================================
# Read ingest + staged-read bindings
# =============================================================================
#
# The bcl-convert workflow's `ingest_reads` step stores the pool's reads once;
# the repeatable read-mask workflow consumes them from a durable, prep_sample-
# addressable copy. Two runner-side bindings bridge the orchestrator's lack of
# DB access:
#   * `sample_map`  — the `{prep_sample_idx, pool_item_id}` roster the CP knows
#     and the ingest step needs, materialized to a Parquet (like the adapter
#     set) because `params:` only carry scalars.
#   * `reads`       — bound from `compute_reads_staging_path` for a mask
#     workflow, which has no step that produces reads.
# `reads_staging_root` hands the ingest step the scratch root it writes the
# durable copies under.

SAMPLE_MAP_BINDING = BCL_CONVERT_SAMPLE_MAP_KEY
# the golay demux's per-prep_sample barcode roster (golay-demux, golay-demux-fastq),
# materialized to a parquet like `sample_map`. each entry carries its own
# barcodes_are_rc flag.
BARCODE_MAP_BINDING = GOLAY_DEMUX_BARCODE_MAP_KEY
STAGED_READS_BINDING = "reads"
PREP_PROTOCOL_BINDING = "prep_protocol"
# A workflow that consumes ready-for-consumption reads (assembly) declares
# `masked_reads_fastq`; the runner STREAMS the `read_masked` pass-set for a
# mask_idx from the data plane and writes it as gzip FASTQ (via miint's native
# COPY FORMAT FASTQ). A DISTINCT name from raw `reads` so the two never collide —
# read-mask workflows consume raw `reads` to CREATE a mask; assembly workflows
# consume `masked_reads_fastq`.
STAGED_MASKED_READS_BINDING = "masked_reads_fastq"
READS_STAGING_ROOT_BINDING = "reads_staging_root"

# The download-ena-study workflow's `ingest_ena_reads` step roster:
# `{prep_sample_idx, ena_run_accession}`, one row per sequenced_sample in the
# ticket's sequenced_pool. Unlike `sample_map` (embedded in action_context by
# the CP composer at submit time), this is sourced by a LIVE Postgres query at
# dispatch time (`_stage_ena_run_roster`) — the pool's sequenced_samples don't
# exist yet when a batch-driver-style submitter could embed them, and re-
# reading live means a ticket resubmitted after a registration correction
# picks up the current roster rather than a submit-time snapshot. Dispatched
# by DECLARED-INPUT NAME (`_workflow_declares_input`), not scope-kind — both
# bcl-convert and download-ena-study are sequenced_pool-scoped, so keying off
# scope-kind would wire this resolver into bcl-convert's ticket too.
ENA_RUN_MAP_BINDING = "ena_run_map"


# Bindings a sharded build ticket's build steps consume: the per-shard feature
# roster Parquet (`shard_features`) and the shard ordinal (`shard_id`). The
# runner stages both BEFORE the step loop (see `_stage_shard_roster`), from the
# ticket's `shard_id` + `reference_membership.shard_id`; the shard build jobs
# (build_rype/minimap2/bowtie2_index) resolve them as their `Inputs`.
SHARD_FEATURES_BINDING = "shard_features"
SHARD_ID_BINDING = "shard_id"

# Binding the plan-shards arm sets to gate the whole-reference rype_router build
# entries (build_routing_index → register-index → finalize-shard) that follow it
# in the sharded reference-add flow. Present-and-True only when plan-shards fanned
# out (N > 0 shards); present-and-False otherwise so the `when: router_pending`
# gate skips those entries — an ABSENT gate key defaults ON, so the runner seeds
# this False before the step loop (below) to make the router build default-OFF
# even when plan-shards is skipped (shard_index explicitly false) or a no-op.
ROUTER_PENDING_BINDING = "router_pending"
# The runner-staged shard→bucket mapping Parquet `(feature_idx BIGINT,
# bucket_name VARCHAR = str(shard_id))` build_routing_index consumes. Staged by
# the plan-shards arm from qiita.reference_membership.shard_id right after the
# fan-out assigns it — shard_id is authoritative in Postgres (the DuckLake
# reference_membership has no shard_id column), so this is a direct PG read, not
# a Flight export.
SHARD_MAPPING_BINDING = "shard_mapping"


def _do_get_reference_sequences_roster(
    data_plane_url: str, ticket_bytes: bytes, out_path: Path
) -> int:
    """Synchronous Flight DoGet of a feature-scoped `reference_sequences` slice,
    projected to and written as a `(feature_idx BIGINT, sequence_length_bp BIGINT)` roster Parquet
    at `out_path`. Runs in a thread executor (pyarrow.flight is sync); isolated
    so `_stage_shard_roster`'s unit test stubs the whole seam. Returns the row
    count (the shard's feature count that has a sequence)."""
    import pyarrow.flight as flight  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    with flight.FlightClient(data_plane_url) as client:
        roster = read_all_counted(client, ticket_bytes, name=REFERENCE_SEQUENCES_TABLE)
    pq.write_table(roster, str(out_path), compression=PARQUET_COMPRESSION_INTERMEDIATE)
    return roster.num_rows


async def _stage_shard_roster(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    shard_id: int,
    *,
    data_plane_url: str,
    signing_key: bytes,
    workspace: Path,
) -> dict[str, Any]:
    """Stage this shard's feature roster before the build step loop and bind it.

    The shard's features are the cover-map (`reference_membership.shard_id`);
    their `sequence_length_bp` lives in DuckLake `reference_sequences`, reachable
    only over Flight. So we read the shard's feature_idx set from Postgres, sign
    a `feature_idx`-scoped `reference_sequences` DoGet (the subset ticket — so
    each shard transfers only its own slice, not the whole reference N times),
    and write `<workspace>/shard_roster.parquet`. Binds `shard_features` (the
    roster path) and `shard_id` so the build steps' `Inputs` resolve.

    Like the other pre-loop resolvers, a Flight failure is wrapped by
    `_submission_dp_fetch_failure` (see it for what wrapping buys and how the
    cause is classified). An empty membership shard is a misconfiguration — fail
    loud rather than build an empty index."""
    rows = await pool.fetch(
        "SELECT feature_idx FROM qiita.reference_membership"
        " WHERE reference_idx = $1 AND shard_id = $2",
        reference_idx,
        shard_id,
    )
    feature_idxs = [r["feature_idx"] for r in rows]
    if not feature_idxs:
        raise _submission_bad_input(
            f"shard {shard_id} of reference {reference_idx} has no member features "
            "(reference_membership.shard_id) — nothing to build"
        )
    workspace.mkdir(parents=True, exist_ok=True)
    roster_path = workspace / "shard_roster.parquet"
    try:
        await run_signed_flight_call(
            lambda: sign_ticket(
                table=REFERENCE_SEQUENCES_TABLE,
                filter={"reference_idx": [reference_idx], "feature_idx": feature_idxs},
                # The shard build reads `feature_idx` to scope its own chunk stream
                # and `sequence_length_bp` for plan() sizing.
                columns=list(LENGTH_COLUMNS),
                secret=signing_key,
            ),
            lambda ticket: _runner_pkg._do_get_reference_sequences_roster(
                data_plane_url, ticket, roster_path
            ),
        )
    except Exception as exc:
        raise _submission_dp_fetch_failure(
            f"could not fetch reference_sequences for reference {reference_idx} "
            f"shard {shard_id} from the data plane: {type(exc).__name__}: {exc}",
            exc,
        ) from exc
    return {SHARD_FEATURES_BINDING: roster_path, SHARD_ID_BINDING: shard_id}


def _write_shard_mapping_parquet(rows: list[tuple[int, int]], out_path: Path) -> None:
    """Write `(feature_idx, shard_id)` rows to a
    `(feature_idx BIGINT, bucket_name VARCHAR)` Parquet — one row per sharded
    feature, `bucket_name = str(shard_id)`. This is exactly the shape
    `build_routing_index.Inputs.shard_mapping` expects (the router build's
    multi-bucket `rype_index_create` mapping table). pyarrow (already a Flight
    dependency) writes it directly, mirroring `_write_sample_map_parquet`."""
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    feature = [int(f) for f, _ in rows]
    bucket = [str(s) for _, s in rows]
    table = pa.table(
        {
            "feature_idx": pa.array(feature, type=pa.int64()),
            "bucket_name": pa.array(bucket, type=pa.string()),
        }
    )
    pq.write_table(table, str(out_path))


async def _stage_shard_mapping(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    out_path: Path,
) -> Path:
    """Stage the whole-reference shard→bucket mapping the router build consumes.

    Exports `qiita.reference_membership` (the authoritative store for
    `shard_id` — the DuckLake mirror has no such column) to a
    `(feature_idx BIGINT, bucket_name VARCHAR)` Parquet at `out_path`, one row
    per feature assigned to a shard (`bucket_name = str(shard_id)`,
    `shard_id IS NOT NULL`). Called by the plan-shards arm right after
    `plan_and_submit_shards` has written the assignment (N > 0), so the rows are
    present; re-staged verbatim on resume from the durable assignment. A missing
    assignment where one is expected is a fail-loud bug (the caller only stages
    when the fan-out reported N > 0)."""
    rows = await pool.fetch(
        "SELECT feature_idx, shard_id FROM qiita.reference_membership"
        " WHERE reference_idx = $1 AND shard_id IS NOT NULL"
        " ORDER BY feature_idx",
        reference_idx,
    )
    if not rows:
        raise RuntimeError(
            f"reference {reference_idx}: no reference_membership.shard_id assignment "
            "to build a routing index from (plan-shards reported a fan-out but wrote "
            "no shard assignment)"
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    _write_shard_mapping_parquet([(r["feature_idx"], r["shard_id"]) for r in rows], out_path)
    return out_path


def _workflow_declares_input(steps: list[Any], name: str) -> bool:
    """True iff some entry declares `name` among its `inputs`/`optional_inputs`."""
    for entry in steps:
        names = list(getattr(entry, "inputs", []) or []) + list(
            getattr(entry, "optional_inputs", []) or []
        )
        if name in names:
            return True
    return False


def _workflow_declares_param(steps: list[Any], key: str) -> bool:
    """True iff some entry threads `key` through `params:` (an action_context key)."""
    return any(key in (getattr(entry, "params", None) or {}) for entry in steps)


def _workflow_needs_staged_reads(steps: list[Any]) -> bool:
    """True iff `reads` is consumed by some step but produced by none — so it must
    be bound externally from the prep_sample's stored reads (the read-mask
    workflow). The bcl-convert workflow produces reads internally (`ingest_reads`
    emits `read_staging_dir`, not `reads`), so it does not match."""
    if not _workflow_declares_input(steps, STAGED_READS_BINDING):
        return False
    for entry in steps:
        if STAGED_READS_BINDING in (getattr(entry, "outputs", []) or []):
            return False
    return True


def _workflow_needs_staged_masked_reads(steps: list[Any]) -> bool:
    """True iff `masked_reads_fastq` is consumed by some step but produced by
    none — so it must be bound externally from the sample's `read_masked` pass-set
    (the long-read-assembly workflow)."""
    if not _workflow_declares_input(steps, STAGED_MASKED_READS_BINDING):
        return False
    for entry in steps:
        if STAGED_MASKED_READS_BINDING in (getattr(entry, "outputs", []) or []):
            return False
    return True


def _write_sample_map_parquet(roster: list[dict[str, Any]], out_path: Path) -> None:
    """Write the `{prep_sample_idx, pool_item_id}` roster to a Parquet
    `(prep_sample_idx BIGINT, pool_item_id VARCHAR)` for the ingest step.
    pyarrow (already a Flight dependency) writes it directly — no DuckDB needed
    on the pre-loop path, mirroring `_write_adapter_parquet`."""
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    prep = [int(r["prep_sample_idx"]) for r in roster]
    items = [str(r["pool_item_id"]) for r in roster]
    table = pa.table(
        {
            "prep_sample_idx": pa.array(prep, type=pa.int64()),
            "pool_item_id": pa.array(items, type=pa.string()),
        }
    )
    pq.write_table(table, str(out_path))


async def _resolve_sample_map(action_context: dict[str, Any], workspace: Path) -> dict[str, Path]:
    """Materialize the bcl-convert pool roster from action_context into a local
    Parquet for the `ingest_reads` step. Same pre-loop, inside-try placement as
    the other resolvers so a failure lands in the outer FAILED handler. Raises a
    SUBMISSION-attributed BAD_INPUT on a missing/empty roster."""
    roster = action_context.get(SAMPLE_MAP_BINDING)
    if not roster:
        raise _submission_bad_input(
            "an ingest workflow requires a non-empty `sample_map` roster in "
            "action_context (the CP embeds it at submit-bcl-convert time)"
        )
    workspace.mkdir(parents=True, exist_ok=True)
    out = workspace / "sample_map.parquet"
    _write_sample_map_parquet(roster, out)
    return {SAMPLE_MAP_BINDING: out}


def _write_barcode_map_parquet(roster: list[dict[str, Any]], out_path: Path) -> None:
    """write the barcode roster to a parquet for the golay_demux step."""
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    prep = [int(r["prep_sample_idx"]) for r in roster]
    barcodes = [str(r["barcode"]) for r in roster]
    rc = [bool(r["barcodes_are_rc"]) for r in roster]
    table = pa.table(
        {
            "prep_sample_idx": pa.array(prep, type=pa.int64()),
            "barcode": pa.array(barcodes, type=pa.string()),
            "barcodes_are_rc": pa.array(rc, type=pa.bool_()),
        }
    )
    pq.write_table(table, str(out_path))


def _write_ena_run_map_parquet(roster: list[tuple[int, str]], out_path: Path) -> None:
    """Write the `{prep_sample_idx, ena_run_accession}` roster to a Parquet
    `(prep_sample_idx BIGINT, ena_run_accession VARCHAR)` for the
    `ingest_ena_reads` step. pyarrow (already a Flight dependency) writes it
    directly, mirroring `_write_sample_map_parquet`."""
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    prep = [int(prep_sample_idx) for prep_sample_idx, _ in roster]
    accessions = [str(ena_run_accession) for _, ena_run_accession in roster]
    table = pa.table(
        {
            "prep_sample_idx": pa.array(prep, type=pa.int64()),
            "ena_run_accession": pa.array(accessions, type=pa.string()),
        }
    )
    pq.write_table(table, str(out_path))


async def _resolve_barcode_map(
    pool: asyncpg.Pool,
    action_context: dict[str, Any],
    workspace: Path,
    *,
    sequencing_run_idx: int,
    sequenced_pool_idx: int,
) -> dict[str, Path]:
    """Materialize the golay demux barcode roster to a parquet, after checking it
    against the pool's stored pre-flight. Mirrors `_resolve_sample_map`;
    BAD_INPUT on a missing or empty roster, or one the pre-flight contradicts.

    The submitter builds the roster (`cli/user/amplicon.py`), and a transposed
    one would route one sample's reads under another's prep_sample_idx with
    nothing downstream to notice. Every field of it is a fact the pre-flight
    blob the pool carries already states, so the runner rebuilds the roster
    from that blob and refuses a submitted one that differs.

    Deliberately checked here at run time, not at submit (unlike the path
    cross-checks that answer a synchronous 4xx): the stored blob is read once at
    materialization, and a redrive re-checks against the pool's current blob."""
    roster = action_context.get(BARCODE_MAP_BINDING)
    if not roster:
        raise _submission_bad_input("golay demux requires a non-empty barcode_map")
    expected = await _preflight_barcode_roster(
        pool, sequencing_run_idx=sequencing_run_idx, sequenced_pool_idx=sequenced_pool_idx
    )
    mismatches = _barcode_roster_mismatches(roster, expected)
    if mismatches:
        raise _submission_bad_input(
            "golay demux barcode_map does not match sequenced_pool"
            f" {sequenced_pool_idx}'s stored pre-flight: " + "; ".join(mismatches)
        )
    workspace.mkdir(parents=True, exist_ok=True)
    out = workspace / "barcode_map.parquet"
    _write_barcode_map_parquet(roster, out)
    return {BARCODE_MAP_BINDING: out}


async def _preflight_barcode_roster(
    pool: asyncpg.Pool, *, sequencing_run_idx: int, sequenced_pool_idx: int
) -> dict[int, AmpliconBarcode]:
    """The pool's roster as its stored pre-flight states it:
    `{prep_sample_idx: AmpliconBarcode}`, joining the blob's per-item barcodes to
    the pool's sequenced samples. BAD_INPUT when the pool has no pre-flight, the
    pre-flight fails `preflight.amplicon_samples`, or a pool sample has no row in
    it."""
    row = await fetch_sequenced_pool_preflight(
        pool, sequencing_run_idx=sequencing_run_idx, sequenced_pool_idx=sequenced_pool_idx
    )
    if row is None or row["run_preflight_blob"] is None:
        raise _submission_bad_input(
            f"golay demux: sequenced_pool {sequenced_pool_idx} carries no run pre-flight"
            " to check barcode_map against"
        )
    try:
        by_item_id = amplicon_barcode_from_blob(bytes(row["run_preflight_blob"]))
    except AmpliconPreflightError as exc:
        # Only the pre-flight's CONTENT being unusable for a roster is the
        # submitter's bad input. A stored blob that cannot be READ at all —
        # unreadable, or written against a newer pre-flight schema than this
        # deployment ships (`open_blob` raises `ValueError`), or a dependency-drift
        # shape error — is a deployment fault: let it propagate (→ 5xx), as the
        # lane-update route does, rather than blame the submitter for the stored blob.
        raise _submission_bad_input(
            f"golay demux: sequenced_pool {sequenced_pool_idx}'s stored pre-flight cannot"
            f" supply a barcode roster: {exc}"
        ) from exc
    members = await fetch_sequenced_pool_item_prep_sample_idxs(pool, sequenced_pool_idx)
    unknown = sorted(item_id for item_id in members if item_id not in by_item_id)
    if unknown:
        raise _submission_bad_input(
            f"golay demux: sequenced_pool {sequenced_pool_idx} has sequenced_samples that"
            " are not in its stored pre-flight (sequenced_pool_item_id "
            + ", ".join(unknown[:_MAX_ROSTER_MISMATCHES_SHOWN])
            + (
                f" and {len(unknown) - _MAX_ROSTER_MISMATCHES_SHOWN} more"
                if len(unknown) > _MAX_ROSTER_MISMATCHES_SHOWN
                else ""
            )
            + ")"
        )
    # A pool may legitimately hold only SOME of the blob's samples (a well dropped
    # before pooling), so a blob entry with no pool member is not an error — but
    # surface it rather than silently ignore, so a pool unexpectedly a subset of its
    # pre-flight is visible. Those entries are simply not demultiplexed.
    extra = sorted(item_id for item_id in by_item_id if item_id not in members)
    if extra:
        _log.info(
            "golay demux: sequenced_pool %s's stored pre-flight lists %d entries absent"
            " from the pool (sequenced_pool_item_id %s%s); they are not demultiplexed",
            sequenced_pool_idx,
            len(extra),
            ", ".join(extra[:_MAX_ROSTER_MISMATCHES_SHOWN]),
            f" and {len(extra) - _MAX_ROSTER_MISMATCHES_SHOWN} more"
            if len(extra) > _MAX_ROSTER_MISMATCHES_SHOWN
            else "",
        )
    return {prep_sample_idx: by_item_id[item_id] for item_id, prep_sample_idx in members.items()}


# How many entries a roster message names before the rest are counted — shared by
# the mismatch, unknown-sample and absent-from-pool messages.
_MAX_ROSTER_MISMATCHES_SHOWN = 5


def _barcode_roster_mismatches(
    submitted: list[dict[str, Any]], expected: dict[int, AmpliconBarcode]
) -> list[str]:
    """Each way a submitted roster differs from the pre-flight's, worded for the
    submitter; empty when they agree exactly (same samples, barcodes, and
    orientation)."""
    problems: list[str] = []
    seen: set[int] = set()
    for entry in submitted:
        idx = entry["prep_sample_idx"]
        if idx in seen:
            problems.append(f"prep_sample_idx {idx} appears more than once")
            continue
        seen.add(idx)
        want = expected.get(idx)
        if want is None:
            problems.append(f"prep_sample_idx {idx} is not a sample of this pool")
        elif entry["barcode"].upper() != want.barcode.upper():
            # Case-insensitive: the golay-demux job upper-cases barcodes before
            # decoding (jobs/golay_demux.py), so case is not a real difference.
            problems.append(
                f"prep_sample_idx {idx} has barcode {entry['barcode']!r}, the pre-flight"
                f" says {want.barcode!r}"
            )
        elif bool(entry["barcodes_are_rc"]) != want.barcodes_are_rc:
            problems.append(
                f"prep_sample_idx {idx} has barcodes_are_rc {entry['barcodes_are_rc']},"
                f" the pre-flight says {want.barcodes_are_rc}"
            )
    for idx in sorted(set(expected) - seen):
        problems.append(f"prep_sample_idx {idx} is missing from barcode_map")
    return capped(problems, _MAX_ROSTER_MISMATCHES_SHOWN)


async def _stage_ena_run_roster(
    pool: asyncpg.Pool,
    sequenced_pool_idx: int,
    *,
    sequencing_run_idx: int,
    workspace: Path,
    ena_run_accessions: list[str] | None = None,
) -> dict[str, Path]:
    """Stage the download-ena-study pool's run roster before the step loop.

    SOURCE is a LIVE Postgres query (`repositories.sequenced_sample.
    fetch_sequenced_pool_ena_run_roster`), unlike `_resolve_sample_map`'s
    action_context-embedded roster: bcl-convert's submitter enumerates its own
    freshly-created samples and can embed them at submit time, but a
    download-ena-study ticket is submitted by the batch driver against a
    pool `ena_import.registration.register_ena_study` already populated, so
    reading it live (rather than requiring the submitter to re-embed it) keeps
    the two ticket-creation paths from having to agree on a duplicated roster
    shape, and picks up a post-submit registration correction rather than a
    submit-time snapshot.

    Fails loud (SUBMISSION-attributed BAD_INPUT, matching the other pre-loop
    resolvers) on an empty pool, and — just as loud — on any row whose
    `ena_run_accession` is NULL: a download-ena-study ticket only makes sense
    against ENA-origin sequenced_samples, so a NULL accession is a
    misconfiguration (e.g. a non-ENA sample sharing the pool) that must never
    be silently skipped out of the roster.

    The read runs in a transaction holding `lock_sequencing_run`, so it waits
    for an in-flight registration or native insert that already picked this
    pool to commit first (see the helper for the race that closes). This
    resolver also re-runs on a resume or a `/run` redrive, not only at first
    dispatch, and an unrestricted re-read may add runs or pick up a PATCHed accession.

    `ena_run_accessions` restricts the roster to those runs. Listed runs no longer on the
    active roster are dropped with a warning; it fails loud only when none remain."""
    async with pool.acquire() as conn, conn.transaction():
        await lock_sequencing_run(conn, sequencing_run_idx=sequencing_run_idx)
        rows = await fetch_sequenced_pool_ena_run_roster(
            conn, sequenced_pool_idx=sequenced_pool_idx
        )
    if not rows:
        raise _submission_bad_input(
            f"sequenced_pool {sequenced_pool_idx} has no sequenced_samples to build "
            "a download-ena-study run roster from"
        )
    missing = [r["prep_sample_idx"] for r in rows if r["ena_run_accession"] is None]
    if missing:
        raise _submission_bad_input(
            f"sequenced_pool {sequenced_pool_idx} has prep_sample(s) with no "
            f"ena_run_accession, so no ENA run to download: {sorted(missing)}"
        )
    if ena_run_accessions is not None:
        rows = [r for r in rows if r["ena_run_accession"] in ena_run_accessions]
        absent = sorted(set(ena_run_accessions) - {r["ena_run_accession"] for r in rows})
        if not rows:
            raise _submission_bad_input(
                f"sequenced_pool {sequenced_pool_idx} no longer holds any of the restricted "
                f"run(s) as active sequenced_samples: {absent}"
            )
        if absent:
            _log.warning(
                "sequenced_pool %d: restricted run(s) no longer on the active roster, "
                "not downloaded: %s",
                sequenced_pool_idx,
                absent,
            )
    roster = [(r["prep_sample_idx"], r["ena_run_accession"]) for r in rows]
    workspace.mkdir(parents=True, exist_ok=True)
    out = workspace / "ena_run_map.parquet"
    _write_ena_run_map_parquet(roster, out)
    return {ENA_RUN_MAP_BINDING: out}


async def _stage_ena_run_roster_binding(
    pool: asyncpg.Pool,
    *,
    action_steps: list[Any],
    scope_target: dict[str, Any],
    action_context: dict[str, Any],
    workspace: Path,
) -> dict[str, Path] | None:
    """Stage the `ena_run_map` roster for a workflow that declares that input
    (the download-ena-study workflow's `ingest_ena_reads` step); None when the
    workflow declares no `ena_run_map` input.

    The roster comes from a LIVE Postgres query (unlike `sample_map`, which the
    CP composer embeds in action_context at submit time): reading it live keeps
    the two ticket-creation paths from having to agree on a duplicated roster
    shape, and picks up a post-submit registration correction rather than a
    submit-time snapshot. Dispatched by DECLARED-INPUT NAME, not scope-kind:
    bcl-convert is also sequenced_pool-scoped, so keying off scope-kind would
    wire this resolver into its ticket too. Called inside run_workflow's
    pre-loop try, so an empty-pool / missing-accession failure lands in the
    outer FAILED handler.
    """
    if not _workflow_declares_input(action_steps, ENA_RUN_MAP_BINDING):
        return None
    return await _stage_ena_run_roster(
        pool,
        scope_target["sequenced_pool_idx"],
        sequencing_run_idx=scope_target["sequencing_run_idx"],
        workspace=workspace,
        ena_run_accessions=action_context.get(ENA_RUN_ACCESSIONS_KEY),
    )


def _do_action_export(action_type: str, data_plane_url: str, token: bytes) -> dict[str, Any]:
    """Shared body for the read-export DoActions (`export_read` is the only one
    left — block reads stream): run a synchronous Flight DoAction of `action_type` in a
    thread executor (pyarrow.flight is sync). The data plane writes the file; the
    bulk read bytes never transit the control plane. Returns `{"count": int,
    "dest": str}` with `count` already coerced to int, raising ValueError on a
    missing/garbled body or a non-integer `count` so the caller (inside its
    `except`) turns it into a clean SUBMISSION failure rather than a cryptic
    backtrace. Mirrors `actions.library._do_action`."""
    import pyarrow.flight as flight  # noqa: PLC0415

    with flight.FlightClient(data_plane_url) as client:
        results = list(client.do_action(flight.Action(action_type, token)))
    if not results:
        return {"count": 0, "dest": ""}
    body = results[0].body.to_pybytes()
    if not body:
        return {"count": 0, "dest": ""}
    # Parse + coerce here (inside the executor, so the caller's `except` wraps any
    # failure) — never hand the caller a `count` it must coerce outside its try.
    try:
        parsed = json.loads(body)
        count = int(parsed["count"])
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise ValueError(f"{action_type} returned an unparseable result body: {exc!r}") from exc
    return {"count": count, "dest": str(parsed.get("dest", ""))}


def _do_action_export_read(data_plane_url: str, token: bytes) -> dict[str, Any]:
    """`export_read` DoAction: the data plane re-materializes ONE prep_sample's
    reads from its DuckLake `read` table into a per-ticket Parquet on shared
    scratch. Isolated (thin wrapper over `_do_action_export`) so unit tests stub
    the real call by name."""
    return _do_action_export("export_read", data_plane_url, token)


def _stream_masked_reads_to_fastq(data_plane_url: str, ticket_bytes: bytes, dest: Path) -> int:
    """Stream one prep_sample's `read_masked` pass-set from the data plane and write
    it as gzip FASTQ with miint's native `COPY … (FORMAT FASTQ)` — the EXACT
    capability the admin masked-read export uses. The data plane STREAMS the rows
    over a DoGet; it never writes a file, there is no intermediate Parquet, and no
    hand-rolled FASTQ writer. Returns the FASTQ record count (0 ⇒ the mask filtered
    everything out; the caller turns that into a terminal NO_DATA). Module-level so
    unit tests stub it by name.

    Single-pass over the stream: the DoGet reader is registered as `masked`, the
    COPY consumes it, and `COPY … TO` returns the rows it wrote. Realigning the
    incoming Flight buffers (DataTypeSpecific) mirrors the admin export — Acero
    warns per-batch on the zero-copy gRPC buffers otherwise (apache/arrow#37195)."""
    import pyarrow.flight as flight  # noqa: PLC0415
    import pyarrow.ipc as ipc  # noqa: PLC0415

    read_opts = flight.FlightCallOptions(
        read_options=ipc.IpcReadOptions(ensure_alignment=ipc.Alignment.DataTypeSpecific)
    )
    with (
        flight.FlightClient(data_plane_url) as client,
        connect_with_miint_staged() as con,
        counted_doget(client, ticket_bytes, name="masked", options=read_opts) as reader,
    ):
        con.register("masked", reader)
        return _copy_masked_to_fastq(con, dest)


def _copy_masked_to_fastq(con: duckdb.DuckDBPyConnection, dest: Path) -> int:
    """Write the relation registered as `masked` (the `read_masked` stream's shape)
    to gzip FASTQ at `dest`, returning the record count.

    Each record is named by its `sequence_idx`, not its `read_id` (the CLAUDE.md
    read-identity rule). miint's FASTQ writer contract is
    https://the-miint.github.io/duckdb-miint/writing/; it names a record from the
    `read_id` column, hence the alias.

    This runs for every long-read-assembly version, not only the one whose
    provenance dump needs it. That is safe because the assemblies do not depend on
    read names: myloasm 0.6.0 and hifiasm_meta (the 1.0.0 assemble image), each
    run on duckdb-miint's 1006-read myloasm fixture once with its own names and once
    with integer names in the same order, wrote byte-identical contigs, names
    included. Binning and coverage only match names within this one file."""
    (count,) = con.execute(
        "COPY (SELECT sequence_idx AS read_id, "
        "sequence1, qual1, sequence2, qual2 FROM masked) "
        f"TO '{validate_parquet_path(dest)}' (FORMAT FASTQ, COMPRESSION 'gzip')"
    ).fetchone()
    return int(count)


async def _prep_sample_is_expected_empty_control(pool: asyncpg.Pool, prep_sample_idx: int) -> bool:
    """True when this prep_sample's biosample is an expected-empty control, per
    `is_control_sample`. Fail-safe on a missing prep_sample (False → the zero-read
    ticket FAILs as a data well)."""
    biosample_idx = await fetch_biosample_idx_for_prep_sample(pool, prep_sample_idx)
    if biosample_idx is None:
        return False
    return await is_control_sample(pool, biosample_idx=biosample_idx)


async def _resolve_prep_protocol(
    pool: asyncpg.Pool, scope_target: dict[str, Any]
) -> dict[str, str]:
    """Bind `prep_protocol` to the prep_sample's protocol name. Never taken from the client,
    so a submitted value cannot steer a protocol-keyed verdict. The ticket's RESTRICT FK and
    `prep_sample.prep_protocol_idx NOT NULL` guarantee the name exists. A protocol with no
    data-type threshold is refused here, before any export."""
    if scope_target["kind"] != ScopeTargetKind.PREP_SAMPLE.value:
        raise _submission_bad_input(
            f"a workflow that binds prep_protocol must be prep_sample-scoped; "
            f"got {scope_target['kind']!r}"
        )
    name = await pool.fetchval(
        "SELECT pp.name FROM qiita.prep_sample ps"
        "  JOIN qiita.prep_protocol pp ON pp.idx = ps.prep_protocol_idx"
        " WHERE ps.idx = $1",
        scope_target["prep_sample_idx"],
    )
    if name not in DATA_TYPE_THRESHOLD_KINDS:
        raise _submission_bad_input(f"no data-type threshold for prep_protocol {name!r}")
    return {PREP_PROTOCOL_BINDING: name}


async def _resolve_staged_reads(
    pool: asyncpg.Pool,
    scope_target: dict[str, Any],
    staging_root: Path,
    *,
    data_plane_url: str,
    signing_key: bytes,
    workspace: Path,
) -> dict[str, Path]:
    """Bind `reads` to the prep_sample's stored reads for a read-mask workflow.

    Fast path: the durable staging copy `ingest_reads` wrote
    (`compute_reads_staging_path`). That copy is ephemeral, so when it is gone
    (reprocessing a run stored earlier) fall back to the PERSISTENT store: ask the
    data plane to re-materialize the sample's reads from its DuckLake `read` table
    into a per-ticket `reads.parquet` via the `export_read` DoAction (the data
    plane writes the file; the bulk read bytes never transit the control plane).
    Either source binds the same `reads` path; they are byte-equivalent modulo row
    order, and qc / host_filter are order-independent.

    Zero stored reads ends the ticket at a benign terminal `no_data` (StepNoData)
    when ingest read the prep_sample and found it empty (`fetch_empty_ingest_tickets`)
    — the run handler then records it as masked with an empty pass-set — or when it
    is an expected-empty control (a blank / no-template control legitimately
    produces no reads). Anything else is SUBMISSION/BAD_INPUT (FAILED): nothing shows
    the prep_sample was ingested, so it must be before a mask can be created over it.
    (An unreachable data plane is likewise SUBMISSION/BAD_INPUT.) Without this split
    every empty well lands in the pool's `samples_failed`, burying real failures
    among wells that were simply empty."""
    prep_sample_idx = scope_target["prep_sample_idx"]

    durable = compute_reads_staging_path(staging_root, prep_sample_idx)
    if durable.exists():
        return {STAGED_READS_BINDING: durable}

    # Ephemeral durable copy gone — source from the persistent DuckLake `read`
    # table. We name the per-ticket destination (under the shared scratch tree the
    # data plane validates); the data plane writes it.
    workspace.mkdir(parents=True, exist_ok=True)
    dest = workspace / "reads.parquet"
    # Wrapped by `_submission_dp_fetch_failure` like the other pre-loop resolvers
    # — see it for what that buys and how the cause is classified. Note what a
    # retriable classification does NOT do here: a resolver runs before the step
    # loop, so it never reaches `_run_entry_with_retry` and is never re-run in
    # place. The label routes the ticket to an operator redrive.
    try:
        result = await run_signed_flight_call(
            lambda: sign_action(
                action="export_read",
                payload={"prep_sample_idx": prep_sample_idx, "dest": str(dest)},
                secret=signing_key,
            ),
            lambda token: _runner_pkg._do_action_export_read(data_plane_url, token),
        )
    except Exception as exc:
        raise _submission_dp_fetch_failure(
            f"could not materialize reads for prep_sample {prep_sample_idx} from "
            f"the data plane: {type(exc).__name__}: {exc}",
            exc,
        ) from exc

    # `count` is already an int (coerced in `_do_action_export_read`).
    if result.get("count", 0) == 0:
        # The persistent store has no reads for this sample either (the data plane
        # writes no file for an empty result). See the docstring for the split.
        empty_ingest_ticket_idx = (
            await fetch_empty_ingest_tickets(
                pool, prep_sample_idxs=[prep_sample_idx], current_work_ticket_idx=None
            )
        ).get(prep_sample_idx)
        if empty_ingest_ticket_idx is not None:
            raise StepNoData(
                reason=(
                    f"prep_sample {prep_sample_idx} has no stored reads: ingest ticket "
                    f"{empty_ingest_ticket_idx} read it and found it empty"
                )
            )
        if await _prep_sample_is_expected_empty_control(pool, prep_sample_idx):
            raise StepNoData(
                reason=(
                    f"prep_sample {prep_sample_idx} is an expected-empty control "
                    "(blank / no-template control) with no stored reads; recording "
                    "no_data rather than a failure"
                )
            )
        raise _submission_bad_input(
            f"no stored reads for prep_sample {prep_sample_idx}, and no ingest shows it "
            "was read and found empty (it has none, or its newest did not end that way); "
            "the prep_sample must be ingested before a read mask can be created over it"
        )
    if not dest.exists():
        # The data plane reported reads but no file landed at dest (a data-plane
        # bug, a full disk, or a mid-write failure). Fail at submission rather than
        # handing a downstream step a path that isn't there.
        raise _submission_bad_input(
            f"the data plane reported reads for prep_sample {prep_sample_idx} but "
            f"wrote no file at {dest}"
        )
    return {STAGED_READS_BINDING: dest}


async def _resolve_staged_masked_reads(
    pool: asyncpg.Pool,
    scope_target: dict[str, Any],
    mask_idx: int,
    *,
    data_plane_url: str,
    signing_key: bytes,
    workspace: Path,
) -> dict[str, Path]:
    """Bind `masked_reads_fastq` to a gzip FASTQ of a prep_sample's MASKED read
    pass-set for a mask_idx — the reads a downstream assembler consumes.

    Reuses the EXISTING streaming masked-read capability (the admin masked-read
    export): sign a `read_masked` DoGet ticket, STREAM the pass-set from the data
    plane, and write FASTQ with miint's native `COPY … (FORMAT FASTQ)`. No bespoke
    DoAction/payload, no intermediate Parquet, no hand-rolled FASTQ writer, and the
    data plane never writes a file — it streams (`_stream_masked_reads_to_fastq`).

    First enforces the `mask_sample` completion gate (contract: see
    `fetch_mask_sample_state`): the sample must be `completed` under this `mask_idx`.
    A `pending` row (a covering block still in flight) OR no row (masking not
    finalized for this pair) would expose an absent or PARTIAL pass-set, so it is
    rejected (SUBMISSION/BAD_INPUT) — the same fail-closed gate the admin export
    enforces. A fully-masked-out sample (0 passing reads) is a COMMON, expected
    outcome, not an error: it is a terminal NO_DATA (logged; the outer handler
    transitions the ticket to NO_DATA). An unreachable data plane / no file written
    is SUBMISSION/BAD_INPUT."""
    prep_sample_idx = scope_target["prep_sample_idx"]

    # Completion gate (contract: see `fetch_mask_sample_state`): the sample must be
    # 'completed' under this mask_idx. A 'pending' row or no row means read_masked
    # would expose an absent or partial pass-set — reject rather than assemble
    # partial/empty reads. Mirrors routes/admin masked-export.
    gate_state = await fetch_mask_sample_state(
        pool, mask_idx=mask_idx, prep_sample_idx=prep_sample_idx
    )
    if gate_state != MASK_SAMPLE_COMPLETED:
        raise _submission_bad_input(
            f"mask_idx {mask_idx} is not masked-complete for prep_sample {prep_sample_idx} "
            f"(mask_sample.state={gate_state!r}); no completed read-mask exists for this "
            "pair (a covering block may still be masking). Resubmit once masking is "
            "completed."
        )

    workspace.mkdir(parents=True, exist_ok=True)
    dest = workspace / "masked_reads.fastq.gz"
    # Flight failure -> wrapped by `_submission_dp_fetch_failure` like the other
    # pre-loop resolvers. The blocking stream+COPY runs off the event loop. The
    # ticket is the SAME read_masked DoGet ticket the admin export
    # mints — a generic ticket scoped to exactly (prep_sample_idx, mask_idx), no
    # bespoke action or payload type.
    try:
        count = await run_signed_flight_call(
            lambda: sign_ticket(
                table=READ_MASKED_TABLE,
                filter={"prep_sample_idx": [prep_sample_idx], "mask_idx": [mask_idx]},
                secret=signing_key,
            ),
            lambda ticket: _runner_pkg._stream_masked_reads_to_fastq(data_plane_url, ticket, dest),
        )
    except Exception as exc:
        raise _submission_dp_fetch_failure(
            f"could not stream masked reads for prep_sample {prep_sample_idx} "
            f"(mask_idx {mask_idx}) from the data plane: {type(exc).__name__}: {exc}",
            exc,
        ) from exc

    if count == 0:
        # No reads pass this mask for this sample. COMMON — aggressive host/human
        # filtering can legitimately remove everything — so it is a terminal
        # NO_DATA, not a failure. Remove the empty fastq the COPY may have created;
        # log for operator visibility (the outer StepNoData handler moves the
        # ticket PROCESSING → NO_DATA).
        dest.unlink(missing_ok=True)
        _log.info(
            "assembly: no reads pass mask_idx %s for prep_sample %s — no data to assemble",
            mask_idx,
            prep_sample_idx,
        )
        raise StepNoData(
            reason=(
                f"no reads pass mask_idx {mask_idx} for prep_sample "
                f"{prep_sample_idx} — nothing to assemble"
            ),
        )
    if not dest.exists():
        raise _submission_bad_input(
            f"streamed {count} masked reads for prep_sample {prep_sample_idx} "
            f"(mask_idx {mask_idx}) but no fastq landed at {dest}"
        )
    return {STAGED_MASKED_READS_BINDING: dest}
