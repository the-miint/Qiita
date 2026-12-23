"""Runner reference-index and QC-adapter resolution."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import asyncpg
import duckdb
from qiita_common.amplicon_constants import SORTMERNA_REFERENCE_IDX_BINDING
from qiita_common.flight_stream import read_all_counted
from qiita_common.models import (
    GENOME_SUBSET,
    HOST_CONTIG_EXCLUSION,
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    INDEX_BUILD_TICKET_PARAM,
    INDEX_TYPE_BOWTIE2,
    INDEX_TYPE_MINIMAP2,
    INDEX_TYPE_RYPE_ROUTER,
    INDEX_TYPE_SORTMERNA,
    SHA256SUMS_SHA256_PARAM,
    ReferenceStatus,
)
from qiita_common.models.reference import ReferenceHandle
from qiita_common.parquet import PARQUET_COMPRESSION_INTERMEDIATE
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_PATH_BINDING,
    SORTMERNA_INDEX_SUMS_SHA256_BINDING,
    SORTMERNA_REFERENCE_LABEL_BINDING,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
)

import qiita_control_plane.runner as _runner_pkg

from ..actions.library import write_exclusion_parquet
from ..actions.reference import (
    ReferenceNotFound,
)
from ..auth.tickets import run_signed_flight_call, sign_ticket
from ..miint import connect_with_miint_staged, linked_sortmerna_version
from ..problem_list import MAX_REPORTED_IDS
from ..repositories.reference_exclusion import resolve_excluded_features
from ..repositories.reference_handle import reference_label
from ..repositories.reference_index import current_index_by_build_ticket
from ..repositories.reference_membership import GENOME_MAP_PAIRS_SQL
from ._base import _log
from ._read_ingest import _workflow_declares_input
from ._upload import _submission_bad_input, _submission_dp_fetch_failure

# =============================================================================
# Reference-index resolution
# =============================================================================


class ReferenceIndexNotBuilt(ValueError):
    """The reference is ACTIVE but carries no index of the requested type.

    A `ValueError` subclass so existing callers / tests that catch `ValueError`
    still match, while `_resolve_host_filter_indexes` can catch THIS narrowly to
    treat a missing index type as "skip that host-filter stage" — distinct from a
    non-active reference (a plain `ValueError`), which stays a hard error."""


async def _require_active_reference(
    pool: asyncpg.Pool | asyncpg.Connection, reference_idx: int, *, purpose: str
) -> str:
    """The reference's `kind`, once it is known to exist and be `active`.

    Raises `ReferenceNotFound` when there is no such reference and `ValueError` when it
    is not `active`; the message names `purpose`, what the caller needs the reference
    for. A pre-loop resolver turns either into a SUBMISSION BAD_INPUT
    (`_require_active_reference_for_submission`)."""
    row = await pool.fetchrow(
        "SELECT kind, status, name, version FROM qiita.reference WHERE reference_idx = $1",
        reference_idx,
    )
    if row is None:
        raise ReferenceNotFound(reference_idx)
    if row["status"] != ReferenceStatus.ACTIVE.value:
        raise ValueError(
            f"reference {ReferenceHandle(name=row['name'], version=row['version']).label()}"
            f" status is {row['status']!r}, must be "
            f"{ReferenceStatus.ACTIVE.value!r} {purpose}"
        )
    return row["kind"]


async def _require_active_reference_for_submission(
    pool: asyncpg.Pool | asyncpg.Connection, reference_idx: int, *, purpose: str
) -> str:
    """`_require_active_reference`, with its refusals as a SUBMISSION BAD_INPUT."""
    try:
        return await _require_active_reference(pool, reference_idx, purpose=purpose)
    except ReferenceNotFound:
        raise _submission_bad_input(
            f"the reference does not exist; it is needed {purpose}"
        ) from None
    except ValueError as exc:
        raise _submission_bad_input(str(exc)) from None


async def _resolve_reference_index_path(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    index_type: str,
) -> str:
    """Resolve the on-disk path of the newest `index_type` index for an
    ACTIVE reference — a host-filter index path the `host_filter` step is
    injected with (the rype `.ryxdi` or minimap2 `.mmi` for a host reference;
    see `_resolve_host_filter_indexes`).

    `qiita.reference_index` has no UNIQUE(reference_idx, index_type) by design
    (growing a reference appends a newer generation), so "newest wins":
    ordered by created_at then reference_index_idx, both descending, so a
    same-timestamp tie still resolves deterministically to the latest row.

    This is the *whole-reference* (unsharded) lookup: it filters to
    `shard_id IS NULL` so a per-shard analysis-index row can never be served
    here. `actions.library.register_index` writes rows carrying a `shard_id`,
    so the filter selects rather than merely being forward-safe. Shard-aware
    resolution (routing a read to its shard) is `_resolve_sharded_align_indexes`
    below.

    Raises:
      * ReferenceNotFound — the reference row doesn't exist.
      * ValueError — the reference exists but isn't `active` (an index built
        against a still-`indexing`/failed reference must not be served; the
        build may be mid-flight).
      * ReferenceIndexNotBuilt (a ValueError subclass) — the reference is active
        but no `index_type` index exists yet. Narrower than the not-active case
        so `_resolve_host_filter_indexes` can treat a single missing index type
        as "skip that stage" while still hard-failing a non-active reference.
      * RuntimeError — `index_type` is neither rype nor minimap2."""
    if index_type not in (HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2):
        # Newest-row is the rule for the host-filter indexes only. A krepp build has a
        # lifecycle and a path relative to the orchestrator's PATH_DERIVED; a sylph
        # database's current one is its newest build ticket's
        # (`repositories.reference_index.current_index_by_build_ticket`), not its newest row. Not a
        # ValueError: callers turn one into a user-facing refusal, and every caller
        # passes rype or minimap2, so another type is a programming error.
        raise RuntimeError(
            f"_resolve_reference_index_path resolves only {HOST_FILTER_INDEX_TYPE_RYPE!r}"
            f" and {HOST_FILTER_INDEX_TYPE_MINIMAP2!r} indexes, not {index_type!r}"
        )
    await _require_active_reference(
        pool, reference_idx, purpose=f"to resolve its {index_type!r} index"
    )
    fs_path = await pool.fetchval(
        "SELECT fs_path FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NULL"
        " ORDER BY created_at DESC, reference_index_idx DESC"
        " LIMIT 1",
        reference_idx,
        index_type,
    )
    if fs_path is None:
        raise ReferenceIndexNotBuilt(
            f"reference {await reference_label(pool, reference_idx)} has no"
            f" {index_type!r} index built yet"
        )
    return fs_path


def _schema_integer(value: Any) -> Any:
    """`value` as an int when it is a float with no fractional part, else unchanged.
    A JSON-schema `type: integer` admits `42.0`, so an action_context idx can arrive as
    one; why that matters to an identity hash is on `_build_denovo_alignment_params`."""
    if type(value) is float and value.is_integer():
        return int(value)
    return value


def _coerce_positive_idx(value: Any, field: str) -> int:
    """Validate an idx pulled from `action_context` (a reference's, a mask's). `type(...)
    is int` (not isinstance) rejects a JSON bool — an int subclass — rather than
    silently treating it as 0/1. Raises a SUBMISSION BAD_INPUT on a missing /
    non-positive / wrong-typed value."""
    if type(value) is not int or value <= 0:
        raise _submission_bad_input(f"{field} must be a positive integer, got {value!r}")
    return value


async def _resolve_required_host_index(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    index_type: str,
    field: str,
) -> Path:
    """Resolve `index_type` from `reference_idx`, mapping EVERY failure mode
    (unknown reference, non-active, index not built) to a SUBMISSION BAD_INPUT —
    the two-reference layout designates a reference explicitly for this index
    type, so a missing index is a hard error (not a skipped stage as in the legacy
    single-reference layout)."""
    try:
        return Path(await _resolve_reference_index_path(pool, reference_idx, index_type))
    except ReferenceNotFound as exc:
        raise _submission_bad_input(f"the reference given as {field} does not exist") from exc
    except ValueError as exc:
        # Non-active reference OR ReferenceIndexNotBuilt (a ValueError subclass) —
        # both hard errors here (the reference was designated for this index).
        raise _submission_bad_input(str(exc)) from exc


async def _resolve_host_filter_indexes(
    pool: asyncpg.Pool | asyncpg.Connection,
    *,
    action_context: dict[str, Any],
) -> dict[str, Path]:
    """Resolve the host-filter index paths when host filtering is enabled, else {}.

    Gated by `host_filter_enabled` (bool) in `action_context`. Two layouts are
    accepted, never mixed:

    * **Two-reference** (fastq-to-parquet/1.2.0): an independent reference per
      tool — `host_rype_reference_idx` (REQUIRED) supplies the rype `.ryxdi`, and
      the optional `host_minimap2_reference_idx` supplies the minimap2 `.mmi`.
      Each is bound from its OWN reference, which MUST be ACTIVE and MUST carry the
      named index type (a designated reference missing its index is a hard error).
      minimap2 omitted → only `host_rype_path` is bound.
    * **Legacy single-reference** (fastq-to-parquet/1.1.0): `host_reference_idx`
      names ONE active reference; whichever of its rype/minimap2 indexes exist are
      bound (>=1 required; a missing one just skips that stage). Kept for
      back-compat.

    Both bind `host_rype_path` / `host_minimap2_path` — the `host_filter` step's
    optional inputs; the step skips the stage whose path is None, so
    `host_filter.py` is unchanged across both layouts. When disabled (flag
    false/absent) nothing is resolved and the step runs as a pass-through.

    Mirrors `_resolve_upload_handles`: every failure (a required idx absent /
    non-positive, a reference unknown / non-active / missing its designated index,
    NEITHER index in the legacy case, or mixing the two layouts) raises a typed
    `BackendFailure(BAD_INPUT)` at stage=SUBMISSION that `run_workflow` turns into
    a FAILED work_ticket. None of these keys end in `_upload_idx`, so
    `_resolve_upload_handles` leaves them untouched."""
    if not action_context.get("host_filter_enabled"):
        return {}

    legacy_idx = action_context.get("host_reference_idx")
    rype_idx = action_context.get("host_rype_reference_idx")
    minimap2_idx = action_context.get("host_minimap2_reference_idx")

    # The two layouts are mutually exclusive — mixing them is a contract error,
    # not a silent precedence pick.
    if legacy_idx is not None and (rype_idx is not None or minimap2_idx is not None):
        raise _submission_bad_input(
            "host filtering accepts EITHER host_reference_idx (legacy single "
            "reference) OR host_rype_reference_idx (+ optional "
            "host_minimap2_reference_idx), not both"
        )

    # Enabled but no reference key at all: name BOTH layouts so a caller who
    # dropped (or typo'd) their key isn't pointed at a key they never set — the
    # bare two-reference fallthrough below would otherwise blame
    # host_rype_reference_idx even for a legacy 1.1.0 submission.
    if legacy_idx is None and rype_idx is None and minimap2_idx is None:
        raise _submission_bad_input(
            "host_filter_enabled requires host_reference_idx (legacy single "
            "reference) or host_rype_reference_idx (two-reference layout)"
        )

    if legacy_idx is not None:
        return await _resolve_host_filter_legacy(pool, legacy_idx)
    return await _resolve_host_filter_two_reference(pool, rype_idx, minimap2_idx)


async def _resolve_host_filter_two_reference(
    pool: asyncpg.Pool | asyncpg.Connection,
    rype_idx: Any,
    minimap2_idx: Any,
) -> dict[str, Path]:
    """Two-reference host filter (fastq-to-parquet/1.2.0): bind the rype index from
    the REQUIRED `host_rype_reference_idx` and, when set, the minimap2 index from
    `host_minimap2_reference_idx` — each from its own reference. See
    `_resolve_host_filter_indexes`."""
    bound: dict[str, Path] = {
        "host_rype_path": await _resolve_required_host_index(
            pool,
            _coerce_positive_idx(rype_idx, "host_rype_reference_idx"),
            HOST_FILTER_INDEX_TYPE_RYPE,
            "host_rype_reference_idx",
        )
    }
    if minimap2_idx is not None:
        bound["host_minimap2_path"] = await _resolve_required_host_index(
            pool,
            _coerce_positive_idx(minimap2_idx, "host_minimap2_reference_idx"),
            HOST_FILTER_INDEX_TYPE_MINIMAP2,
            "host_minimap2_reference_idx",
        )
    return bound


async def _resolve_syndna_index(
    pool: asyncpg.Pool | asyncpg.Connection,
    *,
    action_context: dict[str, Any],
) -> dict[str, Path]:
    """Resolve the syndna spike-in minimap2 index when syndna is enabled, else {}.

    A syndna reference is a **minimap2** reference, one of the types
    `_resolve_reference_index_path` resolves, so no new index type, builder, or
    `derived_store` path is needed. Binds `syndna_minimap2_path` for the
    syndna step's input. (The spike-in inserts are the subject sequences; a read
    aligning to one at high identity is a spike-in — see `jobs/syndna.py`.)

    Run before the step loop (and so before the mask mint) for the same reason the
    host arms are: a stale, deleted, or non-active `syndna_reference_idx` must fail
    at SUBMISSION rather than sail into the mask identity hash and die deep in the
    step loop. Gated by `syndna_enabled`; enabled without a reference is a contract
    error, not a silent no-op.

    `_resolve_required_host_index` is named for its first caller but is generic —
    it maps unknown / non-active / index-not-built to a SUBMISSION BAD_INPUT.
    """
    if not action_context.get("syndna_enabled"):
        return {}
    syndna_idx = action_context.get("syndna_reference_idx")
    if syndna_idx is None:
        raise _submission_bad_input("syndna_enabled requires syndna_reference_idx")
    return {
        SYNDNA_MINIMAP2_BINDING: await _resolve_required_host_index(
            pool,
            _coerce_positive_idx(syndna_idx, "syndna_reference_idx"),
            HOST_FILTER_INDEX_TYPE_MINIMAP2,
            "syndna_reference_idx",
        )
    }


async def _resolve_host_filter_legacy(
    pool: asyncpg.Pool | asyncpg.Connection,
    host_reference_idx: Any,
) -> dict[str, Path]:
    """Legacy single-reference host filter (fastq-to-parquet/1.1.0):
    `host_reference_idx` names ONE active reference; bind whichever of its
    rype/minimap2 indexes exist (>=1 required; a missing one skips that stage).
    Preserved for 1.1.0 back-compat. See `_resolve_host_filter_indexes`."""
    host_reference_idx = _coerce_positive_idx(host_reference_idx, "host_reference_idx")

    # Resolve each index type independently: a host reference may carry only one
    # (rype-only / minimap2-only). A missing index type (ReferenceIndexNotBuilt)
    # is non-fatal — that stage is simply skipped — but an unknown or non-active
    # reference is a hard BAD_INPUT, and a reference with NEITHER index can't
    # filter anything, so it's rejected too.
    bound: dict[str, Path] = {}
    for index_type, binding in (
        (HOST_FILTER_INDEX_TYPE_RYPE, "host_rype_path"),
        (HOST_FILTER_INDEX_TYPE_MINIMAP2, "host_minimap2_path"),
    ):
        try:
            bound[binding] = Path(
                await _resolve_reference_index_path(pool, host_reference_idx, index_type)
            )
        except ReferenceNotFound as exc:
            raise _submission_bad_input(
                "the reference given as host_reference_idx does not exist"
            ) from exc
        except ReferenceIndexNotBuilt:
            # This index type wasn't built for the reference — skip its stage.
            continue
        except ValueError as exc:
            # Reference not active (build may be mid-flight) — hard error.
            raise _submission_bad_input(str(exc)) from exc
    if not bound:
        raise _submission_bad_input(
            f"host reference {await reference_label(pool, host_reference_idx)} has neither a "
            f"{HOST_FILTER_INDEX_TYPE_RYPE!r} nor a {HOST_FILTER_INDEX_TYPE_MINIMAP2!r} index; "
            "a host reference must carry at least one host-filter index"
        )
    return bound


# Sharded-aligner index resolution ------------------------------------------
#
# Maps a sharded aligner to (a) the reference_index.index_type its per-shard rows
# carry and (b) how deep the per-aligner shard-ROOT sits above a single shard
# row's fs_path. There is no reference_index row for the root itself, so the root
# is derived from any one shard row's fs_path via `Path(fs_path).parents[depth]`:
#   * minimap2 stores `.../minimap2-shards/{shard_id}.mmi`  -> root = parents[0]
#   * bowtie2  stores `.../bowtie2-shards/{shard_id}/index` -> root = parents[1]
# (see derived_store.shard_minimap2_index_path / shard_bowtie2_index_prefix). The
# CP derives the root from the DB fs_path rather than reconstructing the path
# convention — it cannot import the orchestrator's derived_store.
# Per-aligner facts, kept together so a new aligner is one entry: the DB
# `reference_index.index_type` string, and the number of `fs_path` parents to
# climb to reach the shared shard-root directory (the path convention above).
_SHARD_ALIGNER: dict[str, tuple[str, int]] = {
    "minimap2": (INDEX_TYPE_MINIMAP2, 0),
    "bowtie2": (INDEX_TYPE_BOWTIE2, 1),
}


async def _resolve_sharded_align_indexes(
    pool: asyncpg.Pool | asyncpg.Connection,
    reference_idx: int,
    aligner: str,
) -> tuple[list[Path], Path]:
    """Resolve `(router_index_paths, shard_directory)` for `align_sharded`
    against an ACTIVE sharded reference and one sharded aligner
    (`minimap2` | `bowtie2`).

    * **router_index_paths** — the whole-reference `rype_router` `.ryxdi`
      path(s) (shard_id NULL), newest-first. Today exactly one, but returned as a
      LIST so a future GROWABLE reference (new shards land in a SEPARATE router
      UNIONed at classify time, no full rebuild) resolves to the SET the consumer
      classifies against without a signature change. `align_sharded`'s current
      single-Path `router_index_path` input is a consumer-side change.
    * **shard_directory** — the per-aligner root holding all shards. There is no
      `reference_index` row for the root, so it is derived from any one per-shard
      row's `fs_path` (see `_SHARD_ALIGNER`): minimap2's root is
      the fs_path PARENT (`.../minimap2-shards`), bowtie2's the PARENT-OF-PARENT
      (`.../bowtie2-shards`).

    Reached from the align workflow's runner staging (via
    `_resolve_sharded_align_index_bindings`) and from
    `align_planner.plan_and_submit_alignments`. Fail-fast, mirroring
    `_resolve_reference_index_path`:
      * ReferenceNotFound — no such reference.
      * ValueError — the reference isn't `active` (an unknown aligner is also a
        ValueError — a programming error, not a caller BAD_INPUT).
      * ReferenceIndexNotBuilt (a ValueError subclass) — the reference is active
        but the router, or the per-shard `aligner` index, isn't built yet.
    """
    if aligner not in _SHARD_ALIGNER:
        raise ValueError(
            f"unknown sharded aligner {aligner!r}; expected one of {sorted(_SHARD_ALIGNER)}"
        )
    index_type, root_parent_depth = _SHARD_ALIGNER[aligner]

    await _require_active_reference(
        pool, reference_idx, purpose=f"to resolve its sharded {aligner} indexes"
    )

    # The router(s): whole-reference rype_router rows (shard_id NULL), newest
    # first. `active` already guarantees >= 1 (finalize_shard gates on it), but
    # resolve defensively.
    router_rows = await pool.fetch(
        "SELECT fs_path FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NULL"
        " ORDER BY created_at DESC, reference_index_idx DESC",
        reference_idx,
        INDEX_TYPE_RYPE_ROUTER,
    )
    if not router_rows:
        raise ReferenceIndexNotBuilt(
            f"reference {reference_idx} has no {INDEX_TYPE_RYPE_ROUTER!r} routing index built yet"
        )
    router_paths = [Path(r["fs_path"]) for r in router_rows]

    # Any one per-shard row of this aligner fixes the shard-root (all shards of a
    # given aligner share the root by construction — the shard->path bijection
    # register_index preserves).
    shard_fs_path = await pool.fetchval(
        "SELECT fs_path FROM qiita.reference_index"
        " WHERE reference_idx = $1 AND index_type = $2 AND shard_id IS NOT NULL"
        " LIMIT 1",
        reference_idx,
        index_type,
    )
    if shard_fs_path is None:
        raise ReferenceIndexNotBuilt(
            f"reference {reference_idx} has no per-shard {index_type!r} index built yet"
        )
    shard_directory = Path(shard_fs_path).parents[root_parent_depth]
    return router_paths, shard_directory


# Binding names the align step (`align_sharded`) declares as inputs. Their
# presence signals the runner to resolve the sharded reference's router + shard
# root from action_context before the step loop (the consumer wiring). The
# router is bound as a SINGLE path (router_paths[0] — one router today; the
# resolver returns a list for the deferred growth case).
ROUTER_INDEX_PATH_BINDING = "router_index_path"
SHARD_DIRECTORY_BINDING = "shard_directory"


def _workflow_needs_sharded_align_indexes(steps: list[Any]) -> bool:
    """True iff some entry declares `router_index_path`/`shard_directory` as inputs
    — the signal the runner must resolve the sharded-aligner router + shard root
    from action_context before the step loop (the `align` workflow). Mirrors
    `_workflow_needs_mask`/`_workflow_needs_adapters`; the align step lists both, so
    either presence triggers."""
    return _workflow_declares_input(steps, ROUTER_INDEX_PATH_BINDING) or _workflow_declares_input(
        steps, SHARD_DIRECTORY_BINDING
    )


async def _resolve_sharded_align_index_bindings(
    pool: asyncpg.Pool | asyncpg.Connection,
    *,
    action_context: dict[str, Any],
) -> dict[str, Path]:
    """Resolve `router_index_path` + `shard_directory` for the `align` workflow
    from action_context (`align_reference_idx` + `aligner`), binding the FIRST
    router (`router_paths[0]`) as the single-Path `router_index_path` input
    `align_sharded` takes. The entrypoint into the resolver.

    `align_reference_idx` (not the reserved `reference_idx` key — block scope
    injects no scope scalar) names the ACTIVE sharded reference; `aligner`
    (`minimap2`|`bowtie2`) selects the per-aligner shard root. Wraps every failure
    as a typed `BackendFailure(BAD_INPUT)` at stage=SUBMISSION that `run_workflow`
    turns into a FAILED work_ticket — mirroring `_resolve_host_filter_indexes`."""
    reference_idx = action_context.get("align_reference_idx")
    aligner = action_context.get("aligner")
    if reference_idx is None or aligner is None:
        raise _submission_bad_input(
            "an align ticket requires align_reference_idx + aligner in action_context; "
            f"got align_reference_idx={reference_idx!r}, aligner={aligner!r}"
        )
    try:
        router_paths, shard_directory = await _resolve_sharded_align_indexes(
            pool, _coerce_positive_idx(reference_idx, "align_reference_idx"), str(aligner)
        )
    except ReferenceNotFound as exc:
        raise _submission_bad_input(
            f"align_reference_idx={reference_idx} references an unknown reference"
        ) from exc
    except ValueError as exc:
        # Non-active reference, an unbuilt router / per-shard index
        # (ReferenceIndexNotBuilt, a ValueError subclass), or an unknown aligner.
        raise _submission_bad_input(
            f"could not resolve sharded {aligner!r} indexes for reference {reference_idx}: {exc}"
        ) from exc
    # router_paths is non-empty (the resolver raises ReferenceIndexNotBuilt
    # otherwise); take the newest as the single router align_sharded aligns against.
    return {
        ROUTER_INDEX_PATH_BINDING: router_paths[0],
        SHARD_DIRECTORY_BINDING: shard_directory,
    }


# Binding for the syndna spike-in minimap2 index (the syndna step's input).
SYNDNA_MINIMAP2_BINDING = "syndna_minimap2_path"

# Binding name the runner stages the canonical adapter set (a Parquet) under. A
# step that lists this in its `inputs` (the qc step) signals the runner to
# materialize the adapter set before the step loop (see `_resolve_qc_adapters`).
QC_ADAPTER_BINDING = "adapter_parquet"

# The DuckLake table holding actual sequence bytes (reference_sequences is
# metadata only). Must match the data plane's ALLOWED_TABLES whitelist and the
# route's _DOGET_ALLOWED_TABLES.
_REFERENCE_CHUNKS_TABLE = "reference_sequence_chunks"


def _do_get_reference_sequence_chunks(
    data_plane_url: str, ticket_bytes: bytes
) -> list[tuple[int, int, str]]:
    """Synchronous Flight DoGet of a reference's sequence chunks — runs in a
    thread executor (pyarrow.flight is sync). Returns (feature_idx, chunk_index,
    chunk_data) rows. Mirrors `actions.library._do_action`'s client
    use; pyarrow imported lazily to keep it off the module hot path. Isolated as
    a module function so unit tests stub the real DoGet."""
    import pyarrow.flight as flight  # noqa: PLC0415

    with flight.FlightClient(data_plane_url) as client:
        table = read_all_counted(client, ticket_bytes, name="reference_chunks")
    cols = {
        name: table.column(name).to_pylist()
        for name in ("feature_idx", "chunk_index", "chunk_data")
    }
    return list(zip(cols["feature_idx"], cols["chunk_index"], cols["chunk_data"], strict=True))


def _write_adapter_parquet(rows: list[tuple[int, int, str]], out_path: Path) -> int:
    """Reassemble chunked sequences (group by feature_idx, order by chunk_index,
    concat chunk_data) into a Parquet at `out_path`, one row per feature with
    columns `feature_idx` (BIGINT, provenance) and `sequence` (VARCHAR, the
    adapter). Rows are sorted by feature_idx for determinism; the qc job reads
    only `sequence` via `read_parquet`. Returns the sequence count. Raises
    ValueError on an empty set — an adapter reference with no sequences is a
    misconfiguration, not a valid QC input — and on a repeated chunk position.

    Parquet (not FASTA) keeps the adapter set in the same columnar format as the
    reads it trims, so the qc job reads it with `read_parquet` and no FASTA
    parsing. pyarrow (already this module's Flight dependency) writes it directly
    from the reassembled rows — no DuckDB connection needed on the control plane's
    pre-loop path.

    Input contract (the reference-load flow, jobs/reference_load.py): chunk_data
    is a substring of a parsed FASTA record, hence newline-free, so chunks are
    concatenated with no newline sanitation — stripping would hide a chunk that is
    not what the loader wrote. `qiita_common.chunking.reassemble_chunks_expr` holds
    the chunk contract this reproduces in Python: the column names and the
    concatenation order.

    `(feature_idx, chunk_index)` uniqueness is a write-path convention, not a
    constraint — `qiita-data-plane/src/ducklake.rs` declares
    `reference_sequence_chunks` with no primary key and no UNIQUE — so a repeat
    reaches here and raises instead of being joined: the join returns a sequence
    longer than the one the reference holds, and picking a row needs a survivor
    rule this function does not have."""
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    by_feature: dict[int, dict[int, str]] = {}
    repeated: set[tuple[int, int]] = set()
    for feature_idx, chunk_index, chunk_data in rows:
        chunks = by_feature.setdefault(feature_idx, {})
        if chunk_index in chunks:
            repeated.add((feature_idx, chunk_index))
        chunks[chunk_index] = chunk_data
    if not by_feature:
        raise ValueError("adapter reference returned no sequences")
    if repeated:
        positions = [
            f"(feature_idx {feature}, chunk_index {index})"
            for feature, index in sorted(repeated)[:MAX_REPORTED_IDS]
        ]
        raise ValueError(
            f"{len(repeated)} chunk position(s) carry more than one row: "
            f"{', '.join(positions)} — repair {_REFERENCE_CHUNKS_TABLE} before "
            "running QC against this reference"
        )
    feature_ids = sorted(by_feature)
    sequences = [
        "".join(chunk for _, chunk in sorted(by_feature[feature_idx].items()))
        for feature_idx in feature_ids
    ]
    table = pa.table(
        {
            "feature_idx": pa.array(feature_ids, type=pa.int64()),
            "sequence": pa.array(sequences, type=pa.string()),
        }
    )
    pq.write_table(table, str(out_path))
    return len(by_feature)


def _workflow_needs_adapters(steps: list[Any]) -> bool:
    """True iff some entry declares `adapter_parquet` as an (optional) input — the
    signal the runner must materialize the adapter set before the step loop."""
    for entry in steps:
        names = list(getattr(entry, "inputs", []) or []) + list(
            getattr(entry, "optional_inputs", []) or []
        )
        if QC_ADAPTER_BINDING in names:
            return True
    return False


async def _resolve_qc_adapters(
    pool: asyncpg.Pool | asyncpg.Connection,
    *,
    default_adapter_reference_idx: int | None,
    data_plane_url: str,
    signing_key: bytes,
    workspace: Path,
) -> dict[str, Path]:
    """Materialize the canonical adapter set as a local one-`sequence`-column
    Parquet for the QC step.

    Run before the step loop when `_workflow_needs_adapters`. Resolves the
    configured `artifact_sequence_set` reference, signs + DoGets its sequence
    chunks from the data plane, reassembles them, and writes
    `<workspace>/adapters.parquet` (the shared-FS ticket root every compute node
    sees) — bound to the qc step as `adapter_parquet`. Re-run safe: a resume
    re-materializes the same file (DoGet is read-only).

    Like `_resolve_host_filter_indexes`, every failure raises a
    SUBMISSION-attributed BAD_INPUT the outer handler turns into a FAILED ticket:
    no configured default, an unknown / wrong-kind / non-active reference, or an
    empty adapter set."""
    if default_adapter_reference_idx is None:
        raise _submission_bad_input(
            "this workflow needs an adapter set but no default adapter reference is "
            "configured — set QIITA_DEFAULT_ADAPTER_REFERENCE_IDX to the loaded "
            "artifact_sequence_set reference_idx"
        )
    # NOTE: single-gate (kind/status checked here, then DoGet) — same TOCTOU
    # shape as _resolve_reference_index_path. Safe for a canonical, static
    # adapter set that nothing transitions out of `active` mid-run; revisit if
    # the adapter reference ever gains a rotation lifecycle.
    kind = await _require_active_reference_for_submission(
        pool, default_adapter_reference_idx, purpose="to serve as the default adapter set"
    )
    if kind != "artifact_sequence_set":
        raise _submission_bad_input(
            "default adapter reference"
            f" {await reference_label(pool, default_adapter_reference_idx)} has kind"
            f" {kind!r}, expected 'artifact_sequence_set'"
        )

    # A Flight failure (data plane unreachable / errored) raises
    # pyarrow.flight.FlightError, which is NOT a BackendFailure — letting it
    # escape this pre-loop pass would hit run_workflow's bare `except Exception`,
    # which records stage=STEP_RUN with step_name=None and so VIOLATES the
    # work_ticket_failure_step_name_consistent CHECK (step_run ⇒ step_name NOT
    # NULL) — the failure transition itself would throw and strand the ticket in
    # PROCESSING. Wrap it as a SUBMISSION failure like every other pre-loop
    # resolver via _submission_dp_fetch_failure, which decides permanent vs
    # retriable.
    try:
        rows = await run_signed_flight_call(
            lambda: sign_ticket(
                table=_REFERENCE_CHUNKS_TABLE,
                filter={"reference_idx": [default_adapter_reference_idx]},
                secret=signing_key,
            ),
            lambda ticket: _runner_pkg._do_get_reference_sequence_chunks(data_plane_url, ticket),
        )
    except Exception as exc:
        raise _submission_dp_fetch_failure(
            "could not fetch adapter sequences for reference "
            f"{await reference_label(pool, default_adapter_reference_idx)} from the data plane: "
            f"{type(exc).__name__}: {exc}",
            exc,
        ) from exc
    workspace.mkdir(parents=True, exist_ok=True)
    adapter_parquet = workspace / "adapters.parquet"
    try:
        _write_adapter_parquet(rows, adapter_parquet)
    except ValueError as exc:
        adapter_parquet.unlink(missing_ok=True)
        raise _submission_bad_input(
            "default adapter reference"
            f" {await reference_label(pool, default_adapter_reference_idx)}: {exc}"
        ) from exc
    return {QC_ADAPTER_BINDING: adapter_parquet}


# =============================================================================
# SortMeRNA reference resolution (amplicon denoise)
# =============================================================================
#
# amplicon's denoise step 16S-filters with SortMeRNA against a loaded
# `sequence_reference` that the workflow names by reference_idx. the runner materializes
# its sequences to a FASTA and binds `sortmerna_ref`, or, for a step that loads the
# reference's SortMeRNA index, binds that index, which the build-sortmerna-index
# workflow builds.

SORTMERNA_REF_BINDING = "sortmerna_ref"


def _write_reference_fasta(
    rows: list[tuple[int, int, str]], out_path: Path, con: duckdb.DuckDBPyConnection
) -> int:
    """reassemble chunks into a FASTA via miint's FORMAT FASTA writer, one record
    per feature (header = feature_idx; SortMeRNA ignores it). writes a `.partial`
    then renames into place; returns the count; raises on an empty set.

    `con` is a miint-loaded connection the caller owns — staged in service, client
    in tests — mirroring the reference-export writer."""
    import pyarrow as pa  # noqa: PLC0415

    if not rows:
        raise ValueError("SortMeRNA reference returned no sequences")
    chunks = pa.table(
        {
            "feature_idx": pa.array([r[0] for r in rows], pa.int64()),
            "chunk_index": pa.array([r[1] for r in rows], pa.int32()),
            "chunk_data": pa.array([r[2] for r in rows], pa.string()),
        }
    )
    con.register("ref_chunks", chunks)
    partial = out_path.parent / f"{out_path.name}.partial"
    sql_path = str(partial).replace("'", "''")
    try:
        (count,) = con.execute(
            "COPY (SELECT feature_idx AS read_id,"
            "        string_agg(chunk_data, '' ORDER BY chunk_index) AS sequence1"
            "   FROM ref_chunks GROUP BY feature_idx ORDER BY feature_idx)"
            f" TO '{sql_path}' (FORMAT FASTA)"
        ).fetchone()
        os.replace(partial, out_path)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise
    finally:
        con.unregister("ref_chunks")
    return count


async def _require_sortmerna_reference(
    pool: asyncpg.Pool | asyncpg.Connection, reference_idx: int
) -> None:
    """Refuse, as a SUBMISSION BAD_INPUT, a reference that is not an ACTIVE
    `sequence_reference`, which SortMeRNA cannot filter with."""
    kind = await _require_active_reference_for_submission(
        pool, reference_idx, purpose="to serve as the SortMeRNA reference"
    )
    if kind != "sequence_reference":
        raise _submission_bad_input(
            f"reference {await reference_label(pool, reference_idx)} is not a sequence_reference"
        )


async def _resolve_sortmerna_index(
    pool: asyncpg.Pool | asyncpg.Connection, action_context: dict[str, Any]
) -> dict[str, Any]:
    """bind the SortMeRNA reference's current `sortmerna` index
    (`current_index_by_build_ticket`) for a step that loads it: its folder, its
    SHA256SUMS hash and the reference's label.

    run before the step loop when a step threads `SORTMERNA_INDEX_PATH_BINDING`. Refused
    as a SUBMISSION BAD_INPUT when the reference is not an ACTIVE `sequence_reference`,
    has no index, or its current index was built at a seed length other than
    `SORTMERNA_SEED_WIN_LEN` or by a SortMeRNA other than the staged miint's (the step
    refuses the same at load, `_sortmerna_index.loadable_index`, which says why). The
    index is not part of the processing identity: it is built from the reference the
    identity names, and SortMeRNA finds the same reads with it as without. Measured with
    the miint of duckdb-miint#599 (SortMeRNA of sortmerna#2): on a pool of 181 prep_samples and
    16.2M reads, amplicon 1.2.0's denoise counted the same 56,938 (prep_sample,
    sequence_hash, count) rows with the index as with the reference's FASTA."""
    reference_idx = action_context.get(SORTMERNA_REFERENCE_IDX_BINDING)
    if reference_idx is None:
        raise _submission_bad_input("amplicon requires sortmerna_reference_idx")
    await _require_sortmerna_reference(pool, reference_idx)
    label = await reference_label(pool, reference_idx)
    row = await current_index_by_build_ticket(pool, reference_idx, INDEX_TYPE_SORTMERNA)
    if row is None:
        raise _submission_bad_input(
            f"reference {label} has no SortMeRNA index; ask a system_admin to run"
            " build-sortmerna-index on it"
        )
    params = json.loads(row["params"])
    missing = {
        key: what
        for key, what in (
            (INDEX_BUILD_TICKET_PARAM, "the work ticket that built it"),
            (SHA256SUMS_SHA256_PARAM, "its folder's SHA256SUMS hash"),
            (SORTMERNA_SEED_WIN_LEN_PARAM, "its seed length"),
            (SORTMERNA_VERSION_PARAM, "the SortMeRNA that built it"),
        )
        if key not in params
    }
    if missing:
        # The failure reason can reach a `user`; the operator finds the row here.
        _log.error(
            "sortmerna index reference_index_idx=%s records no %s",
            row["reference_index_idx"],
            sorted(missing),
        )
        raise RuntimeError(
            f"the current SortMeRNA index of reference {label} does not record"
            f" {' or '.join(missing.values())}"
        )
    built = (params[SORTMERNA_VERSION_PARAM], params[SORTMERNA_SEED_WIN_LEN_PARAM])
    wanted = (await asyncio.to_thread(linked_sortmerna_version), SORTMERNA_SEED_WIN_LEN)
    if built != wanted:
        raise _submission_bad_input(
            f"the SortMeRNA index of reference {label} was built by SortMeRNA {built[0]}"
            f" at seed length {built[1]}; denoise runs SortMeRNA {wanted[0]} at seed"
            f" length {wanted[1]}. Ask a system_admin to run build-sortmerna-index on it"
            " again."
        )
    return {
        SORTMERNA_INDEX_PATH_BINDING: row["fs_path"],
        SORTMERNA_INDEX_SUMS_SHA256_BINDING: params[SHA256SUMS_SHA256_PARAM],
        SORTMERNA_REFERENCE_LABEL_BINDING: label,
    }


async def _resolve_sortmerna_ref(
    pool: asyncpg.Pool | asyncpg.Connection,
    action_context: dict[str, Any],
    *,
    data_plane_url: str,
    signing_key: bytes,
    workspace: Path,
) -> dict[str, Path]:
    """materialize the SortMeRNA `sequence_reference` to a FASTA for denoise.

    run before the step loop when a step declares `sortmerna_ref`. reads
    `sortmerna_reference_idx`, checks it's an ACTIVE `sequence_reference`, DoGets
    its chunks, and writes `<workspace>/sortmerna_ref.fasta`. re-run safe. every
    failure is a SUBMISSION BAD_INPUT, like `_resolve_qc_adapters`."""
    reference_idx = action_context.get(SORTMERNA_REFERENCE_IDX_BINDING)
    if reference_idx is None:
        raise _submission_bad_input("amplicon requires sortmerna_reference_idx")
    await _require_sortmerna_reference(pool, reference_idx)

    ticket = sign_ticket(
        table=_REFERENCE_CHUNKS_TABLE,
        filter={"reference_idx": [reference_idx]},
        secret=signing_key,
    )
    try:
        rows = await asyncio.get_event_loop().run_in_executor(
            None, _runner_pkg._do_get_reference_sequence_chunks, data_plane_url, ticket
        )
    except Exception as exc:
        raise _submission_dp_fetch_failure(
            f"could not fetch SortMeRNA reference {await reference_label(pool, reference_idx)}"
            f" sequences from the data plane: {type(exc).__name__}: {exc}",
            exc,
        ) from exc
    workspace.mkdir(parents=True, exist_ok=True)
    fasta = workspace / "sortmerna_ref.fasta"
    try:
        with connect_with_miint_staged() as con:
            _write_reference_fasta(rows, fasta, con)
    except ValueError as exc:
        raise _submission_bad_input(
            f"SortMeRNA reference {await reference_label(pool, reference_idx)}: {exc}"
        ) from exc
    return {SORTMERNA_REF_BINDING: fasta}


# =============================================================================
# sylph database build inputs
# =============================================================================

# The resolved exclusion set, one `feature_idx` per row; `_stage_sylph_build_inputs`
# says which moment it is taken at.
SYLPH_EXCLUDED_FEATURE_BINDING = "sylph_excluded_feature_path"
# The genomes the database holds, one `genome_idx` per row: a genome-subset derived
# reference's snapshot, and no rows for any other reference, whose database holds every
# genome of its map. A genome-subset derivation keeps at least one genome, so no rows
# cannot mean an empty subset.
SYLPH_GENOME_BINDING = "sylph_genome_path"


def _write_genome_parquet(rows: list[asyncpg.Record], dest: Path) -> None:
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415

    pq.write_table(
        pa.table({"genome_idx": pa.array([r["genome_idx"] for r in rows], pa.int64())}),
        str(dest),
        compression=PARQUET_COMPRESSION_INTERMEDIATE,
    )


async def _stage_sylph_build_inputs(
    pool: asyncpg.Pool, reference_idx: int, workspace: Path
) -> dict[str, Path]:
    """Stage the exclusion set `build_sylph_index` leaves out of the database, and the
    genomes it holds (`SYLPH_GENOME_BINDING`). The job streams the genome map itself.
    A genome-subset derived reference's map can name genomes outside its subset: a
    feature a kept genome shares with another genome is a member, and its pair with the
    other genome is in the map. The genome set leaves those pairs out.

    The set is resolved to features, so a genome-level block leaves out every feature
    of the genome, and with them each such feature's pair with any other genome that
    holds it: a contig two genomes share leaves both when one of them is blocked. A
    feature-level block leaves out that contig from every genome. An exclusion added
    after a build is in no database until `build-sylph-index` runs again.

    The files are taken at the ticket's first dispatch and reused as they are on every
    later one. The pre-loop resolvers run again on a startup resume and a `/run`
    redrive, and a resumed ticket can re-attach to a SLURM attempt that is reading
    it. Each is written under a temporary name and renamed into place, so a file that
    exists is a whole one, and each is written only when it does not exist: a workspace
    holding one of the two gets the other, and keeps the one it has.

    Refuses a reference that is not `active` (the build reads its sequences from the
    lake) and one with no (feature, genome) pair, since sylph profiles genomes.
    """
    await _require_active_reference_for_submission(
        pool, reference_idx, purpose="to build a sylph database from"
    )
    excluded = workspace / "sylph_excluded_feature.parquet"
    genomes = workspace / "sylph_genome.parquet"
    bindings = {SYLPH_EXCLUDED_FEATURE_BINDING: excluded, SYLPH_GENOME_BINDING: genomes}
    if excluded.exists() and genomes.exists():
        return bindings
    if not excluded.exists() and not await pool.fetchval(
        "SELECT EXISTS (SELECT 1" + GENOME_MAP_PAIRS_SQL + ")", reference_idx
    ):
        raise _submission_bad_input(
            f"reference {reference_idx} has no (feature, genome) pair; a sylph database"
            " is built from genomes"
        )
    workspace.mkdir(parents=True, exist_ok=True)
    if not genomes.exists():
        await _stage_sylph_genomes(pool, reference_idx, genomes)
    if not excluded.exists():
        staging = excluded.with_name(excluded.name + ".partial")
        await asyncio.to_thread(
            write_exclusion_parquet, await resolve_excluded_features(pool), staging
        )
        staging.replace(excluded)
    return bindings


async def _stage_sylph_genomes(pool: asyncpg.Pool, reference_idx: int, genomes: Path) -> None:
    """Write `SYLPH_GENOME_BINDING`'s file for `reference_idx`: no rows for a reference
    that was not derived or is a host derivation, whose database holds every genome of
    its map. Refuses (bad input) a genome-subset derivation with no snapshotted genome,
    and one with a kept genome the reference no longer holds whole. Raises for any other
    method, since no rows would mean every genome."""
    method = await pool.fetchval(
        "SELECT method FROM qiita.reference_derivation WHERE reference_idx = $1",
        reference_idx,
    )
    kept = []
    if method == GENOME_SUBSET:
        kept = await pool.fetch(
            "SELECT genome_idx FROM qiita.reference_derivation_to_genome WHERE reference_idx = $1",
            reference_idx,
        )
        if not kept:
            raise _submission_bad_input(
                f"reference {reference_idx} is a genome-subset derivation with no"
                " snapshotted genome"
            )
        # The derive checked this (`create_genome_subset_derived_reference`). A
        # reference load since then can link a kept genome to a feature the derived
        # reference does not hold, and the build would leave that feature out.
        #
        # One EXISTS per kept genome. Measured on the live DB on 2026-12-15 for
        # web-of-life 3-rc4's 95% ANI subset (95,255 genomes and members): this
        # shape planned a parallel hash semi join and took 103 ms. A join of the
        # snapshot to feature_genome with count(DISTINCT genome_idx), planned with the
        # new reference's membership estimated at 1 row, ran a nested-loop anti join
        # over 4.5 billion rows for 423 s, past the pool's 10 s `command_timeout`.
        partial = await pool.fetchval(
            "SELECT count(*) FROM qiita.reference_derivation_to_genome s"
            " WHERE s.reference_idx = $1 AND EXISTS ("
            "   SELECT 1 FROM qiita.feature_genome fg"
            "   WHERE fg.genome_idx = s.genome_idx AND NOT EXISTS ("
            "     SELECT 1 FROM qiita.reference_membership m"
            "     WHERE m.reference_idx = $1 AND m.feature_idx = fg.feature_idx))",
            reference_idx,
        )
        if partial:
            raise _submission_bad_input(
                f"reference {reference_idx}: {partial} of its genomes are linked to a"
                " feature it does not hold; derive the subset again"
            )
    elif method not in (None, HOST_CONTIG_EXCLUSION):
        raise RuntimeError(
            f"reference {reference_idx} is derived by {method!r}; which of its map's"
            " genomes a sylph database holds is not defined for that method"
        )
    staging = genomes.with_name(genomes.name + ".partial")
    await asyncio.to_thread(_write_genome_parquet, kept, staging)
    staging.replace(genomes)
