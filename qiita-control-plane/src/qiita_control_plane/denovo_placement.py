"""The de novo arm's placements for a feature table's tree: where each MAG and LCG of
one assembly processing's cohort sits on a reference's tree.

The placement read is the one that the current settings mint for the assembly
processing at the asked cap fraction (`runner.placement_processing_params`: the
reference's active krepp build, the linked krepp version, the current JEST version and
settings), when it is active, reading every candidate of its current runs from the
data plane's `placement_genome_candidate_current`. The same statement names the cohort's
prep_samples whose run is not current (placed over a membership that the lake no longer
holds) and those with no run of the placement. The answer carries those prep_samples,
and how many other placements of the assembly processing exist, as metadata
(`qiita_common.analytic`'s `PLACEMENT_METADATA_*`); the client decides what a gap does
to the build.

The answer names a placement by its `params_hash`, never its `processing_idx`.
"""

import asyncio
import functools
import json

import asyncpg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.flight as flight
from qiita_common.analytic import (
    DENOVO_PLACEMENT_COLUMNS,
    PLACEMENT_METADATA_OTHER_SETTINGS,
    PLACEMENT_METADATA_PARAMS_HASH,
    PLACEMENT_METADATA_STALE_PREP_SAMPLES,
    PLACEMENT_METADATA_UNPLACED_PREP_SAMPLES,
    denovo_placement_arrow_schema,
)
from qiita_common.flight_stream import read_all_counted
from qiita_common.hashing import canonical_params_hash
from qiita_common.models import ProcessingStatus
from qiita_common.placement_constants import (
    PLACEMENT_GENOME_CANDIDATE_COLUMNS,
    PLACEMENT_GENOME_CANDIDATE_TABLE,
    PLACEMENT_PROCESSING_WORKFLOW,
    PLACEMENT_RUN_STATUS_CURRENT,
    PLACEMENT_RUN_STATUS_STALE,
    PLACEMENT_RUN_STATUS_UNPLACED,
)

from .auth.tickets import run_signed_flight_call, sign_ticket
from .miint import linked_krepp_version
from .repositories.processing import processing_idxs_containing
from .repositories.reference_index import active_krepp_build
from .runner import placement_processing_params

# The answer's schema: `qiita_common.analytic.DENOVO_PLACEMENT_SCHEMA`.
PLACEMENT_ANSWER_SCHEMA = denovo_placement_arrow_schema()

# The Arrow type of each column of `PLACEMENT_GENOME_CANDIDATE_COLUMNS`: the answer's
# type for the columns the answer carries, and the run key and status besides.
# `pa.table(..., schema=...)` casts a column it can parse (a string "7" to int64), so
# `_split` compares these before the answer is built.
CANDIDATE_TYPES = {
    name: PLACEMENT_ANSWER_SCHEMA.field(name).type
    if name in PLACEMENT_ANSWER_SCHEMA.names
    else {"processing_idx": pa.int64(), "run_status": pa.string()}[name]
    for name in PLACEMENT_GENOME_CANDIDATE_COLUMNS
}


class PlacementFetchError(Exception):
    """The data-plane read of the placements failed; the cause is chained."""


def do_get_placement(data_plane_url: str, ticket_bytes: bytes) -> pa.Table:
    """Synchronous Flight DoGet of the candidate placements; runs in a thread executor.
    A module function so tests patch this attribute. `read_all()`: a cohort's rows are
    at most the lake's, 299,821 rows over 1,059 runs when measured on the deploy
    2026-12-06."""
    with flight.FlightClient(data_plane_url) as client:
        return read_all_counted(client, ticket_bytes, name=PLACEMENT_GENOME_CANDIDATE_TABLE)


async def _current_placement(
    pool: asyncpg.Pool,
    *,
    assembly_processing_idx: int,
    reference_index_idx: int,
    cap_fraction: float,
) -> tuple[int, bytes] | None:
    """The active placement that the current settings mint for the assembly processing
    on the build at `cap_fraction`, as `(processing_idx, params_hash)`, found by the
    params hash that the runner's mint looks up; None when there is none."""
    params_hash = canonical_params_hash(
        placement_processing_params(
            assembly_processing_idx=assembly_processing_idx,
            reference_index_idx=reference_index_idx,
            placer_version=await asyncio.to_thread(linked_krepp_version),
            cap_fraction=cap_fraction,
        )
    )
    processing_idx = await pool.fetchval(
        "SELECT processing_idx FROM qiita.processing WHERE params_hash = $1 AND status = $2",
        params_hash,
        ProcessingStatus.ACTIVE.value,
    )
    return None if processing_idx is None else (processing_idx, params_hash)


def _split(candidates: pa.Table) -> tuple[pa.Table, list[int], list[int]]:
    """The candidates of the current runs, and the prep_samples of the `stale` and
    `unplaced` rows (`PLACEMENT_RUN_STATUS_*`). Raises ValueError when the columns are
    not `PLACEMENT_GENOME_CANDIDATE_COLUMNS` of `CANDIDATE_TYPES`, or a row's
    `run_status` is none of the three."""
    if tuple(candidates.column_names) != PLACEMENT_GENOME_CANDIDATE_COLUMNS:
        raise ValueError(
            f"{PLACEMENT_GENOME_CANDIDATE_TABLE} answered columns {candidates.column_names},"
            f" expected {list(PLACEMENT_GENOME_CANDIDATE_COLUMNS)}"
        )
    mistyped = {
        field.name: str(field.type)
        for field in candidates.schema
        if field.type != CANDIDATE_TYPES[field.name]
    }
    if mistyped:
        raise ValueError(
            f"{PLACEMENT_GENOME_CANDIDATE_TABLE} answered column types {mistyped},"
            f" expected { ({n: str(CANDIDATE_TYPES[n]) for n in mistyped}) }"
        )
    status = candidates.column("run_status")
    known = (
        PLACEMENT_RUN_STATUS_CURRENT,
        PLACEMENT_RUN_STATUS_STALE,
        PLACEMENT_RUN_STATUS_UNPLACED,
    )
    unknown = sorted(set(status.to_pylist()) - set(known), key=str)
    if unknown:
        raise ValueError(
            f"{PLACEMENT_GENOME_CANDIDATE_TABLE} answered run_status {unknown},"
            f" expected one of {list(known)}"
        )

    def samples(value: str) -> list[int]:
        rows = candidates.filter(pc.equal(status, value))
        return sorted(set(rows.column("prep_sample_idx").to_pylist()))

    current = candidates.filter(pc.equal(status, PLACEMENT_RUN_STATUS_CURRENT))
    return (
        current,
        samples(PLACEMENT_RUN_STATUS_STALE),
        samples(PLACEMENT_RUN_STATUS_UNPLACED),
    )


def _answer(
    placed: pa.Table | None,
    params_hash: str,
    *,
    stale: list[int],
    unplaced: list[int],
    other_settings: int,
) -> pa.Table:
    """The candidates in `PLACEMENT_ANSWER_SCHEMA`, named by `params_hash`, with the
    answer's metadata."""
    schema = PLACEMENT_ANSWER_SCHEMA.with_metadata(
        {
            PLACEMENT_METADATA_PARAMS_HASH: params_hash.encode(),
            PLACEMENT_METADATA_STALE_PREP_SAMPLES: json.dumps(stale).encode(),
            PLACEMENT_METADATA_UNPLACED_PREP_SAMPLES: json.dumps(unplaced).encode(),
            PLACEMENT_METADATA_OTHER_SETTINGS: str(other_settings).encode(),
        }
    )
    if placed is None:
        return schema.empty_table()
    columns = {name: placed.column(name) for name in placed.column_names}
    columns["placement_params_hash"] = pa.array([params_hash] * placed.num_rows, pa.string())
    return pa.table([columns[name] for name in DENOVO_PLACEMENT_COLUMNS], schema=schema)


async def fetch_denovo_placement(
    pool: asyncpg.Pool,
    *,
    assembly_processing_idx: int,
    prep_sample_idx: list[int],
    reference_idx: int,
    cap_fraction: float,
    data_plane_url: str,
    signing_key: bytes,
) -> pa.Table:
    """The candidate placements of `assembly_processing_idx`'s subjects over the cohort
    on `reference_idx`'s active krepp build at `cap_fraction`, in
    `PLACEMENT_ANSWER_SCHEMA` with its metadata. No rows, and an empty params_hash, when
    the reference has no active build or the assembly processing no placement with the
    current settings on it. Raises `PlacementFetchError` when the data-plane read fails
    or answers other columns, column types or run statuses."""
    every = set(
        await processing_idxs_containing(
            pool,
            {
                "workflow": PLACEMENT_PROCESSING_WORKFLOW,
                "assembly_processing_idx": assembly_processing_idx,
            },
        )
    )
    build = await active_krepp_build(pool, reference_idx)
    current = (
        None
        if build is None
        else await _current_placement(
            pool,
            assembly_processing_idx=assembly_processing_idx,
            reference_index_idx=build["reference_index_idx"],
            cap_fraction=cap_fraction,
        )
    )
    if current is None:
        return _answer(None, "", stale=[], unplaced=[], other_settings=len(every))
    processing_idx, params_hash = current
    try:
        candidates = await run_signed_flight_call(
            lambda: sign_ticket(
                table=PLACEMENT_GENOME_CANDIDATE_TABLE,
                filter={
                    "processing_idx": [processing_idx],
                    "prep_sample_idx": sorted(set(prep_sample_idx)),
                },
                secret=signing_key,
            ),
            lambda ticket: do_get_placement(data_plane_url, ticket),
        )
        placed, stale, unplaced = await asyncio.to_thread(_split, candidates)
        return await asyncio.to_thread(
            functools.partial(
                _answer,
                placed,
                params_hash.hex(),
                stale=stale,
                unplaced=unplaced,
                other_settings=len(every - {processing_idx}),
            )
        )
    except Exception as exc:
        raise PlacementFetchError(
            f"could not read the placements of assembly processing {assembly_processing_idx}"
            f" from the data plane: {type(exc).__name__}: {exc}"
        ) from exc
