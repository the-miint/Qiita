"""The de novo arm's placements for a feature table's tree: where each MAG and LCG of
one assembly processing's cohort sits on a reference's tree.

The placements read are every placement of the assembly processing on the
reference's active krepp build, at any cap fraction, and of each the current runs;
which row of a subject each run gives is the data plane's
`placement_genome_selected_current`. A run of the cohort placed over a membership the
lake no longer holds refuses the read (`StalePlacementRuns`): its subjects would
otherwise drop out of the tree with nothing to say why.

The answer names a placement by its `params_hash`, never its `processing_idx`.
"""

import asyncio

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as pq
from qiita_common.flight_stream import read_all_counted
from qiita_common.placement_constants import (
    PLACEMENT_GENOME_SELECTED_COLUMNS,
    PLACEMENT_GENOME_SELECTED_TABLE,
    PLACEMENT_PROCESSING_WORKFLOW,
)

from .actions.library import placement_runs
from .auth.tickets import run_signed_flight_call, sign_ticket
from .problem_list import MAX_REPORTED_IDS
from .repositories.processing import processing_idxs_containing
from .repositories.reference_index import active_krepp_build

# The answer's columns, in order: the subject, the edge of the reference tree it sits
# on (`edge_id`, the tree's own name for `edge_num`), what miint's
# `tree_resolve_placement` reads of it, and the placement it came from.
PLACEMENT_ANSWER_SCHEMA = pa.schema(
    [
        ("prep_sample_idx", pa.int64()),
        ("genome_idx", pa.int64()),
        ("edge_id", pa.int64()),
        ("like_weight_ratio", pa.float64()),
        ("distal_length", pa.float64()),
        ("pendant_length", pa.float64()),
        ("placement_params_hash", pa.string()),
    ]
)


class StalePlacementRuns(Exception):
    """Runs of the cohort placed over a membership the lake no longer holds."""


class PlacementFetchError(Exception):
    """The data-plane read of the placements failed; the cause is chained."""


def do_get_placement(data_plane_url: str, ticket_bytes: bytes) -> pa.Table:
    """Synchronous Flight DoGet of the selected placements; runs in a thread executor.
    A module function so tests patch this attribute. `read_all()`: a cohort's rows are
    at most the lake's, 299,821 rows over 1,059 runs when measured on the deploy
    2026-12-06."""
    with flight.FlightClient(data_plane_url) as client:
        return read_all_counted(client, ticket_bytes, name=PLACEMENT_GENOME_SELECTED_TABLE)


async def _placements_on_build(
    pool: asyncpg.Pool, *, assembly_processing_idx: int, reference_index_idx: int
) -> dict[int, str]:
    """The active placements of the assembly processing on the build, at any cap
    fraction and placer version: `{processing_idx: params_hash hex}`."""
    idxs = await processing_idxs_containing(
        pool,
        {
            "workflow": PLACEMENT_PROCESSING_WORKFLOW,
            "reference_index_idx": reference_index_idx,
            "assembly_processing_idx": assembly_processing_idx,
        },
    )
    rows = await pool.fetch(
        "SELECT processing_idx, params_hash FROM qiita.processing"
        " WHERE processing_idx = ANY($1::bigint[])",
        idxs,
    )
    return {r["processing_idx"]: bytes(r["params_hash"]).hex() for r in rows}


def _answer(selected: pa.Table, params_hash: dict[int, str]) -> pa.Table:
    """The selected rows in `PLACEMENT_ANSWER_SCHEMA`."""
    if selected.column_names != list(PLACEMENT_GENOME_SELECTED_COLUMNS):
        raise RuntimeError(
            f"{PLACEMENT_GENOME_SELECTED_TABLE} streamed {selected.column_names}, not"
            f" {list(PLACEMENT_GENOME_SELECTED_COLUMNS)}"
        )
    hashes = pa.array(
        [params_hash[idx] for idx in selected.column("processing_idx").to_pylist()],
        pa.string(),
    )
    return pa.table(
        [
            selected.column("prep_sample_idx"),
            selected.column("genome_idx"),
            selected.column("edge_num"),
            selected.column("like_weight_ratio"),
            selected.column("distal_length"),
            selected.column("pendant_length"),
            hashes,
        ],
        schema=PLACEMENT_ANSWER_SCHEMA,
    )


async def fetch_denovo_placement(
    pool: asyncpg.Pool,
    *,
    assembly_processing_idx: int,
    prep_sample_idx: list[int],
    reference_idx: int,
    data_plane_url: str,
    signing_key: bytes,
) -> pa.Table:
    """The selected placements of `assembly_processing_idx`'s subjects over the cohort
    on `reference_idx`'s active krepp build, in `PLACEMENT_ANSWER_SCHEMA`. No rows
    when the reference has no active build or the assembly processing no placement on
    it. Raises `StalePlacementRuns`, or `PlacementFetchError` when a data-plane read
    fails."""
    build = await active_krepp_build(pool, reference_idx)
    if build is None:
        return PLACEMENT_ANSWER_SCHEMA.empty_table()
    params_hash = await _placements_on_build(
        pool,
        assembly_processing_idx=assembly_processing_idx,
        reference_index_idx=build["reference_index_idx"],
    )
    if not params_hash:
        return PLACEMENT_ANSWER_SCHEMA.empty_table()
    placements = sorted(params_hash)
    cohort = set(prep_sample_idx)
    try:
        runs = await placement_runs(
            processing_idxs=placements, signing_key=signing_key, data_plane_url=data_plane_url
        )
    except Exception as exc:
        raise PlacementFetchError(
            f"could not read the placement runs of assembly processing"
            f" {assembly_processing_idx} from the data plane: {type(exc).__name__}: {exc}"
        ) from exc
    stale = sorted({r.prep_sample_idx for r in runs.stale if r.prep_sample_idx in cohort})
    if stale:
        shown = ", ".join(str(i) for i in stale[:MAX_REPORTED_IDS])
        more = f" and {len(stale) - MAX_REPORTED_IDS} more" if len(stale) > MAX_REPORTED_IDS else ""
        raise StalePlacementRuns(
            f"{len(stale)} prep_sample(s) of the cohort ({shown}{more}) have a placement"
            f" of assembly processing {assembly_processing_idx} on reference"
            f" {reference_idx}'s active krepp build that was made over an earlier"
            " membership of the assembly run, so their genomes' placements no longer"
            " describe it. Place those runs again, then build the table."
        )
    try:
        selected = await run_signed_flight_call(
            lambda: sign_ticket(
                table=PLACEMENT_GENOME_SELECTED_TABLE,
                filter={"processing_idx": placements, "prep_sample_idx": sorted(cohort)},
                secret=signing_key,
            ),
            lambda ticket: do_get_placement(data_plane_url, ticket),
        )
    except Exception as exc:
        raise PlacementFetchError(
            f"could not read the placements of assembly processing {assembly_processing_idx}"
            f" from the data plane: {type(exc).__name__}: {exc}"
        ) from exc
    return await asyncio.to_thread(_answer, selected, params_hash)


def placement_parquet(table: pa.Table) -> bytes:
    """`table` as a Parquet body. Run it off the event loop."""
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    return sink.getvalue().to_pybytes()
