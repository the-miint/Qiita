"""The de novo arm's placements for a feature table's tree: where each MAG and LCG of
one assembly processing's cohort sits on a reference's tree.

The placements read are the active placements of the assembly processing that were
minted with the current settings (`runner.placement_settings_params_at_any_cap_fraction`:
the reference's active krepp build, the linked krepp version, the current JEST version
and settings), at any cap fraction, reading only each placement's current runs; which
rows of a subject a run gives is the data plane's `placement_genome_selected_current`.
A run of the cohort placed over a membership that the lake no longer holds refuses the
read (`StalePlacementRuns`): its subjects would otherwise drop out of the tree with
nothing to say why. The rows and the runs that are not current come from one
data-plane statement.

The answer names a placement by its `params_hash`, never its `processing_idx`.
"""

import asyncio

import asyncpg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.flight as flight
from qiita_common.analytic import DENOVO_PLACEMENT_COLUMNS, denovo_placement_arrow_schema
from qiita_common.flight_stream import read_all_counted
from qiita_common.models import ProcessingStatus
from qiita_common.placement_constants import (
    CAP_FRACTION_BINDING,
    PLACEMENT_GENOME_SELECTED_COLUMNS,
    PLACEMENT_GENOME_SELECTED_TABLE,
)

from .auth.tickets import run_signed_flight_call, sign_ticket
from .miint import linked_krepp_version
from .problem_list import MAX_REPORTED_IDS
from .repositories.processing import processing_idxs_containing
from .repositories.reference_index import active_krepp_build
from .runner import placement_settings_params_at_any_cap_fraction

# The answer's schema: `qiita_common.analytic.DENOVO_PLACEMENT_SCHEMA`.
PLACEMENT_ANSWER_SCHEMA = denovo_placement_arrow_schema()


class StalePlacementRuns(Exception):
    """Runs of the cohort placed over a membership that the lake no longer holds."""


class PlacementFetchError(Exception):
    """The data-plane read of the placements failed; the cause is chained."""


def do_get_placement(data_plane_url: str, ticket_bytes: bytes) -> pa.Table:
    """Synchronous Flight DoGet of the selected placements; runs in a thread executor.
    A module function so tests patch this attribute. `read_all()`: a cohort's rows are
    at most the lake's, 299,821 rows over 1,059 runs when measured on the deploy
    2026-12-06."""
    with flight.FlightClient(data_plane_url) as client:
        return read_all_counted(client, ticket_bytes, name=PLACEMENT_GENOME_SELECTED_TABLE)


async def _current_placements(
    pool: asyncpg.Pool, *, assembly_processing_idx: int, reference_index_idx: int
) -> dict[int, tuple[str, float]]:
    """The active placements of the assembly processing minted with the current
    settings on the build, at any cap fraction:
    `{processing_idx: (params_hash hex, cap_fraction)}`."""
    settings = placement_settings_params_at_any_cap_fraction(
        reference_index_idx=reference_index_idx,
        placer_version=await asyncio.to_thread(linked_krepp_version),
    )
    idxs = await processing_idxs_containing(
        pool, {**settings, "assembly_processing_idx": assembly_processing_idx}
    )
    rows = await pool.fetch(
        "SELECT processing_idx, params_hash, (params ->> $2)::float8 AS cap_fraction"
        " FROM qiita.processing WHERE processing_idx = ANY($1::bigint[]) AND status = $3",
        idxs,
        CAP_FRACTION_BINDING,
        ProcessingStatus.ACTIVE.value,
    )
    return {r["processing_idx"]: (bytes(r["params_hash"]).hex(), r["cap_fraction"]) for r in rows}


def _split(selected: pa.Table) -> tuple[pa.Table, list[tuple[int, int]]]:
    """The selection's placement rows, and the `(prep_sample_idx, processing_idx)` of
    each row marked `stale_run`. Raises ValueError when the columns are not
    `PLACEMENT_GENOME_SELECTED_COLUMNS`."""
    if tuple(selected.column_names) != PLACEMENT_GENOME_SELECTED_COLUMNS:
        raise ValueError(
            f"{PLACEMENT_GENOME_SELECTED_TABLE} answered columns {selected.column_names},"
            f" expected {list(PLACEMENT_GENOME_SELECTED_COLUMNS)}"
        )
    stale_mask = selected.column("stale_run")
    stale = selected.filter(stale_mask)
    runs = list(
        zip(
            stale.column("prep_sample_idx").to_pylist(),
            stale.column("processing_idx").to_pylist(),
            strict=True,
        )
    )
    return selected.filter(pc.invert(stale_mask)), runs


def _answer(placed: pa.Table, params_hash: dict[int, tuple[str, float]]) -> pa.Table:
    """The placement rows in `PLACEMENT_ANSWER_SCHEMA`, each placement named by its
    params_hash."""
    hashes = pa.array(
        [params_hash[idx][0] for idx in placed.column("processing_idx").to_pylist()],
        pa.string(),
    )
    columns = {name: placed.column(name) for name in placed.column_names}
    columns["placement_params_hash"] = hashes
    return pa.table(
        [columns[name] for name in DENOVO_PLACEMENT_COLUMNS], schema=PLACEMENT_ANSWER_SCHEMA
    )


def _stale_detail(
    stale: list[tuple[int, int]],
    params_hash: dict[int, tuple[str, float]],
    *,
    assembly_processing_idx: int,
    reference_idx: int,
) -> str:
    """The refusal for `stale` runs: which prep_samples, and the backfill that places
    them again, once per cap fraction (`backfill.assembly_placement` says which runs it
    skips)."""
    samples = sorted({prep_sample_idx for prep_sample_idx, _ in stale})
    shown = ", ".join(str(i) for i in samples[:MAX_REPORTED_IDS])
    more = f" and {len(samples) - MAX_REPORTED_IDS} more" if len(samples) > MAX_REPORTED_IDS else ""
    commands = "; ".join(
        f"`qiita-admin backfill assembly-placement --reference-idx {reference_idx}"
        f" --cap-fraction {cap}`"
        for cap in sorted({params_hash[processing_idx][1] for _, processing_idx in stale})
    )
    return (
        f"{len(samples)} prep_sample(s) of the cohort ({shown}{more}) were placed on"
        f" reference {reference_idx}'s tree before assembly processing"
        f" {assembly_processing_idx} last changed which contigs make up their genomes, so"
        f" those placements no longer describe them. An operator runs {commands} on the"
        " host, which places them again unless it reports them as residue, one assembly"
        " run per prep_sample per pass; then build the table again."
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
    when the reference has no active build or the assembly processing no placement
    with the current settings on it. Raises `StalePlacementRuns`, or
    `PlacementFetchError` when the data-plane read fails or answers other columns."""
    build = await active_krepp_build(pool, reference_idx)
    if build is None:
        return PLACEMENT_ANSWER_SCHEMA.empty_table()
    params_hash = await _current_placements(
        pool,
        assembly_processing_idx=assembly_processing_idx,
        reference_index_idx=build["reference_index_idx"],
    )
    if not params_hash:
        return PLACEMENT_ANSWER_SCHEMA.empty_table()
    try:
        selected = await run_signed_flight_call(
            lambda: sign_ticket(
                table=PLACEMENT_GENOME_SELECTED_TABLE,
                filter={
                    "processing_idx": sorted(params_hash),
                    "prep_sample_idx": sorted(set(prep_sample_idx)),
                },
                secret=signing_key,
            ),
            lambda ticket: do_get_placement(data_plane_url, ticket),
        )
        placed, stale = await asyncio.to_thread(_split, selected)
    except Exception as exc:
        raise PlacementFetchError(
            f"could not read the placements of assembly processing {assembly_processing_idx}"
            f" from the data plane: {type(exc).__name__}: {exc}"
        ) from exc
    if stale:
        raise StalePlacementRuns(
            _stale_detail(
                stale,
                params_hash,
                assembly_processing_idx=assembly_processing_idx,
                reference_idx=reference_idx,
            )
        )
    return await asyncio.to_thread(_answer, placed, params_hash)
