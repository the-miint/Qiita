"""The de novo arm's placements for a feature table's tree: where each MAG and LCG of
one assembly processing's cohort sits on a reference's tree.

The placements read are every active placement of the assembly processing on the
reference's active krepp build, at any cap fraction, reading only each placement's
current runs; which rows of a subject a run gives is the data plane's
`placement_genome_selected_current`. A run of the cohort placed over a membership the
lake no longer holds refuses the read (`StalePlacementRuns`): its subjects would
otherwise drop out of the tree with nothing to say why.

The answer names a placement by its `params_hash`, never its `processing_idx`.
"""

import asyncio
import json

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight
from qiita_common.analytic import DENOVO_PLACEMENT_COLUMNS, denovo_placement_arrow_schema
from qiita_common.flight_stream import read_all_counted
from qiita_common.models import PlacementRunKey, ProcessingStatus
from qiita_common.placement_constants import (
    PLACEMENT_GENOME_SELECTED_TABLE,
    PLACEMENT_PROCESSING_WORKFLOW,
)

from .actions.library import placement_runs_answer
from .auth.tickets import run_signed_flight_call, sign_ticket
from .problem_list import MAX_REPORTED_IDS
from .repositories.processing import processing_idxs_containing
from .repositories.reference_index import active_krepp_build

# The answer's schema: `qiita_common.analytic.DENOVO_PLACEMENT_SCHEMA`.
PLACEMENT_ANSWER_SCHEMA = denovo_placement_arrow_schema()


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
) -> dict[int, tuple[str, float]]:
    """The active placements of the assembly processing on the build, at any cap
    fraction and placer version: `{processing_idx: (params_hash hex, cap_fraction)}`."""
    idxs = await processing_idxs_containing(
        pool,
        {
            "workflow": PLACEMENT_PROCESSING_WORKFLOW,
            "reference_index_idx": reference_index_idx,
            "assembly_processing_idx": assembly_processing_idx,
        },
    )
    rows = await pool.fetch(
        "SELECT processing_idx, params_hash, (params ->> 'cap_fraction')::float8 AS cap_fraction"
        " FROM qiita.processing WHERE processing_idx = ANY($1::bigint[]) AND status = $2",
        idxs,
        ProcessingStatus.ACTIVE.value,
    )
    return {r["processing_idx"]: (bytes(r["params_hash"]).hex(), r["cap_fraction"]) for r in rows}


def _stale_in_cohort(answer: bytes, cohort: set[int]) -> list[PlacementRunKey]:
    """The runs of `cohort`'s prep_samples among the `current_placement_runs` answer's
    stale ones. Run it off the event loop: the answer lists every run of the
    placements."""
    stale = json.loads(answer)["stale_runs"]
    return [
        run for run in map(PlacementRunKey.model_validate, stale) if run.prep_sample_idx in cohort
    ]


def _answer(selected: pa.Table, params_hash: dict[int, tuple[str, float]]) -> pa.Table:
    """The selected rows in `PLACEMENT_ANSWER_SCHEMA`, each placement named by its
    params_hash."""
    hashes = pa.array(
        [params_hash[idx][0] for idx in selected.column("processing_idx").to_pylist()],
        pa.string(),
    )
    columns = {name: selected.column(name) for name in selected.column_names}
    columns["placement_params_hash"] = hashes
    return pa.table(
        [columns[name] for name in DENOVO_PLACEMENT_COLUMNS], schema=PLACEMENT_ANSWER_SCHEMA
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
    fails.

    The stale check runs after the rows are read, so a run that is stale when they are
    read is refused rather than counted as unplaced. The two are separate reads of the
    lake: a run placed again, with the same params, between them is neither refused nor
    read."""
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
    cohort = sorted(set(prep_sample_idx))
    try:
        selected = await run_signed_flight_call(
            lambda: sign_ticket(
                table=PLACEMENT_GENOME_SELECTED_TABLE,
                filter={"processing_idx": placements, "prep_sample_idx": cohort},
                secret=signing_key,
            ),
            lambda ticket: do_get_placement(data_plane_url, ticket),
        )
        answer = await placement_runs_answer(
            processing_idxs=placements, signing_key=signing_key, data_plane_url=data_plane_url
        )
    except Exception as exc:
        raise PlacementFetchError(
            f"could not read the placements of assembly processing {assembly_processing_idx}"
            f" from the data plane: {type(exc).__name__}: {exc}"
        ) from exc
    stale = await asyncio.to_thread(_stale_in_cohort, answer, set(cohort))
    if stale:
        samples = sorted({run.prep_sample_idx for run in stale})
        shown = ", ".join(str(i) for i in samples[:MAX_REPORTED_IDS])
        more = (
            f" and {len(samples) - MAX_REPORTED_IDS} more"
            if len(samples) > MAX_REPORTED_IDS
            else ""
        )
        commands = "; ".join(
            f"`qiita-admin backfill assembly-placement --reference-idx {reference_idx}"
            f" --cap-fraction {cap}`"
            for cap in sorted({params_hash[run.processing_idx][1] for run in stale})
        )
        raise StalePlacementRuns(
            f"{len(samples)} prep_sample(s) of the cohort ({shown}{more}) were placed on"
            f" reference {reference_idx}'s active krepp build before assembly processing"
            f" {assembly_processing_idx} last changed which contigs make up their genomes,"
            " so those placements no longer describe them. An operator places them again"
            f" on the host ({commands}); then build the table again."
        )
    return await asyncio.to_thread(_answer, selected, params_hash)
