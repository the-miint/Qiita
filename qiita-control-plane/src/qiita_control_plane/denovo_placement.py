"""The de novo arm's placements for a feature table's tree: the ticket for where each
MAG and LCG of one assembly processing's cohort sits on a reference's tree.

The placement read is the one that the current settings mint for the assembly
processing at the asked cap fraction (`runner.placement_processing_params`: the
reference's active krepp build, the linked krepp version, the current JEST version and
settings), when it is active. The ticket streams the data plane's
`placement_genome_candidate` surface over the cohort's runs of it: every candidate of a
current run, and a row naming each prep_sample whose run is stale or that has no run of
it. The client stages those and decides what a gap does to the build.
"""

import asyncio
import base64

import asyncpg
from qiita_common.hashing import canonical_params_hash
from qiita_common.krepp import KREPP_LIBRARY
from qiita_common.models import AssemblyPlacementTicketResponse, ProcessingStatus
from qiita_common.placement_constants import (
    PLACEMENT_GENOME_CANDIDATE_TABLE,
    PLACEMENT_PROCESSING_WORKFLOW,
)

from .auth.tickets import sign_ticket
from .miint import staged_library_version
from .repositories.processing import processing_idxs_containing
from .repositories.reference_index import active_krepp_build
from .runner import placement_processing_params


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
            placer_version=await asyncio.to_thread(staged_library_version, KREPP_LIBRARY),
            cap_fraction=cap_fraction,
        )
    )
    processing_idx = await pool.fetchval(
        "SELECT processing_idx FROM qiita.processing WHERE params_hash = $1 AND status = $2",
        params_hash,
        ProcessingStatus.ACTIVE.value,
    )
    return None if processing_idx is None else (processing_idx, params_hash)


async def placement_ticket(
    pool: asyncpg.Pool,
    *,
    assembly_processing_idx: int,
    prep_sample_idx: list[int],
    reference_idx: int,
    cap_fraction: float,
    signing_key: bytes,
) -> AssemblyPlacementTicketResponse:
    """The ticket for the candidate placements of `assembly_processing_idx`'s subjects
    over the cohort, on `reference_idx`'s active krepp build at `cap_fraction`, with the
    placement's params hash and the count of the assembly processing's other active
    placements. No ticket when the reference has no active build or the assembly
    processing no placement with the current settings on it."""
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
        return AssemblyPlacementTicketResponse(
            ticket=None, placement_params_hash=None, placements_under_other_settings=len(every)
        )
    processing_idx, params_hash = current
    ticket = sign_ticket(
        table=PLACEMENT_GENOME_CANDIDATE_TABLE,
        filter={
            "processing_idx": [processing_idx],
            "prep_sample_idx": sorted(set(prep_sample_idx)),
        },
        secret=signing_key,
    )
    return AssemblyPlacementTicketResponse(
        ticket=base64.b64encode(ticket).decode(),
        placement_params_hash=params_hash.hex(),
        placements_under_other_settings=len(every - {processing_idx}),
    )
