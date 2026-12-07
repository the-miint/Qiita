"""Fill the lake copy's `assembly_membership.genome_idx` from Postgres.

`backfill/assembly_genome.py` stamps `genome_idx` onto the Postgres rows of runs that
predate the inline mint, and writes nothing to the lake, so those runs' lake rows keep a
NULL `genome_idx`. The de novo arm's Flight reads (the genome map and the genome
quality) come from the lake and refuse a NULL. This fills them: the data plane names the
runs with NULL rows (`lake_genome_unfilled`), and for those runs the control plane
stages the Postgres subjects and asks the data plane to fill only the NULLs
(`fill_lake_genome_idx`, which adds and removes no row and refuses a run it cannot fill
whole).

Contract per this package: dry-run by default, and idempotent: a filled row is no
longer NULL, so a rerun plans nothing. Run `backfill assembly-genome` first; a run whose
Postgres rows are not stamped yet has no subject to stage and is refused.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from pathlib import Path

import asyncpg

from ..actions.library import fill_lake_genome_idx_data, lake_genome_unfilled_runs

# Under the shared scratch staging root, which the data plane reads.
LAKE_GENOME_STAGING_SUBDIR = "lake_genome"


@dataclass(frozen=True, slots=True)
class LakeGenomePlan:
    """The runs whose lake rows carry a NULL `genome_idx`, each
    `{prep_sample_idx, processing_idx, rows}`."""

    runs: list[dict[str, int]] = field(default_factory=list)

    @property
    def rows(self) -> int:
        return sum(r["rows"] for r in self.runs)


async def plan_backfill(*, signing_key: bytes, data_plane_url: str) -> LakeGenomePlan:
    """Read-only: the runs with NULL `genome_idx` rows in the lake."""
    return LakeGenomePlan(
        runs=await lake_genome_unfilled_runs(signing_key=signing_key, data_plane_url=data_plane_url)
    )


async def apply_backfill(
    pool: asyncpg.Pool,
    plan: LakeGenomePlan,
    *,
    staging_root: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> dict:
    """Stage the planned runs' Postgres subjects and fill the lake's NULLs from them, in
    one data-plane call. Returns its answer, `{filled, rows}`. The staged file is
    removed afterwards, whatever the outcome."""
    directory = staging_root / LAKE_GENOME_STAGING_SUBDIR
    directory.mkdir(parents=True, exist_ok=True)
    dest = directory / f"subjects-{uuid.uuid4().hex}.parquet"
    try:
        return await fill_lake_genome_idx_data(
            pool,
            runs=[(r["prep_sample_idx"], r["processing_idx"]) for r in plan.runs],
            dest=dest,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
    finally:
        dest.unlink(missing_ok=True)
