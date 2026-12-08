"""Fill the lake copy's `genome_idx` in `assembly_membership` and `bin_quality` from
Postgres.

`backfill/assembly_genome.py` stamps `genome_idx` onto the Postgres rows of runs that
predate the inline mint, and writes nothing to the lake, so those runs' lake rows keep a
NULL `genome_idx`. The de novo arm's Flight reads (the genome map and the genome
quality) come from the lake and refuse a NULL. This fills them: the data plane names the
runs with NULL rows (`lake_genome_unfilled`), the control plane reads which of those
runs Postgres can fill whole, and for those it stages the Postgres subjects and asks the
data plane to fill only the NULLs (`fill_lake_genome_idx`, which adds and removes no row
and refuses the whole call, writing nothing, when any planned run would be left with a
NULL row).

Contract per this package: dry-run by default, and idempotent: a filled row is no
longer NULL, so a rerun plans nothing. Run `backfill assembly-genome` first.

**A run Postgres cannot fill whole** is reported with its reason and left out of the
fill. Each reason, and what clears it:

* **Unstamped** — a Postgres `assembly_membership` row of the run has no `genome_idx`,
  and its sequenced_sample is not ENA-flagged. `backfill assembly-genome` stamps it;
  run this again after.
* **Unstamped, ENA-flagged** — the same, for a sequenced_sample ENA has flagged.
  `backfill assembly-genome` mints no genome for a flagged sample, so nothing here
  stamps these rows; the run stays listed.
* **Absent from Postgres** — Postgres holds no `assembly_membership` row of the run,
  while the lake holds rows of it. The lake and Postgres disagree about the run; no
  backfill here clears it.
* **Scores without a subject** — a lake `bin_quality` row with a NULL `genome_idx`
  matches no lake `assembly_membership` subject of the run, so no staged subject can
  fill it. It needs a change to the run's lake rows.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from pathlib import Path

import asyncpg

from ..actions.library import fill_lake_genome_idx_data, lake_genome_unfilled_runs
from ..repositories._sample_scope import SEQUENCED_SAMPLE_NOT_FLAGGED

# Under the shared scratch staging root, which the data plane reads.
LAKE_GENOME_STAGING_SUBDIR = "lake_genome"

# Per planned run, its Postgres membership rows: in all, and those without a
# `genome_idx`, split by whether the sequenced_sample is ENA-flagged. The data plane
# refuses a call that would leave a lake NULL row, so a run whose counts show that
# Postgres cannot fill it whole is left out and reported (the module docstring gives
# the reasons).
_POSTGRES_STAMPS_SQL = (
    "SELECT r.prep_sample_idx, r.processing_idx,"
    "       count(am.prep_sample_idx) AS total,"
    "       count(am.prep_sample_idx) FILTER ("
    "           WHERE am.genome_idx IS NULL"
    f"            AND {SEQUENCED_SAMPLE_NOT_FLAGGED.format(alias='am')}) AS unstamped,"
    "       count(am.prep_sample_idx) FILTER ("
    "           WHERE am.genome_idx IS NULL"
    f"            AND NOT ({SEQUENCED_SAMPLE_NOT_FLAGGED.format(alias='am')}))"
    "           AS unstamped_flagged"
    "  FROM unnest($1::bigint[], $2::bigint[]) AS r(prep_sample_idx, processing_idx)"
    "  LEFT JOIN qiita.assembly_membership am USING (prep_sample_idx, processing_idx)"
    " GROUP BY r.prep_sample_idx, r.processing_idx"
)


@dataclass(frozen=True, slots=True)
class UncoveredRun:
    """A run with NULL lake rows that Postgres cannot fill whole, and why."""

    prep_sample_idx: int
    processing_idx: int
    reason: str


@dataclass(frozen=True, slots=True)
class LakeGenomePlan:
    """The runs whose lake rows carry a NULL `genome_idx`, each `{prep_sample_idx,
    processing_idx, membership_rows, bin_quality_rows, bin_quality_without_subject}`,
    and those of them Postgres cannot fill whole."""

    runs: list[dict[str, int]] = field(default_factory=list)
    uncovered: list[UncoveredRun] = field(default_factory=list)

    @property
    def covered(self) -> list[dict[str, int]]:
        """The runs the fill is asked for: every run not in `uncovered`."""
        left_out = {(u.prep_sample_idx, u.processing_idx) for u in self.uncovered}
        return [r for r in self.runs if (r["prep_sample_idx"], r["processing_idx"]) not in left_out]

    @property
    def membership_rows(self) -> int:
        return sum(r["membership_rows"] for r in self.runs)

    @property
    def bin_quality_rows(self) -> int:
        return sum(r["bin_quality_rows"] for r in self.runs)


def _uncovered(runs: list[dict[str, int]], stamps: list[asyncpg.Record]) -> list[UncoveredRun]:
    reasons: dict[tuple[int, int], list[str]] = {}
    for s in stamps:
        key = (s["prep_sample_idx"], s["processing_idx"])
        if not s["total"]:
            reasons.setdefault(key, []).append(
                "absent from Postgres: it holds no assembly_membership row of this run"
            )
        if s["unstamped"]:
            reasons.setdefault(key, []).append(
                f"unstamped: {s['unstamped']} Postgres assembly_membership row(s) have no"
                " genome_idx; `backfill assembly-genome` stamps them"
            )
        if s["unstamped_flagged"]:
            reasons.setdefault(key, []).append(
                f"unstamped, ENA-flagged: {s['unstamped_flagged']} Postgres"
                " assembly_membership row(s) have no genome_idx and an ENA-flagged"
                " sequenced_sample, which `backfill assembly-genome` skips"
            )
    # A NULL `bin_quality` row the fill keys by a subject the run's lake membership
    # lacks has no staged subject to fill it (`lake_genome_unfilled`).
    for r in runs:
        if r["bin_quality_without_subject"]:
            reasons.setdefault((r["prep_sample_idx"], r["processing_idx"]), []).append(
                f"scores without a subject: {r['bin_quality_without_subject']} lake"
                " bin_quality row(s) with no genome_idx match no assembly_membership"
                " subject of the run"
            )
    return [UncoveredRun(ps, proc, "; ".join(why)) for (ps, proc), why in sorted(reasons.items())]


async def plan_backfill(
    pool: asyncpg.Pool, *, signing_key: bytes, data_plane_url: str
) -> LakeGenomePlan:
    """Read-only: the runs with NULL `genome_idx` rows in the lake, and those of them
    Postgres cannot fill whole (the module docstring gives the reasons)."""
    runs = await lake_genome_unfilled_runs(signing_key=signing_key, data_plane_url=data_plane_url)
    if not runs:
        return LakeGenomePlan()
    stamps = await pool.fetch(
        _POSTGRES_STAMPS_SQL,
        [r["prep_sample_idx"] for r in runs],
        [r["processing_idx"] for r in runs],
    )
    return LakeGenomePlan(runs=runs, uncovered=_uncovered(runs, stamps))


async def apply_backfill(
    pool: asyncpg.Pool,
    plan: LakeGenomePlan,
    *,
    staging_root: Path,
    signing_key: bytes,
    data_plane_url: str,
) -> dict:
    """Stage the Postgres subjects of the plan's covered runs and fill the lake's NULLs
    from them, in one data-plane call. Returns its answer, `{filled, membership_rows,
    bin_quality_rows}`. The staged file is removed afterwards, whatever the outcome.
    The caller checks that `plan.covered` is not empty."""
    directory = staging_root / LAKE_GENOME_STAGING_SUBDIR
    directory.mkdir(parents=True, exist_ok=True)
    dest = directory / f"subjects-{uuid.uuid4().hex}.parquet"
    try:
        return await fill_lake_genome_idx_data(
            pool,
            runs=[(r["prep_sample_idx"], r["processing_idx"]) for r in plan.covered],
            dest=dest,
            signing_key=signing_key,
            data_plane_url=data_plane_url,
        )
    finally:
        dest.unlink(missing_ok=True)
