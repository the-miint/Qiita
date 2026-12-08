"""`qiita-admin backfill lake-genome`: fill the lake copy's `genome_idx` in
`assembly_membership` and `bin_quality` from Postgres. The work is
`backfill/lake_genome.py`; this is the operator's view of it.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import sys

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight

from ...backfill.lake_genome import LakeGenomePlan, apply_backfill, plan_backfill
from ...config import Settings
from ._helpers import EXIT_PRECONDITION_FAILED, open_admin_pool


def add_lake_genome_parser(backfill_sub: argparse._SubParsersAction) -> None:
    p = backfill_sub.add_parser(
        "lake-genome",
        help="Fill the lake's assembly_membership and bin_quality genome_idx from Postgres",
        description=(
            "`backfill assembly-genome` stamps genome_idx onto Postgres only, so the"
            " lake copy of those runs keeps NULL genome_idx rows in assembly_membership"
            " and bin_quality, which the de novo genome map and genome quality refuse."
            " This lists the runs with NULL rows in the lake and fills them from"
            " Postgres: only NULLs, no row added or removed. A run Postgres cannot fill"
            " whole is listed with its reason and left out; with any left out,"
            " --execute fills the rest and exits 1. Run `backfill assembly-genome`"
            " first."
            " Idempotent; dry-run by default. Needs"
            " the control plane's environment (control-plane.env): DATABASE_URL,"
            " FLIGHT_TICKET_SIGNING_KEY, DATA_PLANE_URL and PATH_SCRATCH."
        ),
    )
    p.add_argument(
        "--execute",
        action="store_true",
        help="Fill the lake rows (default: dry-run, report only, no writes).",
    )
    p.set_defaults(handler=_handle)


@dataclasses.dataclass(frozen=True, slots=True)
class _Outcome:
    plan: LakeGenomePlan
    filled: dict | None = None
    # The plan read again after the fill.
    after: LakeGenomePlan | None = None


async def _run(settings: Settings, *, execute: bool) -> _Outcome:
    pool = await open_admin_pool(settings.database_url)
    try:
        keys = {
            "signing_key": settings.flight_signing_key,
            "data_plane_url": settings.data_plane_url,
        }
        plan = await plan_backfill(pool, **keys)
        if not execute or not plan.covered:
            return _Outcome(plan)
        filled = await apply_backfill(
            pool, plan, staging_root=settings.path_scratch_staging, **keys
        )
        return _Outcome(plan, filled, await plan_backfill(pool, **keys))
    finally:
        await pool.close()


def _print_plan(plan: LakeGenomePlan) -> None:
    print(f"runs with NULL genome_idx in the lake : {len(plan.runs)}")
    print(f"  assembly_membership rows            : {plan.membership_rows}")
    print(f"  bin_quality rows                    : {plan.bin_quality_rows}")
    print(f"runs Postgres cannot fill whole       : {len(plan.uncovered)}")
    for u in plan.uncovered:
        print(f"  ({u.prep_sample_idx}, {u.processing_idx}): {u.reason}")


def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    try:
        settings = Settings.from_env()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED
    if settings.path_scratch_staging is None:
        print("error: PATH_SCRATCH must be set", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED

    try:
        outcome = asyncio.run(_run(settings, execute=args.execute))
    except (
        RuntimeError,
        OSError,
        flight.FlightError,
        # A refusal of the fill is not a `FlightError` (`qiita_common.data_plane_errors`).
        pa.ArrowException,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    plan = outcome.plan
    _print_plan(plan)
    if not plan.runs:
        print(
            "\nnothing to do: every lake assembly_membership and bin_quality row"
            " carries a genome_idx."
        )
        return 0
    if not args.execute:
        print(
            f"\nDRY RUN — nothing written. Pass --execute to fill the {len(plan.covered)}"
            " run(s) Postgres can fill whole."
        )
        return 0
    if outcome.filled is not None:
        f = outcome.filled
        print(
            f"\nfilled {f['membership_rows']} assembly_membership and {f['bin_quality_rows']}"
            f" bin_quality row(s) in {len(f['filled'])} run(s)"
        )
    after = outcome.after or plan
    print(f"runs with NULL genome_idx left in the lake : {len(after.runs)}")
    for u in after.uncovered:
        print(f"  ({u.prep_sample_idx}, {u.processing_idx}): {u.reason}")
    if after.runs:
        print(
            "\nerror: the runs listed above keep their NULL rows. Only a run whose"
            " only reason is `unstamped` is filled by running this again, after"
            " `backfill assembly-genome` stamps it; an `unstamped, ENA-flagged` run is"
            " one that backfill skips, an"
            " `absent from Postgres` run is one Postgres does not hold, and a `scores"
            " without a subject` run needs its lake rows changed.",
            file=sys.stderr,
        )
        return 1
    return 0
