"""`qiita-admin backfill lake-genome`: fill the lake copy's
`assembly_membership.genome_idx` from Postgres. The work is `backfill/lake_genome.py`;
this is the operator's view of it.
"""

from __future__ import annotations

import argparse
import asyncio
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
        help="Fill the lake's assembly_membership.genome_idx from Postgres",
        description=(
            "`backfill assembly-genome` stamps genome_idx onto Postgres only, so the"
            " lake copy of those runs keeps NULL genome_idx rows, which the de novo"
            " genome map and genome quality refuse. This lists the runs with NULL rows"
            " in the lake and fills them from Postgres: only NULLs, no row added or"
            " removed, and a run that cannot be filled whole is refused. Run"
            " `backfill assembly-genome` first. Idempotent; dry-run by default. Needs"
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


async def _run(settings: Settings, *, execute: bool) -> tuple[LakeGenomePlan, dict | None]:
    plan = await plan_backfill(
        signing_key=settings.flight_signing_key, data_plane_url=settings.data_plane_url
    )
    if not execute or not plan.runs:
        return plan, None
    pool = await open_admin_pool(settings.database_url)
    try:
        return plan, await apply_backfill(
            pool,
            plan,
            staging_root=settings.path_scratch_staging,
            signing_key=settings.flight_signing_key,
            data_plane_url=settings.data_plane_url,
        )
    finally:
        await pool.close()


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
        plan, filled = asyncio.run(_run(settings, execute=args.execute))
    except (
        RuntimeError,
        OSError,
        flight.FlightError,
        # The data plane's refusals of a fill (invalid argument, failed precondition)
        # arrive as `ArrowInvalid`, which is not a `FlightError` (pyarrow 23.0.1).
        pa.ArrowException,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    print(f"runs with NULL genome_idx in the lake : {len(plan.runs)}")
    print(f"rows they hold                        : {plan.rows}")
    if not plan.runs:
        print("\nnothing to do: every lake assembly_membership row carries a genome_idx.")
        return 0
    if filled is None:
        print(f"\nDRY RUN — nothing written. Pass --execute to fill {plan.rows} row(s).")
        return 0
    print(f"\nfilled {filled['rows']} row(s) in {len(filled['filled'])} run(s)")
    return 0
