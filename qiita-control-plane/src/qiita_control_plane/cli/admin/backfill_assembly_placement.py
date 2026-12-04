"""`qiita-admin backfill assembly-placement`: plan the placement backfill and, with
`--execute`, submit its tickets. The planner and the submit loop are
`backfill/assembly_placement.py`; this is the operator's view of them."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections import Counter

import httpx
from qiita_common.api_paths import (
    PATH_REFERENCE_PLACEMENT_RUN_CURRENT,
    PATH_REFERENCE_PREFIX,
    PATH_WORK_TICKET_PREFIX,
    PATH_WORK_TICKET_ROOT,
)
from qiita_common.models import CurrentPlacementRuns
from qiita_common.placement_constants import require_cap_fraction

from ...backfill.assembly_placement import (
    BackfillPlan,
    RunStatus,
    plan_backfill,
    submit_runs,
)
from .. import _common
from ._helpers import EXIT_PRECONDITION_FAILED, open_admin_pool

# The reference the backfill places on unless --reference-idx names another: the one
# that holds the krepp build Qiita places on.
DEFAULT_PLACEMENT_REFERENCE_IDX = 18
# The cap fraction the backfill places at unless --cap-fraction names another: the
# placing workflows' declared default (their YAMLs' `cap_fraction`); a test pins the two
# equal.
DEFAULT_CAP_FRACTION = 0.33


def add_assembly_placement_parser(backfill_sub: argparse._SubParsersAction) -> None:
    p = backfill_sub.add_parser(
        "assembly-placement",
        help="Submit placement tickets for assembly runs whose placement is not current",
        description=(
            "For every completed long-read-assembly run, of any version, whose placement"
            " on the reference's active krepp build, by the krepp the control plane"
            " links, at the cap fraction, is not current (never placed, placed on another"
            " build, by another krepp or at another cap fraction, or placed before a"
            " re-assembly), submit one assembly-placement"
            " ticket. A run whose placement processing under those settings is deprecated"
            " is reported and not submitted."
            " One ticket per prep_sample per pass: re-run the command until"
            " nothing is writable. Dry-run by default. Needs DATABASE_URL and a PAT."
        ),
    )
    p.add_argument(
        "--reference-idx",
        type=int,
        default=DEFAULT_PLACEMENT_REFERENCE_IDX,
        help=f"Reference to place on (default: {DEFAULT_PLACEMENT_REFERENCE_IDX}).",
    )
    p.add_argument(
        "--cap-fraction",
        type=float,
        default=DEFAULT_CAP_FRACTION,
        help=f"Cap fraction to place at, in (0, 1] (default: {DEFAULT_CAP_FRACTION}).",
    )
    p.add_argument(
        "--execute",
        action="store_true",
        help="Submit the tickets (default: dry-run, report only, nothing submitted).",
    )
    p.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Cap the submissions this pass, refused ones included.",
    )
    p.add_argument(
        "--rate",
        type=float,
        default=0.0,
        dest="rate_seconds",
        help="Seconds to sleep between submissions so SLURM isn't flooded (default: 0).",
    )
    p.set_defaults(handler=_handle)


async def _plan(database_url: str, current: CurrentPlacementRuns) -> BackfillPlan:
    pool = await open_admin_pool(database_url)
    try:
        return await plan_backfill(pool, current)
    finally:
        await pool.close()


def _print_plan(plan: BackfillPlan) -> None:
    c = plan.current
    print(
        f"reference {c.reference_idx}, krepp build {c.reference_index_idx},"
        f" placer {c.placer} {c.placer_version}, cap fraction {c.cap_fraction},"
        f" placement processings {c.processing_idxs}"
    )
    print(f"completed assembly runs: {len(plan.runs)}")
    width = max(len(status.value) for status in RunStatus)
    for status in RunStatus:
        print(f"  {status.value:{width}} : {len(plan.by_status(status))}")
    for status in (RunStatus.DEPRECATED_SETTINGS, RunStatus.RESIDUE):
        for reason, n in sorted(Counter(r.reason for r in plan.by_status(status)).items()):
            print(f"    {status.value}, {reason}: {n}")


def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        print("error: DATABASE_URL not set", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED
    if args.limit is not None and args.limit <= 0:
        print("error: --limit must be positive", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED
    try:
        require_cap_fraction(args.cap_fraction)
    except ValueError as exc:
        print(f"error: --cap-fraction: {exc}", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED
    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    path = PATH_REFERENCE_PREFIX + PATH_REFERENCE_PLACEMENT_RUN_CURRENT.format(
        reference_idx=args.reference_idx
    )
    try:
        current = CurrentPlacementRuns.model_validate(
            _common.call(
                "GET", args.base_url, token, path, params={"cap_fraction": args.cap_fraction}
            )
        )
        plan = asyncio.run(_plan(database_url, current))
    except (RuntimeError, ValueError, httpx.HTTPError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    _print_plan(plan)

    writable = plan.by_status(RunStatus.WRITABLE)
    if not args.execute:
        print(
            f"\nDRY RUN — nothing submitted. Pass --execute to submit up to {len(writable)}"
            " placement ticket(s), one per prep_sample per pass."
        )
        return 0

    report = submit_runs(
        plan,
        submit=lambda body: _common.call(
            "POST",
            args.base_url,
            token,
            f"{PATH_WORK_TICKET_PREFIX}{PATH_WORK_TICKET_ROOT}",
            json=body,
        ),
        limit=args.limit,
        rate_seconds=args.rate_seconds,
    )
    print(f"\nsubmitted: {len(report.submitted)}")
    for run, ticket in report.submitted:
        print(f"  prep_sample {run.prep_sample_idx} run {run.processing_idx} -> ticket {ticket}")
    print(f"deferred to the next pass: {len(report.deferred)}")
    print(f"not attempted (over --limit): {len(report.not_attempted)}")
    print(f"refused: {len(report.failed)}")
    for run, error in report.failed:
        print(f"  prep_sample {run.prep_sample_idx} run {run.processing_idx}: {error}")
    return 1 if report.failed else 0
