"""`qiita-admin backfill wol-genome-repair`: fold a Web of Life reference's `GCA_G<n>`
genomes into `G<n>` and record each genome's NCBI parent assembly. The work is
`backfill/wol_genome_repair.py`; this is the operator's view of it.

A one-off (the work module says when it is retired), kept in its own module so its
removal touches `cli/admin/__init__.py` only at the two lines that register the parser.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

import asyncpg
import pyarrow as pa
import pyarrow.flight as flight

from ...actions.library import (
    MirrorSyncNoAnswer,
    feature_genome_sync_dest,
    sync_feature_genome_data,
)
from ...backfill.wol_genome_repair import (
    RepairCounts,
    RepairPlan,
    RepairPostconditionFailed,
    RepairRefused,
    apply_repair,
    plan_repair,
)
from ...config import Settings
from ._helpers import EXIT_PRECONDITION_FAILED, open_admin_pool, requires_database_url


def add_wol_genome_repair_parser(backfill_sub: argparse._SubParsersAction) -> None:
    p = backfill_sub.add_parser(
        "wol-genome-repair",
        help="Fold a WoL reference's GCA_G<n> genomes into G<n> and record their parents",
        description=(
            "A Web of Life reference loaded with GCA_ in front of each WoL ID gave each of"
            " its sequences a second genome, GCA_G<n>; most were already linked to G<n>,"
            " so its feature tables split those genomes' reads between the two. For each"
            " GCA_G<n>: link its sequence to G<n> (creating G<n> if missing), remove the"
            " sequence's links to other WoL IDs, then delete GCA_G<n>, which retires its"
            " published labels. Then record, from the WoL release's metadata.txt, the"
            " GenBank or RefSeq assembly that each of the reference's genomes was derived"
            " from. One transaction; anything unexpected refuses the whole run, naming"
            " the rows. With --execute it then replaces the data plane's feature_genome"
            " mirror, which the reference genome map is served from. Dry-run by default."
            " A dry run needs DATABASE_URL; --execute needs the control plane's"
            " environment (control-plane.env): DATABASE_URL, FLIGHT_TICKET_SIGNING_KEY,"
            " DATA_PLANE_URL and PATH_SCRATCH."
        ),
    )
    p.add_argument(
        "--reference-idx",
        type=int,
        required=True,
        help="The WoL reference whose FASTA headers name each sequence's genome.",
    )
    p.add_argument(
        "--metadata",
        type=Path,
        required=True,
        help="The WoL release's metadata.txt (tab-separated; genome_id, assembly_accession).",
    )
    p.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help=(
            "With --execute: a new CSV listing every row deleted and label retired."
            " Never overwritten."
        ),
    )
    p.add_argument(
        "--execute",
        action="store_true",
        help="Write the repair (default: dry-run, report only, no writes).",
    )
    p.set_defaults(handler=_handle)


class _MirrorSyncFailed(Exception):
    """The repair committed, and the `feature_genome` mirror sync after it failed."""


async def _run(
    database_url: str, args: argparse.Namespace, settings: Settings | None
) -> tuple[RepairPlan, RepairCounts | None, int | None]:
    """The plan, the repair's counts (None on a dry run or with nothing to do), and
    the mirror rows the sync loaded after the repair. Raises `_MirrorSyncFailed`
    when the repair committed and the sync failed."""
    pool = await open_admin_pool(database_url)
    try:
        plan = await plan_repair(
            pool, reference_idx=args.reference_idx, metadata_path=args.metadata
        )
        _print_counts(f"reference {plan.reference_idx}", plan.counts, done=False)
        if not args.execute or plan.nothing_to_do:
            return plan, None, None
        done = await apply_repair(pool, plan, manifest_path=args.manifest)
        # The repair changed `qiita.feature_genome`, which the data plane serves the
        # reference genome map from; the client's pair-count check refuses the map
        # until the mirror is replaced (`cli/user/feature_table.py`).
        assert settings is not None and settings.path_scratch_staging is not None
        _print_counts(f"repaired reference {plan.reference_idx}", done, done=True)
        try:
            synced = await sync_feature_genome_data(
                pool=pool,
                dest=feature_genome_sync_dest(settings.path_scratch_staging),
                signing_key=settings.flight_signing_key,
                data_plane_url=settings.data_plane_url,
            )
        except (
            flight.FlightError,
            # A data-plane refusal arrives as `ArrowInvalid`, not a `FlightError`.
            pa.ArrowException,
            asyncpg.LockNotAvailableError,
            MirrorSyncNoAnswer,
            OSError,
        ) as exc:
            raise _MirrorSyncFailed(f"{type(exc).__name__}: {exc}") from exc
        return plan, done, synced
    finally:
        await pool.close()


# Each count's label before the run, and after it.
_COUNT_LABELS = (
    ("already_linked", "already linked to G<n>", "already linked to G<n>"),
    ("to_link", "to link to G<n>", "linked to G<n>"),
    ("to_create", "G<n> to create", "G<n> created"),
    ("stale_links", "stale WoL links to remove", "stale WoL links removed"),
    ("labels_to_retire", "labels to retire", "labels retired"),
    ("derivations_to_add", "derivations to add", "derivations added"),
    ("derivations_present", "derivations present", "derivations already present"),
)


def _print_counts(heading: str, c: RepairCounts, *, done: bool) -> None:
    folded = c.already_linked + c.to_link + c.to_create
    print(f"{heading}: {folded} GCA_G genome(s) {'folded' if done else 'to fold'}")
    labels = [(after if done else before, getattr(c, f)) for f, before, after in _COUNT_LABELS]
    width = max(len(label) for label, _n in labels)
    for label, n in labels:
        print(f"  {label:<{width}} : {n}")


@requires_database_url
def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str) -> int:
    if args.execute and args.manifest is None:
        print("error: --execute needs --manifest PATH", file=sys.stderr)
        return EXIT_PRECONDITION_FAILED
    if args.manifest is not None and not args.execute:
        print(
            "error: --manifest is only written with --execute; a dry run writes nothing",
            file=sys.stderr,
        )
        return EXIT_PRECONDITION_FAILED

    settings = None
    if args.execute:
        try:
            settings = Settings.from_env()
        except RuntimeError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return EXIT_PRECONDITION_FAILED
        if settings.path_scratch_staging is None:
            print("error: PATH_SCRATCH must be set", file=sys.stderr)
            return EXIT_PRECONDITION_FAILED

    try:
        plan, done, synced = asyncio.run(_run(database_url, args, settings))
    except _MirrorSyncFailed as exc:
        print(
            f"manifest: {args.manifest}\n"
            f"error: the repair is committed, but replacing the data plane's feature_genome"
            f" mirror failed ({exc}); the reference genome map is refused until it is"
            " replaced: run `qiita-admin reference feature-genome-sync --execute`.",
            file=sys.stderr,
        )
        return 1
    except RepairRefused as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    except RepairPostconditionFailed as exc:
        print(f"postcondition failed, rolled back; nothing was written: {exc}", file=sys.stderr)
        return 1
    except (RuntimeError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if done is None and args.execute:
        print("\nnothing to do; no manifest written.")
        return 0
    if done is None:
        print(
            "\nDRY RUN — nothing written. Compare the counts with what you expect, then"
            " re-run with --execute --manifest PATH."
        )
        return 0
    print(f"manifest: {args.manifest}")
    print(f"feature_genome mirror replaced: {synced} row(s)")
    return 0
