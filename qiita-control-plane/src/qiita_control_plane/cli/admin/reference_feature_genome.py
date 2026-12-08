"""`qiita-admin reference feature-genome-sync`: replace the data plane's `feature_genome`
mirror with `qiita.feature_genome`, the same sync a reference load ends with
(`actions.library.sync_feature_genome_data`), for a first deploy, a failed post-load
sync or a Postgres change outside a load.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

import asyncpg

from ...actions.library import (
    MIRROR_SYNC_FAILURES,
    feature_genome_sync_dest,
    sync_feature_genome_data,
)
from ...config import Settings
from ._helpers import EXIT_PRECONDITION_FAILED, open_admin_pool


def add_feature_genome_parser(reference_sub: argparse._SubParsersAction) -> None:
    p = reference_sub.add_parser(
        "feature-genome-sync",
        help="Replace the data plane's feature_genome mirror from Postgres",
        description=(
            "The reference genome map is served from the lake's copy of"
            " qiita.feature_genome, which each reference load replaces as its last step."
            " This replaces it now: after a deploy that adds the mirror, a load whose"
            " sync failed, or a change to the links outside a load whose own sync"
            " failed (the WoL genome repair syncs after it commits). Whole and"
            " idempotent. Without --execute it only says what it would do. Needs the"
            " control plane's environment (control-plane.env): DATABASE_URL,"
            " FLIGHT_TICKET_SIGNING_KEY, DATA_PLANE_URL and PATH_SCRATCH."
        ),
    )
    p.add_argument(
        "--execute",
        action="store_true",
        help="Replace the mirror (default: dry-run, report only, no writes).",
    )
    p.set_defaults(handler=_handle)


async def _run(settings: Settings, *, execute: bool) -> tuple[int, int | None]:
    pool = await open_admin_pool(settings.database_url)
    try:
        rows = await pool.fetchval("SELECT count(*) FROM qiita.feature_genome")
        if not execute:
            return rows, None
        assert settings.path_scratch_staging is not None
        synced = await sync_feature_genome_data(
            pool=pool,
            dest=feature_genome_sync_dest(settings.path_scratch_staging),
            signing_key=settings.flight_signing_key,
            data_plane_url=settings.data_plane_url,
        )
        return rows, synced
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
        rows, synced = asyncio.run(_run(settings, execute=args.execute))
    except (
        *MIRROR_SYNC_FAILURES,
        RuntimeError,
        OSError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"qiita.feature_genome rows : {rows}")
    if synced is None:
        print("\nDRY RUN — nothing written. Pass --execute to replace the mirror.")
        return 0
    print(f"mirror rows after replace  : {synced}")
    if synced != rows:
        # A link written between the count and the sync's own read; the sync's figure
        # is what the mirror holds.
        print("note: the counts differ because Postgres changed between the two reads.")
    return 0
