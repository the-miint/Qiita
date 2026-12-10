"""qiita-admin CLI — actions sync subcommand (direct-DB upsert).

Loads every action YAML under the workflows directory and upserts them into
`qiita.action` in one transaction over a direct database connection (see
`actions.sync`), printing the found / inserted / updated counts as JSON.
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

from pydantic import ValidationError

from qiita_control_plane.actions import (
    DuplicateActionError,
    load_actions,
    sync_actions,
)

from ._helpers import open_admin_connection, requires_database_url

# ---------------------------------------------------------------------------
# actions sync — direct-DB upsert of YAML-authoritative columns
# ---------------------------------------------------------------------------


async def _sync_actions(database_url: str, workflows_dir: Path) -> dict:
    """Load every action YAML under workflows_dir, then upsert into
    qiita.action inside one transaction. Returns a dict with counts of
    inserted, updated, and total actions found."""
    actions = load_actions(workflows_dir)
    if not actions:
        return {"found": 0, "inserted": 0, "updated": 0}
    conn = await open_admin_connection(database_url)
    try:
        result = await sync_actions(conn, actions)
    finally:
        await conn.close()
    return {"found": len(actions), **result}


@requires_database_url
def _handle_actions_sync(
    args: argparse.Namespace, parser: argparse.ArgumentParser, database_url: str
) -> int:
    try:
        result = asyncio.run(_sync_actions(database_url, args.workflows_dir))
    except (FileNotFoundError, DuplicateActionError, ValidationError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0
