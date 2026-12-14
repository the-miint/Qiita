"""Reads of `qiita.reference` by its public handle or its reference_idx."""

import asyncpg
from qiita_common.models.reference import ReferenceHandle


async def fetch_reference_by_handle(
    db: asyncpg.Pool | asyncpg.Connection, handle: ReferenceHandle
) -> asyncpg.Record | None:
    """The reference that `handle` names, as `(reference_idx, status, kind, is_host)`,
    or None when no reference has that `(name, version)`. Returns the row as stored,
    without checking its status, kind or is_host."""
    return await db.fetchrow(
        "SELECT reference_idx, status, kind, is_host FROM qiita.reference"
        " WHERE name = $1 AND version = $2",
        handle.name,
        handle.version,
    )


async def reference_exists(db: asyncpg.Pool | asyncpg.Connection, reference_idx: int) -> bool:
    """Whether a reference has `reference_idx`, whatever its status, kind or is_host."""
    return await db.fetchval(
        "SELECT EXISTS (SELECT 1 FROM qiita.reference WHERE reference_idx = $1)", reference_idx
    )
