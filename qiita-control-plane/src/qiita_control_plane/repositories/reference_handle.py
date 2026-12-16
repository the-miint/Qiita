"""A reference named the way a user names it: by its name and version.

A message an ordinary user can read names a reference this way, never by its
reference_idx (`CLAUDE.md`, opaque identifiers). Messages only admins and operators
read may keep the idx.
"""

import asyncpg
from qiita_common.models.reference import DELETED_REFERENCE_LABEL, ReferenceHandle


async def reference_label(db: asyncpg.Pool | asyncpg.Connection, reference_idx: int) -> str:
    """`name version` of the reference, or `DELETED_REFERENCE_LABEL` when no row holds
    `reference_idx`."""
    row = await db.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    if row is None:
        return DELETED_REFERENCE_LABEL
    return ReferenceHandle(name=row["name"], version=row["version"]).label()
