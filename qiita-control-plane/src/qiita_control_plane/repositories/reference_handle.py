"""A reference named by its name and version, for a message an ordinary user can
read (`CLAUDE.md`, "A reference is named by its name and version")."""

import asyncpg
from qiita_common.models.reference import MISSING_REFERENCE_LABEL, ReferenceHandle


async def reference_label(db: asyncpg.Pool | asyncpg.Connection, reference_idx: int) -> str:
    """`name version` of the reference, or `MISSING_REFERENCE_LABEL` when no row holds
    `reference_idx`."""
    row = await db.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    if row is None:
        return MISSING_REFERENCE_LABEL
    return ReferenceHandle(name=row["name"], version=row["version"]).label()
