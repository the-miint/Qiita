"""Missing-value reason discovery route.

GET /missing-value-reason lists the reasons a biosample or prep_sample metadata
file may hold in place of a value, such as `not provided`. A metadata write
takes any of them for any field (`_resolve_and_parse_metadata_values` checks them
before the field's own type), except a purely-local `unique_in_study` field, so
the list belongs to no one field and is served once here. Read-only catalog,
so it is anonymous-OK, the same posture as GET /prep-protocol.
"""

import asyncpg
from fastapi import APIRouter, Depends
from qiita_common.api_paths import (
    PATH_MISSING_VALUE_REASON_PREFIX,
    PATH_MISSING_VALUE_REASON_ROOT,
)
from qiita_common.models import MissingValueReasonResponse

from ..auth.principal import Principal, get_current_principal
from ..deps import get_db_pool

router = APIRouter(prefix=PATH_MISSING_VALUE_REASON_PREFIX, tags=["missing-value-reason"])


@router.get(PATH_MISSING_VALUE_REASON_ROOT)
async def list_missing_value_reasons(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _principal: Principal = Depends(get_current_principal),
) -> list[MissingValueReasonResponse]:
    """Anonymous-OK list of every missing-value reason, in the order the
    migrations seeded them. Unbounded: only a migration writes the table."""
    rows = await pool.fetch("SELECT name, description FROM qiita.missing_value_reason ORDER BY idx")
    return [MissingValueReasonResponse(**dict(r)) for r in rows]
