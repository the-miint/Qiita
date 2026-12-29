"""GET /missing-value-reason: the missing-value reason catalog, anonymous-OK
like GET /prep-protocol."""

import asyncpg
from fastapi import APIRouter, Depends
from qiita_common.api_paths import (
    PATH_MISSING_VALUE_REASON_PREFIX,
    PATH_MISSING_VALUE_REASON_ROOT,
)
from qiita_common.models import MissingValueReasonResponse

from ..auth.principal import Principal, get_current_principal
from ..deps import get_db_pool
from ..repositories._sample_helpers import fetch_missing_value_reasons
from ..route_class import DeclaredMethodsRoute

router = APIRouter(
    prefix=PATH_MISSING_VALUE_REASON_PREFIX,
    tags=["missing-value-reason"],
    route_class=DeclaredMethodsRoute,
)


@router.get(PATH_MISSING_VALUE_REASON_ROOT)
async def list_missing_value_reasons(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _principal: Principal = Depends(get_current_principal),
) -> list[MissingValueReasonResponse]:
    """Every missing-value reason, obsolete ones included."""
    rows = await fetch_missing_value_reasons(pool)
    return [MissingValueReasonResponse.model_validate(dict(r)) for r in rows]
