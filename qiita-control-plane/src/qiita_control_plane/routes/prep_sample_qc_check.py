"""GET /qc-check/{prep_sample_idx}: a prep_sample's QC check rows and verdict."""

import asyncpg
from fastapi import APIRouter, Depends, HTTPException
from qiita_common.api_paths import PATH_QC_CHECK_BY_PREP_SAMPLE, PATH_QC_CHECK_PREFIX
from qiita_common.auth_constants import Scope
from qiita_common.models import PrepSampleQcCheck, PrepSampleQcCheckResponse, QcVerdict

from ..auth.guards import COHORT_MIN_TIER, require_scope, resource_not_found_detail
from ..auth.principal import Principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory
from ..error_responses import error_responses
from ..repositories import fetch_entity_exists
from ..repositories._sample_helpers import SampleEntityKind
from ..repositories.prep_sample_qc_check import (
    fetch_qc_checks_by_prep_sample_idx,
    fetch_qc_verdict_by_prep_sample_idx,
)
from ..route_class import DeclaredMethodsRoute
from ._helpers import authorize_prep_sample_cohort

router = APIRouter(prefix=PATH_QC_CHECK_PREFIX, tags=["qc-check"], route_class=DeclaredMethodsRoute)


@router.get(PATH_QC_CHECK_BY_PREP_SAMPLE, responses=error_responses(404))
async def get_prep_sample_qc_check_route(
    prep_sample_idx: int,
    pool: asyncpg.Pool = Depends(get_db_pool),
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    caller: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> PrepSampleQcCheckResponse:
    """Return the prep_sample's QC check rows and verdict."""
    await authorize_prep_sample_cohort(
        pool, caller=caller, prep_sample_idx=[prep_sample_idx], min_tier=COHORT_MIN_TIER
    )
    async with snapshot() as conn:
        if not await fetch_entity_exists(conn, "prep_sample", prep_sample_idx):
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail(SampleEntityKind.PREP_SAMPLE, prep_sample_idx),
            )
        rows = await fetch_qc_checks_by_prep_sample_idx(conn, prep_sample_idx)
        verdict = await fetch_qc_verdict_by_prep_sample_idx(conn, prep_sample_idx)
    return PrepSampleQcCheckResponse(
        prep_sample_idx=prep_sample_idx,
        verdict=None if verdict is None else QcVerdict.model_validate(dict(verdict)),
        checks=[PrepSampleQcCheck.model_validate(dict(r)) for r in rows],
    )
