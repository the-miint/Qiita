"""Terms-of-use routes: the anonymous read and the caller's acceptance.

  GET  /api/v1/terms            — the terms page's link, the wording version, the
                                  terms' body, ENA's access-and-benefit-sharing
                                  statement and the notice for data users, from the
                                  terms file loaded at startup.
  POST /api/v1/terms/acceptance — record that the caller accepted the version they
                                  were shown, which must be the current one.

Both answer 503 while the terms file is unavailable: there is no version to
show or to record. The terms gate (`auth.terms_gate`) lets a human who has not
accepted reach the acceptance route; the read resolves no principal at all.
"""

from fastapi import APIRouter, Depends, HTTPException, Request
from qiita_common.api_paths import PATH_TERMS_ACCEPTANCE, PATH_TERMS_PREFIX, PATH_TERMS_ROOT
from qiita_common.auth_constants import TERMS_ACCEPT_COMMAND, AuthEventType
from qiita_common.models import TermsAcceptanceRequest, TermsAcceptanceResponse, TermsResponse
from qiita_common.page_paths import PAGE_TERMS

from ..auth.audit import record_event
from ..auth.guards import require_human
from ..auth.principal import HumanUser, hold_active_principal
from ..auth.terms_gate import terms_unavailable_detail
from ..config import Settings
from ..deps import TxConnFactory, get_settings, get_tx_conn_factory
from ..error_responses import error_responses
from ..route_class import DeclaredMethodsRoute
from ..terms import Terms, TermsUnavailable, load_app_terms

router = APIRouter(prefix=PATH_TERMS_PREFIX, tags=["terms"], route_class=DeclaredMethodsRoute)


def _require_terms(request: Request, settings: Settings) -> Terms:
    terms = load_app_terms(request.app)
    if isinstance(terms, TermsUnavailable):
        raise HTTPException(status_code=503, detail=terms_unavailable_detail(settings))
    return terms


@router.get(PATH_TERMS_ROOT, responses=error_responses(503))
async def get_terms(request: Request, settings: Settings = Depends(get_settings)) -> TermsResponse:
    """The terms' link, version, body, ABS statement and data-user notice. Anonymous.

    503 while the terms file is unavailable, and when QIITA_ENDPOINT_URL, which
    the link is built from, is not configured."""
    terms = _require_terms(request, settings)
    if not settings.qiita_endpoint_url:
        raise HTTPException(status_code=503, detail="QIITA_ENDPOINT_URL not configured")
    return TermsResponse(
        version=terms.version,
        terms_url=f"{settings.qiita_endpoint_url.rstrip('/')}{PAGE_TERMS}",
        terms=terms.body,
        abs_statement=terms.abs_statement,
        data_user_notice=terms.data_user_notice,
    )


@router.post(PATH_TERMS_ACCEPTANCE, responses=error_responses(409, 503))
async def accept_terms(
    body: TermsAcceptanceRequest,
    request: Request,
    user: HumanUser = Depends(require_human),
    settings: Settings = Depends(get_settings),
    tx: TxConnFactory = Depends(get_tx_conn_factory),
) -> TermsAcceptanceResponse:
    """Record that the caller accepted the terms `body.version`, which confirms the
    ABS statement in them too. 409 when that is not the current version, so the
    record never names wording the caller was not shown. Accepting a version
    already accepted answers the first acceptance and writes nothing."""
    terms = _require_terms(request, settings)
    if body.version != terms.version:
        raise HTTPException(
            status_code=409,
            detail=(
                f"the version sent is not the current terms version, {terms.version};"
                f" read the current terms and accept them with `{TERMS_ACCEPT_COMMAND}`"
            ),
        )
    async with tx() as conn:
        await hold_active_principal(conn, user.principal_idx)
        accepted_at = await conn.fetchval(
            "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)"
            " ON CONFLICT (principal_idx, version) DO NOTHING RETURNING accepted_at",
            user.principal_idx,
            terms.version,
        )
        if accepted_at is None:
            accepted_at = await conn.fetchval(
                "SELECT accepted_at FROM qiita.terms_acceptance"
                " WHERE principal_idx = $1 AND version = $2",
                user.principal_idx,
                terms.version,
            )
        else:
            await record_event(
                conn,
                event_type=AuthEventType.TERMS_ACCEPT,
                principal_idx=user.principal_idx,
                actor_principal_idx=user.principal_idx,
                detail={"version": terms.version},
            )
    return TermsAcceptanceResponse(version=terms.version, accepted_at=accepted_at)
