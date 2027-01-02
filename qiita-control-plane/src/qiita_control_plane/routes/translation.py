"""GET /admin/translation: the missing-translations report, for wet_lab_admin+.

The report is built once from the web interface's catalogs
(`translation_catalog.load_app_translation_report`); this route only serves it.
"""

from fastapi import APIRouter, Depends, HTTPException, Request
from qiita_common.api_paths import PATH_ADMIN_PREFIX, PATH_ADMIN_TRANSLATION
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import TranslationReportResponse

from ..auth.guards import require_human_with_role, require_scope
from ..auth.principal import HumanUser, Principal
from ..error_responses import error_responses
from ..route_class import DeclaredMethodsRoute
from ..translation_catalog import TranslationReportUnavailable, load_app_translation_report

router = APIRouter(prefix=PATH_ADMIN_PREFIX, tags=["admin"], route_class=DeclaredMethodsRoute)


@router.get(PATH_ADMIN_TRANSLATION, responses=error_responses(503))
async def get_translation_report(
    request: Request,
    _role: HumanUser = Depends(require_human_with_role(SystemRole.WET_LAB_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.ADMIN_TRANSLATION_READ)),
) -> TranslationReportResponse:
    """For each interface language other than en-US, the catalog messages it has no
    translation for, and those whose placeholders differ from en-US's, fail to
    format, or change a conversion (`translation_catalog`). 503 while a
    catalog could not be read at startup; the detail names it."""
    report = load_app_translation_report(request.app)
    if isinstance(report, TranslationReportUnavailable):
        raise HTTPException(
            status_code=503,
            detail=f"the translation catalogs could not be read: {report.detail}",
        )
    return report
