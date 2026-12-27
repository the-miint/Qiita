"""`GET /admin/translation`: the missing-translations report, from
`GET /api/v1/admin/translation`. The API decides who sees it (wet_lab_admin+, a token
carrying `admin:translation_read`); anyone else gets its refusal as an error page.
"""

from pydantic import TypeAdapter
from qiita_common.api_paths import URL_ADMIN_TRANSLATION
from qiita_common.models import TranslationReportResponse
from qiita_common.page_paths import PAGE_ADMIN_TRANSLATION
from starlette.requests import Request
from starlette.responses import HTMLResponse, Response

from .access import PageAccess
from .api_client import call_api, read_body
from .errors import render_api_error_page
from .rendering import language_name, render_page
from .routing import page_router
from .session import cached_viewer

router = page_router(PageAccess.SIGNED_IN)

TRANSLATION_LIST_COMMAND = "qiita-admin translation list"

_REPORT = TypeAdapter(TranslationReportResponse)


@router.get(PAGE_ADMIN_TRANSLATION, response_class=HTMLResponse)
async def translation_report(request: Request) -> Response:
    viewer = cached_viewer(request)
    answer = await call_api(request, "GET", URL_ADMIN_TRANSLATION, token=viewer.api_token)
    if not answer.ok:
        return await render_api_error_page(request, answer)
    report = read_body(answer, _REPORT)
    return await render_page(
        request,
        "admin_translation.html",
        {
            "show_cli": viewer.shows_cli_commands,
            "commands": [TRANSLATION_LIST_COMMAND],
            "report": report,
            "language_name": language_name,
        },
    )
