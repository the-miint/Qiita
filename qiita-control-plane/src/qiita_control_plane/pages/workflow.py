"""`GET /workflow`, "What can I run": the workflows the signed-in user may start, from
`GET /api/v1/action`, which lists only the caller's runnable actions (enabled, the
caller in the audience, holding the scopes). The page names them "workflows", as
the rest of the interface does; the CLI and the API say "action".

Starting a workflow from the page is not offered; the command panel shows
`qiita action list`, which prints the same list.
"""

from pydantic import TypeAdapter
from qiita_common.api_paths import URL_ACTION_LIST
from qiita_common.models.action import ActionListResponse
from qiita_common.page_paths import PAGE_WORKFLOW
from starlette.requests import Request
from starlette.responses import HTMLResponse

from .access import PageAccess
from .api_client import call_api, read_body
from .rendering import render_page, render_read_error
from .routing import page_router
from .session import cached_viewer

router = page_router(PageAccess.SIGNED_IN)

ACTION_LIST_COMMAND = "qiita action list"

_ACTION_LIST = TypeAdapter(ActionListResponse)


@router.get(PAGE_WORKFLOW, response_class=HTMLResponse)
async def workflow_list(request: Request) -> HTMLResponse:
    viewer = cached_viewer(request)
    answer = await call_api(request, "GET", URL_ACTION_LIST, token=viewer.api_token)
    context: dict[str, object] = {
        "nav_current": PAGE_WORKFLOW,
        "show_cli": viewer.shows_cli_commands,
        "commands": [ACTION_LIST_COMMAND],
    }
    if not answer.ok:
        return await render_read_error(
            request, "workflow_list.html", {**context, "actions": []}, answer
        )
    actions = read_body(answer, _ACTION_LIST).actions
    return await render_page(
        request, "workflow_list.html", {**context, "read_error": None, "actions": actions}
    )
