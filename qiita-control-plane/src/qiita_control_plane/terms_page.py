"""The terms page (`GET /terms`), which `terms_url` in `GET /api/v1/terms` links to.

Plain HTML outside the `/api/v1` surface, as the landing page is: the version line,
the terms' body, the access-and-benefit-sharing statement and the notice for data
users, from the terms file loaded at startup (`terms.load_app_terms`). Jinja
escapes each section, so the page shows the file's Markdown as text. 503 while the
terms file is unavailable.
"""

from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, Response
from fastapi.templating import Jinja2Templates

from .root_paths import TERMS_PAGE_PATH
from .terms import TermsUnavailable, load_app_terms

_templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent / "templates"))

router = APIRouter()


@router.get(TERMS_PAGE_PATH, response_class=HTMLResponse, include_in_schema=False)
async def terms_page(request: Request) -> Response:
    """Render the terms of use. Always public, always anonymous."""
    terms = load_app_terms(request.app)
    if isinstance(terms, TermsUnavailable):
        return PlainTextResponse("The terms of use are unavailable.", status_code=503)
    return _templates.TemplateResponse(request, "terms.html", {"terms": terms})
