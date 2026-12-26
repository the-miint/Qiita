"""Which request paths the pages answer: everything outside the REST API, the API
documentation, the static files and the health probes."""

from qiita_common.page_paths import API_FIRST_SEGMENT

from ..root_paths import (
    DOCS_OAUTH2_REDIRECT_PATH,
    DOCS_PATH,
    HEALTH_PATH,
    HEALTHZ_PATH,
    OPENAPI_PATH,
    REDOC_PATH,
    STATIC_PATH,
)

# Paths outside the pages, whose errors keep FastAPI's and Starlette's own answers.
_NON_PAGE_PATHS = frozenset(
    {
        DOCS_PATH,
        DOCS_OAUTH2_REDIRECT_PATH,
        REDOC_PATH,
        OPENAPI_PATH,
        HEALTH_PATH,
        HEALTHZ_PATH,
        STATIC_PATH,
    }
)
_NON_PAGE_PREFIXES = (f"{STATIC_PATH}/",)


def is_page_path(path: str) -> bool:
    """Whether a request path is answered as a page: everything outside the REST
    API, the API documentation, the static files and the health probes. An
    unknown path is a page path, except one whose first segment is the API's
    (`/api`, `/api/v2/...`), which keeps the API's JSON errors."""
    if path.split("/")[1] == API_FIRST_SEGMENT:
        return False
    return not (path in _NON_PAGE_PATHS or path.startswith(_NON_PAGE_PREFIXES))
