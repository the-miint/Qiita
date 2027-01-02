"""The paths the control plane serves outside `API_PREFIX` and the pages: the API
documentation pages, the static files and the health probes. The routes under
`API_PREFIX` are in `qiita_common.api_paths`, the pages' paths in
`qiita_common.page_paths`.
"""

DOCS_PATH = "/docs"
DOCS_OAUTH2_REDIRECT_PATH = "/docs/oauth2-redirect"
REDOC_PATH = "/redoc"
OPENAPI_PATH = "/openapi.json"
STATIC_PATH = "/static"
HEALTH_PATH = "/health"
HEALTHZ_PATH = "/healthz"
