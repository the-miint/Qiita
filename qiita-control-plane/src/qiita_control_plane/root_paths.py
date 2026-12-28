"""The paths the control plane serves outside `API_PREFIX`: the landing page, the
terms page, the API documentation pages, the static files and the health probes. The
routes under `API_PREFIX` are in `qiita_common.api_paths`.
"""

LANDING_PATH = "/"
# `GET /api/v1/terms` answers `terms_url` as QIITA_ENDPOINT_URL + this path.
TERMS_PAGE_PATH = "/terms"
DOCS_PATH = "/docs"
DOCS_OAUTH2_REDIRECT_PATH = "/docs/oauth2-redirect"
REDOC_PATH = "/redoc"
OPENAPI_PATH = "/openapi.json"
STATIC_PATH = "/static"
HEALTH_PATH = "/health"
HEALTHZ_PATH = "/healthz"
