"""The paths the control plane serves outside `API_PREFIX`: the landing page, the
API documentation pages and the health probes.

`qiita_common.api_paths` holds the routes under `API_PREFIX`, which clients call;
these are registered in `main.py` and `landing.py`, and the terms gate lists them
(`auth.terms_gate.TERMS_ROUTES_WITHOUT_PRINCIPAL`).
"""

LANDING_PATH = "/"
DOCS_PATH = "/docs"
DOCS_OAUTH2_REDIRECT_PATH = "/docs/oauth2-redirect"
REDOC_PATH = "/redoc"
OPENAPI_PATH = "/openapi.json"
HEALTH_PATH = "/health"
HEALTHZ_PATH = "/healthz"
