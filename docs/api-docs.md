# API documentation surface

*Audience: maintainers (who refresh the vendored assets) and operators (who
deploy). The URL table at the top is the only end-user-facing part.*

The control plane publishes interactive, always-current OpenAPI documentation:

| URL | What it is |
|---|---|
| `/docs` | Swagger UI — interactive, "try it out" against the live API |
| `/redoc` | ReDoc — clean, read-only reference rendering |
| `/openapi.json` | The raw OpenAPI 3.1 spec the two pages render |

All three are reachable through nginx's catch-all `location /` (`deploy/nginx/qiita.conf`), so on a deploy they live at e.g. `https://<host>/docs`. The landing page links to `/docs` under "API reference".

## It updates itself

The spec is **not** a checked-in file. FastAPI builds it at request time by
walking the live router tree (`app.openapi()`), so any endpoint added to a
router shows up in `/docs` the moment the service restarts — no regeneration
step, no YAML to maintain. Routes marked `include_in_schema=False` (the web
pages, `/` included, and the docs routes themselves) are deliberately excluded.

## Error statuses in the spec

Each route lists the error statuses it can answer; see
`qiita-control-plane/src/qiita_control_plane/error_responses.py`.

## Why the assets are vendored (no CDN)

FastAPI's *default* `/docs` and `/redoc` load the Swagger UI / ReDoc
JavaScript and CSS from the public jsdelivr CDN. That makes the rendered
page depend on the **viewer's browser** being able to reach jsdelivr — which
fails (blank page) behind a strict Content-Security-Policy, on an air-gapped
or outbound-firewalled host, or during a CDN outage.

To remove that dependency, the UI assets are committed under
`qiita-control-plane/src/qiita_control_plane/static/` and `main.py` disables
the default routes (`docs_url=None`, `redoc_url=None`) and re-serves the
shells pointing at the local `/static/...` copies. ReDoc is rendered with
`with_google_fonts=False` so it doesn't pull fonts from Google either. The
result depends only on this service — the same origin already serving the
API. `tests/test_api_docs.py` asserts the rendered pages contain no
external-CDN references.

The files ride along in the wheel like any other package data (hatchling
packages everything under `src/qiita_control_plane/`), so there is
**nothing to script at deploy time**: the deploy copies them with the rest of the
control plane, and nginx serves them from there, as it does the pages' own assets
under `static/pages/` ([`deployments.md`](deployments.md)).

## Vendored asset provenance & refreshing

The files, their packages, pinned versions (matching what FastAPI's bundled
defaults expect: Swagger UI v5, ReDoc v2), licenses and license files are listed in
[`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md).

This is the only recurring maintenance, and it's rare (a security fix or a
wanted UI feature — not a per-deploy task). To refresh, download the new
versions' npm tarballs into a scratch directory, compare each with the registry's
`dist.integrity`, and copy the files and their license files from them:

```bash
SW=<new-swagger-version>; RD=<new-redoc-version>
STATIC=<repo>/qiita-control-plane/src/qiita_control_plane/static
cd "$(mktemp -d)"
for spec in "swagger-ui-dist $SW" "redoc $RD"; do
  set -- $spec
  curl -fsSLO "https://registry.npmjs.org/$1/-/$1-$2.tgz"
  curl -fsS "https://registry.npmjs.org/$1/$2" | python3 -c 'import json,sys; print(json.load(sys.stdin)["dist"]["integrity"])'
  echo "sha512-$(openssl dgst -sha512 -binary "$1-$2.tgz" | base64)"
  mkdir -p "$1" && tar -xzf "$1-$2.tgz" -C "$1"
done
cp swagger-ui-dist/package/swagger-ui-bundle.js             "$STATIC/swagger-ui-bundle.js"
cp swagger-ui-dist/package/swagger-ui.css                   "$STATIC/swagger-ui.css"
cp swagger-ui-dist/package/swagger-ui-bundle.js.LICENSE.txt "$STATIC/swagger-ui-bundle.js.LICENSE.txt"
cp swagger-ui-dist/package/LICENSE                          "$STATIC/swagger-ui-dist-LICENSE.txt"
cp swagger-ui-dist/package/NOTICE                           "$STATIC/swagger-ui-dist-NOTICE.txt"
cp redoc/package/bundles/redoc.standalone.js                "$STATIC/redoc.standalone.js"
cp redoc/package/bundles/redoc.standalone.js.LICENSE.txt    "$STATIC/redoc.standalone.js.LICENSE.txt"
cp redoc/package/LICENSE                                    "$STATIC/redoc-LICENSE.txt"
```

The two integrity lines for each package must match. Then update the versions,
sources and integrity values in `THIRD_PARTY_NOTICES.md`, and run
`uv run pytest tests/test_api_docs.py` to confirm the pages still render from the
new files with no CDN leakage and each bundle's license file is beside it.
