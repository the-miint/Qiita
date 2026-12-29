# Third-party files in this repository

Files copied into this repository from other projects. Each keeps its own license,
not this repository's (`LICENSE`), and its license files sit beside it, unchanged
from the package they came from.

## Served by the control plane

The API documentation pages (`/docs`, `/redoc`) load these from `/static/`
([`docs/api-docs.md`](docs/api-docs.md) says how to refresh them). They are in
`qiita-control-plane/src/qiita_control_plane/static/`.

| File | Package | Version | License | License files | Source |
|---|---|---|---|---|---|
| `swagger-ui-bundle.js`, `swagger-ui.css` | swagger-ui-dist, by SmartBear Software | 5.32.6 | Apache-2.0 | `swagger-ui-dist-LICENSE.txt`, `swagger-ui-dist-NOTICE.txt`; the code bundled into `swagger-ui-bundle.js`: `swagger-ui-bundle.js.LICENSE.txt` | <https://registry.npmjs.org/swagger-ui-dist/-/swagger-ui-dist-5.32.6.tgz> |
| `redoc.standalone.js` | redoc, by Rebilly | 2.5.3 | MIT | `redoc-LICENSE.txt`; the code bundled into `redoc.standalone.js`: `redoc.standalone.js.LICENSE.txt` | <https://registry.npmjs.org/redoc/-/redoc-2.5.3.tgz> |

`swagger-ui.css` carries normalize.css v7.0.0's MIT notice in its own text.

Each tarball's npm `dist.integrity`:

- swagger-ui-dist 5.32.6: `sha512-75ttZNaYCLoFPnozPZcTUU6mS3wKT8l7WLjU5zJSHFeJa23i5vtnze6IiCl4jDMPeQTXVXIgovq4M11NNfQvSA==`
- redoc 2.5.3: `sha512-bBbat+Sx6xKWdyoCGTtA0BWeTEW9Vs4VnEja7q7ZLOk4IM7cHQLrf+kDxWF6dKeKxT8kOBnoy/OsNXCeLttpyQ==`

The files are the tarballs' `package/swagger-ui-bundle.js`, `package/swagger-ui.css`,
`package/swagger-ui-bundle.js.LICENSE.txt`, `package/LICENSE`, `package/NOTICE`,
`package/bundles/redoc.standalone.js`, `package/bundles/redoc.standalone.js.LICENSE.txt`
and `package/LICENSE`, byte for byte.

## Used only by the tests

axe-core, which the browser tier injects into the pages it checks: its version,
license, license files and source are in
[`tests/browser/vendor/README.md`](tests/browser/vendor/README.md).
