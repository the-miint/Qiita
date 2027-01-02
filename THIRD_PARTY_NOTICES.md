# Third-party files the control plane serves or the browser tests inject

Files copied from other projects that the control plane serves, and the code the
browser tier injects into the pages. Each keeps its own license, not this
repository's (`LICENSE`), and its license files sit beside it, unchanged from the
package or commit they came from.

## Served by the control plane

These are in `qiita-control-plane/src/qiita_control_plane/static/`, which the
control plane serves at `/static/`. The API documentation pages (`/docs`, `/redoc`)
load the Swagger UI and ReDoc files ([`docs/api-docs.md`](docs/api-docs.md) says how
to refresh them); the web pages show the logo and the site icon.

| File | Package | Version | License | License files | Source |
|---|---|---|---|---|---|
| `swagger-ui-bundle.js`, `swagger-ui.css` | swagger-ui-dist, by SmartBear Software | 5.32.6 | Apache-2.0 | `swagger-ui-dist-LICENSE.txt`, `swagger-ui-dist-NOTICE.txt`; the code bundled into `swagger-ui-bundle.js`: `swagger-ui-bundle.js.LICENSE.txt` | <https://registry.npmjs.org/swagger-ui-dist/-/swagger-ui-dist-5.32.6.tgz> |
| `redoc.standalone.js` | redoc, by Rebilly | 2.5.3 | MIT | `redoc-LICENSE.txt`; the code bundled into `redoc.standalone.js`: `redoc.standalone.js.LICENSE.txt` | <https://registry.npmjs.org/redoc/-/redoc-2.5.3.tgz> |
| `pages/logo.png`, `pages/logo-clear.png`, `pages/favicon.ico` | Qiita (qiita-spots/qiita), by the Qiita development team | commit `3b390e01199dd40ec1a3b51f938ce3b0cd2e579e` | BSD-3-Clause | `pages/qiita-LICENSE.txt` | <https://github.com/qiita-spots/qiita/tree/3b390e01199dd40ec1a3b51f938ce3b0cd2e579e/qiita_pet/static/img> |

`swagger-ui.css` carries normalize.css v7.0.0's MIT notice in its own text.

Each tarball's npm `dist.integrity`:

- swagger-ui-dist 5.32.6: `sha512-75ttZNaYCLoFPnozPZcTUU6mS3wKT8l7WLjU5zJSHFeJa23i5vtnze6IiCl4jDMPeQTXVXIgovq4M11NNfQvSA==`
- redoc 2.5.3: `sha512-bBbat+Sx6xKWdyoCGTtA0BWeTEW9Vs4VnEja7q7ZLOk4IM7cHQLrf+kDxWF6dKeKxT8kOBnoy/OsNXCeLttpyQ==`

The files are the tarballs' `package/swagger-ui-bundle.js`, `package/swagger-ui.css`,
`package/swagger-ui-bundle.js.LICENSE.txt`, `package/LICENSE`, `package/NOTICE`,
`package/bundles/redoc.standalone.js`, `package/bundles/redoc.standalone.js.LICENSE.txt`
and `package/LICENSE`, byte for byte.

The logo and icon are that commit's `qiita_pet/static/img/logo.png`,
`qiita_pet/static/img/logo-clear.png` and `qiita_pet/static/img/favicon.ico`, and
`pages/qiita-LICENSE.txt` is its `LICENSE`, byte for byte (each has the git blob id
of its file at the commit).

## Used only by the tests

axe-core, which the browser tier injects into the pages it checks: its version,
license, license files and source are in
[`tests/browser/vendor/README.md`](tests/browser/vendor/README.md).
