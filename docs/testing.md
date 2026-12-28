# Test layout and tiers

The four test tiers, what infrastructure each needs, and where the shared
fixtures live. Referenced from [`CLAUDE.md`](../CLAUDE.md).

The test suite is split into four tiers by the infrastructure each one needs:

- **Pure-unit** (no infrastructure): `make test`. Pure Python + Rust unit tests across all components. Excludes tests carrying the `db` marker.
- **Control-plane with DB**: `make test-control-plane-with-db`. Brings up Postgres on :5433 (or uses host Postgres via `QIITA_USE_HOST_POSTGRES=1`), applies dbmate migrations, and runs every control-plane test including the `db`-marked ones. Tests opt in either at module scope (`pytestmark = pytest.mark.db` — pulls every test in the file into the DB tier) or per-test (`@pytest.mark.db` decorator on the function — for mixed modules where only some tests need a DB).
- **Cross-component integration**: `make test-integration`. Same Postgres, plus builds the data-plane debug binary; runs the Python integration suite, then resets the `qiita_ducklake` catalog and runs the Rust DuckLake tests. System tests (`@pytest.mark.system`) are excluded — run those with `make test-system`. The two halves are also targets of their own, `make test-integration-python` and `make test-integration-rust`; CI runs each as separate shard jobs (the shard variables are described above `test-integration` in the `Makefile`). `tests/integration/test_lake_gc_report.py` also needs a `duckdb` CLI, from `QIITA_DUCKDB_BIN` or on `PATH`: it skips without one locally and fails without one in CI, whose `setup-libduckdb` step installs it.
- **Browser**: `make test-browser`. Same Postgres, plus Playwright's Chromium, Firefox and WebKit (`make dev-setup` prints the install command when they are missing). Drives the web pages in real browsers; see [Browser tier](#browser-tier) below.

**Shared fixtures across tiers**: the DB / session / OIDC-JWKS fixtures live in `qiita-control-plane/src/qiita_control_plane/testing/` and are imported by both the control-plane and integration conftests so they cannot drift.

**Teardown is by parent FK**: a test hands `teardown_entity_graph` (in `testing/db_teardown.py`) the idxs of its study, biosample and prep_sample, and the sweep deletes everything keyed on them; that module's docstring states what it covers and what stays the caller's. Every teardown of that graph goes through it, **including an entity expected to have nothing hanging off it**, and the tables it owns — `SWEEP_TIERS` plus the three entity tables — are not deleted from by hand: such a delete re-implements the sweep, as does one that merely duplicates what an outer fixture's sweep already removes. That is what keeps a child table added later a single change to `SWEEP_TIERS`, instead of a hunt through every fixture that deleted a bare biosample and cleaned up nothing else. A fixture that has to clear a swept row early — because it deletes a parent of its own that the row references — says so where it does it. The obligation to register such a table, and the parity test behind it, are stated at `SWEEP_TIERS` itself; `test_sweep_tiers_matches_the_live_schema` is what fails, under `make test-control-plane-with-db`.

**Postgres harness**: `docker-compose.yml` + `initdb/` live under `qiita-control-plane/tests/_postgres/` and are reused by both DB-bound tiers. Port `5433` (not `5432`) avoids collision with a host Postgres.

## Browser tier

`make test-browser` runs `tests/browser/` with pytest, Playwright and pytest-playwright from the control plane's venv and its `browser` dependency group, so the control plane runs on the versions its lock pins. The session fixture (`tests/browser/conftest.py`) recreates the database `qiita_browser` on the test Postgres, migrates it, fills it with `qiita_control_plane.testing.demo_seed` (the data `make demo` shows), and serves the control plane over https at `https://localhost:<port>` with a self-signed certificate the browser contexts accept. Signed-in tests carry a browser session minted in the database (`testing.sessions.mint_browser_session`) in the session cookie; nothing calls AuthRocket. The sign-in tests start at `/auth/login`, whose LoginRocket is a stand-in at `https://127.0.0.1:<port>` (`tests/browser/stand_in.py`, another site) returning a JWT signed by the repo's JWKS harness.

What runs in which engine:

- Chromium, Firefox and WebKit: signing in through the handoff, with and without the terms prompt (the `__Host-` SameSite=Strict session cookie accepted and sent on the page sign-in lands on); the return address keeping `n`; the no-JavaScript message on a signed-in page and an anonymous page shown without JavaScript.
- Chromium: everything else. axe (vendored, `tests/browser/vendor/README.md`) on every page of `tests/browser/pages_catalog.py` for each of its views and both languages; for each page's first view, the Tab order and the accessibility tree against the files under `tests/browser/snapshots/`, keyboard reachability, no focus trap, a visible focus outline, no sideways overflow and 24×24 targets at 390 and 320 px, WCAG 1.4.12 text spacing and 200% zoom; the idle warning (a modal alert dialog), "Stay signed in" and the ended session, with the page's clock moved by Playwright and the token's last use moved in the database; the two sign-in-window pages; the ticket refresh and its pause toggle; and the other widgets' keys.

A change to a page that changes its Tab order or accessibility tree fails until the stored files are rewritten: `make test-browser BROWSER_ARGS=--update-snapshots`, then review and commit the diff under `tests/browser/snapshots/`.

The tier also writes, to `tests/browser/artifacts/` (or `QIITA_BROWSER_ARTIFACTS`): `screenshots.html`, one self-contained page with a screenshot of every page for each view, language and color scheme and a switcher; `strings-report.txt`, the es-MX placeholder parity and the text left the same as en-US (reported, never failed); and the control plane's log. CI's `test-browser` job uploads the directory as the `browser-pages` artifact.

Not covered: whether the order and announcements make sense, a real screen reader, a real phone, the es-MX wording, and what a window losing the system focus does (Playwright keeps every page focused, headless or not).

**Local preview**: `make demo` serves the same seeded data at `http://localhost:8765/`, already signed in, with a switcher above each page for who it is viewed as and its language (`qiita_control_plane.testing.demo`, which the deployed app never includes; it refuses to start where a deployed control plane's settings are present).

**DuckLake catalog reset between phases**: `make test-integration` runs the Python suite, drops and recreates the `qiita_ducklake` Postgres database, then runs the Rust suite. DuckLake pins `DATA_PATH` into the catalog at creation time and the two suites use different `DATA_PATH` values; reusing the catalog produces confusing "path mismatch" failures. The Python conftest has the same drop/recreate logic so a single phase is self-contained too — keep the two mechanisms in sync.
