### Added

- **Web pages, served by the control plane (#1143).** The studies (`/study`,
  `/study/QS<n>` or a classic study id), the work tickets (`/ticket`,
  `/ticket/<n>`), "What can I run" (`/workflow`), the references (`/reference`),
  Settings (`/settings`), About (`/about`), the prompt to accept the terms of use
  (`/terms/accept`), and the missing-translations report for wet_lab_admin+
  (`/admin/translation`); what `/` answers now is under Changed. Each page reads
  the REST API in process as the visitor, so it shows only what the API returns to
  them. About, References, Settings and the public studies' public view open
  without signing in; the other pages above send a visitor to sign in, and a user
  who has not accepted the current terms to the terms prompt. A ticket page
  refreshes its status every 5 s during the first minute after the ticket started
  running and every minute after that, until the ticket ends, with a button that
  pauses it. Small actions go through the existing routes: rerun a ticket, dismiss
  it from "needs your attention", grant, change and revoke study access, answer a
  study's traditional-knowledge question, edit the profile, accept the terms.
  `docs/web-ui.md` says how the pages are built.
- **Signing in to the web pages (#1143).** "Sign in" goes through AuthRocket's hosted
  page, as `qiita login` does, and `/api/v1/auth/login` takes `next=<path>`, the
  page to come back to. The sign-in ends with a session in the `__Host-qiita_session`
  cookie (`Secure`, `HttpOnly`, `SameSite=Strict`): an opaque `browser` token that
  lasts 8 hours and ends after 30 minutes without use. A signed-in page warns 2
  minutes before the idle limit, with "Stay signed in"; a ticket page's background
  refresh does not count as use. "Sign out" (`POST /logout`) revokes the session's
  token through the new `POST /api/v1/auth/token/revoke-current` (`self:token`;
  400 for a request authenticated by a JWT), and Settings offers signing out of
  every browser. A sign-in started from a page of this site in a browser that holds
  a live session revokes that session, the same user's or another's (a
  `token_revoke` event on the session's holder with `reason: session_replaced`, the
  user signing in as the actor); one started by a link on another site does not
  carry the session cookie, and the old session stays live until it goes idle or
  expires. Every page form carries a CSRF value; a form posted after its session
  ended, while the browser still sends that session's cookie, signs the browser out
  (Sign out) or, for any other form, gets a page (200) that says the session ended
  and moves on to sign in, instead of the 403 page, and "Stay signed in" gets 401.
  Once the browser no longer sends that cookie, such a form gets a 403. The session
  cookie is also accepted on `/api/v1`, only with the `X-Qiita-CSRF` header
  carrying the session's CSRF value, on every method.
- **Settings for everyone (#1143).** Language (en-US or es-MX, or follow the
  browser), color scheme (Match my device, Light, Dark, High contrast, Classic) and
  density, and, signed in, whether each page shows the matching `qiita` command. A
  signed-in user's are kept in their profile; a visitor's in the
  `__Host-qiita_prefs` cookie. At a user's first browser session, the Settings
  chosen before signing in fill the profile's empty settings once, through
  `PATCH /api/v1/user/me` with `fill_empty: true`, only while the profile's
  `ui_preferences_settled_at` is null (both under Changed).
- **Settings shows a color scheme or density as it is picked (#1143).** With
  JavaScript, picking one changes the page's colors or spacing at once, before Save;
  "Undo" puts back the saved choices. Leaving the page with a choice not saved asks
  first, in the browser's own leave-page dialog; Save does not. The language, the
  command-line setting and the header's logo change on Save.
- **The header's language control is a menu (#1143).** A button shows the page's
  language with its flag and opens the list of languages; Escape, a click outside
  the list or moving the keyboard focus out of it closes the list. Without
  JavaScript the languages show as buttons.
- **The header links only to the pages the visitor may open (#1143):** Home,
  Studies, References, Settings and About for everyone; Work tickets and "What can
  I run" for a signed-in user who has accepted the terms.
- **The signed-in study list searches as you type (#1143).** The list updates in
  place after a pause in typing, and at once when the access filter changes or the
  search is submitted, without a page load. The address follows the search, so
  reloading shows the same results and Back leaves the list, and the number of
  studies found is announced to screen readers. Each update is one request, which
  reads every study the reader may see that matches, and counts as activity: the
  idle warning counts again from it.
- **About (#1143):** the intro says that the `qiita` command-line tool is the main
  way to work with Qiita and that the pages are a web interface that makes it
  easier to use; an "On this page" list links to each section; the heading over the
  pages the accessibility claim leaves out reads "Not covered: the pages you see
  after signing in, and why"; each design reference is named by its link, and the
  logo's entry links the Qiita repository at the commit the logo was copied from,
  and its license.
- **The pages in Spanish (Mexico) (#1143).** Every page string is in the en-US and
  es-MX catalogs. After a change to the page text, `make update-catalogs` brings
  both catalogs up to date: a new string is added untranslated, one that no page
  uses is dropped, and the other translations are kept; the deploy does not run it.
  A string that the es-MX catalog lacks shows in English, marked `lang="en"`.
  `GET /api/v1/admin/translation` (`qiita-admin translation list`, new scope
  `admin:translation_read` on the wet_lab_admin and system_admin roles) lists, per
  language, the messages with no translation, and the translations whose
  placeholders differ from the English text or that fail to format.
  `CONTENT_LANGUAGE` in `control-plane.env` (`en-US` or `es-MX`; `en-US` when unset;
  any other value keeps the control plane down) names the language of user-entered
  text, such as study titles and abstracts, which the pages mark with it.
- **Public studies without signing in (#1143).** `GET /api/v1/study/public` lists the
  public studies in their public view, paged by `after`, the handle of the previous
  page's last study; `GET /api/v1/study/handle/{handle}` reads one study by its `QS`
  handle or classic id. Both answer an anonymous caller, and a study that is not
  public answers it 404, as an unknown one does. `qiita study list --public` (with
  `--after-study-export-id`) calls the first without a token; against an older
  control plane it fails with a 401. `qiita study get --study-export-id` reads the
  second (under Changed).
- **`make demo` (#1143):** the web pages with fake data, already signed in, in Docker
  with a Postgres of its own (`qiita-control-plane/tests/_demo/`), at
  `https://localhost:8765/` with a self-signed certificate that is new at each
  start, and a switcher above each page for who it is viewed as.
  It is published on `127.0.0.1` by default; `QIITA_DEMO_PUBLISH_ADDRESS` and
  `QIITA_DEMO_ALLOWED_HOSTS` make it reachable from a local network. It runs only in
  its container: `python -m qiita_control_plane.testing.demo` exits 2 anywhere else,
  unless the browser tier starts it with `--browser-test-tier`, and it refuses to
  start when the environment it runs in, the container's own, holds a deployed
  control plane's settings.
- **`make test-browser` (#1143):** the pages driven by Playwright: signing in, the
  pages without JavaScript and a form posted after its session ended in Chromium,
  Firefox and WebKit, and the axe-core, keyboard, Tab-order and accessibility-tree
  checks and the rest in Chromium (`docs/testing.md`, "What runs in which engine");
  a CI job of the same name uploads its reports as the `browser-pages` artifact.
  `make browser-screenshots` writes, on demand, one page with a screenshot of every
  page for each view, language and light and dark scheme. `make dev-setup` prints
  the command that installs the browsers.
- **nginx serves the control plane's static files from disk and sends HSTS (#1143).**
  `/static/` is read from the deployed control plane's source tree with
  `X-Content-Type-Options: nosniff`, and every answer of the 443 server carries
  `Strict-Transport-Security: max-age=86400`.
- **Deploy checks for the pages (#1143).** The deploy copies
  `docs/web-ui-bibliography.md` to `/opt/qiita/docs/`, which the About page
  renders, and compiles the pages' catalogs before the restart. `make
  verify-deploy` gains the rows `about`, `es-mx`, `nginx-static`, `page-headers`
  and `hsts`, with the hatches `SKIP_ABOUT`, `SKIP_ES_MX` and `SKIP_NGINX_HEADERS`.
- **The license files of the vendored Swagger UI and ReDoc bundles and of the logo
  and icon copied from classic Qiita (#1143),** beside those files in the control
  plane's `static/`, and `THIRD_PARTY_NOTICES.md`, which lists the files copied
  from other projects that the control plane serves, and the code the browser tier
  injects into the pages, with their version, license and source.

### Changed

- **A browser sign-in no longer shows a token to copy (#1143).** `/auth/handoff`'s
  browser branch sets the session cookie and ends on a page that moves on to the
  page the sign-in returns to (or the terms prompt first), sending no referrer. A
  user who needs a token for `qiita` installs it and runs `qiita login`. A browser
  sign-in that the login-cookie checks refuse ends on an HTML page (401) in place
  of the JSON error (`docs/auth.md`, "Refusals").
- **`PATCH /api/v1/user/me` takes `fill_empty: true`, and `GET /api/v1/user/me`
  answers `ui_preferences_settled_at` (#1143).** With `fill_empty: true`, the UI
  settings given are written only where the profile's is `''`, once per user: the
  request answers 409 once that fill ran or the user set a UI setting themselves.
  A `PATCH /api/v1/user/me` that writes a UI setting, as `qiita profile set
  --language`, `--color-scheme` or `--density` does, now also sets
  `ui_preferences_settled_at` while it is null, so it holds the time of the fill or
  of the first such write, whichever came first. The deploy's migration sets it for
  every user whose profile then holds a UI setting, and for them it holds the time
  the migration ran.
- **`qiita study get --study-export-id` reads `GET /api/v1/study/handle/{handle}`
  (#1143),** where it resolved the id through `POST /api/v1/study/lookup` and then
  read `GET /api/v1/study/{study_idx}`. It sends the token when one is set and
  none otherwise, so a public study's public view needs no `qiita login`, and a
  value of digits only is a classic study id. When the control plane refuses the
  token (401), it reads once more without it and says so on stderr, where it
  failed with the 401. An id that names no study prints the server's 404 and exits
  1, where it exited 2 with "no study has this export id". A value that is neither
  `QS<digits>` nor digits is refused with exit 2 before any request is sent, where
  it was looked up first. Against a control plane from before this change it answers
  404, where the earlier `qiita` read the study.
- **`/` is the web pages' home (#1143):** Home (needs your attention, running now,
  and counts by state) for a signed-in user who has accepted the terms, the
  landing page otherwise, with "Sign in" and the `qiita` CLI.
- **The terms page renders the terms, the ABS statement and the notice for data
  users from their Markdown (#1143),** with the version, or a page saying they are
  unavailable, with 503, while the terms file is unavailable.
- **The pages, the work-ticket digest email and the demo say "Qiita" where they
  said "qiita-miint" (#1143).** The digest's subject prefix is now `[Qiita]`, was
  `[qiita-miint]`: a mail filter that matches the old prefix stops matching, so
  change it to `[Qiita]`.
- **The work-ticket digest's templates are read once, at startup (#1143),** so a
  control plane that is still running while a deploy copies new templates keeps
  sending the old ones until it restarts.
- **`qiita token revoke-all --origin` and `qiita-admin token revoke-all --origin`
  help (#1143):** `browser` is the web sign-in's sessions; the web sign-in no longer
  mints a `cli` token.
- **The control plane needs `fastapi` 0.143.1 or later, was 0.115 (#1143).** The
  OpenAPI spec's error declarations, the pages' CSRF check, the terms-of-use gate's
  exceptions and the route-coverage tests read the routes with
  `fastapi.routing.iter_route_contexts`; the comment on the requirement in
  `qiita-control-plane/pyproject.toml` says why 0.143.1. The locks move to fastapi
  0.170.3 and starlette 1.11.2, and add `opentelemetry-api`, which fastapi 0.170.3
  requires; the compute orchestrator's lock moves with them, so its deployed fastapi
  moves from 0.135.2 to 0.170.3. fastapi 0.170.0 runs a `GET` route for a `HEAD`;
  the control plane's routes (`route_class.DeclaredMethodsRoute`) still answer a
  method they do not declare, `HEAD` included, with 405 and an `Allow` header naming
  the methods they do, before anything behind the route runs, as on fastapi 0.135.
  One `Allow` differs: a `HEAD` to a path whose `POST` route is declared before its
  `GET` route names `GET`, where it named `POST`. The orchestrator's routes keep
  fastapi's own route class, so its `GET /health` answers a `HEAD` with 200, where it
  answered 405.

### Fixed

- **A token revoke and an admin's delete of the token holder's account no longer
  deadlock (#1143).** `DELETE /api/v1/auth/token/{idx}`,
  `POST /api/v1/auth/token/revoke-all` and the admin's token revokes lock the
  holder's account before its tokens, in the order the delete takes them, so the one
  that starts second waits for the first. Before, Postgres could abort one of the two
  as a deadlock. The pages' sign-out (`POST /api/v1/auth/token/revoke-current`)
  takes the same order, and so does a change of the holder's system role
  (`PATCH /api/v1/admin/principal/{idx}/system-role`, `qiita-admin set-system-role`),
  which revokes their browser sessions: a revoke of a browser session and a change of
  its holder's role do not deadlock either.
- **`qiita` and `qiita-admin` treat a host name that starts with `127.` as a name,
  not a loopback address (#1143).** Plain `http://` to such a name now needs
  `--insecure`, as for any other host; addresses in `127.0.0.0/8` stay loopback.
- **An empty `QIITA_TOKEN` or token file counts as no token, and a token file that
  cannot be read is named (#1143).** Before, an empty token was sent and refused with
  a 401, a token file behind a directory that cannot be traversed read as no token,
  and an unreadable one failed with a bare `PermissionError`.
- **The test Postgres's healthcheck names an existing database (#1143)**
  (`pg_isready -d qiita_test`, in `qiita-control-plane/tests/_postgres/` and the
  demo's compose file), so Postgres no longer logs a `FATAL: database "qiita" does
  not exist` line at each check.
