# The web pages

*Audience: developers who change or add a web page. What the pages are for a user
is on the site itself (`/about`); how an operator deploys them is in
[`deployments.md`](deployments.md).*

The control plane serves a small set of web pages beside its REST API: Home, the
studies, the work tickets, "What can I run", the references, Settings, About, the
terms of use, and the missing-translations report for admins. This file says how
they are built and which rules a change to them follows, and points at the module
that states each rule's reason. The design references they follow (WCAG 2.2, the
W3C ARIA Authoring Practices Guide, USWDS, GOV.UK, OWASP, NIST) are cited in
[`web-ui-bibliography.md`](web-ui-bibliography.md), which the About page renders.

## How a page is built

- **Server-rendered.** Each page is a Jinja template under
  `qiita-control-plane/src/qiita_control_plane/templates/pages/`, rendered by a
  handler in `qiita_control_plane/pages/` (`pages/rendering.py` renders off the event
  loop, and says why). Scripts are small plain JavaScript under `static/pages/`,
  with no third-party code and no build step. A page works without JavaScript
  unless it says it needs it (`requires_js`).
- **Through the REST API.** A handler reads and writes through `/api/v1`, in
  process, as the visitor (`pages/api_client.py`): a page shows only what the API
  returns to that visitor and gets the API's checks and refusals. The one
  database read the pages make themselves is the session cookie's token check
  (`pages/session.py`, `_read_viewer`): it decides whether the request has a
  session at all, and with it the CSRF value the form check compares, before any
  API call can be made as that session. The terms state and the profile then come
  through the API. A capability reaches the API and the `qiita` CLI first, or with
  its page.
- **Paths.** Every page path is a `PAGE_*` constant in
  `qiita-common/src/qiita_common/page_paths.py` ([`CLAUDE.md`](../CLAUDE.md), "REST
  path constants"): top-level, singular, outside `/api/v1`.
- **Who may open it.** Each page router names a `PageAccess` (`pages/access.py`);
  the default asks for a signed-in user who has accepted the terms of use. Landing,
  About, References, Terms, Settings and the public studies are open to anyone. The
  header's menu links only to the pages whose route serves the viewer
  (`access.page_access_at`).
- **Sessions and forms.** A browser signs in through AuthRocket's hosted page and
  then holds a session cookie ([`auth.md`](auth.md), "Browser session"). Every
  form carries a CSRF value (`pages/csrf.py`); a form body is read with size and
  field limits (`pages/forms.py`). An anonymous visitor's Settings live in a
  preferences cookie (`pages/preferences.py`), a signed-in user's in their profile
  (`pages/settings.py`).
- **Errors.** A page path that is unknown, called with the wrong method, fails
  validation or fails answers an HTML error page; `/api/v1` keeps its JSON answers
  (`pages/errors.py`).

## Security headers

`pages/security.py` adds the Content-Security-Policy, `X-Content-Type-Options` and
`Referrer-Policy` to every HTML answer, the API documentation pages being the named
exceptions. The policy refuses inline scripts, inline event handlers and inline
styles, so templates carry no `<script>` body, no `on…=` attribute and no `style=`
attribute (`testing/html_checks.py` checks a rendered page for them). Pages rendered
for a session are `private, no-store` (`pages/rendering.py`). In a deploy, nginx
serves `static/` from disk with headers of its own, and HSTS on every answer
(`deploy/nginx/qiita.conf`); `make verify-deploy` checks both.

## Text and languages

- **Every string comes from a catalog.** Templates write text with `_()` and
  attributes with `_attr()`; the catalogs are under
  `qiita_control_plane/locale/`. en-US is the source language; es-MX is the other
  one. `make update-catalogs` refreshes the catalogs after a text change. A string
  missing from the es-MX catalog renders in en-US, marked `lang="en"`, and is listed
  at `/admin/translation`, with the translations whose placeholders differ from the
  en-US text. The browser tier's `strings-report.txt` lists those placeholder
  mismatches, the es-MX translations that are the same as the en-US text, and the
  page text shown the same in both languages; it does not list the missing strings.
  The `.mo` files are compiled, not committed (`pages/compile_catalogs.py`).
- **The same words as the CLI.** The en-US pages use the terms, state names and
  spellings that `qiita` prints, in American spelling: the state `cancelled` is
  labeled "Canceled", while a command shown on the page keeps the wire value
  (`--state cancelled`). Three labels differ from the CLI by decision: "Rerun" (the
  command is `qiita ticket run`), "Sign in" and "Sign out" (`qiita login`; the CLI
  has no logout), and "Workflows" / "What can I run" (the CLI and API say action).
  es-MX translates the en-US terms.
- **User-entered text** (study titles, abstracts, descriptions) is marked with the
  site's `CONTENT_LANGUAGE`, not the page's language.
- **Numbers and times** are formatted in the page's language, times in UTC with
  the zone named (`pages/formatting.py`).

## Identifiers

Pages show what the CLI shows: ticket numbers, and a ticket's target as the CLI
prints it, its reference named by name and version (`pages/ticket_view.py`
`target_parts`). Links and URLs use a public handle: a
study by its `QS` handle (or, for a study imported from legacy Qiita, its classic
id below 25000), a person by email, a reference by name and version. A
`principal_idx` or a `study_idx` at or above 25000 never appears in a URL; a ticket
number is the one idx in a page path, as in the CLI and the ticket digest.

## Look and accessibility

- **Our own design tokens** (`static/pages/app.css`): colors come only from the
  tokens. Color schemes: Match my device (the default), Light, Dark, High contrast
  and Classic; densities: Comfortable and Compact.
- **WCAG 2.2 AA.** Widgets that need more than HTML (the idle warning's dialog, the
  ticket refresh's pause toggle, the header's language menu) are written from the
  ARIA Authoring Practices Guide's descriptions, with no copied example code. The browser tier checks every
  page with axe in each of its views, and the keyboard, the Tab order and the
  accessibility tree against stored snapshots, small screens, text spacing and zoom
  in each page's first view and in the anonymous view of every page that the
  accessibility claim covers ([`testing.md`](testing.md), "Browser tier").
- **The accessibility statement** on the About page (`pages/about.py`) carries the
  claim's date, `ACCESSIBILITY_CLAIM_DATE` (its comment says which day that is and
  when it changes). A page added to or removed from the claim's "Pages covered" list
  (`templates/pages/about.html`) is added to or removed from
  `tests/browser/pages_catalog.CLAIM_PAGES` too.

## Adding or changing a page

1. Add its path constant to `page_paths.py` and to `PAGE_PATHS`.
2. Add a handler on a page router with the right `PageAccess`, reading through the
   in-process API; add the route to the API first if it is missing. For a POST
   whose redirect adds a new query parameter that shows a notice, add that
   parameter's name to `pages.names.NOTICE_QUERIES` (the comment above it says why).
3. Write the template on `base.html`, with every string through `_()` / `_attr()`.
   Run `make update-catalogs` and draft the es-MX text, which a Spanish speaker
   reviews in the PR.
4. Pure-unit tests render it against stubbed API answers (`tests/pages/`); the
   route-coverage tests in `tests/pages/test_page_security.py` and
   `tests/pages/test_browser_session_pages.py` fail until the route has its headers
   and, for a form, its CSRF rule, and
   `tests/auth/test_terms_route_coverage.py::test_every_route_refuses_or_is_listed`
   fails until the route's method and path are added to
   `auth.terms_gate.TERMS_ROUTES_WITHOUT_PRINCIPAL` (the comment above it says why
   page routes are listed there).
5. Add the page's views to `tests/browser/pages_catalog.py` and, if the About page's
   "Pages covered" list names the page, its name to `CLAIM_PAGES` there; run
   `make test-browser BROWSER_ARGS=--update-snapshots`, and review the new snapshots.
6. Look at it in `make demo`, as each role and in both languages; `make
   browser-screenshots` writes a page of every view for a PR's reviewers.
