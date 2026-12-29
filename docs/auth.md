# Authentication

**Purpose.** This document is the reference for the Qiita authentication and authorization surface: the principal model and its DB schema, OIDC and opaque-token verification, scopes and roles, the auth/admin/user endpoints, and the `qiita-admin` CLI. Operational procedures (first deploy, token rotation, AuthRocket realm setup) live under [`docs/runbooks/`](runbooks/) and are linked at the bottom.

> **Integration: AuthRocket LoginRocket Web.** Qiita uses AuthRocket's *LoginRocket Web* hosted-redirect flow (not OIDC PKCE). The OAuth2 Server integration is plan-gated; LoginRocket Web is the available alternative on the current realm tier. JWTs are RS256, JWKS-verified, and consumed by qiita's existing `JwtVerifier` — only the routes around the JWT change. Trade-off accepted: AuthRocket lock-in for the login flow itself; the verifier and resolver code stays portable. See [`runbooks/authrocket-realm-setup.md`](runbooks/authrocket-realm-setup.md).

Qiita authenticates three kinds of principal against the control plane:

- **Human users** — authenticate via AuthRocket OIDC (RS256 JWT, JWKS-verified).
- **Service accounts** — workers and cron jobs, each with their own long-lived opaque bearer token prefixed `qk_`.
- **Anonymous** — no credentials; accepted only on explicitly public endpoints.

The data plane does not perform user authentication. It verifies Ed25519-signed Arrow Flight tickets issued by the control plane — the control plane holds the private signing key; the (publicly reachable) data plane holds only the public key and can verify but never forge.

### Ticket replay

Flight tickets (DoGet/DoPut/DoAction) are Ed25519-signed and time-bounded (`MAX_TICKET_LIFETIME`, ~1h) but **not single-use**: the data plane keeps no consumed-token store, so within its lifetime a captured, still-valid ticket can be replayed. This is a **deliberately accepted risk**: a nonce/consumed-token store would add cross-instance shared state to the intentionally-stateless, horizontally-scaled data plane, and it buys little because every DoAction the data plane dispatches is idempotent or otherwise replay-safe — `fill_lake_genome_idx` fills only NULL `genome_idx` values, in `assembly_membership` and `bin_quality`, so a replay finds none and writes nothing; `sync_reference_exclusion` and `sync_feature_genome` replace a mirror wholesale from the control plane's Parquet, so a replay reloads the same set; `lake_genome_unfilled` only reads; `delete_*` re-delete zero rows when nothing wrote in between (two of them run as a pre-`register-files` replace — `delete_read_mask_block` in `read-mask-block`, `delete_alignment_block` in `align` — so a replay landing *after* that registration drops what it wrote, and `delete_alignment_sample` takes on the same exposure once a workflow adopts it; the token's own expiry, checked on every DoAction body, is what bounds that window for a replayed request; it does not bound a call the data plane already accepted and is still running, whose DELETE can run after the rerun's registration, because a DuckLake transaction reads the snapshot of its first statement), `register_files` recognizes its own replay in `qiita_lake.registered_file`, which its transaction writes a row per file to and nothing deletes from, by the dest name `lake_dest_filename` mints, which is deterministic for the registration (a replay of a committed registration returns it without writing, even once every row was deleted and lake GC removed the files; a replay that finds the files moved but not recorded fails closed, since the earlier call may still be registering them — a call that fails after its moves returns the files to staging unless it cannot confirm that is safe, so that state means a call still running, one the data plane stopped mid-call, one whose error says it kept the files, or one made before that table existed with a file every row of which has since been deleted; a registration made before the table existed is recognized from the catalog instead, while its files are still registered; the control plane resends the payload it recorded before the first call, because the move empties the staging dir — `_register_files_payload` in `runner/_reconstruct.py`), `export_read` re-materializes identical bytes via atomic publish, `count_masked`, `count_doget`, `mask_metrics`, `current_placement_runs` and `membership_fingerprint` are read-only, `mint_phylogeny_edge_id` numbers a tree only when none of its rows is numbered, and DoPut's `create_new` rejects a second write to the same `upload_idx`. That property is enforced in code: the `REPLAY_SAFE_ACTIONS` registry gates the `do_action` dispatcher (`qiita-data-plane/src/flight_service/mod.rs`), so a newly-added action is refused until it is consciously classified replay-safe or given replay protection, and a test pins the registry to the dispatcher's handled arms.

`MAX_TICKET_LIFETIME` (~1h) bounds a single ticket's validity window, **not** a workflow's runtime, so it does not constrain long-running jobs. The control plane mints a fresh, short-lived ticket for each Flight operation immediately before that operation runs — a multi-hour SLURM step never holds one ticket across its whole duration, and the control-plane runner re-mints on demand (and retries transient Flight errors). The cap exists to limit the blast radius of a leaked ticket, and it is generously above any single DoGet/DoPut/DoAction round-trip.

## Schema

Auth extends the existing `qiita.principal` table (introduced by `20260423000000_principals.sql`) rather than creating a parallel users table. The driving invariant is **"every user is a principal, but not every principal is a user."**

### Subtypes of `principal`

`qiita.user` and `qiita.service_account` are 0..1 subtypes of `principal`, sharing its identifier:

```sql
qiita.user (
    principal_idx  BIGINT PRIMARY KEY REFERENCES qiita.principal(idx),
    email          CITEXT NOT NULL UNIQUE,
    affiliation, address, phone, receive_processing_emails, orcid,
    profile_complete BOOLEAN GENERATED ALWAYS AS (...) STORED,
    ui_language, ui_color_scheme, ui_density,  -- TEXT NOT NULL DEFAULT '' + CHECK; '' = not set
    ui_show_cli_commands BOOLEAN NOT NULL DEFAULT false,
    ui_preferences_settled_at TIMESTAMPTZ,  -- when PATCH /user/me fill_empty ran, or a PATCH without it first wrote a UI setting; NULL until then
    created_at, updated_at
)

qiita.service_account (
    principal_idx  BIGINT PRIMARY KEY REFERENCES qiita.principal(idx),
    name           TEXT NOT NULL UNIQUE,
    description, created_at
)
```

The PRIMARY KEY = FK to `principal(idx)` enforces both invariants for free: every subtype row points at a real principal, and at most one subtype row exists per principal. A bare principal with no subtype row is legal and represents an actor that cannot authenticate (e.g., the system principal at `idx=1`, or a PI imported from an external system).

A principal is **at most one** of `{user, service_account}`. A BEFORE INSERT trigger (`tg_principal_subtype_exclusion`) raises if either subtype is inserted for a `principal_idx` that already has the other. The trigger calls `pg_advisory_xact_lock(NEW.principal_idx)` first to serialize concurrent INSERTs across both subtype tables — without it, two parallel transactions inserting opposing subtypes for the same `principal_idx` could each pass their EXISTS check and both succeed.

Both subtypes contain `CHECK (principal_idx <> 1)` to keep the system principal bare.

### System principal (sentinel)

`idx=1` is seeded by the auth migration with `display_name='system'`, `system_role='system_admin'`, `created_by_idx=1` (self-reference via the deferred FK). It cannot have a `user` or `service_account` row, cannot hold tokens, cannot be `disabled` or `retired` (`principal_system_principal_always_active` CHECK), and cannot authenticate. It exists to:

- Backfill pre-auth historical FKs (`references.created_by_idx` was migrated from a UUID column to `principal(idx)`).
- Serve as the audit-log "actor" for system-generated events (e.g., automatic token revocation on retirement).

### Status: `disabled` / `retired`

`principal.retired` (BOOLEAN, terminal) was introduced by `20260423000000_principals.sql`. The auth migration adds `principal.disabled` (BOOLEAN, reversible) plus `disabled_at`, `disabled_by_idx`, `disable_reason` audit columns. Two CHECK constraints govern them:

- `principal_disabled_consistent` — `disabled=true` requires the audit columns; `disabled=false` requires them all NULL.
- `principal_not_both_disabled_and_retired` — they are mutually exclusive.

Auth-layer behavior: login and token-use are rejected when **either** flag is true. Retiring a principal triggers automatic revocation of all their active `api_token` (`tg_revoke_tokens_on_retire`). Disabling does **not** revoke tokens — admins can bulk-revoke separately if needed.

### `api_token`

Single FK to `principal(idx)` — there's no separate user/service token table. `token_hash BYTEA UNIQUE` stores SHA-256 of the plaintext; the partial index `api_tokens_hash_active` (where `revoked_at IS NULL`) keeps the active-token lookup hot. `scopes TEXT[]` carries per-token capability.

`origin TEXT NOT NULL` (CHECK `api_token_origin_check`; Python twin `TokenOrigin` in `qiita_common.auth_constants`, whose docstring says what selects on it) records which mint path produced the token:

| `origin` | Minted by |
|---|---|
| `cli` | `/auth/handoff`'s CLI branch (`qiita login` / `qiita-admin login`), and `POST /auth/pat` |
| `browser` | `/auth/handoff`'s browser branch: a browser session, held in the `__Host-qiita_session` cookie ([Browser session](#browser-session)) |
| `service` | `POST /admin/service-account` |

`csrf_value TEXT` holds a browser session's CSRF value, which a request authenticated by its session cookie must echo; the CHECK `api_token_csrf_value_browser_only_check` (`(origin = 'browser') = (csrf_value IS NOT NULL)`) sets it on exactly the `browser` tokens. `auth.token.mint_browser_token` is the only mint of a `browser` token: it gives the token its CSRF value and the session lifetime, and returns a `BrowserToken` (the plaintext, `token_idx`, the CSRF value and `expires_at`); `auth.token.mint_api_token` refuses `origin=browser`.

A token minted without a named origin is a user's `cli` or a service account's `service`. The trigger `api_token_fill_origin` (function `qiita.api_token_origin_for_principal`) applies that rule to an insert that leaves `origin` NULL, which is what code that predates the column does: the old code still running between `make migrate` and the restart. The trigger fails for a principal that is neither. An insert that names an `origin` keeps it, as `auth.token.mint_api_token` does. The migration that added the column backfilled the existing tokens by the same rule, so it refuses to run while a token belongs to a principal that is neither. A change of `system_role` revokes the principal's `browser` tokens, through `PATCH /admin/principal/{idx}/system-role` and `qiita-admin set-system-role` alike, with one `token_revoke` event each (`reason: system_role_change`).

### `auth_event`

Append-only audit log. BEFORE UPDATE and BEFORE DELETE triggers raise on any mutation attempt — the only legal write is INSERT. `event_type` is a discriminator string (no ENUM, so new values can be added without a migration). `principal_idx` and `actor_principal_idx` (admin-on-behalf-of) both FK to `principal(idx)`; `detail JSONB` carries event-specific context.

### `terms_acceptance`

One row per (user, terms-of-use version) the user accepted: `principal_idx`
(FK to `qiita.user`, ON DELETE CASCADE), `version` (the terms file's version
line), `accepted_at`; primary key `(principal_idx, version)`. Accepting the
terms also confirms ENA's access-and-benefit-sharing statement, a section of the
same file, so one row records both. Written by `POST /api/v1/terms/acceptance`
together with a `terms_accept` `auth_event` (`detail.version`); read by the
terms gate when a human calls a route that resolves a principal and does not
answer them as the caller ([Terms of use](#terms-of-use)).

### Reuse of `qiita.set_updated_at()`

`qiita.user.updated_at` is maintained by the shared `qiita.set_updated_at()` trigger function defined in `20260423000001_studies.sql`, attached as `user_set_updated_at`.

## Principal model

Every authenticated request resolves to a typed `Principal`:

```python
class Principal:           # base; default capability methods return False
    def has_role(role) -> bool
    def has_role_at_least(role) -> bool
    def has_scope(scope) -> bool

@dataclass(frozen=True, slots=True)
class HumanUser(Principal):       # has a row in qiita.user
    principal_idx, email, system_role, scopes, profile_complete, disabled, retired

@dataclass(frozen=True, slots=True)
class ServiceAccount(Principal):  # has a row in qiita.service_account
    principal_idx, name, scopes, disabled, retired

@dataclass(frozen=True, slots=True)
class Anonymous(Principal):       # no Authorization header
```

- `has_role(role)` is exact match; `has_role_at_least(role)` walks the `system_role` ordering (`user < wet_lab_admin < system_admin`). `ServiceAccount` always returns `False` for both — services don't fit the human hierarchy.
- `has_scope(scope)` is membership in the principal's `scopes` frozenset (token scopes for token-resolved principals, role-implied ceiling for OIDC-resolved principals).

### Resolver dispatch (`auth.principal.get_current_principal`)

| Credential | Path | Behavior |
|---|---|---|
| no `Authorization` header, no session cookie | — | returns `Anonymous()` |
| no `Authorization` header, the `__Host-qiita_session` cookie | session | counts only when the `X-Qiita-CSRF` header carries the session's CSRF value, on every method (GETs included, so the API docs' "Try it out" never runs on the cookie): `verify_api_token` with `origin=browser` → `HumanUser`. A cookie that does not count (no or a wrong header, a revoked, expired or idle session, a token of another origin) is `Anonymous()`, never a 401 |
| non-Bearer `Authorization` | — | 401 `unsupported authentication scheme` |
| `Bearer ` (empty) | — | 401 `empty bearer credential` (an empty bearer is rejected, not treated as anonymous) |
| `Bearer qk_...` | token | `verify_api_token` → load principal subtype → `HumanUser` or `ServiceAccount` |
| `Bearer eyJ...x.y.z` | OIDC | `JwtVerifier.verify` → upsert / load → `HumanUser` |
| anything else | malformed | 401 |

A request with an `Authorization` header is authenticated by it alone and never falls back to the session cookie. The resolver returns `503` if a JWT-shaped bearer arrives but the OIDC verifier is not configured (e.g., `AUTHROCKET_*` env vars missing in dev). This is the fail-fast point referenced in the OIDC section above.

`get_current_principal` passes a resolved `HumanUser` through the terms gate before returning it ([Terms of use](#terms-of-use)); `resolve_principal` is the resolver on its own.

### First-login (OIDC), races, and email drift

On a JWT for a previously-unseen `(iss, sub)`, the resolver creates a `principal` row, a `qiita.user` row, and a `qiita.user_identity(iss, sub) → principal_idx` row in one transaction, then writes an `oidc_create_principal` audit event. Two race outcomes are handled:

- **Concurrent first-login for the same `(iss, sub)`** — depending on insert order, either the `user_identity_pkey` or the `user_email_key` UNIQUE constraint trips first under timing. The handler doesn't dispatch on constraint name (fragile); on **any** unique violation in the create path, it re-reads `user_identity` for our `(iss, sub)`. If a row exists, the winner created our identity and we return their `principal_idx`. If no row exists, this is a true email collision (different identity claiming an already-used email) — the handler emits an `oidc_create_principal_email_conflict` audit event with `attempted_email_sha256` (cleartext NOT logged) and returns `409`.

- **Email drift** on a repeat OIDC login (same `(iss, sub)`, JWT email differs from stored): try `UPDATE qiita.user.email`. If it succeeds, emit `email_drift` event with `outcome="updated"` and the from/to cleartext (the principal's own email — they can read it). If it collides with another user's email, no-op and emit `email_drift` with `outcome="collision"` and `attempted_email_sha256` (cleartext NOT logged so cross-user audit reads can't trivially harvest the colliding email).

### Disabled / retired

The resolver refuses to construct a `HumanUser` / `ServiceAccount` for a principal where `disabled=true` OR `retired=true` — both paths (token verify and OIDC upsert) check this. `verify_api_token` already filters tokens by these flags at the SQL level; the OIDC path checks at upsert / re-read time. There is no bypass.

## Terms of use

The terms of use live in one file, shipped as control-plane package data
(`qiita_control_plane/terms/terms-of-use.md`): a version line on its first line,
then three marked sections — the terms, ENA's access-and-benefit-sharing (ABS)
statement, and the notice for data users. The control plane reads it once at
startup (`qiita_control_plane.terms`), so a wording edit reaches users with the
deploy and restart that ship it; a new version line asks every user to accept
again. `make preflight` and `make verify-deploy` check the file
([`runbooks/redeploy.md`](runbooks/redeploy.md)).

**Acceptance.** A human accepts the current version, which also confirms the ABS
statement, through `POST /api/v1/terms/acceptance` (CLI: `qiita terms accept`, or
the prompt after `qiita login` / `qiita-admin login`). `GET /api/v1/terms` serves
the full text of the terms with the statement and the notice, without a token
(CLI: `qiita terms show`). `whoami` reports
`terms_acceptance`: `accepted`, `not_accepted`, or `terms_unavailable`.

**The gate.** Until a human has accepted the current version, every route the
gate covers answers them 403 with a detail naming `qiita terms accept` (403, not
401, so the CLI's advice for a 401 to log in again does not loop), admins
included. The gate covers every route that resolves a principal except those
listed in `auth.terms_gate` (`TERMS_ROUTE_EXCEPTIONS`,
`TERMS_ROUTES_WITHOUT_PRINCIPAL`): whoami, the acceptance route, the token list
and token revocation answer as the caller; the anonymous-OK reads (references,
prep protocols, missing-value reasons, global-field terms, the public study list
and the study read by handle) answer as an anonymous caller; and the terms read, `POST /auth/pat` and the sign-in routes
resolve no principal at all. `POST /auth/pat` can mint a token before the user
accepts; that token is refused like any other until they do. Service accounts
are never asked. Work that does not go through a user's own request is not
gated, because it never passes through `get_current_principal`: tickets already
running, follow-ons the runner submits in-process (`follow_on.py`, which loads
the originator with `load_human_user`), ENA import batches already accepted
(`ena_import/batch.py`, likewise) and the ticket digest (`notify/`). Nor is a
Flight ticket minted before a new terms version took effect: the data plane does
not consult the gate, so the ticket can start a `DoGet` until it expires, plus the
clock-skew tolerance (the data plane refuses an expiry further out than
`MAX_TICKET_LIFETIME` and accepts a ticket up to `CLOCK_SKEW_TOLERANCE` past its
expiry, both set in `qiita-data-plane/src/auth.rs`), and a stream already started
runs to its end. A
route-coverage test (`tests/auth/test_terms_route_coverage.py`) fails on a route
that neither refuses nor is listed.

**Terms unavailable.** If the file is missing, unreadable, has no version line or
lacks a section, the control plane still starts and logs the cause and the path.
Every route the gate covers then refuses every human with a detail giving
`CONTACT_EMAIL`, and the two terms routes answer 503.

## API tokens

Opaque bearer tokens used by both human PATs and worker service-account tokens. Format:

```
qk_<43 url-safe base64 chars without padding>
```

- Prefix `qk_` ("qiita key") makes leak scanners and grep useful.
- 43-char body is `secrets.token_urlsafe(32)` — 32 random bytes, 256 bits of entropy.
- Total length 46 chars.
- The DB stores `SHA-256(plaintext)` in `qiita.api_token.token_hash` (`BYTEA UNIQUE`). Plaintext is shown exactly once at mint time and never logged.

### Mint (`auth.tokens.mint_api_token`)

```python
plaintext, token_idx = await mint_api_token(
    pool,
    principal_idx=...,
    label="my-laptop",
    scopes=["self:profile", "self:token", "reference:read"],
    origin=TokenOrigin.CLI,  # the mint path; see `api_token` above
    expires_at=None,  # or a tz-aware datetime
)
```

Validates every requested scope against `auth.scopes.VALID_SCOPES` and `origin` against `TokenOrigin` (raises `ValueError` on either unknown), and raises `ValueError` for `origin=browser`. `mint_browser_token(pool, principal_idx=..., label=..., scopes=...)` mints a session's token, with `expires_at` `BROWSER_SESSION_LIFETIME` (8 hours) from now, and returns its plaintext, `token_idx`, CSRF value and expiry. Surfaces a token-hash collision as `RuntimeError` rather than silently shadowing — collision is astronomically unlikely with 256 bits of entropy, but the principle is "fail loudly."

### Verify (`auth.tokens.verify_api_token`)

```python
verified = await verify_api_token(pool, plaintext, origin=None, record_use=True)
# → VerifiedToken(principal_idx, token_idx, scopes, origin, csrf_value) | None
```

Returns `None` for any rejection condition: malformed prefix or length, no matching active row (`revoked_at IS NULL`), token expired, owning principal `disabled`/`retired`, a `browser` token whose last use (`COALESCE(last_used_at, created_at)`) is older than `BROWSER_SESSION_IDLE_LIMIT` (30 minutes), or, when `origin` is given, a token of another origin (the session cookie passes `browser`). Every condition sits in the one query's WHERE clause, so the idle check reads the `last_used_at` written before this request, and it applies to a session cookie and to a page's in-process bearer call with the same token alike. Side effect on success: unless `record_use` is False, schedules a fire-and-forget `record_token_use` via `asyncio.create_task` to advance `last_used_at`. A request that carries the `X-Qiita-Refresh` header (a page's background refresh) records no use, so a page left refreshing reaches the idle limit. Verify never blocks on the `last_used_at` write — the helper catches `asyncpg.PostgresError` and logs a warning.

### Last-used coalescing (`auth.tokens.record_token_use`)

```sql
UPDATE qiita.api_token SET last_used_at = now()
 WHERE token_idx = $1
   AND (last_used_at IS NULL OR last_used_at < now() - $2::interval);
   -- $2 = LAST_USED_AT_COALESCE_INTERVAL (one minute)
```

Coalesces to ≤1 write per token per `LAST_USED_AT_COALESCE_INTERVAL` via the predicate, so `last_used_at` can trail the latest request by up to that interval. For a `cli` or `service` token it is observability. For a `browser` token it is also the idle clock that verify reads; a failed write is absorbed (logged), which can only end a session early, never extend one.

## OIDC verification

Human users authenticate via AuthRocket. JWTs are RS256-signed; the verifier fetches the public key from the realm's JWKS endpoint via PyJWT's `PyJWKClient`, which caches in-memory and refreshes automatically when it encounters an unknown `kid` (so AuthRocket key rotation never needs a redeploy).

The verifier is split into two layers:

- **`auth.oidc.JwtVerifier`** — pure. Takes `jwks_url`, `issuer`, `audience` (optional), `leeway_seconds`. Tests exercise this directly against a local JWKS harness.
- **`auth.oidc.AuthRocketVerifier`** — config-bound subclass. `from_settings(settings)` raises `RuntimeError` if any of `AUTHROCKET_ISSUER` / `AUTHROCKET_JWKS_URL` is missing — fail-fast at FastAPI lifespan, no silent run-with-auth-disabled. `AUTHROCKET_AUDIENCE` is *optional*: LoginRocket Web realms emit tokens without an `aud` claim, and the verifier skips audience binding when it's unset.

### What `verify(token)` checks

| Check | Mechanism |
|---|---|
| Signature | PyJWT against the JWKS-fetched key matching the JWT's `kid`, algorithm pinned to RS256 (HS256 / `none` rejected) |
| `exp` | within `leeway_seconds` (default 30s) |
| `iss` | exact match to configured issuer |
| `aud` | when `AUTHROCKET_AUDIENCE` is set, must contain the configured audience (string or list — both accepted). Skipped on LoginRocket Web realms (no `aud` claim emitted; the realm's JWKS is the trust boundary). |
| `email`, `sub` | present and non-empty strings |
| `auth_time` | optional; surfaced on `OIDCIdentity` if present, else `None`. Not used as a freshness anchor — see "Login flow" below. |

`email_verified` is **not** strict-checked. AuthRocket realms enforce email verification at signup as policy (see [`runbooks/authrocket-realm-setup.md`](runbooks/authrocket-realm-setup.md)); the verifier trusts that policy rather than re-checking the claim, since LoginRocket Web tokens omit it entirely.

On success, returns `OIDCIdentity(issuer, subject, email, auth_time, raw_claims)`. On any failure, raises `auth.oidc.InvalidJwt` with a static error message — token contents and claim values are never embedded in exception messages.

### Configuration

`Settings.from_env()` reads:

- `AUTHROCKET_ISSUER` (required for verifier construction; for AuthRocket SaaS realms this is the canonical `https://authrocket.com`, **not** the loginrocket subdomain — the subdomain is the *endpoint*, not the issuer)
- `AUTHROCKET_JWKS_URL` (defaults to `{issuer}/connect/jwks` if unset; for LoginRocket Web set to the realm's `https://<realm>.loginrocket.com/connect/jwks`)
- `AUTHROCKET_AUDIENCE` (optional; leave unset for LoginRocket Web)
- `AUTHROCKET_LOGINROCKET_URL` (required for `/auth/login`; the realm's `https://<realm>.loginrocket.com` base URL)
- `AUTHROCKET_JWT_LEEWAY_SECONDS` (default 30)
- `AUTHROCKET_PAT_MAX_AUTH_AGE_SECONDS` (default 300; consumed by the legacy `POST /auth/pat` freshness check; the new `/auth/handoff` flow uses the cookie-anchored window below)
- `QIITA_TOKEN_DEFAULT_TTL_DAYS` (default 90; consumed by PAT mint)
- `QIITA_ENDPOINT_URL` (qiita's externally-resolvable URL. Required for `/auth/login`, which builds the `redirect_uri` AuthRocket bounces back to from it, and for `GET /api/v1/terms`, which builds `terms_url` from it and answers 503 without it; the CLIs read that route to accept the terms and to write an export's data-user notice, so both fail too. `make preflight`'s `endpoint-url` row fails when `control-plane.env` does not set it.)
- `AUTH_HANDOFF_FRESHNESS_SECONDS` (default 60; cookie window for `/auth/login` → `/auth/handoff`)
- `CLI_LOGIN_CODE_TTL_SECONDS` (default 30; one-time code TTL for the CLI loopback exchange)

These fields are *optional* on `Settings` so non-auth tests don't have to set every `AUTHROCKET_*` env var. Required-ness is enforced at `AuthRocketVerifier.from_settings` time and at request time on the routes that consume them.

## Login flow

Qiita's login flow uses AuthRocket's LoginRocket Web hosted-redirect path. The user-facing entry point is `GET /auth/login`, which sets a signed login cookie (`__Host-qiita_login_state`) and redirects to the realm's hosted login UI with the return address `/auth/handoff?n=<value>`. After successful authentication, AuthRocket bounces back to `GET /auth/handoff?n=<value>&token=<JWT>`. The handoff route verifies the cookie (signature, freshness, `n`), verifies the JWT, runs the standard OIDC resolver upsert, and mints a PAT of origin `cli` for the CLI or a browser session of origin `browser`. A browser sign-in may name the page to return to, `/auth/login?next=<path>`; the cookie carries it when it is a path on this host that a page answers (`pages.return_path.safe_return_path`: not an absolute URL, `//host`, `/\host` or their percent-encoded forms) and drops it otherwise.

```
                  GET /auth/login (sets signed cookie carrying n)
   user ─────────────────────────────► qiita ─────► 302 to AuthRocket
   user ──── login UI on AuthRocket ───────────► (interactive auth)
                                                      │
              GET /auth/handoff?n=<value>&token=<JWT> │
   user ◄────────────────────────────── AuthRocket  ◄─┘
                       │
   user ──────────────►│ qiita: verify cookie (signature, freshness,
                       │        n matches the query's),
                       │        verify JWT (sig/iss/exp),
                       │        upsert principal/user/identity,
                       │        mint a token
                       ▼
   browser flow:  set __Host-qiita_session on a 200 page that moves on (meta
                  refresh) to the cookie's `next` (or /), or to
                  /terms/accept?next=<path> before the terms are accepted; why not
                  a redirect: `pages.sign_in.render_sign_in_continue`
   CLI flow:      302 to http://127.0.0.1:<port>/?ot_code=<plaintext>
                  (CLI's loopback captures it; POSTs to /auth/cli-exchange)
```

**Why a server-side cookie for freshness, not `auth_time`.** AuthRocket's LoginRocket Web emits the same JWT across cached browser sessions — the JWT's `iat`/`auth_time` reflect the *first* interactive login on that session, not the most recent. To make sure each `/auth/handoff` is anchored to a fresh interactive event, qiita sets a signed cookie carrying a millisecond timestamp at `/auth/login`, then enforces `now - cookie.timestamp ≤ AUTH_HANDOFF_FRESHNESS_SECONDS` at `/auth/handoff`. The cookie is HMAC-signed with `LOGIN_COOKIE_SECRET_KEY` (a control-plane-only secret, distinct from the Flight-ticket signing key), `HttpOnly; Secure; SameSite=Lax; Path=/`, and cleared (set with `Max-Age=0`) when the handoff succeeds, so a replayed redirect URL does not re-trigger the flow. Which refusals also clear it is under **Refusals** below. See `auth.handoff` for the helpers.

**Binding the JWT to the browser that started the sign-in (`n`).** Nothing in the JWT says which browser asked for it, so without a binding a handoff would accept any valid JWT beside any fresh login cookie: a page could send a victim's browser to `/auth/handoff` with a JWT for the attacker's own account. `/auth/login` therefore puts a random value (`n`) both in the signed cookie and in the return address it hands AuthRocket, which keeps the query and appends `&token=` (`docs/runbooks/authrocket-realm-setup.md`). When a login cookie is present, the handoff refuses unless the address's `n` equals the cookie's (constant-time compare), before it reads the JWT. An attacker cannot read the victim's HttpOnly cookie, so cannot supply its `n`. With no login cookie the handoff takes the no-cookie path below (a 302 to `/auth/login` that mints nothing), which also covers a remembered return address with an old `n`.

**Cookie name.** The login cookie is `__Host-qiita_login_state`. `LOGIN_COOKIE_NAME` in `auth/handoff.py` says why the name has the `__Host-` prefix; `_LOGIN_COOKIE_TRANSPORT` in `routes/auth.py` says what the prefix requires of the cookie. The handoff reads only the prefixed name; a cookie under the plain name `qiita_login_state` is ignored.

**Refusals.** A refusal by the login-cookie checks answers by branch, and the branch is read from the cookie only when the server trusts its payload. On the CLI branch a `stale`, `missing_n` or `mismatched_n` refusal answers the static `401 {"detail": "login session invalid or expired"}`. On the browser branch a `stale` cookie gets a page saying the sign-in took too long, whose "Sign in again" goes back to `/auth/login` with the cookie's `next`; a `missing_n` or `mismatched_n` gets a page saying the sign-in could not be completed, whose "Sign in again" carries no `next`. A `forged` or `future_dated` cookie has no payload the server trusts, so no branch: it gets the "could not be completed" page on either. Both pages are 401s rendered as pages (`pages.sign_in`): the request's page language (with a live browser session in the request, chosen as on that session's pages), the pages' layout, Content-Security-Policy and headers. A handoff that passes them can still answer `400` (`missing token query parameter`), `401` (`invalid jwt`; `principal disabled or retired` for a disabled or retired user; `user record not found for principal` for a linked identity with no user row), `409` (`email already linked to a different identity`, a first sign-in whose email another identity holds) or `500` (`OIDC resolver returned non-human principal`); those answers keep the login cookie. The control plane's log line `login handoff refused: refusal=<r> reason=<text>` names the check: `forged` (bad signature, or a malformed cookie or payload; also what a sign-in in flight across a `LOGIN_COOKIE_SECRET_KEY` rotation is logged as), `stale` (genuine, older than `AUTH_HANDOFF_FRESHNESS_SECONDS`), `future_dated` (genuine, dated after the server's clock), `missing_n` (the return address carries no `n`) or `mismatched_n`. The signature is checked first, so `stale` and `future_dated` are reported only for a cookie this server signed. A `forged`, `stale` or `future_dated` refusal also clears the login cookie; a `missing_n` or `mismatched_n` refusal leaves it (why: `_REFUSALS_THAT_CLEAR_THE_COOKIE` in `routes/auth.py`). For what a `missing_n` on every sign-in means, see [the realm setup runbook](runbooks/authrocket-realm-setup.md#2-app-or-login-url-optional).

`/auth/login` always appends `&prompt=login` to the AuthRocket URL. AuthRocket honors it (shows the login form) even when a session is cached — this is independent of the JWT-reuse behavior above and is what blocks "logged-in browser walked away → attacker pivots."

**CLI flow.** This is the same browser-handoff pattern used by `gh auth login` and the `claude` CLI — the CLI opens a browser, the user authenticates, and the credential lands back in the CLI's hands. When `qiita-admin login` invokes `/auth/login?cli=1&port=N`, the cookie carries `cli=true` and the loopback port. The handoff branches on `cli`: it generates a one-time code, inserts the freshly-minted PAT plaintext into `qiita.cli_login_code` keyed by `SHA-256(ot_code)`, and redirects the browser to `http://127.0.0.1:<port>/?ot_code=<plaintext>`. The CLI's loopback HTTP server captures the code and POSTs it to `/auth/cli-exchange`, which atomically consumes the row (`UPDATE … SET consumed_at = now() WHERE consumed_at IS NULL RETURNING …`) and returns the PAT plaintext exactly once. TTL on `cli_login_code` is `CLI_LOGIN_CODE_TTL_SECONDS` (30s by default) — short enough that an intercepted code dies almost immediately.

`/auth/cli-exchange` returns `404` for any of: unknown code, expired code, already-consumed code. Conflating these prevents an attacker walking ot-code values from distinguishing "wrong" from "right but redeemed."

## Browser session

The web pages' sign-in is the handoff's browser branch above; the GUI has no login form of its own. It mints a `browser` token (`mint_browser_token`) carrying the user's full role ceiling, and sets it in `__Host-qiita_session`: `HttpOnly`, `Secure`, `Path=/`, no `Domain`, `SameSite=Strict`, `Max-Age` the session's lifetime. A link from another site or from email arrives without it, and gets the page's anonymous view or the sign-in. A browser sign-in started from a browser that holds a live session revokes that session's token in the transaction that mints the new one, when both are the same user's, with a `token_revoke` event (`reason: session_replaced`); `/auth/login` carries the old token's `token_idx` to the handoff in the login cookie (`auth.handoff.LOGIN_REPLACES_KEY` says why there).

- **Limits.** Absolute: `BROWSER_SESSION_LIFETIME` (8 hours), the token's `expires_at`. Idle: `BROWSER_SESSION_IDLE_LIMIT` (30 minutes), in verify (above). The server enforces both; the cookie's `Max-Age` only matches the first. Pages rendered for a session carry an idle warning (`static/pages/session.js`) that takes both values, and `LAST_USED_AT_COALESCE_INTERVAL`, from the page; its "Stay signed in" posts to `POST /stay-signed-in`. The pages' CSRF check verifies the session cookie before the handler runs (`pages.csrf`, through `pages.session.load_page_viewer`), and that verify records the use; the handler then makes an in-process `GET /auth/whoami` with the session's token to answer whether the session still lives, and writes nothing itself.
- **Where the cookie counts.** On `/api/v1`, only with the `X-Qiita-CSRF` header carrying the session's CSRF value ([Resolver dispatch](#resolver-dispatch-authprincipalget_current_principal)); a cookie-only call is anonymous. On a page, as the session (`pages.session`). A token of another origin in the cookie is no session.
- **CSRF.** Every request on a page path with a method other than GET, HEAD or OPTIONS must carry the browser's CSRF value in its `csrf_token` form field or `X-Qiita-CSRF` header (`pages.csrf`, a middleware no page route can skip): the session's value, or, without a session, the random value in the anonymous preferences cookie `__Host-qiita_prefs`. A request authenticated by an `Authorization` header is not checked, as before. A form posted after the session it was rendered for ended (revoked, expired or idle; the request still carries the session cookie) is not shown the 403 page: a sign-out form signs the browser out as `POST /logout` does, and any other form processes nothing, drops the session cookie and goes to sign in, coming back to the form's return page (`pages.csrf`).
- **Pages call the API as the user.** A page handler calls `/api/v1` in process with the session's token as `Authorization: Bearer` (so those calls are bearer requests), and forwards `X-Qiita-Refresh` when its own request carries it. Until the user accepts the current terms the pages render their anonymous view and call the API without the token; the pages with no anonymous view send the user to `/terms/accept?next=<path>`.
- **Anonymous settings fill the profile once.** The language, color scheme and density in `__Host-qiita_prefs` fill the profile's empty settings once per user (`PATCH /user/me` with `fill_empty`; the rule and its reason are at `routes.user._fill_empty`). The pages send it (`pages.session.merge_preferences_once`) before the handler of the first GET of a full page after the user has accepted the current terms, however they accepted (`pages.routing.PageRoute`; the rule is at `pages.routing.sends_profile_fill`), and `POST /settings` sends it before its own `PATCH /user/me`. While `ui_preferences_settled_at` is null the Settings form preselects the values the page renders with (the profile's where set, else the cookie's) and posts all of them. After a fill that succeeded or answered 409, `POST /settings` writes only the fields the form sent. After a fill that failed with any other answer, it writes every UI setting: the fields the form sent, and the ones it left out (the header's language switch sends only the language) with the values the page renders with, which include the cookie's. `pages.settings._save` gives the reason for each case. When the profile could not be read, `GET /settings` says so instead of showing the form, and `POST /settings` (the header's language switch included) writes nothing and answers 503 with the same message. A `PATCH /user/me` that writes a UI setting sets `ui_preferences_settled_at` too (`routes.user.patch_me`), so once a user has set one themselves, in a page or with `qiita profile set`, no fill runs: not on the page `POST /settings` redirects to, even when the fill before the save failed, and not later. Any other POST page route (`POST /logout`, `POST /stay-signed-in`, `POST /settings/sign-out-all-browsers`, …), a HEAD, a fragment route (`pages.routing.page_fragment`), the pages' CSRF check and an error page that no page route renders (a 404 for a path no route answers) send nothing. A 409 there means the stamp was set after the page read the profile (another request filled, or the user set a UI setting). The page then reads the profile again; when that read fails, the page renders from the profile it read before the fill, and the cookie no longer applies. `GET /settings` then shows no form (`pages.settings._render` says why), and `POST /settings` in that case writes only the fields the form sent; a failed save's page renders in the language that applies after the 409.
- **Which settings a page uses.** Language: the profile's, then, while `ui_preferences_settled_at` is null (neither the fill has run nor the user has set a UI setting) or the profile could not be read, the cookie's, then `Accept-Language`. Color scheme and density follow the same order, with the device's scheme and the default density last. Once `ui_preferences_settled_at` is set, or the page's fill answered 409, the cookie is not read for a signed-in page, and a setting left `''` follows the browser or the default (`pages.session.PageViewer.profile_only` says why). Before acceptance (the anonymous view) no profile is read: the cookie, then `Accept-Language`.
- **Sign-out.** `POST /logout` revokes the session's token through `POST /auth/token/revoke-current`, clears `__Host-qiita_session` and `__Host-qiita_prefs` by name with the attributes they were set with, sends `Clear-Site-Data: "cache", "storage"`, and goes to `/`. `POST /settings/sign-out-all-browsers` (after a confirmation page) revokes every `browser` token of the user's through `POST /auth/token/revoke-all?origin=browser` and answers the same way. A change of system role revokes the user's `browser` tokens (`api_token` above), which ends their sessions.

## Scopes and roles

Defined in `auth.scopes`. Two ceilings:

- **`ROLE_IMPLIED_SCOPES`** — hierarchical, per `system_role`. Each entry is the **full** ceiling, not the increment, with `system_admin ⊇ wet_lab_admin ⊇ user`. Future readers don't have to chase inheritance to know what role X can do.
- **`SERVICE_ACCOUNT_SCOPE_CEILING`** — flat, non-inherited. Workers don't fit the human hierarchy; admin-mint of a service-account token must spell out scopes explicitly within this set. Includes worker-only scopes like `feature:mint`, `ticket:doget`, and `sequence_range:mint` — these are deliberately absent from every role ceiling so a human PAT can't carry them.

The hierarchical claim is enforced by a unit test (`test_role_ceilings_are_hierarchical`) that asserts `user ⊊ wet_lab_admin ⊊ system_admin` strictly. If that test ever fails, the inheritance contract is broken and downstream guards become unsound.

`reference:exclusion:write` (curate the global reference blocklist, and flag contigs of a host reference as not-host) is a **`system_admin`-only** scope — added to the `system_admin` ceiling alone, mirroring `reference:delete`, so a wet_lab_admin can load references but not mask genomes/features globally or decide what a host reference depletes. Reading a reference's blocks and flags rides the existing `reference:read`.

`alignment:doget` (mint a Flight DoGet ticket for an alignment cohort you name yourself) is on **every** role ceiling, unlike the worker scopes above, and is deliberately **absent** from `SERVICE_ACCOUNT_SCOPE_CEILING` — the mirror image of `ticket:doget`. On the alignment surface the two carry the same data and different trust models (`ticket:doget` additionally opens surfaces this one never reaches — `Scope.TICKET_DOGET` enumerates them): `ticket:doget` signs a cohort the control plane read out of a work ticket, which the runner resolver validated at submit; `alignment:doget`'s route has no such upstream, so it authorizes the caller's cohort per sample (`filter_prep_samples_caller_can_read` at `Tier.VIEWER`) before signing. Because that per-study check is the real boundary *for a plain user*, the role does not need to be one — hence every ceiling. Note the limit of that argument: `wet_lab_admin` and `system_admin` sit at or above the cohort gate's bypass role, so their cohort is returned whole with no per-study lookup and the 403 cannot fire. For those two the role *is* the boundary. Splitting them is what keeps a human PAT off the worker path and a worker off the human one, so a single data-plane surface never has two validation paths.

`assembly:doget` (mint a Flight DoGet ticket for ONE assembly run's contigs, naming the run yourself) rests on `alignment:doget`'s argument unchanged, and lands in the same place: on **every** role ceiling and absent from `SERVICE_ACCOUNT_SCOPE_CEILING`. It widens *who* may ask for an assembly's contigs — the two sequence surfaces (`assembled_sequence` / `assembled_sequence_chunks`) and the signed filter are the service route's, and `Scope.TICKET_DOGET` already classes an assembled contig as not raw human/host reads. It also signs one surface the service route does not: `bin_quality`, the run's per-subject CheckM rows, whose privacy argument is on the data plane's `ALLOWED_TABLES` entry. The one thing specific to it: its route checks per-study access **before** existence, inverting the alignment mint's ladder, because the thing that may not exist here is `(this prep_sample, this run)` — answering 404 first would tell a caller whether a prep_sample they cannot read was assembled. The run's capped JSON `feature_idx → genome_idx` map beside it is not a ticket and sits at `prep_sample:read`: it returns identifiers and provenance, no sequence. Its uncapped form, `POST .../genome-map/doget`, is a pair of tickets (the run's `assembly_genome_map` and its `bin_quality`) and sits at `assembly:doget`, the scope that opens `bin_quality` to a human.

`admin:translation_read` (read the missing-translations report, `GET /admin/translation`) is on the `wet_lab_admin` and `system_admin` ceilings only, and on no service ceiling. A token carries its mint-time scopes intersected with the live ceiling, so an admin's token minted before this scope existed lacks it: they run `qiita-admin login` again before `qiita-admin translation list`.

`read_masked:export` (the masked-read export: its roster, `GET /read-masked/export`, which names each prep_sample that it lists for export by its mask-kind `QM`, and a Flight DoGet ticket on `read_masked` for one `QM`) lands where `alignment:doget` does: on **every** role ceiling and absent from `SERVICE_ACCOUNT_SCOPE_CEILING`. `Scope.READ_MASKED_EXPORT` carries the argument, and why the roster, which returns handles and resolution states but no reads, needs it rather than `prep_sample:read`.

### Guards (`auth.guards`)

| Guard | Behavior |
|---|---|
| `require_human(p)` | 401 on Anonymous, 403 on ServiceAccount; returns `HumanUser` |
| `require_service(p)` | 401 on Anonymous, 403 on HumanUser; returns `ServiceAccount` |
| `require_authenticated(p)` | 401 on Anonymous, 403 on any other principal kind; returns `HumanUser \| ServiceAccount` |
| `require_role_at_least(role)` | factory; 401 on Anonymous, 403 on insufficient role (always 403 for ServiceAccount because they don't fit the hierarchy) |
| `require_scope(scope)` | factory; 401 on Anonymous, 403 if `scope` not in the principal's scope set. Works for both kinds. |
| `check_scope(p, scope)` | the check that `require_scope` makes, called in a handler that learns the scope from the body or from the row that it acts on (the output-equivalence routes). |
| `require_complete_profile` | depends on `require_human`; 422 with body `{detail: {detail: "profile incomplete", reason: "profile_incomplete"}}` if `profile_complete=False` |

Guards compose: a route can `Depends(require_role_at_least("system_admin"))` AND `Depends(require_scope("admin:user"))` AND `Depends(require_human)` simultaneously. FastAPI dedupes the underlying `get_current_principal` call across deps in one request.

### Resource-access guards

Beyond the kind / role / scope guards above, `auth.guards` carries resource-access guards that consult the DB to evaluate the caller's relationship to a specific resource named in the path or body. Each takes a `bypass_role` (default `WET_LAB_ADMIN` for the authoring guards, `SYSTEM_ADMIN` for `require_study_access`) — a caller at or above the bypass role passes with no DB lookup.

| Guard | Predicate |
|---|---|
| `require_study_access(min_tier, bypass_role)` | factory; the caller passes `min_tier` on the path's `study_idx`. Study owner bypasses the tier comparison. |
| `study_record_view(row, caller)` | the full / summary / public / none view of a study's own record; the rule is in `architecture/data-model.md`. `GET /study/{idx}` and the `GET /study` listing both decide through it, so a study is listed exactly when it can be opened. |
| `require_caller_owns_run(bypass_role)` | factory; `sequencing_run.created_by_idx == caller`. |
| `require_caller_owns_pool(bypass_role)` | factory; `sequenced_pool.created_by_idx == caller`. |
| `require_caller_has_tier_on_all_studies(min_tier, ...)` | body-time helper (not a `Depends`); caller passes `min_tier` (or bypasses) on **every** study in a list — used where the studies come from the request body, not the path. Comparison goes through `_TIER_ORDER`, never the `Tier` members, which are a `StrEnum` and compare *lexically* (`'admin' < 'member' < 'public' < 'viewer'`). |
| `require_caller_has_admin_on_all_studies(...)` | the `Tier.ADMIN` form of the above, kept named so the ADMIN policy stays greppable at its call sites. |
| `filter_studies_caller_can_read(min_tier, ...)` | the **narrowing** counterpart: returns the subset of a study list the caller may read, rather than raising. One query for the whole set. Anonymous narrows to nothing. |
| `filter_prep_samples_caller_can_read(min_tier, ...)` | resolves a **prep_sample** cohort: readable / unlinked / blocked-by-study. A prep_sample survives when the caller passes `min_tier` on *any* study it is still linked to. |

`require_study_access`, `require_caller_has_tier_on_all_studies` (and its
`Tier.ADMIN` form), `filter_studies_caller_can_read` and
`filter_prep_samples_caller_can_read` decide whether a caller passes a tier on a
study through one function, `_access_row_allows`, which enforces the read rule in
[Who reads a study's data](architecture/data-model.md#who-reads-a-studys-data).
Where a route below requires `Tier.VIEWER` on a study, that rule decides, so a
study's `public` default meets it.

`require_study_access` admits a caller to a study-scoped route. On a route
that reads or writes metadata, or sets, reads or clears a field
exception, which fields and values that caller may then reach is decided by
[Metadata visibility tiers](architecture/data-model.md#metadata-visibility-tiers),
from the tiers that `caller_metadata_tiers` returns.

**Narrowing vs raising is a deliberate split, not two ways of doing one thing.** The discovery reads narrow — a pool spans studies, so 403ing the whole pool would make it undiscoverable to someone who legitimately owns part of it, and no scientific result depends on a listing. The alignment mint raises, because a quietly narrowed *cohort* is a different scientific result under the name of the one that was asked for (coverage filtering makes a feature table cohort-dependent). Both go through `filter_prep_samples_caller_can_read`, which is the single definition of "may this caller read this sample" — two copies is how discovery comes to advertise a cohort the mint then refuses.

That function also decides the **orphan** case, and decides it differently from the authoring gates: a prep_sample whose every `prep_sample_to_study` link is retired has no study to authorize against, so it is **denied**. `_check_prep_sample_study_access` (work-ticket submit) lets an orphan pass, on the reasoning that a *write* whose downstream lookups fail anyway is not worth blocking there. That reasoning does not carry to a *read* gate, where failing open on a data-integrity anomaly means anyone may read the sample. A caller at or above the bypass role sees orphans, deliberately, since they are the ones who can act on the anomaly.

**The authoring routes deliberately use different shapes**, because the resources differ in what "ownership" means:

- **biosample POST** (`/study/{idx}/biosample`, and the bulk `/study/{idx}/biosample/bulk`) — `require_study_access(min_tier=ADMIN)`. A biosample is study-scoped; the natural gate is tier-on-that-study.
- **sequencing-run POST** — no resource gate at all (only scope + complete-profile). A run is an instrument-level container with no parent resource to inherit access from; any user who can write prep-samples may stand one up.
- **sequenced-pool / sequenced-sample POST** — `require_caller_owns_run` / `require_caller_owns_pool` (caller-creator), because a run/pool has a creator but no tier surface; the sample composer additionally runs `require_caller_has_admin_on_all_studies` over the body's primary + secondary studies.
- **biosample-to-study link POST** (`/study/{idx}/biosample/{biosample_idx}/link`, and the bulk `/study/{idx}/biosample/bulk-link`) — `require_study_access(min_tier=ADMIN)` plus ownership of the biosample, since linking adds an existing biosample, which the caller must own, to a study they administer. The wet_lab_admin bypass covers both checks, so a wet-lab admin can link any biosample, including one another wet-lab admin created (plate controls).
- **prep_sample-to-study link POST** (`/study/{idx}/prep-sample/bulk-link`) — `require_study_access(min_tier=ADMIN)`, and each prep_sample linked only to studies the caller is `admin` on; `link_prep_samples_bulk` says why that is the gate, and how a prep_sample the caller may not link is answered. A prep_sample with no active link is linked only at the wet_lab_admin bypass, which covers both checks.
- **biosample presubmit-preflight POST** (`/biosample/presubmit-preflight`) — `require_role_at_least(WET_LAB_ADMIN)` plus the `biosample:write`, `study:read` and `study:write` scopes and a complete profile; no per-study tier check. It links existing control biosamples to the studies of their plates' projects and creates biosamples for controls that name none, across every study the preflight's projects name.

prep_sample-scoped **work-ticket** submission reuses the same per-study ADMIN check (`_check_prep_sample_study_access` walks the prep_sample's non-retired study links). sequenced_pool-scoped submission has its own gate, `_check_sequenced_pool_access`, whose docstring says whom it admits. Every one of these paths bypasses at `wet_lab_admin`, so the operator experience is uniform even though the user-facing predicate differs per route.

Listing pools, by contrast, has a **study-first read**: `GET /api/v1/study/{study_idx}/sequenced-pool` returns the distinct pools a study's active samples sit in — `study:read` + `require_study_access(min_tier=VIEWER)` (wet_lab_admin+ bypass), the same gate and exclusions as the study's sequenced-sample idx listing. Each row carries the pool/run idx, the run's `instrument_model`, and this study's `sample_count` in that pool. It **withholds** the run-level `run_preflight_filename` that the run-first pool list (`require_caller_owns_run`) exposes, since a pool can hold other studies' samples and a study viewer need not own the run.

### Token-vs-OIDC scope source

The token path returns the token's **own** `scopes` frozenset (whatever the mint stored). The OIDC path (no token; bearer is a fresh JWT) hands back the **role's full ceiling** — `POST /auth/pat` is the route that narrows this when it mints a PAT. Per-request bearers always carry their own scope set via the token path.

## Endpoints

### Auth

| Route | Method | Notes |
|---|---|---|
| `/api/v1/auth/whoami` | GET | Public. Returns `{kind: anonymous}` for unauthenticated callers; otherwise the resolved principal's profile / scopes, and for a human `terms_acceptance` (`accepted`, `not_accepted`, `terms_unavailable`). Answers a human who has not accepted the terms as themselves. |
| `/api/v1/auth/pat` | POST | **Requires a fresh OIDC JWT** — the `auth_time` claim must be present, ≥ now − `AUTHROCKET_PAT_MAX_AUTH_AGE_SECONDS`, and ≤ now + `AUTHROCKET_JWT_LEEWAY_SECONDS` (the upper bound rejects forward IdP clock skew, the lower bound enforces interactive freshness). PAT-via-PAT (`Bearer qk_...`) is rejected. Body: `{label, scopes?, ttl_days?}`. Returns plaintext + metadata exactly once. |
| `/api/v1/auth/token` | GET | Lists the caller's own tokens: `token_idx`, `label`, `scopes`, `origin`, `expires_at`, `revoked_at`, `last_used_at`, `created_at`. Metadata only — no plaintext, no hash. Requires `self:token` scope. |
| `/api/v1/auth/token/revoke-all?origin=O` | POST | Revokes every active token of the caller's whose `origin` is `O` (`cli`, `browser` or `service`), with one `token_revoke` event each (`reason: self_bulk`), and returns `{revoked_token_idxs, already_revoked_count}` (the count covers the same origin). `origin` is required: without it the route answers 422 and revokes nothing. `origin=cli` revokes the token that sends the request too. Requires `self:token`. |
| `/api/v1/auth/token/revoke-current` | POST | Revokes the opaque token the request is authenticated with (bearer or browser session cookie), with a `token_revoke` event (`reason: self_revoke_current`), and answers 204; the caller needs no `token_idx`. A browser's sign-out (`POST /logout`) calls it. 400 for a request authenticated by a JWT, which has no token row. Requires `self:token`; answers a human who has not accepted the terms as themselves. |
| `/api/v1/auth/token/{idx}` | DELETE | Revokes the caller's token. Requires `self:token`. Returns 404 for both "no such token" and "exists but owned by someone else" so probing `token_idx` values cannot enumerate the table. |

**PAT mint validation:**

- `scopes=None` defaults to the caller's full role ceiling.
- Explicit `scopes` must be a subset of the role ceiling. Out-of-ceiling scopes return 422 with body `{detail: "scopes not granted by your role", rejected_scopes: [...]}`. The body does **not** echo the ceiling — that would leak structure to a probing attacker.
- `ttl_days` defaults to `QIITA_TOKEN_DEFAULT_TTL_DAYS` (90). Pydantic enforces `0 < ttl_days <= 365`.
- Profile must be complete. Otherwise: 422 with flat body `{detail: "profile incomplete", reason: "profile_incomplete", missing_fields: [...]}`.
- Mint emits a `token_mint` audit event with `token_idx`, `scopes`, `kind`, `origin` — never plaintext.

### Terms

| Route | Method | Notes |
|---|---|---|
| `/api/v1/terms` | GET | Public; no principal is resolved. `{version, terms_url, terms, abs_statement, data_user_notice}`, from the terms file's version line and its three sections (`terms` is the full body); `terms_url` is `QIITA_ENDPOINT_URL` + `/terms`, the terms page (`pages/terms.py`: the same text rendered from its Markdown, no sign-in). 503 while the terms are unavailable or `QIITA_ENDPOINT_URL` is unset. |
| `/api/v1/terms/acceptance` | POST | Body `{version}`: the version the caller was shown. Records the caller's acceptance with a `terms_accept` event; a repeat for an accepted version answers the first acceptance and writes nothing. 409 when `version` is not the current one; 503 while the terms are unavailable. Humans only (`require_human`); no scope. |

### Admin (system_admin only)

All routes require `system_role >= system_admin` AND the scope the row names, so a system_admin token minted with narrow scopes can't exfiltrate data outside its grant.

| Route | Method | Notes |
|---|---|---|
| `/api/v1/admin/service-account` | POST | Creates a service-account-kind principal and mints its initial token. Scopes are required (no implicit ceiling — workers don't fit the human hierarchy) and validated against `SERVICE_ACCOUNT_SCOPE_CEILING`. 409 on duplicate `name`. Requires `admin:service_account`. |
| `/api/v1/admin/principal/lookup-by-email` | POST | Resolve a human user's email (case-insensitive) to `{principal_idx, system_role, disabled, retired}` — the handle the `/principal/{idx}/...` mutations below take. The email travels in the body `{email}` so it stays out of access logs. 404 when no user has that email (they have not logged in yet); 422 on a malformed one. Requires `admin:user`. |
| `/api/v1/admin/principal/{idx}/disabled` | PATCH | Toggle disabled. `disabled=true` requires `reason`; `false` is the round-trip back to active. Cannot transition retired→disabled (DB CHECK). Requires `admin:user`. |
| `/api/v1/admin/principal/{idx}/retired` | PATCH | Retire (terminal). DB trigger auto-revokes all the principal's active tokens. Refuses if the actor is the target (no zero-active-admins). Requires `admin:user`. |
| `/api/v1/admin/principal/{idx}/system-role` | PATCH | Set `system_role`. Audit event records `from`/`to`/`reason`. A change of role revokes the principal's `browser` tokens in the same transaction, one `token_revoke` event each (`reason: system_role_change`). Refuses if the actor is the target, as retire does. Requires `admin:user`. |
| `/api/v1/admin/audit` | GET | List audit events (newest first). Optional filters `principal_idx` and `event_type`; `limit ∈ [1, 1000]`. Requires `admin:audit_read`. |
| `/api/v1/admin/principal/{idx}/revoke-all-tokens` | POST | Bulk-revoke all the principal's active tokens, of every origin. Idempotent on already-revoked tokens (counted separately). Emits one `token_revoke` audit event per newly-revoked token. Requires `admin:user` for a user target and `admin:service_account` for any other target. |
| `/api/v1/admin/principal/{idx}/revoke-tokens?origin=O` | POST | Bulk-revoke the principal's active tokens whose `origin` is `O` (`cli`, `browser` or `service`). `origin` is required: without it the route answers 422 and revokes nothing. Otherwise as `revoke-all-tokens`: the count of already-revoked tokens covers the same origin, the events and the scopes are the same. |
| `/api/v1/admin/study/{idx}/owner-biosample-id` | GET | Re-identification export: maps the study's `biosample_idx` + `biosample_accession` back to the owner-submitted original name (the PII-pinned `biosample_metadata` value flagged `is_owner_biosample_id`, kept off the general `biosample:read` paths and returned elsewhere only by the study-scoped biosample reads, under the owner-biosample-id floor in [Metadata visibility tiers](architecture/data-model.md#metadata-visibility-tiers)). Optional `?sequenced_pool_idx=` restricts to that pool's `sequenced_sample`s in the study and adds `prep_sample_idx` + ENA experiment/run accessions. 404 on unknown study or pool. Requires `admin:biosample_owner_id_read`. |
| `/api/v1/admin/biosample/{idx}/retired` | PATCH | Retire a biosample made by mistake, or un-retire it. Body `{retired, reason}`; `reason` is required, non-blank, when `retired=true` and is stored as `retire_reason`; `retired=false` clears the retirement fields. Setting the state it already has is a no-op 204 (a re-retire keeps the first reason). The biosample's study links are left as they are. 409 on retiring one that has any prep_sample (retired ones included), a BioSample or ENA sample accession, or a recorded submission attempt; 404 on an unknown biosample. A retired biosample takes no new prep_sample (409 from the sequenced-sample create). Requires `biosample:write`. |
| `/api/v1/study/{study_idx}` | DELETE | Delete a study: every sequenced pool holding a prep_sample of its biosamples (as the pool DELETE deletes one, including the DuckLake `read` and `read_mask` rows of its prep_samples and their staged read copies; other DuckLake tables keep their rows for those prep_samples, as after a pool DELETE), every biosample linked to it, and the study's own rows; its `QS<n>` handle and its biosamples' `QB<n>` handles are deleted with them, and the sequencing runs stay. Answers what it removed. 409 naming every reason, `force=true` or not, when a biosample is also linked to another study, a pool also holds prep_samples of biosamples not linked to it, a prep_sample of its biosamples is in no pool, a child study names it, the study or a biosample has a recorded submission attempt (`last_submission_at`, which Qiita's submission subsystem sets; a biosample PATCH can also set it), an ENA import naming it is still pending, resolving or registered, a work ticket on the study or its pools is in flight, or a reference claims a genome assembled from one of its prep_samples; 409 without `force=true` on terminal work tickets, an accession on the study or a biosample, and a pool's own soft blocks. An ENA import item that named the study is left failed with no study. 404 on an unknown study; 502 when the data-plane purge fails, with nothing removed. A refusal found after the purge (a block written meanwhile, a changed set of biosamples, prep_samples or pools, or a teardown deadlock or RESTRICT) is a 409 that says the study's `read` and `read_mask` rows are already deleted; nothing else is. A re-issued delete retries it, and finishes it once nothing refuses it. Requires `study:delete` (system_admin). |
| `/api/v1/admin/output-equivalence` | GET, POST | GET lists output equivalences (one verdict each on whether two definitions of one kind, mask, alignment or processing, give equivalent outputs), newest first, one page at a time (`limit`, default 100, at most 1000; follow `next_after_output_equivalence_idx` back as `after_output_equivalence_idx`); optional `verdict` and `definition_kind`; without `definition_kind`, only the kinds whose lifecycle scope the token holds. POST `{definition_kind, definition_idx: [a, b]}` opens a pending output equivalence (201) or returns the existing one (200); 404 for an unknown definition, 409 with a `reason` code across comparison scopes or for identical params, 422 when either is a placement's processing (placements are not grouped). Requires the kind's lifecycle scope (`mask_definition:lifecycle`, `alignment_definition:lifecycle`, `processing:lifecycle`). The procedure is [`runbooks/deciding-output-equivalence.md`](runbooks/deciding-output-equivalence.md). |
| `/api/v1/admin/output-equivalence/{idx}` | GET | One output equivalence and its history (`events`, oldest first). Requires its kind's lifecycle scope. |
| `/api/v1/admin/output-equivalence/{idx}/decision`, `/api/v1/admin/output-equivalence/{idx}/revoke` | POST | Decide `{verdict: same\|similar\|different\|not_benchmarked, reason}` (`same` and `similar` join the group, `different` and `not_benchmarked` keep the two apart), or revoke `{reason}` back to `pending`. 409 with a `reason` code (`definition_similarity` lists them) and `output_equivalence_idx` naming the output equivalences involved; 503 with `Retry-After` when another decision, revoke or deprecation is in progress; the same request can be retried. A decision on an output equivalence naming a placement's processing is 422. Requires its kind's lifecycle scope. |
| `/api/v1/admin/definition-settings/{kind}/{idx}` | PATCH | The audited edit of a definition's locked settings: body `{params, workflow?, version?, reason}` (workflow / version for a mask or a processing only, 422 for an alignment); params_hash is recomputed from `params`. Returns the recorded edit (`definition_settings_edit_idx`, `old_settings`, `new_settings`, `reason`, `actor_principal_idx`, `occurred_at`) and `repaired_output_equivalence_idx`, the output equivalences that do not join (pending, `different`, `not_benchmarked`) whose `change` was recomputed. 404 for an unknown definition; 422 for a placement's processing, an edit that would make a processing's workflow `placement`, or a reference setting whose value is not a reference_idx; 409 `joining_equivalences` while a joining (`same` or `similar`) output equivalence names it, `live_work` while unfinished work tickets run under it, `published` while a `QP<n>` naming it or a `QM<n>` minted under it is not retired, `params_taken` when another definition has the new params, `no_change`, `reference_missing` when the edit adds a reference that does not exist, or an output-equivalence rule's code when a recomputed output equivalence would be refused; 503 with `Retry-After` when the group lock is busy. `require_human_with_role(system_admin)` plus the kind's lifecycle scope (`definition_settings` holds the steps). |

Under `/api/v1/admin` but open to wet_lab_admin as well:

| Route | Method | Notes |
|---|---|---|
| `/api/v1/admin/translation` | GET | The missing-translations report: for each web-interface language other than `en-US`, the catalog messages with no translation (absent from its catalog, empty in any plural form, or fuzzy) and those whose placeholders differ from the `en-US` text by name or by count (`reference_placeholders`, `placeholders`), fail to format (`format_error`), or change a placeholder's conversion other than `d` to `i` or back or a number conversion to `s` (for a plural message's `num`, a change among `s`, `d` and `i` is allowed too), such as `%(name)s` translated as `%(name)r` or `%(n)d` as `%(n)x` (`conversion_change`). Built once at startup from the `.po` catalogs under `qiita_control_plane/locale/` (`translation_catalog`); 503 naming the catalog while one could not be read or parsed. `require_human_with_role(wet_lab_admin)` plus `admin:translation_read`. |

The system principal (`idx=1`) is rejected by every mutation endpoint above (`disabled`, `retired`, `system-role`) — bare-actor invariant holds at the API layer in addition to the DB CHECK.

### User self-service

| Route | Method | Notes |
|---|---|---|
| `/api/v1/user` | POST | Admin-only (`require_human_with_role("system_admin") + require_scope("admin:user")`). Creates a new principal + user row in one transaction; the new principal's `created_by_idx` points at the requesting admin. Returns `409` on email collision (case-insensitive via CITEXT). In production, OIDC first-login is the typical user-creation path; this route exists for admins to onboard PIs imported from external systems. |
| `/api/v1/user/me` | GET | Returns the authenticated user's profile, with the web interface's Settings `ui_language`, `ui_color_scheme`, `ui_density` (each `''` until set) and `ui_show_cli_commands`, and `ui_preferences_settled_at` (when the once-only `fill_empty` ran, set even when it filled nothing, or when a `PATCH` without it first wrote a UI setting; `null` until then). `require_human` (rejects service-kind 403). |
| `/api/v1/user/me` | PATCH | Updates profile fields (`affiliation`, `address`, `phone`, `orcid`, `receive_processing_emails`) and the web interface's Settings (`ui_language`: `en-US`, `es-MX`; `ui_color_scheme`: `light`, `dark`, `high_contrast`, `classic`; `ui_density`: `comfortable`, `compact`; each also `''`, which clears it; `ui_show_cli_commands`: boolean). An explicit `null` on any of these fields but `orcid` is a 422; omit it to leave it unchanged (`null` clears `orcid`). Requires `self:profile`. `email` and status fields are absent from `UserUpdate` and are silently dropped — email-change requires re-verification via OIDC, status is admin-only. With `"fill_empty": true` (only beside `ui_language`, `ui_color_scheme`, `ui_density`, or alone; any other `UserUpdate` field beside it is a 422, and an unknown key is dropped, as on every PATCH) each given setting is written only where the stored value is `''`, and `ui_preferences_settled_at` is set, even when nothing was filled; the answer is the profile as usual, and once the stamp is set a `fill_empty` call changes nothing and answers 409. What the once-only fill is for and how it stays once: `routes.user._fill_empty`. `qiita profile set` does not send it. Without `fill_empty`, a call that writes `ui_language`, `ui_color_scheme` or `ui_density` also sets `ui_preferences_settled_at` where it is `null` (an existing stamp is kept), so a later `fill_empty` answers 409; a call that writes none of them leaves the stamp as it is (`routes.user.patch_me`). |

### Reading and listing studies

What a caller may read of a study's own record — the **full** record, its
**summary**, its **public** view, or nothing — is defined in
[`architecture/data-model.md`](architecture/data-model.md) ("What a tier reads
of a study's own record"). `GET /api/v1/study/{idx}` returns the view the caller
has (`view` in the body says which; only the full view carries an `ETag`).

`GET /api/v1/study` lists the studies the caller can read at any view, highest
`study_idx` first (a study created at a legacy `study_idx` lists after every study minted at
25000 and up), `study:read`. Query parameters: `q` (full-text, web-search syntax:
stemmed English words matched whole, over title, alias and the accessions, plus
abstract, description and funding on studies whose public view or full record the
caller reads, and notes on those whose full record they read; NUL is refused), `min_tier` (only studies where the caller's *own* tier
reaches it — an owner counts as `admin`; above `public` it also drops public
studies they hold no grant on and role-only reads), `after_study_idx` (the
previous page's `next_after_study_idx`) and `limit` (≤ 500). Each row carries the
caller's `caller_tier`, `access_via` (`owner` / `grant` / `public` / `role`) and
`record_view`; a row whose `record_view` is `public` carries no `study_idx` or
`updated_at`. A page can come back shorter than `limit` with a cursor when many
candidates were filtered out; follow the cursor.

Two reads answer anonymous callers too, and give them a public study's public view
and nothing else (no biosamples, preps, reads, tickets or Flight tickets: every
other route that reaches a study answers an anonymous caller 401). A human who has
not accepted the terms is answered as anonymous here.

- `GET /api/v1/study/public` lists the public studies, highest study first, as
  `StudyPublicSummary` rows (no `study_idx`); every caller, signed in or not, gets
  the same rows. It pages by a study handle: `after` is the previous page's
  `next_after`, the handle of its last row, and `limit` is at most 500 (default
  100). A page holds `limit` rows unless it is the last: studies that are not
  public neither fill a row nor move the cursor. A cursor naming a study that is
  not public, or no study, answers 404 exactly as an unknown handle does below.
- `GET /api/v1/study/handle/{handle}` reads one study by its handle (`QS<n>`) or
  by a classic study id, an integer below 25000 (a study carried over from legacy
  Qiita holds it as its `study_idx`); an integer at or above 25000 answers 404,
  and any other spelling 422. An anonymous caller gets the public view of a public
  study; a study that is not public answers them 404 with the same body as one
  that does not exist (`routes/study.py` `_unknown_study` says why). A signed-in
  caller whose token lacks `study:read` gets the public view of a public study,
  and 403 for the scope on any other, one that does not exist included. A
  signed-in caller with the scope gets what `GET /api/v1/study/{idx}` would give
  them, its 403 for a study they cannot read included.

### Traditional knowledge

`PUT /api/v1/study/{study_idx}/traditional-knowledge` with body `{answer}`
records the study owner's answer to whether traditional knowledge associated
with the study's genetic resources was used (CBD Decision 16/2, paragraph
10(c)): `used` or `not_used`. `unanswered` is the default; the body never
accepts it (422, on any study). Separately, a database trigger refuses setting an
answered study back to `unanswered`, for every writer; the owner can change the
answer between `used` and `not_used`.
The study's owner only, under `study:write`: a grant on the study or a bypass
role does not admit anyone else (403). Each write records who answered and when
and bumps `updated_at`; the response carries the new `ETag`. The full study
record carries the three columns. No route refuses or permits anything by the
answer. An ENA deposit of the study, its project and its biosamples, requires an
answer and the owner's acceptance of the current terms, as section 15(b) of the
terms of use requires. `submit_project` and `submit_samples`
(`ena_submission/deposit.py`) read both from the database when called and refuse
the deposit until both are met, and refuse a biosample that is not linked to the
study. Nothing in Qiita calls them yet.
CLI: `qiita study traditional-knowledge set`.

### Study access (`qiita.study_access`)

Creating a biosample, a prep_sample, or a sequenced_sample under a study you do
not own requires an `ADMIN`-tier `qiita.study_access` row on it. The owner's own
row is auto-granted at study create (`repositories/study.py`); every other row
goes through these routes (CLI: `qiita study access list|grant|set-tier|revoke`).

| Route | Method | Notes |
|---|---|---|
| `/api/v1/study/{study_idx}/access` | GET | Every row on the study, highest tier first, with each grantee's email. `study:read`. |
| `/api/v1/study/{study_idx}/access` | POST | Grant `{email, access_tier}`. `study:write`. The email must belong to an account that has logged in once and is not disabled or retired (`422` otherwise); an existing row is `409` naming its tier. |
| `/api/v1/study/{study_idx}/access/{principal_idx}` | PATCH | Change one row's tier. `study:write`. Setting the tier the row already has, when the caller could have changed it, changes nothing. |
| `/api/v1/study/{study_idx}/access/{principal_idx}` | DELETE | Remove one row and return it. `study:write`. |

Who may list, grant, change and revoke is the table in the
`auth/study_access_policy.py` docstring.

Naming the grantee by email means any caller who may grant (a study `member` or
higher) can learn from the `422`s whether an email has a Qiita account, and whether
that account is disabled or retired. Two callers changing each other's rows at
the same moment can deadlock; one gets a `409` to retry
(`routes/study_access.py`). Each grant, tier change and revoke records an
`auth_event` (`study_access_grant`, `study_access_tier_change`,
`study_access_revoke`; `detail` carries `study_idx` and the tier(s)), for the
reason given in `routes/study_access.py`.

### Reference exclusion (curation)

The curated global blocklist that masks bad genomes/features from downstream products (architecture: [Reference exclusion](architecture/reference-data.md#reference-exclusion-curated-blocklist)). Not under `/admin/*`, but the two mutations and the force-resync are `system_admin`-only by scope. Each mutation, after the atomic Postgres write, **synchronously re-materializes** the DuckLake `reference_exclusion` mirror via the `sync_reference_exclusion` DoAction (a 502 if the sync fails, with the Postgres row kept: after a transport failure a retry converges; a refusal, whose detail names what the data plane refused, is refused again until that is fixed).

| Route | Method | Notes |
|---|---|---|
| `/api/v1/reference/exclusion` | POST | Block a `genome_idx` XOR `feature_idx` (422 if neither/both) with a required `reason`. Idempotent (`ON CONFLICT DO NOTHING`, keeps the original reason; re-POST still re-syncs). 404 on an unknown target. `503` when no shared scratch is configured — fail-fast *before* the Postgres write, since the block can't reach the enforcement surface. Requires `reference:exclusion:write` + a complete profile (the actor becomes `excluded_by_idx`). |
| `/api/v1/reference/exclusion` | DELETE | Unblock by `?genome_idx=` XOR `?feature_idx=` query param — a **soft delete**: the row is kept and stamped `unblocked_at`/`unblocked_by_idx` (preserving the curatorial record), never hard-deleted. Idempotent (`changed=false` if nothing is actively blocked). Re-syncs the mirror. Requires `reference:exclusion:write` + a complete profile (the actor becomes `unblocked_by_idx`). Registered *before* `DELETE /reference/{reference_idx}` so the literal `exclusion` path isn't shadowed by the int-param route. |
| `/api/v1/reference/exclusion/sync` | POST | Force-resync the DuckLake mirror from the current Postgres blocklist — makes **no** blocklist change. Operator recovery when the mirror drifts (a prior sync's 502/503 never retried, a rebuilt DuckLake catalog, or a fresh data plane came up empty). Same `502` (the sync failed; retriable unless the data plane refused it) / `503` (no scratch, or a concurrent sync held the lock) as the mutations. Requires `reference:exclusion:write` (no complete-profile — nothing is curated, so no actor is recorded). Literal path, registered *before* the `/{reference_idx}` routes. |
| `/api/v1/reference/{reference_idx}/exclusion` | GET | Intersect the global blocklist with this reference's membership; returns each blocked member with `reason`, `direct_block`/`via_genome`, and external provenance — genome `(source, source_id)` + the reference's `reference_membership.accession`. `[]` for a clean reference, `404` for an unknown one (fail-loud, matches `get_reference_index`). Requires `reference:read`. |
| `/api/v1/reference/{reference_idx}/host-contig-flag` | POST | Flag contigs of an **active host** reference as not-host, named by exactly one of `accessions` (the reference's own FASTA-header ids), `feature_idxs`, or `sequences` (each a FASTA header with the record's canonical hash, its oriented md5 and length, and optional `mask_intervals`), with a required `reason`. A flag by sequence with intervals masks those regions with Ns rather than leaving the contig out; intervals are 0-based half-open on the strand the oriented md5 names, and may not overlap, pass the end or cover the whole contig. All-or-nothing: `422` names every target that is not a member (with a hint to use `feature_idxs` for an accession that collapsed onto a byte-identical contig, or to check the FASTA for a sequence), `409` names an accession two members share. `404` unknown reference, `422` not a host reference, `409` not `active`. Idempotent per active flag (`unchanged_feature_idxs`), but `409` when the active flag masks other intervals, or the same ones on the other strand, than the request, and when a flag by accession or `feature_idx` names a contig its active flag masks (unflag first). Changes no built index — `host-reference-derive` reads the flags. Requires `reference:exclusion:write` + a complete profile (the actor becomes `flagged_by_idx`). |
| `/api/v1/reference/{reference_idx}/host-contig-flag/unflag` | POST | Soft-unflag contigs named in the body by `accessions` or `feature_idxs`, as for the flag POST (not `sequences`; no `reason`); the row is kept with `unflagged_at`/`unflagged_by_idx`, and a derived reference's snapshot still names it. A verb path with a body rather than a DELETE with query parameters, because a curated accession list does not fit in a URL. All-or-nothing resolution; a contig with no active flag is reported unchanged. `404` / `422` / `409` for the reference as for the flag POST. Requires `reference:exclusion:write` + a complete profile. |
| `/api/v1/reference/{reference_idx}/host-contig-flag` | GET | The reference's active flags (with the member's accession, and a flag by sequence's `contig_name`, length and `mask_intervals`), or the full history with `?include_unflagged=true`. `404` unknown reference. Requires `reference:read`. |
| `/api/v1/host-filter-profile` | GET | The host-filter profiles: which host taxa can be depleted, against which rype (and optional minimap2) reference, per platform; optional `platform`. Requires `reference:read` + `wet_lab_admin` or above. |
| `/api/v1/host-filter-profile/{host_filter_profile_idx}` | PATCH | Repoint a profile: `{rype_reference_idx, minimap2_reference_idx?, reason}`. An omitted `minimap2_reference_idx` keeps the second stage and `null` drops it. Each reference that the profile ends up naming must be a host reference (`422`) that is `active` with that stage's index built, the check that submit applies (`409`); `422` an unknown reference, `404` an unknown profile. Updates the profile and records a `host_filter_profile_change` row in one transaction; a request naming the current builds changes nothing and returns `change: null`. Later submissions mint new masks. Requires `mask_definition:lifecycle` + a complete user profile (the actor becomes `changed_by_idx`). |
| `/api/v1/host-filter-profile/{host_filter_profile_idx}/change` | GET | The profile's repoints, in the order they were applied. `404` unknown profile. Same gate as the profile list. |
| `/api/v1/mask-definition/{mask_idx}/successor` | POST | Mints (or returns, `201` either way) the mask that a submission would now mint for this mask's config on other host builds: its params rebuilt by the submission's own builder with those builds as the host references. The body names the builds: `{host_filter_profile_idx}`, a profile's current builds, for a mask minted through that profile before it was repointed; or `{host_rype_reference_idx, host_minimap2_reference_idx}` (both keys, the second `null` for no second stage), for a mask minted with explicit host references (`422` for any other shape). Each build must be a host reference (`422`) that is `active` with its stage's index built (`409`), as for a repoint. Explicit builds must each keep the mask's build in that stage or be a reference derived from it, with the same stages present (`409`). Refused `409` for a deprecated mask, one that already names the builds, one whose params the builder no longer reproduces (minted under other constants, or on the legacy adapter hash until `qiita-admin backfill mask-adapter-hash` re-keys it), and, with a profile, a mask whose builds the profile was never repointed away from (its change history) or that another profile names now or did before (a mask records its builds, not its profile); `404` unknown mask, `422` unknown profile. Links nothing: an output equivalence records how the two masks compare. Requires `mask_definition:lifecycle` (system_admin). |
| `/api/v1/reference/{reference_idx}/derive` | POST | Create a host reference derived from **active host** reference `{reference_idx}`, minus its active host contig flags: body `{name, version}`. In one transaction it creates the reference (`pending`, `is_host`), its `qiita.reference_derivation` row and the snapshot of the flags it excludes; the `host-reference-derive` workflow then fills it in. `404` unknown source, `422` not a host reference, `409` not `active`, no active flag, every member flagged (the derivation would keep nothing), or `(name, version)` taken. Requires `reference:write` + a complete profile. |
| `/api/v1/reference/{reference_idx}/derive-genome-subset` | POST | Create a reference derived from **active** reference `{reference_idx}` (not a host reference) that holds only the named genomes: body `{name, version, genome_source, genome_source_ids}`, the genomes as `qiita.genome` keys them, at most `MAX_DERIVATION_GENOMES`, no repeats. In one transaction it creates the reference (`pending`, the source's `kind`), its `qiita.reference_derivation` row (`genome_subset`) and the snapshot of the genomes it keeps (`reference_derivation_to_genome`); the `reference-genome-subset-derive` workflow then copies the source's members linked to a kept genome. `404` unknown source, `422` a host reference, ids that name no genome the source holds whole (listed), or genomes that together hold every member of the source, `409` not `active` or `(name, version)` taken. nginx gives this route its own body limit, since a genome list can exceed the default. Requires `reference:write` + a complete profile. |
| `/api/v1/reference/{reference_idx}/derivation` | GET | Where a derived reference came from and what its snapshot holds (not the source's current state): the flags a host derivation excluded, or the genome count a genome subset kept (`kept_genome_count`). `404` when the reference is unknown or was not derived. Requires `reference:read`. |

### Reference maintenance

Repairs to a reference already in the lake. Distinct from the curation block above: these change how a reference's own rows are shaped, not which of them downstream products may see, and they are gated on `reference:write` rather than a `system_admin`-only scope.

| Route | Method | Notes |
|---|---|---|
| `/api/v1/reference/{reference_idx}/phylogeny/mint-edge-id` | POST | Give one reference tree the `edge_id` numbering placements join on, for a tree loaded before the loader minted it (see *Edge numbering* in [reference-data](architecture/reference-data.md)). Writes only in DuckLake, never Postgres. `200` with `minted_rows == phylogeny_rows` when the tree had no numbering, `200` with `minted_rows: 0` when it already had one (a replay, or a jplace-decorated Newick). `404` for an unknown reference. `409` when the reference exists but has no phylogeny rows, and when its tree is only partly numbered — completing that would leave two numberings in one column, so nothing is written. `502` in three cases: a transport or data-plane error, which may be re-issued; a refusal by the data plane, which a re-issue meets again; or a reply whose counts do not add up, where the detail says whether re-issuing is safe (it is not, if rows were already written). Requires **`reference:write`** — wet_lab_admin or system_admin, the scope that loads a reference in the first place — and **no new scope**: this repairs a load rather than curating content, which is what puts `reference:exclusion:write` and the mask lifecycle behind system_admin. `reference:write` is not on `SERVICE_ACCOUNT_SCOPE_CEILING`, so no service principal can reach it. |
| `/api/v1/reference/{reference_idx}/index/{reference_index_idx}/remove` | POST | Mark a registered or retired krepp build `removed` ([reference-data](architecture/reference-data.md#krepp-placement-index-builds)). `200` with the row. `404` when the row is not a krepp build of this reference. `409` for the reference's active build, and while a ticket fixed to the build may still read it (running, or cancelled with its SLURM jobs still being reaped). Requires **`reference:delete`** (system_admin), the scope that deletes a reference, since Qiita cannot rebuild a removed build. |
| `/api/v1/reference/{reference_idx}/sylph-database/{reference_index_idx}` | DELETE | Delete a sylph database of the reference, row and file ([reference-data](architecture/reference-data.md)): the orchestrator deletes the file while the row is held, and the row's delete takes effect at commit. `200` with the reference, the database's `reference_index_idx` and its `fs_path`. `404` when the reference has no sylph database of that idx. `409` for the reference's current database, and while a ticket may still read it (unfinished or still being reaped, or profiling against the reference before its processing names a database). `502` when the orchestrator could not delete the file (the row's delete is rolled back); `503` when no orchestrator is configured (nothing is removed). Requires **`reference:delete`** (system_admin). |
| `/api/v1/reference/{reference_idx}/placement-run/current` | GET | The placement runs that are current on the reference's active krepp build, by the krepp that the control plane's staged miint links, at the `cap_fraction` query parameter (in (0, 1], else `422`): `reference_index_idx`, `placer`, `placer_version`, `cap_fraction`, the placements minted with those settings (`processing_idxs`), and the `(prep_sample_idx, processing_idx, assembly_processing_idx)` of each of their runs placed over the membership the lake holds now, from the data plane's `current_placement_runs` DoAction. `qiita-admin backfill assembly-placement` plans from it. `404` when the reference has no active krepp build, `502` when the data plane cannot answer. Requires **`reference:write`**, the scope of the krepp build workflows. |

### Reference (read)

General `reference:read` resolvers, unrelated to the curation blocklist above.

| Route | Method | Notes |
|---|---|---|
| `/api/v1/reference/{reference_idx}/genome/{genome_idx}/member` | GET | Resolve a genome to its member features within one reference: each `feature_idx` + the reference's `accession`, feature_idx-ordered (the inverse of `export_member_genome`). A feature shared across genomes (a plasmid) is returned for each of its genomes. `404` when the pair has no members (fail-loud — an empty export is a caller error). Requires `reference:read`. The resolution step behind `qiita reference export` (added in the same change). |
| `/api/v1/reference/{reference_idx}/genome-map` | GET | The whole reference's `feature_idx` → `(genome_idx, source, source_id)` lookup, the inverse direction of the member route above, ordered by `(feature_idx, genome_idx)`. A shared plasmid contributes one entry per genome, so the count is of PAIRS. `404` for an unknown reference but `200` with `entries: []` for one with no genome-bearing features (a 16S reference legitimately has none). **`413`, not a truncated `200`, above the hard cap**, naming the real size — a lookup table silently missing rows yields a *wrong* feature table rather than a partial one. Requires `reference:read`; no new scope. |
| `/api/v1/reference/{reference_idx}/genome-map/doget` | POST | The same pairs as the JSON route above, with **no cap**: `201` with a Flight DoGet ticket for the data plane's `reference_genome_map` surface (`feature_idx`, `genome_idx` over the lake's `feature_genome` mirror) with `pair_count`, the pairs Postgres holds, and `pair_checksum`, the sum of `feature_idx × genome_idx` over them as a decimal string; the client checks the stream against both. This is the form `qiita feature-table build` reads. Same `404` for an unknown reference, `pair_count: 0` and `pair_checksum: "0"` for one with no genome-bearing features, `reference:read` or the service-only `ticket:doget`, as `POST …/ticket/doget` takes, so the `build_sylph_index` job can stream it; no new scope. |
| `/api/v1/reference/feature-genome/sync` | POST | Replace the data plane's `feature_genome` mirror with `qiita.feature_genome`, making no Postgres change; the recovery for a failed post-load sync or a change outside a load. `200` with `synced_row_count`; `503` without `PATH_SCRATCH` or when a concurrent sync held the lock; `502` when the data plane failed. Requires `reference:write`; no new scope. |

### Assembly

The de novo arm: two DoGet mints over one assembly run's contigs, the run-scoped
`feature_idx` → `genome_idx` map and membership rows beside them, and the roster an
export walks. Why `assembly:doget` sits where it does, and why the map is not a ticket
at all, is in the Scopes and roles section above.

| Route | Method | Notes |
|---|---|---|
| `/api/v1/alignment/{alignment_idx}/ticket/doget` | POST | The human alignment cohort DoGet: body `{prep_sample_idx: [...], columns: [...], include_deprecated?, include_deprecated_upstream?, as_of_event?}`; the response carries the signed ticket, `deprecated_upstreams` and `decisions` (the decision set the cohort was resolved under; `as_of_event` groups under an earlier one, 422 for a token that names no decision set). `authorize_completed_alignment_cohort` (404 → 403 → 409 for a deprecated alignment unless `include_deprecated` → 422), then every prep_sample must resolve to the alignment in its group (409 otherwise). With `include_deprecated` on a deprecated alignment the cohort is resolved exactly (`resolve_exact`): its own completed, non-withdrawn rows, still refusing a prep_sample whose mask run is withdrawn. An active alignment whose mask, or (de novo) whose assembly run, is deprecated is 409 (`reason` `deprecated_upstream`, `deprecated_upstreams`) unless `include_deprecated_upstream` (`deprecated_upstream_read`; `include_deprecated` also admits a de novo alignment's assembly run); with it the group is resolved without the upstream deprecation checks and the response's `deprecated_upstreams` names each by kind, idx, `params_hash` and reason; an exact read under `include_deprecated` names its deprecated upstreams there too. The pool cohort listing (`GET .../sequenced-pool/{pool}/alignment/{alignment_idx}/cohort`) takes both flags, and `as_of_event` for the read past a deprecated upstream (which resolves each upstream in its group; 422 for an unknown token), as query parameters; under `include_deprecated` on a deprecated alignment it lists the prep_samples its exact read resolves processed, and under `include_deprecated_upstream` on an active alignment past a deprecated upstream it leaves out the prep_samples whose mask run is withdrawn; either way it returns those left out in `left_out` (biosample accession and `QB<n>` handle, both null when the caller may not read the biosample; state, reason; the rules are stated at `definition_resolver.NO_RUN_TO_READ`). The identifier and processing mints (`POST /exported-identifier`, `POST /exported-processing`) take both in the body; `POST /definition-group/resolve` takes `include_deprecated_upstream`. Requires `alignment:doget` and a complete profile. |
| `/api/v1/assembly/ticket/doget` | POST | Sign a DoGet ticket scoped to one assembly run, minted at job **runtime** (a SLURM queue can outlive a submit-time ticket). Service-account only, on the generic `ticket:doget` — that scope is on `SERVICE_ACCOUNT_SCOPE_CEILING` and on no human role ceiling, so a human PAT cannot carry it. The signed filter is the `(prep_sample_idx, processing_idx)` pair and nothing else: `extra="forbid"` leaves no body field that reaches the filter, and the data plane refuses a `feature_idx` on the two assembly surfaces outright, so neither end of the wire can widen or narrow a run. `422` for a table outside `assembled_sequence` / `assembled_sequence_chunks`; `404` and never a ticket for a pair that never assembled — the same answer as an unknown `prep_sample_idx` or `processing_idx`, because there are no contigs to stream either way. Authorization is scope-only at this layer, matching the reference / read_masked / alignment mints. |
| `/api/v1/assembly/{prep_sample_idx}/{processing_idx}/ticket/doget` | POST | The scientist-facing counterpart, where the caller names the run. Signs the two contig surfaces and also `bin_quality`, the run's per-subject CheckM rows, and `assembly_membership`, the run's membership rows (the lake's copy, which a re-run replaces), neither of which the service route signs. `assembly:doget` + a complete profile, and the run's prep_sample readable at `Tier.VIEWER` (`filter_prep_samples_caller_can_read`). **Access is checked BEFORE existence**, inverting the alignment mint's ladder: the thing that may not exist here is `(this prep_sample, this run)`, so answering `404` first would tell an unauthorized caller whether a prep_sample they cannot read was assembled. The signed run is the authorization boundary either way — the data plane serves exactly the pair the ticket carries and knows nothing about studies or users. Run state gates all three run-scoped routes alike: `404` for a run with no row or one closed at `no_data` (no contigs to serve), `409` for `pending` or `invalidated`. `pending` means the row never closed, which covers a run still going *and* one whose ticket failed or was cancelled — nothing sweeps the gate, so a dead run reads `pending` until a resubmission under the same params re-resolves it; `invalidated` was judged untrustworthy by a person. |
| `/api/v1/assembly/{prep_sample_idx}/{processing_idx}/genome-map` | GET | One run's contig → `(genome_idx, source, source_id)` lookup, ordered by `(feature_idx, genome_idx)` — the de novo twin of `/reference/{idx}/genome-map`, and a control-plane read for the same reason: `genome_idx` and a genome's provenance exist only in Postgres. Requires `prep_sample:read` rather than the DoGet scope beside it, because this returns identifiers and provenance, no sequence and no ticket. Access is per-study and checked first, and the same `404` / `409` run-state gate as the mint above applies. **`422`, not a short `200`, when any MAG or LCG membership of the run carries no `genome_idx`** (an UNBINNED contig has no genome to reach the map with, so it is not counted — refusing over it would refuse a gap that cannot affect the answer) — those contigs are simply absent from the map, and the absence is invisible downstream: the genomes they belong to keep their other contigs, so length denominators come back short and breadth comes back high. The refusal names the backfill that fixes it. `413` above the hard cap, naming the real size, and no `truncated` field. |
| `/api/v1/assembly/{prep_sample_idx}/{processing_idx}/genome-map/doget` | POST | The uncapped form of the map above, as two Flight DoGet tickets (`201`, `AssemblyGenomeMapTicketResponse`): `genome_map_ticket` streams the `assembly_genome_map` surface, the run's MAG and LCG `(feature_idx, genome_idx)` from the lake (a NULL `genome_idx` included, so the reader can refuse it), and `genome_quality_ticket` streams the run's `bin_quality` rows. Through the map's gates before anything is signed: access first, the `404` / `409` run-state gate, and the `422` on unminted memberships. The client `feature-table build` asks it per mapped prep_sample and matches the scores to the genomes itself (`qiita_common.analytic`'s genome-quality SQL), refusing an unscored genome with the server build's wording. `assembly:doget`, the scope that opens `bin_quality` to a human; a complete profile and `Tier.VIEWER` as on the map. |
| `/api/v1/assembly/{processing_idx}/placement/doget` | POST | The Flight DoGet ticket for where the MAGs and LCGs of one assembly processing's cohort (`{reference_idx, prep_sample_idx: [...], cap_fraction}` in the body) sit on the reference's tree (`201`, `AssemblyPlacementTicketResponse`): `ticket` streams the `placement_genome_candidate` surface over the cohort's runs of the placement that the current settings mint, and `placement_params_hash` names it; both are `null` when the reference has no active krepp build or the assembly processing no such placement at that cap fraction on it. `placements_under_other_settings` counts the assembly processing's other active placements. The client `feature-table build --tree` asks it per de novo part. Which placement: `denovo_placement`. `assembly:doget`; a complete profile and each prep_sample of the cohort readable at `Tier.VIEWER`; `404` for an unknown reference; then the run-state gate per prep_sample (`404` / `409`); `422` when `processing_idx` is a placement or the cap fraction is outside (0, 1]. |
| `/api/v1/assembly/{prep_sample_idx}/{processing_idx}/membership` | GET | Every `qiita.assembly_membership` row of one run — `feature_idx`, `kind`, `bin_id` and the assembler's `raw_name` / `circularity` / `depth` / `mult` — every kind including UNBINNED, ordered by `(kind, bin_id, feature_idx)`. The genome map's gates without its `422`: no `genome_idx` is returned, so an unminted row is not a gap here. `413` above its own cap, sized to the genome map's body budget, naming the run mint's `assembly_membership` DoGet, which has no cap. The Postgres copy, which keeps a superseded row where the lake replaced it; `qiita assembly export` reads the lake's rows through the DoGet instead. Requires `prep_sample:read`. |
| `/api/v1/assembly/{processing_idx}/prep-sample` | GET | The prep_samples gated under one run that the caller may **read** (`Tier.VIEWER` on any linked study, or wet_lab_admin+), each with its gate state and biosample accession; optional `sequenced_pool_idx`, `study_idx` or `prep_sample_idx`. `/processing/{idx}/prep-sample` narrows a plain user at `Tier.ADMIN`, the submit tier, so a viewer gets none of these prep_samples there. Narrowed for a pool or study; a named `prep_sample_idx` the caller cannot read is a `403` before the run is looked up. `404` for an unknown run, `422` for a placement's processing, `413` rather than a truncated list. Requires `prep_sample:read`. |

### Read mask

| Route | Method | Notes |
|---|---|---|
| `/api/v1/mask-definition/{mask_idx}/syndna-read-count` | GET | Per-insert SynDNA read counts under one mask for the prep_samples selected by `study_idx`, `sequenced_pool_idx` and/or repeatable `prep_sample_idx` (intersected; at least one required, else `422`): the reference's inserts with their recorded accession, and per prep_sample its biosample accession, `sequenced_pool_idx` and one count per insert. All-or-nothing: `403` unless the caller reads every selected prep_sample at `Tier.VIEWER` (`filter_prep_samples_caller_can_read`; a named `study_idx` or `prep_sample_idx` is checked before any lookup; an unknown study selects nothing); each selected prep_sample is resolved across the mask's similarity group and counted under the member that it resolves to (`samples[].mask_idx`); one that is incomplete or not processed is left out of the table and listed in `left_out` with its reason (`work_ticket_idx` for a system_admin only). `409` when the masks that the selected prep_samples resolve to ran without SynDNA or count against different SynDNA references, a named prep_sample is not masked under any member, no selected prep_sample is processed, no processed one has counts (naming `qiita-admin backfill syndna-read-count`; a processed one without counts is otherwise left out as `no_syndna_counts`), or its stored counts name a feature outside the SynDNA reference; `404` for an unknown mask or an empty selection; `413` above the roster cap. A deprecated mask is `409` (`reason` `deprecated`) unless `include_deprecated=true`, which resolves each prep_sample to that mask alone (its own counts; withdrawn runs and prep_samples without a run are left out) and marks the response `deprecated` with `deprecation_reason`; for an active mask the flag changes nothing. After every refusal it mints (idempotently) each counted mask's public handle and returns it as `samples[].mask_export_processing_id`; `left_out_biosample_accession` gives each left-out prep_sample's accession. Optional `as_of_event` (a `decisions.decision_set` token) groups the definitions under that earlier decision set, everything else current (422 for a token that names no decision set); the response's `decisions` records the decision set used, without output-equivalence or event idxs. Requires `prep_sample:read`. |
| `/api/v1/read-masked/export?mask_idx=M` | GET | The roster of a masked-read export (`qiita mask export`). Names the prep_samples by public handles: at least one of `study` (a `QS`), `biosample` (a `QB`, repeatable) and `instrument_run_id` (a sequencing run's, covering every pool on it); several intersect, none is 422. Selects sequenced, non-retired prep_samples with no ENA status flag. Reads at `Tier.VIEWER` through the read rule ([data-model.md](architecture/data-model.md#who-reads-a-studys-data)): a name that is unknown, or that the caller cannot read, is listed in `missing`, the two alike (a study the caller cannot read, a biosample with no read path as on `GET /biosample/{idx}`), and so is a run that selects no prep_sample that the caller may read (a retired or ENA-flagged prep_sample is never selected); when any name is in `missing`, nothing is selected; a biosample that the caller may read is not `missing` even when none of its prep_samples is readable, and selects nothing; within a selection, a prep_sample is kept only when the caller may read it (`filter_prep_samples_caller_can_read`). Each kept prep_sample is resolved across `M`'s similarity group: a processed one whose accession can name its files is in `samples` as `{export_id, export_processing_id, export_prep_sample_id, biosample_export_entity_id, biosample_accession}` (its `QM` under the member that it resolved to and that member's `QP`, minted here, idempotently, after every refusal and all in one transaction, so a 409 mints none, and its `QL`); the rest are in `left_out` as `{export_prep_sample_id, biosample_export_entity_id, biosample_accession, state, reason}`, with no `QM` or `QP` minted, and so is a processed prep_sample whose biosample has no accession that can name its files (`not_processed`, `no_usable_accession`; `EXPORT_ACCESSION_PATTERN`). **A roster read publishes handles:** it mints a `QP` for each mask of the group that a prep_sample in `samples` resolves to, and from then on that mask's settings can no longer be edited (`PATCH /admin/definition-settings`, `published`). No `*_idx` leaves but `mask_idx` and `group`. 404 for an unknown mask; 409 when `M` is deprecated, unless `include_deprecated=true` (each prep_sample resolved to `M` alone; `deprecated`, `deprecation_reason` set), and when a mint finds the mask or a prep_sample's masking changed since the read (retry); 413 when the prep_samples selected that the caller may read are more than the roster cap. Optional `as_of_event` (a `decisions.decision_set` token) groups the definitions under that earlier decision set, everything else current (422 for a token that names no decision set); `decisions` records the decision set used. Requires `read_masked:export` (`Scope.READ_MASKED_EXPORT` says why) and a complete profile; a token minted before the caller's role carried the scope gets 403 with the stale-token header, before anything is minted. |
| `/api/v1/read-masked/export/ticket` | POST | Mints a Flight DoGet ticket on `read_masked` for the `(prep_sample_idx, mask_idx)` that a mask-kind `QM` names. Body `{export_id, include_deprecated?, as_of_event?}`; signed by `sign_read_masked`, narrowed to `MASKED_READ_EXPORT_COLUMNS`. Access first: an unknown, retired or non-mask `QM`, one whose prep_sample is retired or ENA-flagged, and one whose prep_sample the caller may not read at `Tier.VIEWER` (`filter_prep_samples_caller_can_read`), are all 404 with one body. Then 409 when the mask is deprecated and the body does not set `include_deprecated` (`reason` `deprecated`), when the prep_sample's masking under the mask has not finished, was withdrawn, or never ran (`mask_state` names which: `pending`, `invalidated`, or null), and when the prep_sample does not resolve to the mask in its group, or to it alone under `include_deprecated` (`reason` as on the cohort DoGet, plus its `resolution` without `prep_sample_idx` or `work_ticket_idx`). The TTL, and why it does not bound the download, are at `_EXPORT_TICKET_TTL_SECONDS`; the response's `decisions` records the decision set. Requires `read_masked:export` and a complete profile; a token minted before the caller's role carried the scope gets 403 with the stale-token header. |

### QC check

| Route | Method | Notes |
|---|---|---|
| `/api/v1/qc-check/{prep_sample_idx}` | GET | A prep_sample's QC check rows (invalidated ones included, without who invalidated them) and its verdict, `null` when no row counts. Gated like `GET /sequence-range`: `Tier.VIEWER` on any linked study (wet_lab_admin+ bypass), checked before existence, so a caller without access gets `403` for an existing and a non-existent prep_sample alike; an admin gets `404` for a missing one. Service accounts are refused. Requires `prep_sample:read`. |

### Sequence range

| Route | Method | Notes |
|---|---|---|
| `/api/v1/sequence-range` | POST | Mint a prep_sample's contiguous `sequence_idx` range. Service accounts only, holding `sequence_range:mint` (the orchestrator's callback; its credential is in [CP ↔ CO service-to-service auth](#cp--co-service-to-service-auth)). |
| `/api/v1/sequence-range/{prep_sample_idx}` | GET | A prep_sample's minted range, `404` when none. Requires `prep_sample:read` or `sequence_range:mint`. A caller without `sequence_range:mint` also needs `Tier.VIEWER` on any linked study (wet_lab_admin+ bypass), checked before the row is fetched, so it gets `403` for a minted, an unminted and a non-existent prep_sample alike. A `sequence_range:mint` caller is not gated per row; why, and what the body reveals, is in `get_sequence_range_route`'s docstring (`routes/sequence_range.py`). |

### Run folder

| Route | Method | Notes |
|---|---|---|
| `/api/v1/run-folder/inspect` | POST | Read a sequencing run folder on the shared filesystem and return what a submit gesture needs from it: an Illumina run's `instrument_run_id` / `instrument_model` (from `RunInfo.xml`), or a PacBio run's barcode → HiFi BAM index. `require_role_at_least(wet_lab_admin)` and **no scope** — the gate is deliberately the same role that may name a host path in a work ticket's `action_context` (`_check_ingest_paths`), because the answer is only useful to someone who can then submit against that path. Read-only, and it returns facts rather than bytes: no file content crosses the wire. The path is bounded by `PATH_INGEST_ROOTS` via the same `resolve_ingest_path` the submit gate uses, so this cannot be used to probe the filesystem outside those roots. POST rather than GET because the body carries an absolute path, which in a query string would land in access logs and proxy caches. **403 vs 404 matters here:** the control plane runs as `qiita-api` and SLURM steps as `qiita-job`, with different group membership, so a folder the job can read may be one the control plane cannot — that case answers 403 naming the situation, never 404, which would send an operator hunting for a typo in a path that is correct. |

### Definition group

| Route | Method | Notes |
|---|---|---|
| `/api/v1/definition-group/resolve` | POST | Body `{definition_kind, definition_idx, prep_sample_idx: [...], as_of_event?, include_deprecated?, include_deprecated_upstream?}`: the named definition's similarity group and, per prep_sample, `processed` under a member, `incomplete` or `not_processed`, with the reason (`definition_resolver`). The two flags read past the deprecated upstream kinds they admit (`admitted_deprecated_upstream_kinds`: a deprecated assembly run under either, a deprecated mask only under `include_deprecated_upstream`). `require_human` + `prep_sample:read`, each prep_sample readable at `Tier.VIEWER`, all-or-nothing (`authorize_prep_sample_cohort`); 404 for an unknown definition and 422 for one whose group reads a processing of a workflow whose runs are not read per prep_sample (only `long-read-assembly`'s are), both before the cohort is checked. The response carries internal ids (`definition_idx`, `mask_idx`); each prep_sample's `work_ticket_idx` (the ticket an `incomplete` prep_sample waits on) is returned to a system_admin only (`sees_resolution_tickets` says why) and omitted for every other caller, here, in the SynDNA count export's `left_out` and in the alignment cohort DoGet's 409 `samples`. Optional `as_of_event` (a `decisions.decision_set` token) groups the definitions under that earlier decision set, everything else current (422 for a token that names no decision set); the response's `decisions` records the decision set used, without output-equivalence or event idxs. |

### Exported identifier

| Route | Method | Notes |
|---|---|---|
| `/api/v1/exported-identifier` | POST | Mint (or recover) the public `export_id` (`QM<n>`) for each processed prep_sample — `(alignment_idx, prep_sample_idx)` — in a cohort, so a published table can name its prep_samples without carrying our internal ids. `require_human` + `prep_sample:read`, and **that read scope covers a write on purpose**: the row it creates is a name, the mint is idempotent, it exposes nothing the caller could not already see, and the authority it takes is exactly "may I read this prep_sample" — a separate write scope would have to be granted to precisely the roles that can already read one. No complete-profile requirement, unlike the alignment mint, which hands out access to raw sequence-derived data. The **same** all-or-nothing gate as that mint (`filter_prep_samples_caller_can_read` at `Tier.VIEWER`, `wet_lab_admin` bypassing), so the two cannot disagree about who may read a prep_sample. Refusals are ordered alignment `404` → access `403` → deprecated alignment `409` (`reason` `deprecated`, unless `include_deprecated`) and deprecated upstream `409` (`reason` `deprecated_upstream`, unless the flags admit it: `include_deprecated_upstream`, or `include_deprecated` for a deprecated assembly run; `POST /api/v1/exported-processing` takes the same body fields) → completeness `422`, mirroring the mint exactly; the `403` is truncated and uncorrelated for the reason given there, and the `422` subsumes an unknown `prep_sample_idx` (no gate row) so a typo cannot vanish from an all-or-nothing answer. A refusal mints nothing. POST because a cohort spans pools and would exceed nginx's request-line cap in query params. No new scope. |

### Feature table

| Route | Method | Notes |
|---|---|---|
| `/api/v1/feature-table` | POST | A feature table of stored values over a cohort: a method whose values the lake stores per (processed sample, feature) (the methods in `SOURCES`: `amplicon`, `sylph-profile`), its parameters, the `value` to carry when the method stores more than one (`sylph-profile`: `taxonomic_abundance` or `sequence_abundance`; `422` when omitted or not stored), and a cohort (`FeatureTableRequest`): a study's prep_samples, or the prep_samples of a list of biosamples, the study or biosamples named by any identifier kind the study and biosample lookups take, as `{key, value}` or `{key, values}` (default `export_entity_id`, a QS or QB). A value that names no study is `404`; values that name no live biosample are refused together (`422`, listing each). The control plane draws on the method's active runs over the cohort whose settings match, and refuses (409, listing the settings found) runs that disagree on what makes features comparable. A reference-valued parameter (amplicon's `sortmerna_reference`, sylph-profile's `sylph_reference`) names the reference by its public `{name, version}`, never its idx (`404` for one no reference carries), and the answer reports it the same way; runs over different ones are refused (409, naming each). Answers one Arrow IPC stream: a row per value, sparse COO `(sample, feature, value)`, carrying for an ASV its `sequence`, `length` and `md5` (a sylph row's feature is a reference genome's handle, with no sequence), with the table's columns (JSON: each processed sample's QM and its biosample's public name, with the runs' shared settings) and the row count in the schema's metadata; with `taxonomy` naming a reference by its public `(name, version)`, also each feature's lineage under it (a genome's is its member features' in that reference), as a column per rank on each row, read from `reference_taxonomy_visible` under tickets scoped to the reference and a chunk of the table's features each (404 for an unknown reference; 409 for one that is not `active`/`indexing`, a host reference, or a kind that carries no taxonomy; all before any read). `require_complete_profile` + `prep_sample:read`, plus the scope the cohort's lookup needs (`study:read` for a study, `biosample:read` for biosamples), checked before any name is resolved, with the **same** all-or-nothing cohort gate the other cohort reads use (`authorize_prep_sample_cohort` at `COHORT_MIN_TIER`, `wet_lab_admin`+ bypassing), checked after the study or biosamples are looked up: a biosample cohort's live prep_samples before its processed samples are resolved, a study cohort's study tier before and its prep_samples once resolved and before anything is read from the data plane. The values ticket names the cohort's runs and prep_samples as two lists, which the data plane applies independently; the control plane keeps only the cohort's own (run, prep_sample) pairs (`stage_cohort_values`). POST because a cohort would exceed nginx's request-line cap in query params. No new scope. |

## CLI (`qiita-admin`)

Installed as the `qiita-admin` console script via `qiita-control-plane`'s pyproject. Subcommands:

| Subcommand | Path | Notes |
|---|---|---|
| `set-system-role --email X --role Y` | direct DB | Bootstrap path — sets `qiita.principal.system_role` by email lookup against `qiita.user`. A change of role revokes the user's `browser` tokens in the same transaction, one `token_revoke` event each with no actor; the role change itself writes no event. Refuses to operate on `idx=1`. The user must have logged in via AuthRocket at least once (which is what creates their `principal+user` rows). |
| `principal set-role --email X --role Y --reason R` | HTTP | Resolves the email via `POST /api/v1/admin/principal/lookup-by-email`, then calls `PATCH /api/v1/admin/principal/{idx}/system-role`, so the change is audited with its reason (which must not be blank). Refuses a disabled or retired user, and sends nothing when the user already holds the role. Requires a PAT carrying `admin:user`. `--help` says when the change reaches the user's existing tokens and that it revokes the user's browser tokens. Prefer this over `set-system-role` once a `system_admin` exists. |
| `whoami` | HTTP | Calls `GET /api/v1/auth/whoami`. PAT read from `QIITA_TOKEN` env or `~/.qiita/token` (mode 0600 expected). |
| `token revoke-all --principal-idx N (--origin O \| --all)` | HTTP | `--origin O` calls `POST /api/v1/admin/principal/{N}/revoke-tokens?origin=O`; `--all` calls `POST /api/v1/admin/principal/{N}/revoke-all-tokens`, which revokes every token of the principal. One of the two is required. `cli` covers the tokens `qiita login` / `qiita-admin login` saved and any minted by `POST /auth/pat`; `browser` covers the sessions of web sign-ins; `service` covers a service account's tokens. |
| `login` | HTTP | Drives the LoginRocket Web flow end-to-end. Spawns a localhost loopback HTTP server, opens the browser to `/api/v1/auth/login?cli=1&port=N`, captures the one-time code from the redirect, exchanges it at `/api/v1/auth/cli-exchange`, and writes the PAT to `--token-file` (default `~/.qiita/token`, mode 0600). On timeout or error, prints an actionable message and exits non-zero. Then offers the terms of use as `qiita login` does. |
| `actions sync [--workflows-dir DIR]` | direct DB | Loads every action YAML under `--workflows-dir` (default `./workflows`) and upserts the YAML-authoritative columns into `qiita.action` in one transaction. Idempotent — re-runs converge to YAML state without touching operational columns (`enabled` / `first_seen_at` / `disabled_*`). Reads `DATABASE_URL` from env. |
| `ticket force-fail --idx N --reason R --stage S [--step-name …]` | direct DB | Transitions a non-terminal `work_ticket` to `state=failed` with captured `failure_type` (`permanent`) / `failure_stage` / `failure_step_name` / `failure_reason`. Mirrors the schema CHECK (`--step-name` required iff `--stage=step_run`); refuses already-terminal tickets. Replaces the hand-written `UPDATE qiita.work_ticket` recovery pattern. Reads `DATABASE_URL` from env. |
| `ticket cancel [IDX …] [--action-id A [--sequencing-run-idx R \| --sequenced-pool-idx P]]` | HTTP | Calls `POST /api/v1/work-ticket/cancel` (`work_ticket:cancel`, system_admin). Sets each named ticket that is pending, queued, processing or failed to `cancelled` (a failed one loses its `failure_*` columns, which the control plane logs), then scancels every SLURM job of each named ticket whatever its state. `--action-id` selects that action's pending, queued and processing tickets, never failed ones. A cancelled ticket can be run again with `qiita ticket run`. Each cancel marks the ticket (`reap_pending_since`, `reap_note`) before its scancel; `/run` and `rerun-block` refuse the ticket (409, `reap_pending`) until a reap succeeds. A failed or interrupted reap leaves the mark; running this command again on the ticket reaps it again, and a clean reap clears the mark whether the ticket was named by idx or selected by `--action-id`. `GET /api/v1/work-ticket/{idx}` and `GET /api/v1/work-ticket` return `reap_pending_since` to every caller who may read the ticket, and `reap_note` (the in-flight marker or the reap's error text) to a system_admin only (None otherwise); `/run`'s 409 names the error for a system_admin only. |
| `fanout list` / `set KIND KEY (--max-inflight N \| --clear)` / `pump KIND KEY` | HTTP | `GET /api/v1/work-ticket/fanout`, `PATCH /api/v1/work-ticket/fanout/{kind}/{key}` and `POST .../pump` (`work_ticket:cancel`, system_admin). `list` shows each fan-out cohort with held or in-flight children, and any cohort with an override set; `set` sets or clears a cohort's in-memory in-flight cap (1..`MAX_FANOUT_OVERRIDE`) and pumps it; `pump` re-triggers a cohort's pump without changing its cap. `KIND` is `shard`, `read_mask_block` or `align_block`. JSON on stdout, a summary on stderr that says why a pump released nothing. |
| `dispatch-cap [--set N \| --reset]` | HTTP | Without flags, `GET /api/v1/work-ticket/dispatch-cap`; `--set N` / `--reset`, `PATCH` with `{max_inflight: N}` / `{max_inflight: null}` (`work_ticket:cancel`, system_admin). Reads the control plane's process-wide dispatch cap (`DISPATCH_MAX_INFLIGHT` at boot) and sets or clears its in-memory runtime override, one of the allowed values and at most `max_settable` (`DISPATCH_MAX_INFLIGHT_CEILING`, or when unset the most the connection pool sized from `DISPATCH_MAX_INFLIGHT` carries); a restart drops it. Prints the JSON on stdout and a one-line summary on stderr. |
| `compute-readiness [--orchestrator-venv …] [--no-slurm-probe] [--json] [--probe-timeout-seconds …]` | subprocess | Subprocess-execs `<venv>/bin/python -m qiita_compute_orchestrator.cli.compute_readiness` to exercise the path `qiita-job` needs and report per-check status (JWT, CP `/healthz`, `SLURM_NATIVE_PYTHON` on host, plus an optional SLURM probe-job). Returns the subprocess exit code verbatim. |
| `owner-biosample-id --study-idx N [--sequenced-pool-idx P] --output FILE` | HTTP | Calls `GET /api/v1/admin/study/{N}/owner-biosample-id` (forwarding `--sequenced-pool-idx` as a query param) and writes the result as a TSV to `--output` (created mode 0600; the owner names never touch stdout — only a row-count summary does). Requires a PAT carrying `admin:biosample_owner_id_read`. |
| `reference list [--host] [--active] [--name NAME] [--version VERSION]` | HTTP | Calls `GET /api/v1/reference` and prints each reference with its `reference_idx` (`qiita reference list` drops it). |
| `translation list` | HTTP | Calls `GET /api/v1/admin/translation` and prints the missing-translations report. wet_lab_admin+, with a token carrying `admin:translation_read`. |
| `reference exclusion add (--genome-idx N \| --feature-idx N) --reason R` / `remove (…)` / `sync` | HTTP | The write surface for the global reference blocklist, via the `/reference/exclusion` routes above. `add`/`remove` take a required, mutually-exclusive target; `sync` takes none (force-resync the mirror). Requires a PAT carrying `reference:exclusion:write`. The read-only `list` lives under the `qiita` CLI (below), since a `reference:read` query any user can run belongs there. |
| `reference host-contig-flag add --reference-idx N (--accession A … \| --accession-file F \| --feature-idx N … \| --sequence-file F (--contig NAME … \| --all-records) [--mask-bed B]) --reason R` / `remove --reference-idx N (--accession … \| --accession-file … \| --feature-idx …)` | HTTP | Flag / soft-unflag contigs of a host reference via the `/reference/{idx}/host-contig-flag` routes above. `--sequence-file` hashes the FASTA's records (those named by `--contig`, or every record with `--all-records`) locally with miint and flags them by sequence; `--mask-bed` masks the BED's intervals of the records it names instead of leaving them out. Requires a PAT carrying `reference:exclusion:write`. The read-only `list` lives under the `qiita` CLI. |
| `host-filter-profile repoint --profile-idx N --rype-reference-idx R [--minimap2-reference-idx M \| --no-minimap2] --reason T` | HTTP | `PATCH /api/v1/host-filter-profile/{N}`. Without either minimap2 option the body omits it, so the route keeps the profile's second stage. Requires a PAT carrying `mask_definition:lifecycle`. `list` / `history` live under the `qiita` CLI. |
| `host-filter-profile mask-successor --mask-idx M (--profile-idx N \| --rype-reference-idx R (--minimap2-reference-idx K \| --no-minimap2))` | HTTP | `POST /api/v1/mask-definition/{M}/successor` with the profile, or with both host references (the second stage must be named, never implied). Requires a PAT carrying `mask_definition:lifecycle`. |
| `krepp-index remove --reference-idx N --reference-index-idx M` | HTTP | Calls `POST /api/v1/reference/{N}/index/{M}/remove` (`reference:delete`, system_admin). Registering and activating a build are workflows (`reference-index-register`, `reference-index-activate`); [`docs/runbooks/krepp-index.md`](runbooks/krepp-index.md). |
| `sylph-index remove --reference-idx N --reference-index-idx M` | HTTP | Calls `DELETE /api/v1/reference/{N}/sylph-database/{M}` (`reference:delete`, system_admin): deletes sylph database M and its file unless it is the reference's current database or an unfinished ticket reads it. A database is built with the `build-sylph-index` workflow. |
| `alignment deprecate N --reason R [--superseded-by M]` / `activate N` / `invalidate N --prep-sample-idx … --reason R` / `restore N --prep-sample-idx …` / `abandon-plan N [--allow-rearmed]` | HTTP | The alignment lifecycle routes under `/api/v1/alignment-definition/{N}`: `status` (deprecate is refused, 409, while any work ticket under the alignment is unfinished, `reason` `live_work` with `work_ticket_idx`, and while the alignment is a side of a joining (`same` or `similar`) output equivalence, `reason` `joining_equivalences` with `output_equivalence_idx`; both carry the message in `detail`), `sample-status`, and `abandon-plan` (gives up on the plan's unfinished blocks so `only_missing=true` re-plans their prep_samples; it refuses a block that `rerun-blocks` re-armed and that has not completed again, unless `--allow-rearmed`). Requires a PAT carrying `alignment_definition:lifecycle`. |
| `alignment rerun-blocks N --work-ticket-idx … --reason R --baseline-file F [--allow-deprecated-mask] [--force-rearm] [--wait-only] [--execute] [--pending-warn-min M] [--poll-seconds S] [--wait-deadline-h H]` / `purge-sample-rows N --prep-sample-idx P --reason R` | HTTP | `rerun-blocks` re-runs one batch of at most 6 align block tickets: it calls `POST /api/v1/alignment-definition/{N}/rerun-block` once per ticket, waits until each ticket it re-armed is terminal, and prints a JSON report. Dry run by default. It never sends a request twice; a ticket missing from the `--baseline-file` snapshot, or whose `updated_at` differs from it, is skipped unless `--force-rearm`, and a 5xx without a reason code, or a timeout, stops the batch and is reported `unknown` for the operator to resolve. `purge-sample-rows` calls `POST …/{N}/purge-sample-rows`, refused for a prep_sample with a gate under the alignment. Both require a PAT carrying `alignment_definition:lifecycle`; `rerun-block` also runs the stored ticket through the submit gates as `/work-ticket/{idx}/run` does, the align action's audience and `prep_sample:write` among them. [`docs/runbooks/align-block-rerun.md`](runbooks/align-block-rerun.md) is the procedure. |
| `output-equivalence list [--verdict V] [--kind K] [--limit N] [--after IDX] [--all]` / `show N` / `open KIND A B` / `decide N --verdict same\|similar\|different\|not_benchmarked --reason R` / `revoke N --reason R` | HTTP | The `/api/v1/admin/output-equivalence` routes. Prints the JSON and a one-line summary per output equivalence on stderr. `list` prints one page, newest first; `--after` takes the cursor it names and `--all` fetches every page. Requires a PAT carrying the kind's lifecycle scope. [`docs/runbooks/deciding-output-equivalence.md`](runbooks/deciding-output-equivalence.md) is the procedure. |
| `definition edit-settings KIND N --params-file F [--workflow W] [--version V] --reason R` | HTTP | `PATCH /api/v1/admin/definition-settings/{kind}/{idx}` with the JSON object in `F` as the whole new params. Prints the recorded edit and a one-line summary on stderr. Requires a PAT carrying the kind's lifecycle scope (`mask_definition:lifecycle`, `alignment_definition:lifecycle` or `processing:lifecycle`; system_admin). |
| `terminology robot-command --input FILE [--export FILE] [--executable CMD]` | local | Prints the ROBOT `export` command to run against a staged OWL file, requesting the columns the OWL extractor reads (`ID`, `LABEL`, `owl:deprecated`, `IAO:0100001`, `oboInOwl:hasAlternativeId`) over `--include classes`. Prints only — nothing in the control plane executes ROBOT, on any host, so the operator runs the printed command themselves before `prepare-owl`. `--executable` (default `robot`) takes a whole command, so a container runtime's tokens can lead it. Intended to be temporary, until ROBOT runs inside the apptainer/workflow/slurm pipeline like every other external tool. |
| `terminology prepare-owl --export FILE --name N --version V [--term-id-prefix P] [--output-dir DIR]` / `prepare-taxdump --taxdump FILE --name N --version V [--output-dir DIR]` | local files | Turns a release source into the three files `load` consumes: `terms.tsv`, `closure.tsv`, and `manifest.json` declaring both digests. `--output-dir` defaults beside the input and is created if absent (exit 2 if it cannot be); a source that cannot be read is exit 1, leaving no directory behind. `prepare-owl` reads a ROBOT export, and `--term-id-prefix` keeps only that prefix's term ids so classes the source imports from other vocabularies stay out — a replacement pointer reaching outside the prefix is dropped with a warning, since a replacement resolves within one terminology. `prepare-taxdump` reads a `taxdump.tar.gz` (or `new_taxdump.tar.gz`) in place with nothing unpacked, through duckdb-miint's taxdump readers — the archive must be a gzipped tar carrying its `.dmp` members at the top level, and a directory of extracted members is refused. A live taxon takes its scientific name as `label` and its genbank common name as `alternate_label`, a merged taxon becomes obsolete pointing at its survivor, and a deleted one becomes obsolete with no replacement; term rows land in taxon-id order, so the same archive always yields the same digest. Until closure calculation is implemented, **the closure table is always written header-only**, so a loaded terminology resolves terms but answers no subsumption queries. |
| `terminology load --manifest FILE --terms FILE --closure FILE [--tolerate-anomalies]` | direct DB | Applies a prepared release in one transaction, ending with the `qiita.terminology` row `active`, and prints how many terms were inserted, relabeled, obsoleted, or merged. The three files are named individually and copied into a temporary directory, so no staging directory has to exist on the host; both tables are verified against the manifest before either is parsed, so a file that does not match is refused before any row is written. Reloading over an existing release leaves a term row alone when none of its stored values differ, except that a term carrying a replacement pointer is rewritten every load and the closure table is rebuilt whole. `--tolerate-anomalies` absorbs a release that silently dropped terms (auto-obsoleting them), records an unresolvable replacement pointer as a note, and drops a closure row naming an endpoint the release does not define; a live term carrying a replacement pointer always refuses the load either way. Reads `DATABASE_URL` from env (exit 2 when unset). |

## CLI (`qiita`)

End-user companion to `qiita-admin`, installed as the `qiita` console script via the same pyproject. Subcommands grow as the user surface lands; current set:

| Subcommand | Path | Notes |
|---|---|---|
| `login` | HTTP | Same LoginRocket loopback flow as `qiita-admin login`; defaults to writing the PAT to `~/.qiita/token`. Then, for a user who has not accepted the current terms of use, prints the terms' link, says that `qiita terms show` prints their full text, prints the ABS statement and asks to accept them; on a non-interactive stdin it prints `qiita terms accept` instead of asking. |
| `whoami` | HTTP | Calls `GET /api/v1/auth/whoami`. |
| `terms show` | HTTP | Calls `GET /api/v1/terms` without a token and prints the terms' link and version, their full text, the ABS statement and the notice for data users. |
| `terms accept` | HTTP | Calls `GET /api/v1/terms`, prints the terms' link and the ABS statement, then `POST /api/v1/terms/acceptance` with that version. Running it is the acceptance. |
| `token revoke-all --origin O` | HTTP | Calls `POST /api/v1/auth/token/revoke-all?origin=O`, `O` being `cli` or `browser` (a user holds no `service` token). `--origin cli` revokes the tokens `qiita login` saved and any minted by `POST /auth/pat`, the one the command uses included, so run `qiita login` afterwards. `--origin browser` revokes your browser sessions, signing you out of every browser (the web pages' "Sign out of all browsers" does the same). `--origin` is required. |
| `profile set [--affiliation ... --address ... --phone ... --orcid ... --[no-]receive-processing-emails --language ... --color-scheme ... --density ... --[no-]show-cli-commands]` | HTTP | Calls `PATCH /api/v1/user/me` with only the fields the caller actually supplied (matches the server's `exclude_unset` semantics). Used to fill `affiliation`/`address`/`phone` so `qiita.user.profile_complete` flips to true, and to store the web interface's Settings in the profile (`--language`, `--color-scheme` and `--density` take `''` to clear one). Prints the updated profile. |
| `study create --title T [--alias … --description … …] [--owner-email E] [--study-idx N]` | HTTP | Calls `POST /api/v1/study`. The caller owns the study unless `--owner-email` names another user, resolved through `POST /api/v1/admin/principal/lookup-by-email`, which requires a system_admin token carrying `admin:user` (the create itself admits wet_lab_admin on behalf); that user must have a complete profile and be neither disabled nor retired, or the create answers 422. `--study-idx` creates the study at that idx in the band reserved for studies from legacy Qiita (see [the data model](architecture/data-model.md#legacy-import-reserved-range--study-prep_sample-and-sequenced_pool)); system_admin only. |
| `study list [--query Q] [--min-tier T] [--limit N] [--after-study-idx C] [--all]` | HTTP | Calls `GET /api/v1/study`. Defaults to your own and shared studies (`--min-tier viewer`); `--min-tier public` lists every study you can read (for wet_lab_admin+, every study); `--all` follows the cursor to the end. |
| `study list --public [--limit N] [--after-study-export-id QS<n>] [--all]` | HTTP | Calls `GET /api/v1/study/public` with no token, so it works without `qiita login`: the public studies' public view, the same for every caller. `--all` follows the handle cursor (`next_after`) to the end. Refuses `--query`, `--min-tier` and `--after-study-idx`. |
| `study get (--study-export-id QS<n>\|CLASSIC_ID \| --study-idx S)` | HTTP | By `--study-export-id`, calls `GET /api/v1/study/handle/{handle}`, with the token when one is set and with none otherwise, so a public study's public view needs no login. When the server refuses the token itself (401, a revoked or expired one), it reads once more with none and says so on stderr; a 403 or any other refusal is reported as it is. A token file that exists but cannot be read is an error, not a signed-out read. By `--study-idx`, calls `GET /api/v1/study/{S}`, which needs the token. |
| `study access list (--study-export-id X \| --study-idx S)` | HTTP | Calls `GET /api/v1/study/{S}/access`. |
| `study access grant (--study-export-id X \| --study-idx S) --email E --tier T` | HTTP | Calls `POST /api/v1/study/{S}/access`. `--tier` is `viewer`, `member` or `admin`. |
| `study access set-tier (--study-export-id X \| --study-idx S) --principal-idx P --tier T` | HTTP | Calls `PATCH /api/v1/study/{S}/access/{P}`. |
| `study access revoke (--study-export-id X \| --study-idx S) --principal-idx P` | HTTP | Calls `DELETE /api/v1/study/{S}/access/{P}`; prints the removed row. |
| `study traditional-knowledge set (--study-export-id X \| --study-idx S) --answer used\|not_used` | HTTP | Calls `PUT /api/v1/study/{S}/traditional-knowledge`. The study's owner only. |
| `study delete (--study-export-id X \| --study-idx S) [--force]` | HTTP | Calls `DELETE /api/v1/study/{S}` (see the Admin table), with `force=true` under `--force`, and prints what it removed, or the server's refusal. system_admin only. |
| `ticket list [--state S] [--active] [--all] [--sequenced-pool-idx P] [--prep-sample-idx N] [--action-id A] [--failure-type T] [--study QS<n>\|CLASSIC_ID] [--follow-on-error] [--dismissed yes\|no] [--limit N]` | HTTP | Calls `GET /api/v1/work-ticket`: the caller's own tickets, or every originator's with `--all` (wet_lab_admin+). `--study` takes the study's handle or a classic id and keeps the tickets whose target reaches it; a study that the caller cannot read gets the refusal that `GET /api/v1/study/{idx}` gives it. `--follow-on-error` keeps COMPLETED tickets whose follow-on was refused and leaves out the dismissed ones, and is refused with `--dismissed yes`, `--active`, `--failure-type` or a `--state` other than completed; `--dismissed` keeps (`yes`) or leaves out (`no`) the tickets that their originator dismissed in their current state. |
| `ticket steps IDX` | HTTP | Calls `GET /api/v1/work-ticket/{IDX}/step`: every step attempt with its state, and on a failed one its failure kind and reason. The originator or wet_lab_admin+ (404 otherwise); `job_name` is returned to wet_lab_admin+ only. |
| `ticket dismiss IDX` | HTTP | Calls `POST /api/v1/work-ticket/{IDX}/dismiss`. The ticket's originator only (404 for another user, 403 for a wet_lab_admin+ who did not submit it); refused (409) unless the ticket is FAILED with `failure_type` retriable or COMPLETED with a `follow_on_error`. See [processing.md](architecture/processing.md) (Dismissal). |
| `ticket summary` | HTTP | Calls `GET /api/v1/work-ticket/summary`: the caller's own tickets' counts by state, the tickets running now, and the tickets that need attention, from one snapshot. |
| `action list` | HTTP | Calls `GET /api/v1/action`: the enabled action versions that the caller may submit, by the audience and scope checks that `POST /api/v1/work-ticket` makes. |
| `biosample retire --biosample-idx B --reason R` / `biosample un-retire --biosample-idx B` | HTTP | Calls `PATCH /api/v1/admin/biosample/{B}/retired` (see the Admin table) with `retired` true or false, and prints `{biosample_idx, retired}`, or the server's refusal. system_admin only; a credentialed API call, so it lives here. |
| `reference load --fasta F --data-plane-url U --name … --version … [--resume] [--taxonomy/--tree/--jplace/--genome-map …] [--no-watch]` | HTTP | Uploads FASTA + optional inputs (Arrow `do_put` to the data plane) and submits the reference-add work-ticket, then watches it to terminal. Needs `reference:write` (wet_lab_admin tier) plus `ticket:doput`, not `admin:*` — a credentialed API call, so it lives here rather than in `qiita-admin`. |
| `submit-reads --prep-sample-idx N --fastq F [--reverse-fastq R] \| --bam B --data-plane-url U [--no-watch]` | HTTP + Flight | Streams one prep_sample's reads from the caller's own machine (Arrow `do_put` to the data plane) and submits `fastq-to-parquet` / `bam-to-parquet` against the upload handle. Needs `ticket:doput` + `prep_sample:write`, both on the USER ceiling — this is the route a user takes instead of naming a host path in `action_context`, which is wet_lab_admin+. |
| `submit-ena-import ACCESSION [ACCESSION ...] \| --from-file FILE [--no-watch] [--poll-interval-seconds S] [--timeout-seconds S]` | HTTP | Calls `POST /api/v1/ena-import-batch` with the given INSDC study or run accessions and, by default, polls `GET .../ena-import-batch/{idx}` to terminal. `require_human_with_role(wet_lab_admin)` — an operator gesture, not a plain-user one. |
| `ena-import-status IDX` | HTTP | Calls `GET /api/v1/ena-import-batch/{idx}`. Same role gate as `submit-ena-import`. |
| `ena-import-list [--mine] [--since TS] [--limit N]` | HTTP | Calls `GET /api/v1/ena-import-batch`: batches newest first with per-state item counts. Same role gate as `submit-ena-import`. |
| `reference exclusion list --reference NAME VERSION` | HTTP | Calls `GET /reference/{idx}/exclusion` — what the global blocklist filters from one reference (blocked members + `reason` + external ids). A `reference:read` query any authenticated user can run, so it lives here; the `add`/`remove`/`sync` write surface is `qiita-admin`. |
| `reference host-contig-flag list --reference NAME VERSION [--include-unflagged]` | HTTP | Calls `GET /reference/{idx}/host-contig-flag` — the contigs of a host reference flagged as not-host, with accession or flagged name, mask intervals and reason. |
| `reference derive-host --source-reference NAME VERSION --name ... --version ...` | HTTP | Calls `GET /reference/{src}/index`, then `POST /reference/{src}/derive`, then `POST /work-ticket` (`host-reference-derive`), and polls the ticket unless `--no-watch`. Rebuilds each host index type the source has (rype, minimap2) with the source's `w` / preset; `--no-*-index`, `--rype-w` and `--minimap2-preset` override. Refuses before creating anything when the source has no host index or the flags would build none. |
| `reference derive-genome-subset --source-reference NAME VERSION --name ... --version ... --genome-source S --genome-list FILE` | HTTP | Calls `POST /reference/{src}/derive-genome-subset` with the ids in `FILE`, one per non-blank line, then `POST /work-ticket` (`reference-genome-subset-derive`), and polls the ticket unless `--no-watch`. |
| `reference derivation --reference NAME VERSION` | HTTP | Calls `GET /reference/{idx}/derivation` — the source of a derived reference and what it holds: the flagged contigs a host derivation excluded, or how many genomes a genome subset kept. |
| `host-filter-profile list [--platform P]` / `history --profile-idx N` | HTTP | Calls `GET /host-filter-profile` / `GET /host-filter-profile/{N}/change`. |
| `reference export --reference NAME VERSION --genome-idx M [--genome-idx …] [--format fasta\|parquet] --output-dir D --data-plane-url U` | HTTP + Flight | Export one or more genomes' sequences to `<name>_<version>.<genome_idx>.{fasta.gz\|parquet}`, with `%` and `_` in the name written `%25` and `%5F`. Resolves each genome's members (`GET …/genome/{idx}/member`), mints a chunk DoGet ticket (`POST …/ticket/doget`), and streams the bytes over Flight — FASTA reassembled via miint's `FORMAT FASTA` writer with accession headers, or the raw `reference_sequence_chunks` rows as Parquet. Needs only `reference:read` — the member route requires it, and the DoGet ticket route accepts it (any-of with the service-only `ticket:doget`), since reference sequences are public reference data. A shared plasmid is exported for each of its genomes. |
| `assembly export --processing-idx N (--prep-sample-idx P \| --sequenced-pool-idx P \| --study-idx S) [--kind LCG\|MAG\|UNBINNED …] [--min-bp/--max-bp B] [--min-completeness/--max-contamination PCT] --output-dir D --data-plane-url U` | HTTP + Flight | One gzipped FASTA per genome, `<biosample accession>_<bin_id>.fasta.gz`, plus `genomes.tsv` and `contigs.tsv`; no internal identifier in any of them. Walks `GET /assembly/{N}/prep-sample`, then per sample the membership Parquet and three run mints (`assembled_sequence`, `bin_quality`, `assembled_sequence_chunks`). Refuses, writing nothing, on a `pending`/`invalidated` prep_sample, a prep_sample whose biosample has no accession, a name repeated in one export, membership and stream disagreeing, or a record whose reassembled length differs from `sequence_length_bp`. Default kinds LCG and MAG. Writes `notice.txt` beside them: the notice for data users from `GET /api/v1/terms`. |
| `feature-table build … [--include-deprecated] [--include-deprecated-upstream]` | HTTP + Flight | The bundle carries `<stem>.notice.txt` beside the table: the notice for data users from `GET /api/v1/terms`. `--include-deprecated` reads a deprecated `--alignment-idx` or `--denovo-alignment-idx` alone (refused without it) and passes `include_deprecated` to the cohort listing, the cohort DoGet and the identifier and processing mints; the manifest marks each part read this way `deprecated`, and records what that read left out (every prep_sample it does not resolve processed, for any reason but `no_run` / `no_data`) by the biosample's accession and `QB<n>` handle, both null when the caller may not read the biosample (`table.left_out`, `table.denovo.left_out`; one `table.left_out` list, each entry named by `export_id` or, without one, by those biosample handles, which two prep_samples of one biosample can share). It also reads a de novo arm whose assembly run is deprecated. `--include-deprecated-upstream` reads an active alignment whose mask or assembly run is deprecated and passes `include_deprecated_upstream` to the resolve and every route above; the manifest part names each deprecated upstream (`deprecated_upstreams`: kind, `params_hash`, reason), as it does for one an exact `--include-deprecated` read reads; over the default cohort, the prep_samples the cohort listing leaves out under it (a withdrawn mask run) are recorded in `table.left_out`. `--as-of-event TOKEN` sends `as_of_event` to the routes it resolves through; its output records `decisions`. |
| `feature-table select --method M [--value V] [--parameter KEY=VALUE …] (--study V \| --biosample V [V …]) [--key K] [--taxonomy NAME VERSION [--classified-only]] --output F [--format biom\|parquet]` | HTTP | Writes a feature table of stored values from `/feature-table` above, with `feature-table build`'s writer: the table (columns by QM, rows by exported-feature handle), the identifier map (each column's QM and biosample), a manifest naming the method, the value and its unit (`value_unit`: `count`, or `percent` for sylph's abundances), its runs' shared settings and the cohort by QM, and, for a method whose features are sequences (amplicon), `<stem>.sequences.parquet` mapping each handle to its sequence and md5; `--value` names which value a method storing more than one carries (`sylph-profile`: `taxonomic_abundance` or `sequence_abundance`); a reference setting (`sortmerna_reference`, `sylph_reference`) is given as `--parameter sylph_reference='{"name": …, "version": …}'`, and the manifest names it the same way; with `--taxonomy`, `<stem>.taxonomy.parquet` with each feature's lineage and the reference recorded in the manifest; `--classified-only` then keeps only the features that the named reference classifies, in the table, its sequences and its lineage, narrowed on the caller's machine from the table it downloaded (the identifier map still names every column), and records how many features it dropped; it refuses when the reference classifies none of them. Writes `<stem>.notice.txt` beside the table too: the notice for data users from `GET /api/v1/terms`. Refuses, writing nothing, on a name already occupied, a table feature with no sequence, an answer for another method, or an answer whose sequence column does not match its method. |
| `mask syndna-read-count --mask-idx M (--study-idx S \| --sequenced-pool-idx P \| --prep-sample-idx N …) --output F [--format biom\|parquet] [--prefix-pool] --data-plane-url U [--feature-names species\|accession] [--include-deprecated]` | HTTP + Flight (Flight for `species`, the default) | Calls `GET /mask-definition/{M}/syndna-read-count` and writes `(sample_id, feature_id, value)` as BIOM (default; zero cells omitted) or Parquet. Each prep_sample's `sample_id` is its biosample accession, or `<sequenced_pool_idx>_<accession>` under `--prefix-pool`; inserts by the reference taxonomy's `species` over a reference DoGet (default), or by the recorded FASTA header with `--feature-names accession`. Lists on stderr the prep_samples the route left out. Writes `<F>.metadata.json` beside the table (BIOM cannot carry sample metadata): each sample_id's accession and mask handle (`QP<n>`), the left-out prep_samples by accession with state and reason, and `deprecated`; the Parquet also has a `mask_export_processing_id` column. Writes `<F>.notice.txt` beside the table too: the notice for data users from `GET /api/v1/terms`, read before the counts. `--include-deprecated` reads a deprecated `M`'s own counts (refused without it) and says so on stderr. Refuses, writing nothing, on a failed read of `GET /api/v1/terms`, a prep_sample with no accession, a name two prep_samples would share, an insert with no name, or an existing `--output`, sidecar or notice. `--as-of-event TOKEN` sends `as_of_event` to the routes it resolves through; its output records `decisions`. |
| `mask export --mask-idx M (--study QS<n> \| --biosample QB<n> … \| --run ID) [--format parquet\|fastq] --output-dir DIR --data-plane-url U [--allow-partial] [--adopt-unrecorded] [--include-deprecated] [--as-of-event TOKEN] [--compress] [--retry-seconds S]` | HTTP + Flight | First refuses a `DIR` holding an export file that its manifest does not record, unless `--adopt-unrecorded` (which rewrites and records each such file that this export writes), before the roster is read, so nothing is minted. Then calls `GET /read-masked/export` with the names given (they intersect; at least one) and exits 1, before any ticket or file, naming each name the roster reports `missing`. A prep_sample the roster leaves out, or whose ticket is refused (409) partway through the export, is listed on stderr as `QL<n> (QB<n>, <accession>)` (the accession omitted when it cannot name a file), with the reason. Exits 1 when any prep_sample is left out unless `--allow-partial`, and, either way, when none is exported or found up to date; the files written are kept and recorded. Per prep_sample in the roster's `samples` it mints a just-in-time ticket by its `QM` (`POST /read-masked/export/ticket`) and streams its `read_masked` rows from the data plane straight to disk: a pyarrow `ParquetWriter` for parquet, a local DuckDB+miint `COPY` for fastq. Each prep_sample's reads go to `<biosample_accession>.<QM…>` + `.parquet`, or `.fastq.gz` (single-end) / `.R1.fastq.gz` + `.R2.fastq.gz` (paired), each written atomically at mode 0600, and are recorded in `DIR/masked-read-export.manifest.json` (file name → `export_id`, `export_prep_sample_id`, `biosample_accession`, `export_processing_id`, `decisions`, and `"deprecated": true` under `--include-deprecated`), merged under a lock on `DIR`. Refuses, before any ticket: a recorded fastq target that exists; a file recorded under another mask's handle. A recorded parquet whose row count matches the data plane's is skipped. A prep_sample whose export fails because a service is unreachable is exported again from the start, for up to `--retry-seconds` (default 3900). `--compress` asks the data plane for a zstd stream ([flight.md](architecture/flight.md)). Reads `GET /api/v1/terms` before the roster (exits 1, writing nothing, when that fails) and writes `DIR/notice.txt`, the notice for data users, once the first prep_sample's ticket is granted and before any of its files is written, replacing an earlier export's; an export whose every ticket is refused writes none, and one that fails after that keeps it. Needs a token carrying `read_masked:export`, which every human role holds, and, for fastq, miint on the client host. |

Both CLIs share `cli/_common`: PAT file I/O, the loopback flow, the authenticated HTTP call helper, the `--base-url` / `--token-file` argparse helpers, and an HTTPS guard on `--base-url` (refuses plain `http://` to a non-localhost host unless `--insecure` is passed, because the PAT in the `Authorization` header would otherwise be sent in cleartext on the wire).

## CP ↔ CO service-to-service auth

The control-plane runner dispatches workflow `step:` entries to the orchestrator via the decoupled `POST /api/v1/step/{submit,status,result}` trio (plus `POST /api/v1/step/find-by-name`), all gated by the same CP↔CO shared bearer. CO → CP callbacks exist today for `POST /sequence-range` (called by the native `fastq_to_parquet` step to mint a contiguous bigint range); they authenticate with the compute service-account PAT (site-chosen principal name; `compute` on the live deploy) installed at `/etc/qiita/co-to-cp.token` (provisioning: [`docs/runbooks/compute-service-account-provisioning.md`](runbooks/compute-service-account-provisioning.md)). Workflow lifecycle and DB writes still happen entirely on the control plane.

A single shared bearer token authenticates this private path. Both services read it from the same conventional locations:

- **`CP_TO_CO_TOKEN_PATH`** (default `/etc/qiita/cp-to-co.token`, mode `0400`). Production drop-in.
- **`CP_TO_CO_TOKEN`** (env var). Only honored when `QIITA_ALLOW_TOKEN_ENV=true` — dev / CI explicitly opt in.

The orchestrator's `step.py` validates incoming requests with a constant-time compare against the configured token. The control plane (when wiring `ComputeBackendClient`) reads from the same config.

`qiita_common.log.AuthorizationScrubFilter` is a `logging.Filter` that rewrites any `Bearer <token>` substring in log messages and args to `Bearer <redacted>`. Installed at the startup of both services — the CP installs it in its lifespan, and the CO does the same in its own lifespan (the CO holds two bearers: the inbound CP↔CO token and the outbound CO→CP compute service-account PAT, both go through the same filter). So httpx's request logs can't leak either token to disk.

The compute service-account PAT covers the `/sequence-range` CO→CP path today. Future CO→CP endpoints (e.g. `/work-ticket/{idx}/transition` once the orchestrator owns ticket state transitions) reuse the same credential file (`/etc/qiita/co-to-cp.token`) and the same rotation flow ([`orchestrator-token-rotation.md`](runbooks/orchestrator-token-rotation.md)) — no new file needed.

<!-- See "First-deploy bootstrap" subsection within Endpoints. -->
## First-deploy bootstrap

See [`docs/runbooks/first-deploy.md`](runbooks/first-deploy.md) for the full sequence: write CP env file → migrate → one-shot JWT verify (`scripts/verify_jwt.py`) → start control plane → verify reverse proxy → first OIDC login → `qiita-admin set-system-role` → install CP↔CO shared bearer → bootstrap data plane → provision the compute SA ([`compute-service-account-provisioning.md`](runbooks/compute-service-account-provisioning.md)) → start orchestrator → smoke test. The orchestrator holds two credentials: the shared bearer at `/etc/qiita/cp-to-co.token` for inbound CP↔CO calls and the compute service-account PAT at `/etc/qiita/co-to-cp.token` for outbound CO→CP callbacks. SLURM-backend integration lives in [`docs/runbooks/slurm-backend-setup.md`](runbooks/slurm-backend-setup.md).

## Token rotation

See [`docs/runbooks/orchestrator-token-rotation.md`](runbooks/orchestrator-token-rotation.md) for the full rotation procedure: mint replacement → `install-orchestrator-token.sh` (atomic write + `.previous` save) → pick-up step (cron: next invocation reads the new file; long-running daemons: `systemctl reload`, gated on the not-yet-implemented orchestrator reload handler) → `wait-for-token-use.sh` (polls `last_used_at`) → revoke old.

For the **Flight-ticket signing keypair** (`FLIGHT_TICKET_SIGNING_KEY` / `FLIGHT_TICKET_PUBLIC_KEY`) and the **login-cookie secret** (`LOGIN_COOKIE_SECRET_KEY`), see [`docs/runbooks/key-rotation.md`](runbooks/key-rotation.md) — restart-based (the data plane holds a single verification key), with a `make preflight` keypair check before the coordinated CP+DP restart.
