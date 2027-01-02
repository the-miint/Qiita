# AuthRocket realm setup

**Purpose.** Configure an AuthRocket realm so qiita can authenticate users
through it. This is the realm-side counterpart to the env-var configuration
in [`first-deploy.md`](first-deploy.md). One-time setup per realm.

For the conceptual reference (verifier, principal model, login flow), see
[`docs/auth.md`](../auth.md).

## Why LoginRocket Web

AuthRocket offers four integration methods on its Integration page:

- **LoginRocket Web** — hosted login UI; AuthRocket emits a JWT and
  redirects the browser to your `redirect_uri` with `token=<JWT>` added
  to its query (`redirect_uri?token=<JWT>`, or `…?n=<value>&token=<JWT>`
  when the `redirect_uri` already carries a query, as qiita's does). No
  OAuth2 client setup. Available on the standard plan tier.
- **LoginRocket API** — frontend-embedded login form. Designed for SPAs.
  Qiita has no SPA in scope; skip.
- **AuthRocket API** — server-side admin API for managing the realm
  itself (creating users programmatically, querying sessions). Not a
  login flow. Useful as a complement to LoginRocket Web for admin
  automation, but not required for qiita today.
- **OAuth2 Server** — standard OIDC PKCE. Plan-gated on the qiita-dev
  realm; not available without an upgrade.

Qiita uses **LoginRocket Web**. It's AuthRocket-proprietary (not standard
OIDC), but the JWT it emits is RS256 and consumed by qiita's existing
`JwtVerifier`; only the redirect/handoff routes around the JWT are
AuthRocket-shaped. See [`docs/auth.md`](../auth.md#login-flow) for the
flow.

## What to configure

### 1. Realm settings

In AuthRocket admin → your realm → **Settings**:

- **JWT signing**: RS256. (Qiita rejects HS256 / `none` at the algorithm
  allowlist.)
- **JWT TTL**: ≥ 5 minutes. Short TTLs are fine — the JWT is consumed
  exactly once at `/auth/handoff`. Qiita then issues its own token (a PAT
  for the CLI, a browser session for the web pages) for longer-lived auth,
  so there's no benefit to a long-lived AuthRocket JWT.
- **JWKS endpoint** must be public on `https://<realm>.loginrocket.com/connect/jwks`.
  Qiita's `PyJWKClient` fetches from this URL and caches in-memory; new
  keys auto-rotate when AuthRocket rotates.
- **Email verification**: required. AuthRocket realms enforce this as
  policy at signup. Qiita's verifier no longer strict-checks
  `email_verified` at the JWT layer because LoginRocket Web tokens omit
  it; the realm policy is what makes that safe.
- **Terms of service** URL: `https://<qiita-host>/terms`, the terms of use the
  control plane serves. The sign-up page links to it.

### 2. App or login URL (optional)

In current AuthRocket UI versions this field is labeled "App or login
URL" (previously "Default Login URL"). Set it to the **app's base URL**
(e.g. `https://<qiita-host>`) — AuthRocket validates this as a homepage
and rejects deep paths like `/api/v1/auth/handoff` with "App or login
URL is invalid".

Qiita's `/auth/login` flow passes `redirect_uri` explicitly on every
request, so this value is functionally a fallback for direct
AuthRocket-side login attempts that bypass `/auth/login`. You can leave
it blank.

The `redirect_uri` that `/auth/login` passes is
`https://<qiita-host>/api/v1/auth/handoff?n=<value>`, where `n` is the
random value that `/auth/login` also signs into the login cookie; the
handoff refuses a sign-in whose `n` does not match the cookie's
([`docs/auth.md`](../auth.md#login-flow)). This relies on LoginRocket
keeping the query of `redirect_uri` and appending `&token=<JWT>` to it,
which a live test on the realm showed on 2026-12-22 (the return was
`…/auth/handoff?n=probe123&token=…`). The smoke test below re-checks it.
If LoginRocket drops the query, every sign-in fails with a 401 and the
control-plane log shows `login handoff refused: refusal=missing_n`.

**Ordering caveat.** The validator does a live HTTP probe of the URL
before accepting it. If the qiita host isn't serving cleanly yet —
because nginx is still on a pre-existing `default.conf` with a different
TLS chain, or qiita's nginx config isn't yet active — AuthRocket will
reject *any* URL you enter (including unrelated ones like
`https://example.com`) with the same vague "invalid" message. Complete
[`first-deploy.md`](first-deploy.md) steps 0.4 and the bootstrap section
first (so `curl https://<qiita-host>/` returns a 502 from qiita's nginx),
then set this field.

### 3. Users

In **Users**:

- **Test user for CI smoke tests**: create one account with a known
  password stored in your CI secrets (e.g. GitHub Actions `secrets.AUTHROCKET_TEST_USER_EMAIL`,
  `secrets.AUTHROCKET_TEST_USER_PASSWORD`). Document its email in this
  runbook (or in a separate ops-only doc) so the next operator doesn't
  have to recreate it.
- **Email verification**: confirm the test user's email is verified.
  Otherwise the AuthRocket login UI will redirect to a "verify your
  email" page and the qiita flow will time out.
- **Self-signup**: enable it where anyone may create an account: dev realms,
  so contributors can self-onboard, and the qiita-miint production realm.
  Disable it on a production realm whose accounts an admin onboards. Qiita
  gives every account it sees for the first time the `user` role
  ([`docs/auth.md`](../auth.md)); a system_admin disables or retires an
  account through `PATCH /api/v1/admin/principal/{idx}/disabled` or
  `/retired`.

## The `iss=https://authrocket.com` footgun

The JWT's `iss` claim is **always** `https://authrocket.com` — the
canonical AuthRocket SaaS URL — not your realm's loginrocket subdomain.
Every other AuthRocket endpoint (JWKS, login UI, OAuth2 endpoints) lives
on the loginrocket subdomain, but the issuer is the SaaS URL.

Set `AUTHROCKET_ISSUER=https://authrocket.com` exactly. If you set it to
the loginrocket subdomain, every JWT will fail verification with
"issuer mismatch" — a confusing failure to debug.

## JWT claim shape

LoginRocket Web JWTs contain (from a real test against the qiita-dev
realm, claim names sorted):

| Claim | Type | Notes |
|---|---|---|
| `iss` | string | Always `https://authrocket.com` |
| `sub` | string | AuthRocket user id, e.g. `usr_0we1AJUK2Ha3ymOAVDoSc3` |
| `email` | string | User's email |
| `iat` | int | Issued-at, epoch seconds |
| `exp` | int | Expires-at; TTL = realm setting |
| `rid` | string | AuthRocket realm id |
| `sid` | string | AuthRocket session id |
| `name`, `given_name`, `family_name` | string | Profile fields |
| `preferred_username` | string | If the user has one |
| `locale` | string | e.g. `en` |
| `orgs` | array | AuthRocket org/permission model — qiita doesn't consume |

**Not present** on this realm: `aud`, `email_verified`, `auth_time`,
`nonce`. Qiita's verifier softens around these absences:

- `aud` — verifier's `audience` parameter is optional; leave
  `AUTHROCKET_AUDIENCE` unset.
- `email_verified` — strict check dropped; realm policy enforces.
- `auth_time` — surfaced on `OIDCIdentity` if present, else `None`. Not
  used as a freshness anchor — AuthRocket re-emits the same JWT across
  cached sessions, so `auth_time`/`iat` don't advance between PAT mints.
  Qiita anchors freshness in a server-side signed cookie set before the
  AuthRocket round-trip; see [`docs/auth.md`](../auth.md#login-flow).

## Smoke test

Verify the realm is wired correctly without any qiita code:

```bash
# Open in your browser:
echo "https://<realm>.loginrocket.com/login?redirect_uri=$(python3 -c "import urllib.parse; print(urllib.parse.quote('https://httpbin.org/get?n=probe123', safe=''))")"
```

Sign in only as a dedicated test user, never with a real person's account:
httpbin.org receives the JWT in the URL, and until the JWT's `exp` Qiita's API
accepts it as a bearer credential on any route
(`auth.principal.get_current_principal`). After successful auth, AuthRocket redirects
to `https://httpbin.org/get?n=probe123&token=<JWT>` and httpbin echoes the
request back as JSON. Check that `args` holds both `n` (`probe123`; qiita's
handoff needs it, see "App or login URL" above) and `token`, then copy the
`token` value.

Decode the JWT (no signature check — just inspect the payload):

```bash
python3 - <<'PY'
import json, base64
token = "PASTE_JWT_HERE"
payload = token.split(".")[1]
payload += "=" * (-len(payload) % 4)
print(json.dumps(json.loads(base64.urlsafe_b64decode(payload)), indent=2))
PY
```

Expected: `iss=https://authrocket.com`, `sub` populated, `email` matches
your test user. Anything else suggests the realm config drifted from this
doc — investigate before relying on it for first-deploy.

## When OAuth2 Server becomes available

If a future AuthRocket plan upgrade enables OAuth2 Server on this realm,
the migration to standard OIDC PKCE is small in concept but real in
practice:

- The verifier is already prepared: pass `AUTHROCKET_AUDIENCE` and the
  verifier will start enforcing `aud` again. `auth_time` will become
  available and (optionally) usable as a freshness anchor.
- Qiita would need new `/auth/login` and `/auth/callback` routes
  implementing the PKCE code-exchange flow; the existing `/auth/handoff`
  route would stay for LoginRocket Web compatibility.
- The transition can be staged: add the new flow under a new entry-point,
  let it bake, deprecate `/auth/handoff` once all clients are updated.

This is a deferred follow-up, tracked in
[`docs/auth.md`](../auth.md#login-flow).
