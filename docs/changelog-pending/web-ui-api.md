### Added

- **Each API token records the path that minted it, and tokens can be revoked by
  that origin (#1125).** `api_token.origin` is `cli` (a token file for `qiita` /
  `qiita-admin`, or `POST /auth/pat`), `browser` (a browser session) or `service` (a
  service account's token); `GET /auth/token` lists it, and the `token_mint` audit
  event carries it. The tokens that existed before are `cli` for a user and
  `service` for a service account. The new `POST
  /admin/principal/{idx}/revoke-tokens?origin=` revokes only that origin's tokens
  and answers 422 without `origin`; `POST /admin/principal/{idx}/revoke-all-tokens`
  still revokes every token.
- **`qiita token revoke-all --origin cli|browser`: a user revokes their own tokens
  of one origin (#1125).** It calls the new `POST /auth/token/revoke-all?origin=`
  (scope `self:token`), which answers 422 without `origin`. `--origin cli` revokes
  the token the command itself sends, so run `qiita login` afterwards.
- **Terms of use and ENA's access-and-benefit-sharing (ABS) statement, which every
  human accepts before using the API (#1125).** The terms (version `2027-01-01`)
  ship with the control plane. `GET /api/v1/terms` serves them without a token:
  `{version, terms_url, terms, abs_statement, data_user_notice}`, where `terms`
  is the full text of the terms and `terms_url` is `QIITA_ENDPOINT_URL` +
  `/terms`. The control plane serves that page, outside `/api/v1` and without a
  token: the version, the terms, the ABS statement and the notice for data users,
  rendered from their Markdown, or a page saying they are unavailable, with 503,
  while the terms file is unavailable.
  `POST /api/v1/terms/acceptance` with `{version}` records the acceptance, which also
  confirms the ABS statement; it answers 409, naming the current version, for any
  other version. Until a human accepts the current version, every route that
  resolves a principal answers them 403 with a detail naming `qiita terms accept`,
  admins included, except whoami, the acceptance route, listing and revoking
  their own tokens, and the reads that also answer anonymous callers (references,
  prep protocols, missing-value reasons, global-field terms), which answer them as
  an anonymous caller. Service accounts are not asked, and tickets already running
  and the follow-ons they submit are not held. `whoami` returns
  `terms_acceptance` for a human: `accepted`, `not_accepted` or
  `terms_unavailable`. When the control plane cannot read its terms file, it
  still starts, refuses every human with the deploy's help address, and both
  terms routes answer 503.
- **`qiita terms show` and `qiita terms accept`, and a terms prompt after `qiita
  login` and `qiita-admin login` (#1125).** `qiita terms show` prints the full
  text of the terms, then the ABS statement and the notice for data users. After
  signing in, a user who has not accepted the current terms is shown the terms'
  link, told that `qiita terms show` prints their full text, shown the ABS
  statement and asked to accept them; on a non-interactive stdin the login prints `qiita terms
  accept` instead of asking.
- **A notice for data users beside the exports of `qiita assembly export`,
  `qiita feature-table build`, `qiita feature-table select`, `qiita mask export`
  and `qiita mask syndna-read-count` (#1125).** `qiita feature-table build` and
  `qiita feature-table select` write `<stem>.notice.txt` beside the table, `qiita
  mask syndna-read-count` writes `<output>.notice.txt` beside its table and
  sidecar, and `qiita assembly export` and `qiita mask export` write `notice.txt`
  in the output directory, with the notice from `GET /api/v1/terms`, the terms' link and
  version, and `qiita terms show`, which prints their full text. `qiita mask
  export` writes the notice before the first prep_sample whose ticket is granted,
  replacing the notice an earlier export into the same directory wrote, so an
  export whose every ticket is refused writes none, and one that fails after that
  keeps it. These commands read `GET /api/v1/terms` before they start,
  and stop when it fails.
- **Each study records its owner's traditional-knowledge answer (#1125).** `PUT
  /study/{study_idx}/traditional-knowledge` with `{answer: used|not_used}`
  (`qiita study traditional-knowledge set --answer`), by the study's owner only,
  under `study:write`. The full study record carries `traditional_knowledge`
  (`unanswered` until the owner answers), `traditional_knowledge_answered_by_idx`
  and `traditional_knowledge_answered_at`. An answered study cannot be set back to
  `unanswered`. As section 15(b) of the terms of use requires, an ENA deposit of
  the study (its project and its biosamples) requires an answer and the owner's
  acceptance of the current terms; the ENA submit functions
  (`ena_submission/deposit.py`) read both from the database at submission and
  refuse until both are met. Nothing in Qiita deposits
  to ENA yet, and no route refuses anything by the answer.
- **A ticket's step attempts: `GET /work-ticket/{idx}/step` and `qiita ticket steps`
  (#1125).** Every recorded attempt of every step, with its state, and on a failed
  attempt its `failure_kind` and `failure_reason`. The originator or wet_lab_admin+
  may read it (404 otherwise); `job_name` is returned to wet_lab_admin+ only.
- **Ticket-list filters: `?study=`, `?follow_on_error=true` and `?dismissed=` (#1125).**
  `qiita ticket list` takes them as `--study QS<n>|CLASSIC_ID`, `--follow-on-error`
  and `--dismissed yes|no`, and also takes `--failure-type`. `study` keeps the
  tickets whose target reaches the study, and a study that the caller cannot read
  gets the refusal `GET /study/{idx}` gives. `follow_on_error=true` keeps the
  COMPLETED tickets whose follow-on was refused and that their originator has not
  dismissed; it answers 422 together with `dismissed=true`, `active=true`,
  `failure_type`, or a `state` other than `completed`.
- **Dismissing a ticket: `POST /work-ticket/{idx}/dismiss` and `qiita ticket
  dismiss` (#1125).** The originator takes a FAILED ticket with `failure_type`
  `retriable`, or a COMPLETED ticket with a `follow_on_error`, off "needs your
  attention"; any other ticket answers 409, another user 404, and a wet_lab_admin+
  who did not submit it 403. A dismissed ticket stays readable and is left out of
  the summary's `needs_attention`, of `?follow_on_error=true` and `?dismissed=false`,
  and of the ticket digest's count of tickets held for a redrive. It counts as
  dismissed only while it stays in the state it was dismissed in; a rerun of a
  FAILED or CANCELLED ticket that fails again is listed again.
- **`started_at` on each ticket (#1125).** `GET /work-ticket/{idx}` and `GET
  /work-ticket` return when the ticket's current run started: set when the runner
  claims it, cleared when a rerun resets it to pending. It is null on a ticket that
  was claimed before this deploy and has not been reset since.
- **`GET /work-ticket/summary` and `qiita ticket summary` (#1125).** The caller's own
  tickets from one snapshot: `counts_by_state` (every state, zeros included),
  `running_now` (pending, queued, processing) and `needs_attention`, each list the
  newest tickets up to the ticket list's maximum (500), with `total` and
  `truncated`.
- **`GET /action` and `qiita action list` (#1125).** The enabled action versions that
  the caller may submit a ticket for, by the audience and scope checks that `POST
  /work-ticket` makes.
- **The web interface's Settings in the user's profile (#1125).** `GET` and `PATCH
  /user/me` carry `ui_language` (`en-US`, `es-MX`), `ui_color_scheme` (`light`,
  `dark`, `high_contrast`, `classic`), `ui_density` (`comfortable`, `compact`),
  each `''` when not set, and `ui_show_cli_commands` (boolean, default false).
  `qiita profile set` takes `--language`, `--color-scheme`, `--density` (`''`
  clears one) and `--show-cli-commands` / `--no-show-cli-commands`. An explicit
  `null` on any of them is a 422. Nothing else in Qiita reads them.
- **Deploy checks for the terms (#1125).** `make preflight` gains a `terms-file` row,
  which loads the checkout's terms file with the control plane's loader, and an
  `endpoint-url` row, which fails when `control-plane.env` does not set
  `QIITA_ENDPOINT_URL`. `make verify-deploy` gains a `terms` row, which passes only
  when the running control plane's `GET /api/v1/terms` answers 200 with a version;
  `SKIP_TERMS` skips it.

### Changed

- **`qiita-admin token revoke-all` requires `--origin O` or `--all` (#1125).**
  `--origin O` calls the new `revoke-tokens?origin=O`; `--all` calls
  `revoke-all-tokens`, which revokes every token, as the command did before
  without a flag. With neither, argparse refuses the command (exit 2). Against a
  server without `revoke-tokens`, `--origin` exits 1, revokes nothing, and says the
  server has no such route.
- **Every route that resolves a principal answers a human who has not accepted the
  current terms of use 403 (#1125),** admins included, with a detail naming `qiita
  terms accept`. Under Added, the terms entry lists the routes that still answer
  them and what they answer.
- **A change of a user's system role revokes their `browser` tokens (#1125),**
  through `PATCH /admin/principal/{idx}/system-role` and `qiita-admin
  set-system-role` alike, with one `token_revoke` event each (`reason:
  system_role_change`). No route mints a `browser` token in this release, so the
  revocation finds none.
- **A sign-in is bound to the browser that started it, and the login cookie is
  renamed `__Host-qiita_login_state` (#1125).** `/auth/login` puts a random `n` in
  the signed login cookie and in the return address it gives LoginRocket;
  `/auth/handoff` refuses (401) a sign-in whose `n` is missing or differs from the
  cookie's. A cookie under the old name `qiita_login_state` is ignored, so a sign-in
  begun before the deploy does not complete: the browser is sent back to
  `/auth/login`, and a `qiita login` waiting for it times out. Run it again.
- **Some CLI text spells the state "canceled" (#1125):** the summary line of
  `qiita-admin ticket cancel` (`canceled 1/2 ticket(s).`), the summary line of
  `qiita-admin alignment abandon-plan` (`held ticket(s) canceled`), the verdict
  line of `qiita pool-completion` (`2 canceled,`), and the help of `qiita-admin
  ticket cancel` and `qiita pool-completion`. The
  per-ticket lines of `qiita-admin ticket cancel` still print the state as the
  wire value (`processing -> cancelled`), and the wire value `cancelled`, the JSON
  keys that carry it (`cancelled_work_ticket_idx`, `ingest_cancelled`, …) and
  `--state cancelled` keep their spelling.
- **`POST /alignment-definition/{idx}/rerun-block` can take up to 44 s before it
  commits or gives up, up from 40 s (#1125).** Its transaction runs two more
  statements (16, up from 14), each under the 2 s statement timeout. `qiita-admin
  alignment rerun-blocks` sends each request with a 59 s timeout (was 55 s) and reports
  `unknown_decide_after_s: 44`. An older `qiita-admin` still reports 40, which is
  4 s too early to decide an `unknown` ticket from the lake.
- **Upgrade the server and the CLIs together (#1125).** A new CLI against an older
  server: the server ignores query parameters it does not know, so
  `qiita ticket list --study`, `--follow-on-error` and `--dismissed` list
  unfiltered; it drops `PATCH /user/me` fields it does not know, so `qiita
  profile set --language` and the other Settings flags change nothing, without an
  error; and the commands that write the data-user notice stop, because the server
  has no `GET /api/v1/terms`. An older CLI against this server: its user is refused with
  403 naming `qiita terms accept`, a command it does not have.

### Fixed

- **An explicit `null` for `affiliation`, `address`, `phone` or
  `receive_processing_emails` in `PATCH /user/me` answers 422 instead of 500
  (#1125).** `null` still clears `orcid`.
- **`make preflight` and `make verify-deploy` tell an unreadable env file from an
  absent one (#1125).** A row that reads an env file directly skips saying which
  holds: absent, present but unreadable, or behind a directory the caller cannot
  search. A row comparing a value across the three env files skips, naming the file
  it cannot read, instead of comparing only the files it can read.
- **A `qiita` command given a reference by name and version exits 1 with one
  `error:` line when no token is found (#1125),** as every other command does,
  instead of printing usage and exiting 2. This covers the reference flags
  (`--reference`, `--source-reference`, `--host-*-reference`, `--syndna-reference`)
  and a `*reference` key in `ticket submit`'s and `submit-golay-demux`'s JSON flags.
