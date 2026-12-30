"""Shared auth constants: roles, scopes, event types, and policy limits.

Imported by both control-plane (route handlers, scope ceilings, audit emit
sites) and qiita-common (Pydantic model field types). Modeled on the existing
constants pattern in `qiita_control_plane.auth.__init__` — module-level
declarations with inline justification — and the `StrEnum` template at
`qiita_common.models.ReferenceStatus`.

StrEnum members compare equal to their string values, so existing code that
compares against bare strings (e.g. `system_role == "user"`) keeps working,
and JSON / DB serialization round-trips through the same lowercase values.
"""

from datetime import timedelta
from enum import StrEnum


class SystemRole(StrEnum):
    """Enum mirror of the Postgres `qiita.system_role` enum.

    Hierarchy: SYSTEM_ADMIN > WET_LAB_ADMIN > USER. The hierarchy is
    encoded in `role_at_least` and the per-role ceilings in
    `auth.scopes.ROLE_IMPLIED_SCOPES`; this enum is the closed value set.
    """

    USER = "user"
    WET_LAB_ADMIN = "wet_lab_admin"
    SYSTEM_ADMIN = "system_admin"


_ROLE_ORDER = {SystemRole.USER: 0, SystemRole.WET_LAB_ADMIN: 1, SystemRole.SYSTEM_ADMIN: 2}


def role_at_least(role: str, minimum: str) -> bool:
    """Whether `role` is `minimum` or above in SystemRole's hierarchy; ValueError
    for a value outside SystemRole."""
    return _ROLE_ORDER[SystemRole(role)] >= _ROLE_ORDER[SystemRole(minimum)]


class Scope(StrEnum):
    """Closed set of scope strings the mint path validates against.

    Format is `<resource>:<verb>`. Reference-data scopes target sequence
    references / features / Flight tickets; admin scopes gate admin-surface
    routes; self-* scopes are humans-only.
    """

    # Reference data
    REFERENCE_READ = "reference:read"
    REFERENCE_WRITE = "reference:write"
    # Full purge of a reference (Postgres rows + DuckLake data + on-disk
    # indexes). Deliberately distinct from REFERENCE_WRITE: deletion is
    # destructive and admin-only, granted solely to system_admin in
    # ROLE_IMPLIED_SCOPES — never to wet_lab_admin or service accounts.
    REFERENCE_DELETE = "reference:delete"
    # Curate what is excluded from reference data: the global exclusion blocklist
    # (block/unblock a bad genome_idx / feature_idx so it stops contributing to
    # downstream products) and the host contig flags (contigs of one host
    # reference marked not-host, which a derived host reference leaves out).
    # Destructive-adjacent and admin-only: granted solely to system_admin in
    # ROLE_IMPLIED_SCOPES — never to wet_lab_admin or service accounts. Mirrors
    # REFERENCE_DELETE (the read-only GET /reference/{idx}/exclusion rides
    # REFERENCE_READ instead).
    REFERENCE_EXCLUSION_WRITE = "reference:exclusion:write"
    REFERENCE_REGISTER_FILES = "reference:register_files"
    FEATURE_MINT = "feature:mint"
    # Sign DoGet tickets for the data plane's reference-data surfaces, the
    # per-sample `alignment` slice (host-depleted derived data, the feature-table
    # OGU job's input — see routes/alignment.py), and one assembly run's contig
    # sequences (routes/assembly.py, which carries what that reuse grants).
    # Deliberately NOT split out the way READ_MASKED_DOGET is below: neither
    # alignment nor an assembled contig is raw human/host reads, so both ride the
    # generic scope rather than a privacy-sensitive one.
    TICKET_DOGET = "ticket:doget"
    # Mint an alignment DoGet ticket as a HUMAN, naming the cohort directly.
    #
    # Split from TICKET_DOGET because the two carry different trust models, not
    # different data. TICKET_DOGET signs a cohort the control plane read out of a
    # work ticket's action_context, which the runner resolver already validated
    # at submit; there is no such upstream for a client-driven request, so this
    # scope's route resolves the cohort and authorizes each prep_sample at Tier.VIEWER
    # (the control plane's filter_prep_samples_caller_can_read) before signing. Reusing TICKET_DOGET
    # would have put a human PAT on the worker path — and it is deliberately
    # absent from every role ceiling precisely so that cannot happen.
    #
    # On every role ceiling, unlike its neighbors: for a plain user the
    # per-study tier check is the real boundary, so the role does not need to be.
    # That argument is honest only for `user`. `wet_lab_admin` and `system_admin`
    # are at or above the cohort gate's `bypass_role`
    # (`filter_prep_samples_caller_can_read`), so for them the whole cohort comes
    # back readable with no per-study lookup at all and the 403 cannot fire — the
    # ROLE is the boundary, which is the inverse of the reason above. Both are
    # deliberate; they are just not the same reason, and a reader who assumes the
    # per-study check protects every caller is wrong about the two roles that
    # matter most. Correspondingly NOT on SERVICE_ACCOUNT_SCOPE_CEILING — a
    # worker holding both would be two ways into one surface with two different
    # validation paths.
    ALIGNMENT_DOGET = "alignment:doget"
    # Mint an assembly-run DoGet ticket as a HUMAN, naming the run directly.
    #
    # Split from TICKET_DOGET on exactly the argument ALIGNMENT_DOGET above makes,
    # and reached by the same route shape: the work-ticket mint signs a run the
    # control plane read out of a validated action_context, this one resolves and
    # authorizes the run the caller named (its prep_sample read at Tier.VIEWER).
    # The two ceilings follow from that and not from the
    # data — this is on every human role ceiling and NOT on
    # SERVICE_ACCOUNT_SCOPE_CEILING, so a worker keeps the other route and one
    # surface never has two validation paths.
    #
    # What it opens to a human PAT is `assembled_sequence` /
    # `assembled_sequence_chunks`: contigs assembled from the `read_masked`
    # pass-set, which TICKET_DOGET already classes as not raw human/host reads —
    # plus `bin_quality`, the run's per-subject CheckM rows, which the service
    # route does not sign (its privacy argument is on the data plane's
    # `ALLOWED_TABLES` entry). The privacy-sensitive neighbors (READ_MASKED_DOGET,
    # READ_DOGET) are for the read surfaces and are untouched by it.
    ASSEMBLY_DOGET = "assembly:doget"
    # DoGet against the data plane's masked-read surface (`read_masked`).
    # Deliberately distinct from the generic TICKET_DOGET above: masked reads are
    # privacy-sensitive (the lake retains human/host reads, excluded only by the
    # read_masked macro), so the capability to pull them is granted separately —
    # to service accounts that drive the masked-read consumer path, never
    # piggybacking on the surfaces TICKET_DOGET already opens.
    READ_MASKED_DOGET = "read_masked:doget"
    # The masked-read export that `qiita mask export` drives, as a HUMAN: its roster,
    # which names each prep_sample that it lists for export by a mask-kind public
    # handle (`QM`), and a `read_masked` DoGet ticket for one `QM`. Reading the roster mints
    # the `QM`s, the handles that the exported files carry, so it takes this scope
    # rather than prep_sample:read.
    #
    # Split from READ_MASKED_DOGET as ALIGNMENT_DOGET is split from TICKET_DOGET:
    # READ_MASKED_DOGET signs what a service names, while this scope's ticket route
    # resolves the handle and checks that the caller may read its prep_sample at
    # Tier.VIEWER (`filter_prep_samples_caller_can_read`) before signing. Its
    # ceilings are ALIGNMENT_DOGET's, for the reasons given there: every human role
    # holds it, and no service account does. Its ticket reaches no rows that
    # READ_MASKED_DOGET's does not: host-depleted reads only, never raw `read`
    # (READ_DOGET).
    READ_MASKED_EXPORT = "read_masked:export"
    # DoGet against the data plane's BLOCK-read selectors (`read_block` /
    # `read_masked_block`) — one block's `(prep_sample_idx, sequence_idx
    # sub-range)` members, streamed to a block-scoped compute job.
    #
    # Distinct from BOTH neighbors, and strictly the most privileged of the
    # three. `read_block` streams RAW `read` rows: host/human sequence that the
    # `read_masked` macro exists to exclude, so it is a strict superset of what
    # READ_MASKED_DOGET covers. Riding TICKET_DOGET would let any service account
    # minting reference tickets pull raw reads — an inversion of the model the
    # two scopes above establish. Granted only to the service account that drives
    # block compute.
    READ_DOGET = "read:doget"
    # Mask LIFECYCLE: deprecate a config so it can no longer be minted against, and
    # withdraw individual runs of a sound config. A mask is kept as the record of
    # what filtered published data; deprecation preserves it and adds the
    # judgment. Separate from the minting capability (READ_MASKED_DOGET) because
    # a service account that mints masks must not be able to void them. Also
    # gates repointing a host-filter profile, which decides what later masks
    # filter against. system_admin only, in ROLE_IMPLIED_SCOPES.
    MASK_DEFINITION_LIFECYCLE = "mask_definition:lifecycle"
    # Processing-run LIFECYCLE: deprecate a qiita.processing config, and withdraw
    # individual (run, sample) pairs of a sound one. Separate from
    # MASK_DEFINITION_LIFECYCLE because the two name different identities — a mask
    # can be sound while an assembly built from it is not, and vice versa. There is
    # no matching :delete scope, because there is no delete path to gate: the
    # `assembly_sample.processing_idx` FK is ON DELETE RESTRICT. system_admin only,
    # in ROLE_IMPLIED_SCOPES.
    PROCESSING_LIFECYCLE = "processing:lifecycle"
    # Alignment LIFECYCLE: deprecate an alignment config, withdraw individual
    # (alignment, prep_sample) runs of a sound one, abandon an align plan whose
    # blocks failed so its prep_samples can be re-planned, re-run a finished align
    # block, and delete the rows of a prep_sample with no gate. Separate from
    # MASK_DEFINITION_LIFECYCLE and PROCESSING_LIFECYCLE because each names a
    # different identity: an alignment can be wrong while the mask under it is
    # sound. system_admin only, in ROLE_IMPLIED_SCOPES.
    ALIGNMENT_DEFINITION_LIFECYCLE = "alignment_definition:lifecycle"
    # Generic upload domain. Gates the slot-minting + DoPut path; not
    # reference-specific. On every role ceiling and on service accounts: it
    # buys a numbered staging slot the caller owns and nothing else, so what
    # an upload may then FEED is gated separately (reference-add needs
    # `reference:write`; a work_ticket naming another principal's upload_idx
    # is refused at dispatch).
    TICKET_DOPUT = "ticket:doput"

    # Biosample data
    BIOSAMPLE_READ = "biosample:read"
    BIOSAMPLE_WRITE = "biosample:write"

    # Prep-sample data
    PREP_SAMPLE_READ = "prep_sample:read"
    PREP_SAMPLE_WRITE = "prep_sample:write"

    # Sequence-range allocation (workers-only)
    SEQUENCE_RANGE_MINT = "sequence_range:mint"

    # Sequenced-pool preflight blob read (workers-only). Gates the SA-only
    # GET /sequencing-run/{R}/sequenced-pool/{P}/preflight route the
    # bcl-convert prep step calls to materialize the sample sheet.
    SEQUENCED_POOL_PREFLIGHT_READ = "sequenced_pool:preflight:read"
    # Full hard-delete of a sequenced_pool (the pool row plus every
    # sequenced_sample / prep_sample under it, their metadata, study links,
    # and pool-/sample-scoped work tickets). Destructive and admin-only —
    # granted solely to system_admin in ROLE_IMPLIED_SCOPES, never to
    # wet_lab_admin or service accounts. Mirrors REFERENCE_DELETE.
    SEQUENCED_POOL_DELETE = "sequenced_pool:delete"

    # Study data
    STUDY_READ = "study:read"
    STUDY_WRITE = "study:write"
    # Full hard-delete of a study: its sequenced pools (as SEQUENCED_POOL_DELETE
    # purges one), every biosample linked to it, and the study's own rows.
    # Granted solely to system_admin in ROLE_IMPLIED_SCOPES, never to
    # wet_lab_admin or service accounts.
    STUDY_DELETE = "study:delete"

    # Admin operations
    ADMIN_USER = "admin:user"
    ADMIN_SERVICE_ACCOUNT = "admin:service_account"
    ADMIN_AUDIT_READ = "admin:audit_read"
    # Re-identification read: dump the owner-submitted original sample names
    # (biosample_metadata where is_owner_biosample_id=true) keyed by minted
    # idx + public accession. That value is the owner's own name for their
    # sample, restricted to study members rather than shown on the normal
    # biosample:read path (submitters sometimes put PII in sample names), so
    # exporting it gets its own system_admin-only scope rather than
    # overloading biosample:read. Granted solely to
    # system_admin in ROLE_IMPLIED_SCOPES; never wet_lab_admin or service
    # accounts.
    ADMIN_BIOSAMPLE_OWNER_ID_READ = "admin:biosample_owner_id_read"
    # Read which web-interface catalog messages a language lacks, and the
    # placeholder mismatches between languages (GET /admin/translation). On the
    # wet_lab_admin and system_admin ceilings; never on a user or service ceiling.
    ADMIN_TRANSLATION_READ = "admin:translation_read"

    # Operator-cancel of in-flight compute: flip a work_ticket terminal
    # (cancelled) so the CP stops driving it AND scancel its SLURM job(s). Privileged
    # — it stops running work and crosses into the compute account's reap on the
    # operator's behalf — so it is granted solely to system_admin in
    # ROLE_IMPLIED_SCOPES, never to wet_lab_admin or service accounts. Mirrors the
    # destructive-delete scopes (REFERENCE_DELETE / SEQUENCED_POOL_DELETE /
    # STUDY_DELETE).
    WORK_TICKET_CANCEL = "work_ticket:cancel"

    # Self-service (humans only)
    SELF_PROFILE = "self:profile"
    SELF_TOKEN = "self:token"


class TokenOrigin(StrEnum):
    """Which mint path produced an `api_token` row: `qiita.api_token.origin`.

    The column is TEXT with the CHECK `api_token_origin_check`, which lists
    these values. `?origin=` on POST /auth/token/revoke-all and POST
    /admin/principal/{idx}/revoke-tokens selects on it, so a caller can revoke
    the tokens of one mint path and keep the others.
    """

    # Minted for a token file a command-line client reads: `qiita login` /
    # `qiita-admin login` through /auth/handoff, and POST /auth/pat.
    CLI = "cli"
    # Minted for a browser session.
    BROWSER = "browser"
    # A service account's token, minted by POST /admin/service-account.
    SERVICE = "service"


class TokenRevokeReason(StrEnum):
    """The `reason` in a `token_revoke` audit event's detail: why the token was
    revoked.

    Distinct from `AuthEventType`, which names the event itself.
    `SYSTEM_ROLE_CHANGE` shares the spelling of `AuthEventType.SYSTEM_ROLE_CHANGE`
    but names why a token was revoked, not an event.
    """

    # DELETE /auth/token/{idx}: the holder revokes one of its own tokens.
    SELF_REVOKE = "self_revoke"
    # POST /admin/principal/{idx}/revoke-all-tokens and .../revoke-tokens.
    ADMIN_BULK = "admin_bulk"
    # POST /auth/token/revoke-all.
    SELF_BULK = "self_bulk"
    # A change of the principal's system_role, which revokes its browser tokens.
    SYSTEM_ROLE_CHANGE = "system_role_change"
    # POST /auth/token/revoke-current: the holder revokes the token it sends the
    # request with (a browser's sign-out).
    SELF_REVOKE_CURRENT = "self_revoke_current"
    # A browser sign-in replaced the live session the browser held, the signing-in
    # principal's or another's; the actor is the principal signing in
    # (`routes.auth._handoff_browser`).
    SESSION_REPLACED = "session_replaced"
    # POST /admin/principal/{idx}/delete.
    PRINCIPAL_DELETED = "principal_deleted"


class AuthEventType(StrEnum):
    """Closed set of event_type values written to qiita.auth_event.

    Mirrors the column comment on `qiita.auth_event.event_type` but lists
    only the values currently emitted from Python. The DB column is TEXT, so
    adding members here is a no-op at the schema layer; future event types
    named in the column comment (e.g. `oidc_login`, `token_use`,
    `token_verify_failure`) can be added when their emit sites are introduced.
    """

    OIDC_CREATE_PRINCIPAL = "oidc_create_principal"
    OIDC_CREATE_PRINCIPAL_EMAIL_CONFLICT = "oidc_create_principal_email_conflict"
    # Recorded when a returning OIDC user's JWT email differs from the
    # email stored on qiita.user — i.e., they changed it at the IdP. Detail
    # carries `outcome=updated` (we synced the new value) or
    # `outcome=collision` (another user already has that email; we logged
    # sha256 of the attempted value and left the existing email in place).
    EMAIL_DRIFT = "email_drift"
    TOKEN_MINT = "token_mint"
    TOKEN_REVOKE = "token_revoke"
    PRINCIPAL_DISABLED = "principal_disabled"
    PRINCIPAL_ENABLED = "principal_enabled"
    PRINCIPAL_RETIRED = "principal_retired"
    # The user's account was deleted and the principal row kept. detail carries the
    # reason, the role and status before, and the study access removed.
    PRINCIPAL_DELETED = "principal_deleted"
    # A user's studies and biosamples moved to a recipient. principal_idx is the user;
    # detail carries to_principal_idx, the reason and the idxs moved.
    OWNERSHIP_TRANSFER = "ownership_transfer"
    SYSTEM_ROLE_CHANGE = "system_role_change"
    # qiita.study_access writes (routes/study_access.py, and a transfer in
    # auth/ownership_transfer.py). principal_idx is the
    # grantee; detail carries study_idx and the tier(s).
    STUDY_ACCESS_GRANT = "study_access_grant"
    STUDY_ACCESS_TIER_CHANGE = "study_access_tier_change"
    STUDY_ACCESS_REVOKE = "study_access_revoke"
    # POST /api/v1/terms/acceptance recorded a first acceptance of a terms version
    # (routes/terms.py). detail carries the version.
    TERMS_ACCEPT = "terms_accept"


# The system principal occupies idx=1 in `qiita.principal`, seeded with
# OVERRIDING SYSTEM VALUE. It is the `created_by_idx` for any principal
# minted by an OIDC first-login (where there's no human actor yet) and is
# forbidden from being disabled, retired, or having its role changed (CHECK
# and route guards).
SYSTEM_PRINCIPAL_IDX = 1


# The user-CLI command that accepts the terms of use.
TERMS_ACCEPT_COMMAND = "qiita terms accept"

# The user-CLI command that prints the terms of use's full text.
TERMS_SHOW_COMMAND = "qiita terms show"

# The user-CLI command by which a study's owner answers the traditional-knowledge
# question, and its answer flag.
STUDY_TRADITIONAL_KNOWLEDGE_SET_COMMAND = "qiita study traditional-knowledge set"
TRADITIONAL_KNOWLEDGE_ANSWER_FLAG = "--answer"

# The user-CLI flag that names a study by its export_entity_id, on every
# study-scoped command.
STUDY_EXPORT_ID_FLAG = "--study-export-id"


# REST API path prefix. The control plane mounts every route under this prefix
# via `APIRouter(prefix=API_PREFIX)`; the in-tree client and CLI build URLs
# from the same constant so renames stay in lockstep.
API_PREFIX = "/api/v1"


# HTTP Authorization header bearer-scheme prefix (note the trailing space).
# Splitting on this is what `auth.principal.get_current_principal` does.
BEARER_PREFIX = "Bearer "


# Machine-readable marker the scope guards set on a *stale-scope* 403 — one
# whose real cause is a PAT minted before the missing scope entered the
# caller's live role ceiling (or a PAT deliberately narrowed below it). The
# server is the authoritative place to decide this (it holds the live
# `role_ceiling`), so it flags the condition here as a response header rather
# than in the detail prose. The CLI's single HTTP-error chokepoint keys off
# this header to surface a clean "run `qiita login`" prompt, without the CLI
# needing its own (drift-prone) copy of the role ceiling. Presence is the
# signal; the value is unspecified beyond being truthy.
STALE_TOKEN_SCOPE_HEADER = "X-Qiita-Stale-Token-Scope"


# Pydantic Field max_length policy values. 255 is the historical "name-ish"
# default that lines up with VARCHAR(255) in DB columns; 100 covers reference
# version strings; 64 caps DuckLake / DB table names per Postgres identifier
# limits; 50 tracks the VARCHAR(50) accession columns, so an over-long
# accession fails at the wire rather than in the database. 2000 caps a free-text
# `reason`, and matches the reason CHECKs on `qiita.reference_exclusion`,
# `qiita.host_contig_flag` and `qiita.host_filter_profile_change`.
MAX_NAME_LENGTH = 255
MAX_VERSION_LENGTH = 100
MAX_TABLE_NAME_LENGTH = 64
MAX_ACCESSION_LENGTH = 50
MAX_REASON_LENGTH = 2000


# TTL maxima enforced at the API boundary. Human PATs cap at 1 year so a
# departed user's token can't outlive a typical access-review cycle. Service
# tokens cap at 10 years — workers are rotated by an out-of-band runbook and
# a long ceiling avoids forced rotation cliffs.
PAT_MAX_TTL_DAYS = 365
SERVICE_TOKEN_MAX_TTL_DAYS = 3650


# Pagination policy for GET /admin/audit. Default is small to keep responses
# cheap; the cap prevents accidental full-table scans through the API.
AUDIT_QUERY_DEFAULT_LIMIT = 100
AUDIT_QUERY_MAX_LIMIT = 1000


# The window within which a repeated `api_token.last_used_at` write for the same
# token is skipped (the control plane's `auth.token.record_token_use`).
LAST_USED_AT_COALESCE_INTERVAL = timedelta(minutes=1)


# Shared HTTPException detail strings. Kept here so the resolver, route
# handlers, and admin paths emit byte-identical messages — a drift between
# them would force tests / clients to special-case wording per call site.
MSG_PRINCIPAL_DISABLED_OR_RETIRED = "principal disabled or retired"
MSG_PRINCIPAL_NOT_FOUND = "principal not found"
