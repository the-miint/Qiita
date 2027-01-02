"""FastAPI dependency factories that gate routes on Principal capability, and the
access and ownership checks that routes apply to the resources they act on.

Compose freely:
    @router.post(...)
    def handler(
        user: HumanUser = Depends(require_complete_profile),
        _=Depends(require_role_at_least("system_admin")),
        _=Depends(require_scope("admin:user")),
    ): ...

Each guard depends on `get_current_principal`, so FastAPI dedupes the
underlying resolution per-request even when many guards compose.
"""

import inspect
from collections.abc import Awaitable, Callable, Iterable, Mapping
from enum import StrEnum
from typing import NamedTuple

import asyncpg
from fastapi import Depends, HTTPException
from qiita_common.auth_constants import STALE_TOKEN_SCOPE_HEADER, Scope, SystemRole
from qiita_common.models import StudyAccessVia, StudyRecordView, Tier

from ..deps import get_db_pool
from ..error_responses import raises
from ..repositories import ExistsEntity, fetch_entity_exists
from ..repositories.biosample import (
    fetch_active_study_idxs_by_biosample_idx,
    fetch_biosample_of_prep_samples,
)
from ..repositories.exported_entity import EntityKind, MissingExportedEntityError
from ..repositories.prep_sample import fetch_active_study_idxs_by_prep_sample_idx
from ..repositories.sequencing_run import (
    fetch_sequenced_pool,
    fetch_sequenced_pool_created_by,
    fetch_sequencing_run_created_by,
)
from ..repositories.study_access import (
    CallerMetadataTiers,
    CallerStudyAccessRow,
    fetch_caller_study_access,
    fetch_caller_study_access_all,
    fetch_caller_study_access_batch,
)
from ..repositories.user_eligibility import fetch_user_eligibility
from .principal import (
    Anonymous,
    HumanUser,
    Principal,
    ServiceAccount,
    get_current_principal,
)
from .scopes import role_ceiling

_MSG_AUTH_REQUIRED = "authentication required"


def _msg_requires_role(role: str) -> str:
    return f"requires system_role at least {role!r}"


def _kind_guard_failure(p: Principal, allowed_kind_label: str) -> HTTPException:
    """Build the HTTPException for a rejected kind guard: 401 if anonymous,
    403 with a kind-specific detail otherwise."""
    if isinstance(p, Anonymous):
        return HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
    return HTTPException(
        status_code=403,
        detail=f"this route is restricted to {allowed_kind_label}",
    )


# ---------------------------------------------------------------------------
# Kind guards
# ---------------------------------------------------------------------------
# Positive-assertion style: each guard's only return-branch is the explicit
# isinstance check; every other case funnels through `_kind_guard_failure`.
# Deny-by-default is structural — a future Principal subclass is denied
# automatically without any change to these guards.


@raises(401, 403)
def require_human(
    p: Principal = Depends(get_current_principal),
) -> HumanUser:
    """Returns the principal if it's a HumanUser; 401 if Anonymous,
    403 otherwise (e.g., a ServiceAccount tried to use a humans-only route)."""
    if isinstance(p, HumanUser):
        return p
    raise _kind_guard_failure(p, "human users")


@raises(401, 403)
def require_service(
    p: Principal = Depends(get_current_principal),
) -> ServiceAccount:
    """Returns the principal if it's a ServiceAccount; 401 if Anonymous,
    403 otherwise (e.g., a HumanUser tried to use a workers-only route)."""
    if isinstance(p, ServiceAccount):
        return p
    raise _kind_guard_failure(p, "service accounts")


@raises(401, 403)
def require_authenticated(
    p: Principal = Depends(get_current_principal),
) -> HumanUser | ServiceAccount:
    """Returns the principal if it's a HumanUser or a ServiceAccount; 401 if
    Anonymous, 403 for any other principal kind."""
    if isinstance(p, HumanUser | ServiceAccount):
        return p
    raise _kind_guard_failure(p, "authenticated principals")


# ---------------------------------------------------------------------------
# Role / scope guards (factory style — return a FastAPI dep)
# ---------------------------------------------------------------------------
# Negative-logic style here on purpose: the positive case is a capability
# check (not an isinstance), so the kind-guard inversion would be less
# readable for the same defense. The `Principal` base class returns False
# from both `has_role_at_least` and `has_scope`, which gives the same
# deny-by-default property without inverting.


def require_role_at_least(role: str) -> Callable[..., Principal]:
    """Factory: returns a dep that 401s on Anonymous, 403s on insufficient
    role (including ServiceAccounts, which always fail role checks because
    they don't fit the human hierarchy).

    `role` accepts either a SystemRole member or its bare string value.
    Normalized to `str(role)` at factory time so the 403 detail renders
    `'system_admin'` not `<SystemRole.SYSTEM_ADMIN: 'system_admin'>`.
    """
    role_str = str(role)

    @raises(401, 403)
    def _dep(p: Principal = Depends(get_current_principal)) -> Principal:
        if isinstance(p, Anonymous):
            raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
        if not p.has_role_at_least(role_str):
            raise HTTPException(
                status_code=403,
                detail=_msg_requires_role(role_str),
            )
        return p

    return _dep


def require_human_with_role(role: str) -> Callable[..., HumanUser]:
    """Factory: composes `require_human` with a hierarchical role check.

    Returns the resolved `HumanUser` so callers can use `.principal_idx`,
    `.email`, etc. without runtime narrowing — `require_role_at_least`
    alone returns `Principal` because it accepts service accounts at the
    type level (they always 403 at runtime). For routes that need both
    role authority AND human context (most admin endpoints + admin-side
    POST /user), this is the cleaner combinator.
    """
    role_str = str(role)

    @raises(403)
    def _dep(user: HumanUser = Depends(require_human)) -> HumanUser:
        if not user.has_role_at_least(role_str):
            raise HTTPException(
                status_code=403,
                detail=_msg_requires_role(role_str),
            )
        return user

    return _dep


_STALE_TOKEN_HINT = (
    " (your role grants this scope, but your current token doesn't include it — "
    "run `qiita login` to mint a fresh token with your full role scopes)"
)


def _is_stale_token_scope(p: Principal, scopes: tuple[str, ...]) -> bool:
    """True when a scope 403's real cause is a stale token, not a genuine lack
    of entitlement.

    A human's PAT scopes are fixed at mint time, so a scope that's in the
    caller's live `role_ceiling` but absent from the token yields a confusing
    "missing required scope" 403 even though the role grants it. Two states land
    here — a scope added to the ceiling *after* the token was minted (the token
    predates the grant), or a PAT deliberately minted below the ceiling — and the
    condition can't tell them apart; either way re-login is the fix. True when
    any of the checked `scopes` is in the caller's live ceiling but absent from
    the token. Non-human principals (service accounts, anonymous) don't use the
    role ceiling, so they never qualify.
    """
    if not isinstance(p, HumanUser):
        return False
    try:
        ceiling = role_ceiling(p.system_role)
    except ValueError:
        return False
    return any(s in ceiling and not p.has_scope(s) for s in scopes)


def _stale_token_hint(p: Principal, scopes: tuple[str, ...]) -> str:
    """Actionable detail suffix for a stale-scope 403 (see `_is_stale_token_scope`
    for the condition), or '' when the 403 is a genuine lack of entitlement that
    re-login wouldn't fix.
    """
    return _STALE_TOKEN_HINT if _is_stale_token_scope(p, scopes) else ""


def _stale_token_headers(p: Principal, scopes: tuple[str, ...]) -> dict[str, str] | None:
    """Machine-readable marker header for a stale-scope 403, or None otherwise.

    Twin of `_stale_token_hint`: the hint carries the human-readable prose in the
    detail, this carries the structured signal the CLI keys off so it doesn't have
    to string-match the prose (or keep its own copy of the role ceiling). Returned
    as an `HTTPException(headers=...)` kwarg value.
    """
    if _is_stale_token_scope(p, scopes):
        return {STALE_TOKEN_SCOPE_HEADER: "1"}
    return None


def require_scope(scope: str) -> Callable[..., Principal]:
    """Factory: returns a dep that 401s on Anonymous, 403s if the principal's
    token scope set does not include `scope`.

    Accepts a Scope member or bare string; normalized so the 403 detail
    renders `'self:token'` not `<Scope.SELF_TOKEN: 'self:token'>`. When the
    caller's live role grants the scope but their token doesn't carry it, the
    detail carries an actionable re-login hint (see `_stale_token_hint`).
    """
    scope_str = str(scope)

    @raises(401, 403)
    def _dep(p: Principal = Depends(get_current_principal)) -> Principal:
        check_scope(p, scope_str)
        return p

    return _dep


def check_scope(p: Principal, scope: str) -> None:
    """The check that `require_scope` makes, for a route that learns which scope it
    needs only after reading the row that it acts on. 401s on Anonymous, 403s when the
    principal's token lacks `scope`, with the same detail and re-login hint."""
    scope_str = str(scope)
    if isinstance(p, Anonymous):
        raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
    if not p.has_scope(scope_str):
        raise HTTPException(
            status_code=403,
            detail=f"missing required scope {scope_str!r}" + _stale_token_hint(p, (scope_str,)),
            headers=_stale_token_headers(p, (scope_str,)),
        )


def require_any_scope(*scopes: str) -> Callable[..., Principal]:
    """Factory: like `require_scope`, but passes when the principal holds
    *at least one* of `scopes` (logical OR). 401s on Anonymous, 403s when
    none of the scopes are present.

    Use for a route reachable by two distinct capabilities. This guard
    decides scope only; a route needing a per-row check adds its own.
    Accepts Scope members or bare strings; normalized so the 403 detail
    renders the plain values.
    """
    scope_strs = tuple(str(s) for s in scopes)

    @raises(401, 403)
    def _dep(p: Principal = Depends(get_current_principal)) -> Principal:
        if isinstance(p, Anonymous):
            raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
        if not any(p.has_scope(s) for s in scope_strs):
            raise HTTPException(
                status_code=403,
                detail=f"missing one of required scopes {list(scope_strs)!r}"
                + _stale_token_hint(p, scope_strs),
                headers=_stale_token_headers(p, scope_strs),
            )
        return p

    return _dep


def require_service_with_scope(scope: str) -> Callable[..., ServiceAccount]:
    """Factory: bundle `require_service` + a scope check into one dep,
    with the ordering wired as a *data-flow* edge in the dep graph.

    The inner `_dep` takes `Depends(require_service)` as input, so the
    kind guard's 403 ("service accounts only") fires before the scope
    check would ever run. This removes the implicit-ordering question
    a route would otherwise have when listing both guards as siblings:

        sa: ServiceAccount = Depends(require_service)
        _scope: Principal = Depends(require_scope(...))

    FastAPI does evaluate sibling deps in declaration order in practice,
    but the structural form makes the kind-first ordering a property of
    the dep graph rather than a property of FastAPI's evaluation policy.
    """
    scope_str = str(scope)

    @raises(403)
    def _dep(sa: ServiceAccount = Depends(require_service)) -> ServiceAccount:
        if not sa.has_scope(scope_str):
            raise HTTPException(
                status_code=403,
                detail=f"missing required scope {scope_str!r}",
            )
        return sa

    return _dep


# ---------------------------------------------------------------------------
# Profile completeness
# ---------------------------------------------------------------------------


@raises(422)
def require_complete_profile(
    user: HumanUser = Depends(require_human),
) -> HumanUser:
    """Chain: must be a HumanUser AND profile_complete is True.

    Returns 422 with a flat-detail body. The DB-driven missing-fields list
    (which fields are actually empty for this user) is not computed here —
    `HumanUser` only carries the `profile_complete` boolean, not the raw
    fields. Routes that want to surface the per-field missing list to the
    user (e.g. `POST /auth/pat`) skip this guard and check `profile_complete`
    inline so they can issue a single SQL query that pulls both the boolean
    and the field values.
    """
    if not user.profile_complete:
        raise HTTPException(
            status_code=422,
            detail={
                "detail": "profile incomplete",
                "reason": "profile_incomplete",
            },
        )
    return user


# ---------------------------------------------------------------------------
# Resource-access guards
# ---------------------------------------------------------------------------
# Unlike the kind/role/scope guards above, resource-access guards consult the DB
# about what the path or the body names, such as whether a resource exists or how the
# caller relates to it. A gate that requires a tier on a study passes a caller at or
# above its bypass role with no lookup, and otherwise decides through
# `_access_row_allows`, or, in `caller_tiers_with_admin_on`, by the caller's tiers.
# `require_readable_study` reads the study before it checks the caller's role, and
# decides through `study_record_view`.


# Strict ordering by privilege; mirrors the qiita.tier enum order, which is how
# the metadata visibility functions compare tiers in SQL (a test pins the two
# together). Read only through `tier_at_least`, the single Python definition of
# the comparison. Unlike Roles, Tiers are not a property of principals.
_TIER_ORDER = {
    Tier.PUBLIC: 0,
    Tier.VIEWER: 1,
    Tier.MEMBER: 2,
    Tier.ADMIN: 3,
}

# The read tier a prep_sample cohort requires (`filter_prep_samples_caller_can_read`).
#
# ONE definition, shared by the routes that discover a cohort and the one that
# mints a ticket for it, because the contract between them is that a cohort
# discovery returns is a cohort the mint accepts. Two literals would let that
# drift silently in the one direction that matters: raise it at the mint alone and
# discovery starts advertising cohorts the mint 403s, which is precisely the
# failure a named constant is supposed to prevent — and a per-route constant
# cannot, since nothing compares them.
COHORT_MIN_TIER = Tier.VIEWER


async def require_eligible_owner(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    candidate_idx: int,
    detail: str,
) -> None:
    """Body-time helper (not a Depends() dep): enforce that a body-supplied
    owner_idx names a profile-complete, non-disabled, non-retired user.

    Accepts either a pool or a connection so the helper composes inside an
    open transaction or stands alone (mirrors fetch_user_eligibility, which
    is what does the work). The full eligibility lookup runs on every call
    — there is no caller-state short-circuit. Routes whose caller is
    role-gated only (no require_complete_profile) would otherwise be able
    to set owner_idx to a profile-incomplete caller's own principal_idx
    and pass; running the lookup unconditionally closes that path without
    requiring each call site to assert its own caller has been validated.

    All ineligibility cases (no principal, non-user-kind, disabled,
    retired, profile incomplete) collapse to one 422 with the
    caller-supplied detail to avoid leaking principal-state to callers
    probing arbitrary owner_idx values.
    """
    # One round trip; the policy combination is checked here.
    eligibility = await fetch_user_eligibility(pool_or_conn, principal_idx=candidate_idx)
    if eligibility is not None and (
        eligibility.is_user
        and not eligibility.disabled
        and not eligibility.retired
        and eligibility.profile_complete
    ):
        return
    raise HTTPException(status_code=422, detail=detail)


def _existence_guard(entity: ExistsEntity) -> Callable[..., Awaitable[None]]:
    """Build an existence-only guard: 404 if no `entity` row matches the path's
    `<entity>_idx`. No access-tier check and no role gate, so a route gated by
    role alone still answers 404 for a missing path resource.

    The dependency's signature is built here so FastAPI reads the path
    parameter under its per-entity name.
    """
    param_name = f"{entity}_idx"

    @raises(404)
    async def guard(**kwargs: object) -> None:
        entity_idx = kwargs[param_name]
        exists = await fetch_entity_exists(kwargs["pool"], entity, entity_idx)
        if not exists:
            raise HTTPException(
                status_code=404, detail=resource_not_found_detail(entity, entity_idx)
            )

    guard.__signature__ = inspect.Signature(
        [
            inspect.Parameter(param_name, inspect.Parameter.KEYWORD_ONLY, annotation=int),
            inspect.Parameter(
                "pool",
                inspect.Parameter.KEYWORD_ONLY,
                annotation=asyncpg.Pool,
                default=Depends(get_db_pool),
            ),
        ]
    )
    return guard


require_study_exists = _existence_guard("study")
require_sequencing_run_exists = _existence_guard("sequencing_run")
require_biosample_exists = _existence_guard("biosample")
require_host_filter_profile_exists = _existence_guard("host_filter_profile")


def _access_row_allows(
    row: CallerStudyAccessRow | None, *, caller: Principal, min_tier: Tier
) -> bool:
    """Does this study permit `caller` at `min_tier`? (`None` row = no such study.)

    **The read rule**, defined in docs/architecture/data-model.md ("Who reads a
    study's data"), as a comparison at any `min_tier`: the caller's own tier
    (`caller_effective_tier`) must reach it, except that a study whose
    `default_tier` is `public` admits every caller when `min_tier` is `viewer`
    or below. Which studies a prep_sample is read through is
    `filter_prep_samples_caller_can_read`'s.

    **The one definition of the study-access comparison**, split from the fetch
    so every path decides identically no matter how it read the row — the
    narrowing filter and the raising gate both read many rows in one query, and
    `require_study_access` reads one. A second copy of this ladder is how they
    would come to disagree about who may read what, which shows up as a
    discovery route advertising something the mint then 403s. One SQL copy
    exists, `repositories._sample_scope._CALLER_MAY_SEE_SAMPLE`, which restates
    it at `admin`, and `caller_tiers_with_admin_on` decides at `admin` from the
    caller's tiers; a change to an arm here that applies at `admin` lands in both,
    in the same PR.

    A non-existent study returns True: it is not this predicate's job to 404.
    `require_study_access` 404s on the `None` row itself before calling here, so the
    error is not lost — the caller just owns it.

    **That fail-open branch is only safe while every caller reads its
    `study_idx` from a column that references `qiita.study`, or answers a
    missing study itself.** A caller that passes a user-supplied study_idx
    inherits fail-open silently, which is the wrong default for a read gate: it
    needs an existence check of its own, or a query in the gate's snapshot that
    selects nothing for a missing study. Each caller says where its idxs come
    from.

    `Anonymous` is refused at every tier, before the fail-open branch: a public
    default admits signed-in callers to a study's data only. Each gate answers
    `Anonymous` with its own 401 before it calls here; this refusal keeps a gate
    that forgets to from admitting it. What an anonymous caller may read is a
    public study's own record, in its public view (`study_record_view`), and
    nothing reached through a study.
    """
    if isinstance(caller, Anonymous):
        return False
    if row is None:
        return True
    if row.default_tier is Tier.PUBLIC and tier_at_least(Tier.VIEWER, min_tier):
        return True
    return tier_at_least(caller_effective_tier(row, caller=caller), min_tier)


def tier_at_least(held: Tier, required: Tier) -> bool:
    """Whether `held` reaches `required`: the one Python comparison of two tiers.

    Goes through `_TIER_ORDER`, never the enum members: `Tier` is a `StrEnum`
    and compares LEXICALLY, where 'admin' < 'member' < 'public' < 'viewer'. A
    bare `>=` would admit a PUBLIC caller at a VIEWER minimum and reject an
    ADMIN one.
    """
    return _TIER_ORDER[held] >= _TIER_ORDER[required]


def study_record_view(
    row: CallerStudyAccessRow,
    *,
    caller: Principal,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> StudyRecordView | None:
    """How much of this study's own record `caller` may read: FULL, SUMMARY,
    PUBLIC, or None (nothing). The implementation of the rule defined in
    docs/architecture/data-model.md ("What a tier reads of a study's own
    record"). The listing's query
    (`repositories.study.fetch_study_list_candidates`) repeats this ladder in
    SQL to search each study in the view its caller reads, and the listing
    raises on a row where the two disagree: a change here is made there too.

    FULL: `bypass_role`, the owner, or a grant at or above the study's
    `default_tier`. SUMMARY: any other grant, i.e. one below `default_tier`.
    PUBLIC: no grant on a public-default study, which only that default
    admits the caller to. None: no grant on a study that is not public.
    `Anonymous` holds no role, ownership or grant: PUBLIC on a public-default
    study, None otherwise. Every gate on a study's data refuses `Anonymous`
    (`_access_row_allows`).
    """
    if isinstance(caller, Anonymous):
        return StudyRecordView.PUBLIC if row.default_tier is Tier.PUBLIC else None
    if caller.has_role_at_least(bypass_role):
        return StudyRecordView.FULL
    if row.access_tier is None and row.owner_idx != caller.principal_idx:
        return StudyRecordView.PUBLIC if row.default_tier is Tier.PUBLIC else None
    if caller_tier_reaches(row, caller=caller, tier=row.default_tier):
        return StudyRecordView.FULL
    return StudyRecordView.SUMMARY


async def require_readable_study(
    pool: asyncpg.Pool | asyncpg.Connection,
    caller: Principal,
    study_idx: int,
    *,
    named_as: int | str,
) -> StudyRecordView:
    """The view of the study's own record that `caller` reads (`study_record_view`),
    or the refusal that `GET /study/{idx}` answers: 401 for Anonymous, 403 without
    `study:read`, 404 for a missing study, 403 for a caller with no view of it.
    `named_as` is how the refusals name the study: the identifier that the caller sent,
    so a study named by its handle is not answered with its idx."""
    check_scope(caller, Scope.STUDY_READ)
    access = await fetch_caller_study_access(
        pool, principal_idx=caller.principal_idx, study_idx=study_idx
    )
    if access is None:
        raise HTTPException(status_code=404, detail=resource_not_found_detail("study", named_as))
    view = study_record_view(access, caller=caller)
    if view is None:
        raise HTTPException(status_code=403, detail=f"requires a grant on study {named_as}")
    return view


def caller_effective_tier(row: CallerStudyAccessRow, *, caller: Principal) -> Tier:
    """The caller's own tier on the study, as `_access_row_allows` ranks it:
    `admin` for the owner (who passes every tier, row or no row), else their
    qiita.study_access row, else `public` by absence. A public default does not
    increase it (docs/architecture/data-model.md, "Who reads a study's data").
    `Anonymous` is `public`: it owns nothing and holds no row."""
    if isinstance(caller, Anonymous):
        return Tier.PUBLIC
    if row.owner_idx == caller.principal_idx:
        return Tier.ADMIN
    return row.access_tier if row.access_tier is not None else Tier.PUBLIC


def caller_tier_reaches(row: CallerStudyAccessRow, *, caller: Principal, tier: Tier) -> bool:
    """Whether the caller's own tier on the study (`caller_effective_tier`) is
    at least `tier`. Neither a role bypass nor a public default counts: this
    compares the caller's relationship to the study, not whether they may read
    it."""
    return tier_at_least(caller_effective_tier(row, caller=caller), tier)


# The role at or above which a caller reads and writes every metadata value on
# every study, whatever its tier. A route that admits a caller by role and then
# reads or writes metadata passes this constant, as its bypass
# (`require_study_access(bypass_role=METADATA_BYPASS_ROLE)`) or as its role
# gate, so the route and the metadata rule agree on who reads everything. If
# they disagreed, a caller that the route admitted by role, with no grant on
# the study, would read only its public values. The wet-lab routes that call
# `require_role_at_least(SystemRole.WET_LAB_ADMIN)` admit that role for their
# own work, not in place of a grant, so they name the role directly.
METADATA_BYPASS_ROLE = SystemRole.WET_LAB_ADMIN


async def caller_metadata_tiers(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, caller: Principal
) -> CallerMetadataTiers:
    """The tier at which `caller` reads metadata values, on every study.

    Anonymous reads at public everywhere. A caller at or above
    `METADATA_BYPASS_ROLE` reads at admin everywhere, with no lookup. Anyone
    else reads at `caller_effective_tier` on each study they own or hold a grant
    on, and at public on the rest. The rule is defined in
    docs/architecture/data-model.md, "Metadata visibility tiers".
    """
    if isinstance(caller, Anonymous):
        return CallerMetadataTiers(study_tiers={}, default=Tier.PUBLIC)
    if caller.has_role_at_least(METADATA_BYPASS_ROLE):
        return CallerMetadataTiers(study_tiers={}, default=Tier.ADMIN)
    rows = await fetch_caller_study_access_all(pool_or_conn, principal_idx=caller.principal_idx)
    return CallerMetadataTiers(
        study_tiers={
            study_idx: caller_effective_tier(row, caller=caller) for study_idx, row in rows.items()
        },
        default=Tier.PUBLIC,
    )


def study_access_via(row: CallerStudyAccessRow, *, caller: Principal) -> StudyAccessVia:
    """Why `caller` may read this study's record — the strongest of the
    reasons `study_record_view` admits on: ownership, a grant, a public
    default, then a bypass role. Call only for a row it admitted, which for
    `Anonymous` is a public-default study."""
    if isinstance(caller, Anonymous):
        return StudyAccessVia.PUBLIC
    if row.owner_idx == caller.principal_idx:
        return StudyAccessVia.OWNER
    if row.access_tier is not None:
        return StudyAccessVia.GRANT
    if row.default_tier is Tier.PUBLIC:
        return StudyAccessVia.PUBLIC
    return StudyAccessVia.ROLE


async def filter_studies_caller_can_read(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    study_idxs: Iterable[int],
    min_tier: Tier,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> set[int]:
    """The subset of `study_idxs` the caller may read at `min_tier`.

    The narrowing counterpart of `require_caller_has_tier_on_all_studies`: the
    discovery reads use this to show a caller their own slice of a pool that
    spans studies, where 403ing the whole pool would make it undiscoverable to
    someone who legitimately owns part of it. The mint uses the raising form,
    because there a silently narrowed cohort would change the scientific answer.

    Anonymous returns the empty set rather than raising — a listing route fronts
    its own 401 via `require_human`, and a filter that raises would be a
    surprising shape for one. A caller at or above `bypass_role` gets everything
    back with no DB lookup, matching every other resource gate.

    ONE query for the whole set, like the raising gate below. That matters more
    here than there: the mint route feeding this one takes its identifier list
    from the CALLER, so a per-study round trip would put the request count under
    the caller's control.
    """
    # Dedup below the early returns, not above: both discard the result, and the
    # cohort reaching here can be thousands of ids.
    if isinstance(caller, Anonymous):
        return set()
    if caller.has_role_at_least(bypass_role):
        return set(study_idxs)
    study_idxs = list(dict.fromkeys(study_idxs))
    rows = await fetch_caller_study_access_batch(
        pool_or_conn, principal_idx=caller.principal_idx, study_idxs=study_idxs
    )
    return {
        study_idx
        for study_idx in study_idxs
        # rows.get() is None for a study that does not exist, which
        # _access_row_allows reads as "not this predicate's job to 404" — the
        # same fail-open the single-study path documents, and safe for the same
        # FK-backed reason.
        if _access_row_allows(rows.get(study_idx), caller=caller, min_tier=min_tier)
    }


class BiosampleReadAccess(NamedTuple):
    """Which biosamples the caller may read, and through which of their studies.

    `studies_by_biosample` is None for METADATA_BYPASS_ROLE and above, who read
    every study."""

    readable: set[int]
    studies_by_biosample: dict[int, set[int]] | None


async def filter_biosamples_caller_can_read(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    owner_by_biosample_idx: Mapping[int, int],
) -> BiosampleReadAccess:
    """Which of `owner_by_biosample_idx`'s biosamples (non-retired ones, keyed to
    their owner_idx; a retired one is read by nobody, so leave it out) the caller
    may read, by the rule docs/architecture/data-model.md "Who reads a study's
    data" gives for a biosample's global record."""
    if caller.has_role_at_least(METADATA_BYPASS_ROLE):
        access = BiosampleReadAccess(
            readable=set(owner_by_biosample_idx), studies_by_biosample=None
        )
        return access
    # The links come from biosample_to_study, whose study_idx references
    # qiita.study, so every study they name exists.
    links = await fetch_active_study_idxs_by_biosample_idx(
        pool_or_conn, list(owner_by_biosample_idx)
    )
    readable_studies = await filter_studies_caller_can_read(
        pool_or_conn,
        caller=caller,
        study_idxs={study_idx for studies in links.values() for study_idx in studies},
        min_tier=Tier.VIEWER,
        bypass_role=METADATA_BYPASS_ROLE,
    )
    studies_by_biosample = {
        biosample_idx: set(links.get(biosample_idx, [])) & readable_studies
        for biosample_idx in owner_by_biosample_idx
    }
    readable = {
        biosample_idx
        for biosample_idx, owner_idx in owner_by_biosample_idx.items()
        if owner_idx == caller.principal_idx or studies_by_biosample[biosample_idx]
    }
    access = BiosampleReadAccess(readable=readable, studies_by_biosample=studies_by_biosample)
    return access


class BiosampleHandle(NamedTuple):
    """The public handles of a biosample: its `QB<n>` and, when set, its accession."""

    export_entity_id: str
    biosample_accession: str | None


async def fetch_readable_biosample_handles(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    prep_sample_idxs: Iterable[int],
) -> dict[int, BiosampleHandle]:
    """The handles of each named prep_sample's biosample that the caller may read
    (`filter_biosamples_caller_can_read`), keyed by prep_sample_idx; a prep_sample
    whose biosample they may not read is left out, so an answer names no more than
    GET /biosample/{idx} would tell them. Raises MissingExportedEntityError for a
    readable biosample with no export_entity_id, which every biosample is minted
    with."""
    biosamples = await fetch_biosample_of_prep_samples(pool_or_conn, list(prep_sample_idxs))
    access = await filter_biosamples_caller_can_read(
        pool_or_conn,
        caller=caller,
        owner_by_biosample_idx={
            b.biosample_idx: b.owner_idx for b in biosamples.values() if not b.retired
        },
    )
    handles = {}
    for prep_sample_idx, biosample in biosamples.items():
        if biosample.biosample_idx not in access.readable:
            continue
        if biosample.export_entity_id is None:
            raise MissingExportedEntityError([biosample.biosample_idx], kind=EntityKind.BIOSAMPLE)
        handles[prep_sample_idx] = BiosampleHandle(
            export_entity_id=biosample.export_entity_id,
            biosample_accession=biosample.biosample_accession,
        )
    return handles


class PrepSampleReadAccess(NamedTuple):
    """Which prep_samples of a cohort the caller may read, and why not for the rest.

    Three disjoint outcomes rather than a bare readable/denied split, because the
    two ways a sample can be denied need different words in the 403: `unlinked`
    is a data-integrity anomaly the caller can do nothing about, while
    `blocked_by` names studies they can go ask for access to.

    **Input order is a contract, which is why the dedup below is `dict.fromkeys`
    and not `set`.** `readable` is returned to the caller verbatim by the pool
    discovery read, whose roster arrives `ORDER BY prep_sample_idx`; dropping
    through a set would trade a sorted API response for an arbitrary one. Sort
    explicitly if the ordering ever needs to change.
    """

    readable: list[int]  # deduped, input order
    unlinked: list[int]  # no active prep_sample_to_study link at all
    blocked_by: dict[int, list[int]]  # prep_sample_idx → its studies, none of which admits


async def filter_prep_samples_caller_can_read(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    prep_sample_idxs: Iterable[int],
    min_tier: Tier,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> PrepSampleReadAccess:
    """Resolve a prep_sample cohort against the caller's per-study access.

    A prep_sample is readable if the caller passes `min_tier`
    (`_access_row_allows`, a public default included) on ANY study it is still
    linked to: a link is how a prep_sample is shared with a study's readers.
    How links are made: docs/architecture/data-model.md, "Who reads a study's
    data".

    **A prep_sample with no active study link is NOT readable.** It has no study to
    authorize against, and failing open on a data-integrity anomaly is the wrong
    default for a read. This diverges from the prep_sample-scoped *submission*
    gate (`_check_prep_sample_study_access` in work_ticket_submit.py), which
    lets an orphan pass; that gate guards a write whose downstream lookups fail
    anyway, this one answers "may this person see this".

    A caller at or above `bypass_role` gets the whole cohort back with no
    lookups — including the orphans, deliberately, so an admin can still see and
    act on the anomaly. That is why the bypass cannot simply be delegated to
    `filter_studies_caller_can_read`, and why it comes first: the link
    resolution below would otherwise be computed and discarded.

    The one definition of "may this caller read this prep_sample" **for this surface**
    — shared by the narrowing discovery reads and the all-or-nothing alignment
    mint, where two copies would be exactly the drift that ends with discovery
    advertising a cohort the mint then 403s. It is not the only such predicate in
    the repo: `repositories/_sample_scope.py`'s `_CALLER_MAY_SEE_SAMPLE` answers
    a similar-sounding question for the gate-roster reads, at `admin` rather than
    at the tier the calling route passes, and reaches the OPPOSITE verdict on an
    orphan. Do not assume a prep_sample's readability has one answer everywhere;
    assume it has one answer here.
    """
    prep_sample_idxs = list(dict.fromkeys(prep_sample_idxs))
    if not prep_sample_idxs or caller.has_role_at_least(bypass_role):
        return PrepSampleReadAccess(readable=prep_sample_idxs, unlinked=[], blocked_by={})

    links = await fetch_active_study_idxs_by_prep_sample_idx(pool_or_conn, prep_sample_idxs)
    readable_studies = await filter_studies_caller_can_read(
        pool_or_conn,
        caller=caller,
        study_idxs={study_idx for studies in links.values() for study_idx in studies},
        min_tier=min_tier,
        bypass_role=bypass_role,
    )

    readable: list[int] = []
    unlinked: list[int] = []
    blocked_by: dict[int, list[int]] = {}
    for prep_sample_idx in prep_sample_idxs:
        # Absent from the mapping means every link is retired — see
        # fetch_active_study_idxs_by_prep_sample_idx, which deliberately does not
        # encode what that means so each gate has to say.
        studies = links.get(prep_sample_idx)
        if not studies:
            unlinked.append(prep_sample_idx)
        elif readable_studies.isdisjoint(studies):
            blocked_by[prep_sample_idx] = sorted(set(studies))
        else:
            readable.append(prep_sample_idx)
    return PrepSampleReadAccess(readable=readable, unlinked=unlinked, blocked_by=blocked_by)


async def keep_readable_prep_samples[R: Mapping](
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, caller: Principal, rows: list[R]
) -> list[R]:
    """The `rows` whose `prep_sample_idx` the caller may read at `COHORT_MIN_TIER`
    (`filter_prep_samples_caller_can_read`), in their order. The others are dropped,
    not refused."""
    access = await filter_prep_samples_caller_can_read(
        pool_or_conn,
        caller=caller,
        prep_sample_idxs=[r["prep_sample_idx"] for r in rows],
        min_tier=COHORT_MIN_TIER,
    )
    readable = set(access.readable)
    return [r for r in rows if r["prep_sample_idx"] in readable]


async def require_caller_has_tier_on_all_studies(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    study_idxs: list[int],
    min_tier: Tier,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> None:
    """Require the caller to pass `min_tier` on every study_idx in the list,
    deduplicated.

    Per study, in input order: role-bypass at or above `bypass_role`
    short-circuits with no DB lookup; 401 on Anonymous (defense in depth);
    then each study passes if `_access_row_allows` admits the caller at
    `min_tier`, and the first that does not answers 403, naming the study. A
    study that does not exist is skipped: a caller of this function whose idxs
    can name one answers for it (`_access_row_allows`).

    This policy has a second implementation: the gate-roster reads
    restate it as a SQL predicate
    (`repositories._sample_scope._CALLER_MAY_SEE_SAMPLE`), because
    narrowing a list one prep_sample at a time in Python would be a query per
    row. A change to any arm above — the bypass role, the required tier,
    the treatment of a missing study, the orphan case — has to land there
    in the same PR, or a gate-roster read and ticket submission disagree
    about the same prep_sample. That copy has no public-default arm; `_sample_scope`
    says why.

    ONE query for the whole set, then the decision per study in input order.
    Short-circuiting on the first refusal saved nothing on the path that
    matters — a request where every study passes is the common one, and it
    used to cost one round trip per study.
    """
    if isinstance(caller, Anonymous):
        raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
    if caller.has_role_at_least(bypass_role):
        return

    study_idxs = list(dict.fromkeys(study_idxs))
    rows = await fetch_caller_study_access_batch(
        pool_or_conn, principal_idx=caller.principal_idx, study_idxs=study_idxs
    )
    for study_idx in study_idxs:
        if _access_row_allows(rows.get(study_idx), caller=caller, min_tier=min_tier):
            continue
        raise HTTPException(status_code=403, detail=_tier_required_detail(min_tier, study_idx))


def _tier_required_detail(min_tier: Tier, study_idx: int) -> str:
    return f"requires study access at tier {str(min_tier)!r} or higher on study {study_idx}"


async def require_caller_has_admin_on_all_studies(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    caller: Principal,
    study_idxs: list[int],
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> None:
    """`Tier.ADMIN` form of `require_caller_has_tier_on_all_studies`.

    Kept as a named entry point rather than folded into its caller so the ADMIN
    policy stays greppable and its call site reads as a policy, not a parameter.
    """
    await require_caller_has_tier_on_all_studies(
        pool_or_conn,
        caller=caller,
        study_idxs=study_idxs,
        min_tier=Tier.ADMIN,
        bypass_role=bypass_role,
    )


async def caller_tiers_with_admin_on(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, *, caller: Principal, study_idxs: list[int]
) -> CallerMetadataTiers:
    """`caller_metadata_tiers`, or a 403 naming the first of `study_idxs` on which the
    caller does not have admin. A caller at or above METADATA_BYPASS_ROLE has it on
    every study. Pass only studies that exist: a missing one passes for that role, and
    is refused for anyone else as one without admin.

    For a request that checks its access and then uses the tiers. One read serves both:
    a change that another admin commits between two reads could pass the check and leave
    an import with tiers that it cannot use (`require_tiers_read_every_value`)."""
    tiers = await caller_metadata_tiers(pool_or_conn, caller)
    for study_idx in study_idxs:
        if tiers.tier_on(study_idx) is not Tier.ADMIN:
            raise HTTPException(
                status_code=403, detail=_tier_required_detail(Tier.ADMIN, study_idx)
            )
    return tiers


def resource_not_found_detail(resource_label: str, resource_idx: int | str) -> str:
    """The 404 detail for a resource that is missing, or hidden as if it were."""
    return f"{resource_label} {resource_idx} not found"


def resource_retired_detail(resource_label: str, resource_idx: int) -> str:
    """The 409 detail for a write refused because the resource is retired."""
    return f"{resource_label} {resource_idx} is retired"


def no_read_path_detail(resource_label: str, resource_idx: int) -> str:
    """The 403 detail for a read refused because no read path admits the caller."""
    return f"caller has no read path to {resource_label} {resource_idx}"


def resource_not_owned_detail(resource_label: str, resource_idx: int) -> str:
    """The 403 detail for an action refused because someone else owns the resource."""
    return f"caller does not own {resource_label} {resource_idx}"


class OwnedResourceRefusal(StrEnum):
    """Why a caller may not act on an owned resource."""

    NOT_FOUND = "not_found"
    NOT_OWNED = "not_owned"
    RETIRED = "retired"


def classify_owned_resource_refusal(
    owner_idx: int | None, *, retired: bool, caller_idx: int, bypasses_ownership: bool
) -> OwnedResourceRefusal | None:
    """Name why the caller may not act on a resource, or None when it may.

    `owner_idx` is None when no such resource exists. A caller who neither owns
    the resource nor bypasses ownership is told it is not owned, unless it is
    retired: then it is not found, so the answer does not reveal that it exists.
    Callers word their own response.
    """
    if owner_idx is None:
        return OwnedResourceRefusal.NOT_FOUND
    if not bypasses_ownership and owner_idx != caller_idx:
        return OwnedResourceRefusal.NOT_FOUND if retired else OwnedResourceRefusal.NOT_OWNED
    if retired:
        return OwnedResourceRefusal.RETIRED
    return None


@raises(403, 404, 409)
def raise_for_owned_resource_refusal(
    refusal: OwnedResourceRefusal | None, *, resource_label: str, resource_idx: int
) -> None:
    """Raise the HTTPException for `refusal` (404 not found, 403 not owned, 409
    retired), naming the resource by its label and idx; do nothing for None."""
    if refusal is None:
        return
    status_and_detail = {
        OwnedResourceRefusal.NOT_FOUND: (404, resource_not_found_detail),
        OwnedResourceRefusal.NOT_OWNED: (403, resource_not_owned_detail),
        OwnedResourceRefusal.RETIRED: (409, resource_retired_detail),
    }
    status_code, detail_for = status_and_detail[refusal]
    raise HTTPException(status_code=status_code, detail=detail_for(resource_label, resource_idx))


def caller_bypasses_ownership(principal: Principal, bypass_role: SystemRole) -> bool:
    """Return True when the caller's role exempts it from an ownership check.

    401 on Anonymous.
    """
    if isinstance(principal, Anonymous):
        raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)
    bypasses = principal.has_role_at_least(bypass_role)
    return bypasses


@raises(403, 404)
def require_caller_owns(
    owner_idx: int | None,
    *,
    caller_idx: int,
    resource_label: str,
    resource_idx: int,
) -> None:
    """Pass when `owner_idx`, the resource's owning principal, is `caller_idx`.

    `owner_idx` is None when no such resource exists, which answers 404; a
    resource that someone else owns answers 403.
    """
    refusal = classify_owned_resource_refusal(
        owner_idx, retired=False, caller_idx=caller_idx, bypasses_ownership=False
    )
    raise_for_owned_resource_refusal(
        refusal, resource_label=resource_label, resource_idx=resource_idx
    )


async def _check_caller_owns_resource(
    *,
    pool: asyncpg.Pool,
    principal: Principal,
    bypass_role: SystemRole,
    fetch_owner_idx: Callable[[asyncpg.Pool, int], Awaitable[int | None]],
    resource_idx: int,
    resource_label: str,
) -> None:
    """Shared body for the per-resource caller-owner guards: no lookup for a
    bypass caller, otherwise `require_caller_owns` against the owner that
    `fetch_owner_idx` returns (None when no row exists)."""
    if caller_bypasses_ownership(principal, bypass_role):
        return
    owner_idx = await fetch_owner_idx(pool, resource_idx)
    require_caller_owns(
        owner_idx,
        caller_idx=principal.principal_idx,
        resource_label=resource_label,
        resource_idx=resource_idx,
    )


def require_caller_owns_run(
    *,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> Callable[..., None]:
    """Factory: gate the route on `sequencing_run.created_by_idx ==
    caller.principal_idx`. `bypass_role` defaults to WET_LAB_ADMIN so
    any wet-lab admin or higher operates on any run regardless of
    creator (mirrors `require_study_access(bypass_role=WET_LAB_ADMIN)`).
    """

    @raises(401, 403, 404)
    async def _dep(
        sequencing_run_idx: int,
        p: Principal = Depends(get_current_principal),
        pool: asyncpg.Pool = Depends(get_db_pool),
    ) -> None:
        await _check_caller_owns_resource(
            pool=pool,
            principal=p,
            bypass_role=bypass_role,
            fetch_owner_idx=fetch_sequencing_run_created_by,
            resource_idx=sequencing_run_idx,
            resource_label="sequencing_run",
        )

    return _dep


def require_caller_owns_pool(
    *,
    bypass_role: SystemRole = SystemRole.WET_LAB_ADMIN,
) -> Callable[..., None]:
    """Factory: gate the route on `sequenced_pool.created_by_idx ==
    caller.principal_idx`. Composes alongside `require_sequenced_pool_in_run`
    on routes whose path names both run and pool — that guard enforces
    parent-run consistency, this one enforces caller ownership of the
    pool itself.
    """

    @raises(401, 403, 404)
    async def _dep(
        sequenced_pool_idx: int,
        p: Principal = Depends(get_current_principal),
        pool: asyncpg.Pool = Depends(get_db_pool),
    ) -> None:
        await _check_caller_owns_resource(
            pool=pool,
            principal=p,
            bypass_role=bypass_role,
            fetch_owner_idx=fetch_sequenced_pool_created_by,
            resource_idx=sequenced_pool_idx,
            resource_label="sequenced_pool",
        )

    return _dep


@raises(404, 422)
async def require_sequenced_pool_in_run(
    sequencing_run_idx: int,
    sequenced_pool_idx: int,
    pool: asyncpg.Pool = Depends(get_db_pool),
) -> None:
    """Existence + parent-run consistency guard: 404 if no sequenced_pool
    row matches the path's sequenced_pool_idx; 422 if the pool exists but
    its sequencing_run_idx does not match the path's sequencing_run_idx.

    Folded into one DB round-trip: the pool row's stored sequencing_run_idx
    is checked directly, so a parent-run-exists pre-check is unnecessary
    (the FK invariant guarantees the run exists if the pool's
    sequencing_run_idx matches the path).
    """
    pool_row = await fetch_sequenced_pool(pool, sequenced_pool_idx)
    if pool_row is None:
        raise HTTPException(
            status_code=404,
            detail=resource_not_found_detail("sequenced_pool", sequenced_pool_idx),
        )
    if pool_row["sequencing_run_idx"] != sequencing_run_idx:
        raise HTTPException(
            status_code=422,
            detail=(
                f"sequenced_pool {sequenced_pool_idx} does not belong to"
                f" sequencing_run {sequencing_run_idx}"
            ),
        )


def require_study_access(
    min_tier: Tier,
    *,
    bypass_role: SystemRole = SystemRole.SYSTEM_ADMIN,
) -> Callable[..., None]:
    """Factory: returns a dep that admits the caller to the route only if the
    path's `study_idx` admits them at `min_tier`.

    Behavior, in order: 401 on Anonymous; role-bypass for callers at or
    above `bypass_role` (returns without any DB lookup — the bypass
    path runs neither the existence check nor the tier comparison);
    otherwise 404 if the study does not exist, or 403 unless
    `_access_row_allows` admits the caller at `min_tier`. Routes that must
    surface 404 on a missing study for bypass-role callers should compose
    `require_study_exists` alongside this guard (see
    `list_biosample_idxs_in_study`). Reading the study's own record is not
    gated here: `study_record_view` decides which view of it a caller reads.

    `bypass_role` defaults to `SYSTEM_ADMIN`. Pass
    `WET_LAB_ADMIN` for routes whose policy admits any wet_lab_admin
    or higher regardless of tier.

    """

    @raises(401, 403, 404)
    async def _dep(
        study_idx: int,
        p: Principal = Depends(get_current_principal),
        pool: asyncpg.Pool = Depends(get_db_pool),
    ) -> None:
        # 401 on Anonymous.
        if isinstance(p, Anonymous):
            raise HTTPException(status_code=401, detail=_MSG_AUTH_REQUIRED)

        # Role bypass — no DB lookup needed.
        if p.has_role_at_least(bypass_role):
            return

        # Fetch the study + caller's access row in one round trip.
        row = await fetch_caller_study_access(
            pool, principal_idx=p.principal_idx, study_idx=study_idx
        )
        if row is None:
            raise HTTPException(
                status_code=404,
                detail=resource_not_found_detail("study", study_idx),
            )

        # The owner, the tier ladder and a public default all go through the
        # shared predicate, so the route gate and the body-time gates cannot
        # drift apart.
        if _access_row_allows(row, caller=p, min_tier=min_tier):
            return
        raise HTTPException(
            status_code=403,
            detail=f"requires study access at tier {str(min_tier)!r} or higher",
        )

    return _dep
