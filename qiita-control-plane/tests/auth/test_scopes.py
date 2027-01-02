"""Unit tests for the scope catalog and role ceilings."""

import pytest
from qiita_common.auth_constants import Scope, SystemRole


def test_role_implied_scopes_keys_match_system_role_enum():
    """ROLE_IMPLIED_SCOPES must cover exactly the qiita.system_role enum
    values. Drift would mean either an unhandled role at the API layer or
    a dead key in the map.
    """
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES

    assert set(ROLE_IMPLIED_SCOPES.keys()) == {
        SystemRole.USER,
        SystemRole.WET_LAB_ADMIN,
        SystemRole.SYSTEM_ADMIN,
    }


def test_role_ceilings_are_hierarchical():
    """system_admin ⊇ wet_lab_admin ⊇ user (strictly inclusive)."""
    from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES

    user = ROLE_IMPLIED_SCOPES[SystemRole.USER]
    wla = ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    sa = ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]

    assert user.issubset(wla)
    assert wla.issubset(sa)
    assert user.issubset(sa)
    # Strict superset: each higher tier adds at least one new scope.
    assert wla > user
    assert sa > wla


def test_all_role_scopes_are_in_valid_scopes():
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        VALID_SCOPES,
    )

    for role, scopes in ROLE_IMPLIED_SCOPES.items():
        unknown = scopes - VALID_SCOPES
        assert not unknown, f"{role} ceiling has scopes not in VALID_SCOPES: {unknown}"


def test_service_account_ceiling_is_in_valid_scopes():
    from qiita_control_plane.auth.scopes import (
        SERVICE_ACCOUNT_SCOPE_CEILING,
        VALID_SCOPES,
    )

    assert SERVICE_ACCOUNT_SCOPE_CEILING.issubset(VALID_SCOPES)


def test_service_account_ceiling_does_not_include_admin_or_self_scopes():
    """Workers don't get admin or self-service scopes. Checked by prefix so any
    newly-added `admin:*` / `self:*` scope can't silently slip into the
    service-account ceiling without tripping this test."""
    from qiita_control_plane.auth.scopes import SERVICE_ACCOUNT_SCOPE_CEILING

    leaked = [s for s in SERVICE_ACCOUNT_SCOPE_CEILING if s.value.startswith(("admin:", "self:"))]
    assert not leaked, f"service-account ceiling must not carry admin/self scopes: {leaked}"


def test_role_ceiling_helper_returns_correct_set():
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        role_ceiling,
    )

    for role, scopes in ROLE_IMPLIED_SCOPES.items():
        assert role_ceiling(role) == scopes


def test_role_ceiling_helper_raises_on_unknown_role():
    from qiita_control_plane.auth.scopes import role_ceiling

    # ValueError comes from the SystemRole StrEnum constructor when the
    # input doesn't match any enum value.
    with pytest.raises(ValueError, match="super-duper-admin"):
        role_ceiling("super-duper-admin")


def test_compute_worker_fixture_scopes_subset_of_ceiling():
    """The `compute_worker_service_account` test fixture must grant only
    scopes that production deploys can mint via the admin path —
    SERVICE_ACCOUNT_SCOPE_CEILING gates the admin route, so any
    fixture-only scope creates an SA shape production can't replicate.
    Catches drift in either direction: fixture gains an over-ceiling
    scope, or the ceiling shrinks below what the fixture needs."""
    from qiita_control_plane.auth.scopes import SERVICE_ACCOUNT_SCOPE_CEILING
    from qiita_control_plane.testing.sessions import COMPUTE_WORKER_FIXTURE_SCOPES

    over_ceiling = COMPUTE_WORKER_FIXTURE_SCOPES - SERVICE_ACCOUNT_SCOPE_CEILING
    assert not over_ceiling, (
        f"compute_worker_service_account fixture grants scopes outside the "
        f"SA ceiling — production admin path will reject these: "
        f"{sorted(s.value for s in over_ceiling)}"
    )


def test_sequence_range_mint_is_workers_only():
    """sequence-range:mint is allocated only to compute service accounts
    — humans never mint sequence ranges, so the scope must be on the
    service-account ceiling and absent from every role ceiling."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.SEQUENCE_RANGE_MINT in SERVICE_ACCOUNT_SCOPE_CEILING
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.SEQUENCE_RANGE_MINT not in ceiling, (
            f"sequence-range:mint must not be on role {role!r}'s ceiling — compute workers only"
        )


def test_ticket_doput_on_every_role_ceiling():
    """ticket:doput gates the generic upload-slot endpoint, and is on every
    ceiling including USER.

    A user may not name a host path in `action_context` (wet_lab_admin+), so
    an upload is their only route for their own reads; withholding this would
    leave them unable to ingest at all. The scope buys a numbered staging slot
    the caller owns: the signed ticket carries only `{"action": "doput",
    "upload_idx": N}` and the data plane derives the path. What the upload may
    then feed is gated separately — reference-add needs `reference:write`,
    which a USER does not have."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.TICKET_DOPUT in ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]
    assert Scope.TICKET_DOPUT in ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    assert Scope.TICKET_DOPUT in ROLE_IMPLIED_SCOPES[SystemRole.USER]
    assert Scope.TICKET_DOPUT in SERVICE_ACCOUNT_SCOPE_CEILING
    # The grant is the slot, not what it feeds.
    assert Scope.REFERENCE_WRITE not in ROLE_IMPLIED_SCOPES[SystemRole.USER]


def test_work_ticket_cancel_is_system_admin_only():
    """work_ticket:cancel gates the operator-cancel of in-flight compute (flip
    terminal + scancel) — system_admin only, like reference:delete and the other
    destructive scopes. wet_lab_admin and USER never get it, and service accounts
    aren't in the ceiling either."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.WORK_TICKET_CANCEL in ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]
    assert Scope.WORK_TICKET_CANCEL not in ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    assert Scope.WORK_TICKET_CANCEL not in ROLE_IMPLIED_SCOPES[SystemRole.USER]
    assert Scope.WORK_TICKET_CANCEL not in SERVICE_ACCOUNT_SCOPE_CEILING


@pytest.mark.parametrize("scope", [Scope.SEQUENCED_POOL_DELETE, Scope.STUDY_DELETE])
def test_destructive_delete_scope_is_system_admin_only(scope):
    """A destructive delete scope is on the system_admin ceiling only: never on
    wet_lab_admin's or USER's, nor on the service-account ceiling."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert scope in ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]
    assert scope not in ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    assert scope not in ROLE_IMPLIED_SCOPES[SystemRole.USER]
    assert scope not in SERVICE_ACCOUNT_SCOPE_CEILING


def test_alignment_definition_lifecycle_is_system_admin_only():
    """alignment_definition:lifecycle deprecates an alignment, withdraws its runs and
    abandons a failed plan — system_admin only, like its mask and processing twins.
    wet_lab_admin can submit align runs (via prep_sample:write) but not withdraw
    them, and service accounts never get it."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.ALIGNMENT_DEFINITION_LIFECYCLE in ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]
    assert Scope.ALIGNMENT_DEFINITION_LIFECYCLE not in ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    assert Scope.ALIGNMENT_DEFINITION_LIFECYCLE not in ROLE_IMPLIED_SCOPES[SystemRole.USER]
    assert Scope.ALIGNMENT_DEFINITION_LIFECYCLE not in SERVICE_ACCOUNT_SCOPE_CEILING


def test_admin_masked_read_export_is_not_a_scope():
    """`admin:masked_read_export` is not a `Scope` and no ceiling holds it, so a token
    that carries the string is granted nothing by it."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    removed = "admin:masked_read_export"
    assert removed not in {scope.value for scope in Scope}
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert removed not in ceiling, f"{role} still implies {removed}"
    assert removed not in SERVICE_ACCOUNT_SCOPE_CEILING


def test_read_masked_export_is_human_only_and_on_every_human_ceiling():
    """read_masked:export gates the human masked-read export ticket, on alignment:doget's
    ceilings (`Scope.READ_MASKED_EXPORT` says why): every human role ceiling, and no
    service ceiling."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.READ_MASKED_EXPORT in ceiling, f"{role} must imply read_masked:export"
    assert Scope.READ_MASKED_EXPORT not in SERVICE_ACCOUNT_SCOPE_CEILING
    assert Scope.READ_MASKED_DOGET in SERVICE_ACCOUNT_SCOPE_CEILING
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.READ_MASKED_DOGET not in ceiling, f"read_masked:doget must stay off {role}"


def test_reject_scopes_outside_ceiling():
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        reject_scopes_outside_ceiling,
    )

    user_ceiling = ROLE_IMPLIED_SCOPES[SystemRole.USER]
    # Subset → no rejections.
    assert reject_scopes_outside_ceiling([Scope.SELF_PROFILE], user_ceiling) == []
    # Superset → rejections include the over-scope.
    rejected = reject_scopes_outside_ceiling(
        [Scope.SELF_PROFILE, Scope.ADMIN_USER, Scope.REFERENCE_WRITE], user_ceiling
    )
    assert set(rejected) == {Scope.ADMIN_USER, Scope.REFERENCE_WRITE}
    # Sorted, so the API can echo them deterministically.
    assert rejected == sorted(rejected)


def test_alignment_doget_is_on_every_role_ceiling_and_not_the_worker_one():
    """alignment:doget is the HUMAN-callable alignment mint.

    The inverse of `test_sequence_range_mint_is_workers_only`. It exists as a
    separate scope precisely because `ticket:doget` is workers-only: that scope
    signs a cohort the control plane read out of a work ticket's action_context,
    which a worker's runner already validated. A human request has no work
    ticket, so the new route resolves and authorizes the cohort per-study at
    mint time instead — a different trust model, and reusing `ticket:doget`
    would have put a human PAT on the worker path.

    On every role ceiling because the per-study `Tier.VIEWER` check is the real
    boundary; a plain user with access to a study may pull its alignments.
    Absent from the service-account ceiling because workers keep using
    `ticket:doget` — a worker holding both would be two ways in with two
    different validation paths.
    """
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.ALIGNMENT_DOGET in ceiling, (
            f"alignment:doget must be on role {role!r}'s ceiling — the per-study "
            "tier check is the boundary, not the role"
        )
    assert Scope.ALIGNMENT_DOGET not in SERVICE_ACCOUNT_SCOPE_CEILING
    # And the worker scope stays workers-only, which is the whole reason the
    # new scope exists rather than widening this one.
    assert Scope.TICKET_DOGET in SERVICE_ACCOUNT_SCOPE_CEILING
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.TICKET_DOGET not in ceiling, (
            f"ticket:doget must stay off role {role!r}'s ceiling"
        )


def test_translation_read_is_on_the_wet_lab_admin_and_system_admin_ceilings_only():
    """wet_lab_admin+ read the missing-translations report; users and service
    accounts do not."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.ADMIN_TRANSLATION_READ in ROLE_IMPLIED_SCOPES[SystemRole.WET_LAB_ADMIN]
    assert Scope.ADMIN_TRANSLATION_READ in ROLE_IMPLIED_SCOPES[SystemRole.SYSTEM_ADMIN]
    assert Scope.ADMIN_TRANSLATION_READ not in ROLE_IMPLIED_SCOPES[SystemRole.USER]
    assert Scope.ADMIN_TRANSLATION_READ not in SERVICE_ACCOUNT_SCOPE_CEILING
