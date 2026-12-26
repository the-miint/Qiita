"""Scope catalog and role-implied ceilings.

`VALID_SCOPES` is the closed set of scope strings the mint path validates
against. `ROLE_IMPLIED_SCOPES` is the *hierarchical* per-role ceiling:
each entry is the **full** set, not the increment, with
system_admin ⊇ wet_lab_admin ⊇ user. Service accounts have a separate
non-inherited ceiling because workers don't fit the human hierarchy.
"""

from collections.abc import Mapping

from fastapi.responses import JSONResponse
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.models import DefinitionKind

VALID_SCOPES: frozenset[Scope] = frozenset(Scope)


# Hierarchical scope ceiling for the `qiita.system_role` enum on principal.
# Each entry is the full ceiling (not the increment) — explicit, no hidden
# unions: `grep WET_LAB_ADMIN` (or any role) returns the complete answer
# inline, so neither human readers nor AI tools have to chase inheritance
# to know what role X can do. `test_role_ceilings_are_hierarchical` locks
# in `USER ⊊ WET_LAB_ADMIN ⊊ SYSTEM_ADMIN` so any drift in either entry
# trips.
ROLE_IMPLIED_SCOPES: Mapping[SystemRole, frozenset[Scope]] = {
    SystemRole.USER: frozenset(
        {
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.BIOSAMPLE_READ,
            Scope.BIOSAMPLE_WRITE,
            Scope.PREP_SAMPLE_READ,
            Scope.PREP_SAMPLE_WRITE,
            Scope.STUDY_READ,
            Scope.STUDY_WRITE,
            # Mint an upload slot and stream into it. On the USER ceiling
            # because a user who may not name a host path in action_context
            # (wet_lab_admin+) has this as their only route for their own
            # reads. It confers no destination choice: the signed ticket
            # carries `{"action": "doput", "upload_idx": N}` and the data
            # plane derives the path. Reference-add still needs
            # `reference:write`, which stays admin-only.
            Scope.TICKET_DOPUT,
            # Human-callable alignment / assembly DoGet mints. On every ceiling,
            # and NOT on the service-account ceiling; Scope.ALIGNMENT_DOGET
            # carries why, and Scope.ASSEMBLY_DOGET rests on the same argument.
            Scope.ALIGNMENT_DOGET,
            Scope.ASSEMBLY_DOGET,
            # The human masked-read export; Scope.READ_MASKED_EXPORT carries why
            # it is on every ceiling and on no service ceiling.
            Scope.READ_MASKED_EXPORT,
        }
    ),
    SystemRole.WET_LAB_ADMIN: frozenset(
        {
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_WRITE,
            Scope.BIOSAMPLE_READ,
            Scope.BIOSAMPLE_WRITE,
            Scope.PREP_SAMPLE_READ,
            Scope.PREP_SAMPLE_WRITE,
            Scope.STUDY_READ,
            Scope.STUDY_WRITE,
            # Human-callable alignment / assembly DoGet mints. On every ceiling,
            # and NOT on the service-account ceiling; Scope.ALIGNMENT_DOGET
            # carries why, and Scope.ASSEMBLY_DOGET rests on the same argument.
            Scope.ALIGNMENT_DOGET,
            Scope.ASSEMBLY_DOGET,
            # The human masked-read export; Scope.READ_MASKED_EXPORT carries why
            # it is on every ceiling and on no service ceiling.
            Scope.READ_MASKED_EXPORT,
            # Upload slots — needed to drive reference data ingest via the
            # qiita-admin CLI, whose reference-add audience includes
            # wet_lab_admin.
            Scope.TICKET_DOPUT,
            # The missing-translations report; wet_lab_admin+ read it.
            Scope.ADMIN_TRANSLATION_READ,
        }
    ),
    SystemRole.SYSTEM_ADMIN: frozenset(
        {
            Scope.SELF_PROFILE,
            Scope.SELF_TOKEN,
            Scope.REFERENCE_READ,
            Scope.REFERENCE_WRITE,
            # Full reference purge is system_admin-only — deliberately above
            # wet_lab_admin (who can create/load references via REFERENCE_WRITE
            # but not destroy them). Service accounts never get it.
            Scope.REFERENCE_DELETE,
            # Curate the reference exclusion blocklist and the host contig flags —
            # system_admin-only, same rationale as REFERENCE_DELETE (masking a bad
            # genome/feature is a curatorial act above wet_lab_admin's create/load
            # capability).
            Scope.REFERENCE_EXCLUSION_WRITE,
            Scope.BIOSAMPLE_READ,
            Scope.BIOSAMPLE_WRITE,
            Scope.PREP_SAMPLE_READ,
            Scope.PREP_SAMPLE_WRITE,
            # Full sequenced_pool purge is system_admin-only, same as
            # REFERENCE_DELETE: wet_lab_admin can create pools/samples via
            # PREP_SAMPLE_WRITE but not destroy them. Service accounts never
            # get it.
            Scope.SEQUENCED_POOL_DELETE,
            # Whole-study purge, system_admin-only for the same reason: it runs the
            # pool purge over every pool of the study and deletes its biosamples.
            Scope.STUDY_DELETE,
            # Deprecating a mask / withdrawing its runs is system_admin-only: it
            # decides that published results were produced by a filter we no
            # longer stand behind. Repointing a host-filter profile rides the same
            # scope: it decides what later masks filter against; so does minting a
            # mask's successor on the repointed builds. Non-destructive,
            # but not a judgment a service account or wet_lab_admin makes.
            Scope.MASK_DEFINITION_LIFECYCLE,
            # Deprecating an assembly run / withdrawing its per-sample results is
            # system_admin-only for the same reason as the mask twin above: it
            # decides that published contigs were produced by a run we no longer
            # stand behind.
            Scope.PROCESSING_LIFECYCLE,
            # Deprecating an alignment / withdrawing its per-prep_sample runs /
            # abandoning a failed align plan is system_admin-only for the same
            # reason as the mask and processing twins above.
            Scope.ALIGNMENT_DEFINITION_LIFECYCLE,
            Scope.STUDY_READ,
            Scope.STUDY_WRITE,
            # Human-callable alignment / assembly DoGet mints. On every ceiling,
            # and NOT on the service-account ceiling; Scope.ALIGNMENT_DOGET
            # carries why, and Scope.ASSEMBLY_DOGET rests on the same argument.
            Scope.ALIGNMENT_DOGET,
            Scope.ASSEMBLY_DOGET,
            # The human masked-read export; Scope.READ_MASKED_EXPORT carries why
            # it is on every ceiling and on no service ceiling.
            Scope.READ_MASKED_EXPORT,
            Scope.ADMIN_USER,
            Scope.ADMIN_SERVICE_ACCOUNT,
            Scope.ADMIN_AUDIT_READ,
            # Owner-id re-identification export is system_admin-only —
            # owner-submitted names can carry incautiously-entered PII. The
            # study-scoped reads return them only to callers whose tier on the
            # study reaches repositories.biosample.OWNER_BIOSAMPLE_ID_TIER_OVERRIDE.
            Scope.ADMIN_BIOSAMPLE_OWNER_ID_READ,
            # Operator-cancel of in-flight compute (flip terminal + scancel) is
            # system_admin-only — it stops running work and reaps SLURM jobs on the
            # operator's behalf, same privilege tier as the destructive deletes.
            # It ALSO gates the fan-out throttle surface (read cohorts, retune a
            # cohort's in-flight cap, pump one) and the dispatch cap (read it, set or
            # clear its runtime override) rather than those getting a scope of their
            # own: all are incident-time operator control over in-flight compute at
            # the same privilege tier. The cost of the reuse is that it cannot be
            # split later — granting "cancel a stuck ticket" necessarily grants
            # "retune the dispatch cap and the fan-out throttle, and pump any cohort".
            Scope.WORK_TICKET_CANCEL,
            Scope.TICKET_DOPUT,
            Scope.ADMIN_TRANSLATION_READ,
        }
    ),
}


# Worker / cron scope ceiling. Non-inherited — workers don't fit the human
# hierarchy. Admin-mint of a service-account token must spell out the scopes
# explicitly; requested scopes must fall within this set.
SERVICE_ACCOUNT_SCOPE_CEILING: frozenset[Scope] = frozenset(
    {
        Scope.FEATURE_MINT,
        Scope.REFERENCE_REGISTER_FILES,
        Scope.REFERENCE_READ,
        Scope.TICKET_DOGET,
        Scope.TICKET_DOPUT,
        Scope.SEQUENCE_RANGE_MINT,
        Scope.SEQUENCED_POOL_PREFLIGHT_READ,
        # Mint mask_definition rows + sign masked-read DoGet tickets. Workers
        # only — the masked-read consumer path is service-driven; no human role
        # carries it (privacy-sensitive read surface, see Scope.READ_MASKED_DOGET).
        Scope.READ_MASKED_DOGET,
        # Sign block-read DoGet tickets so a block-scoped compute job can stream
        # its reads. Workers only, and the most privacy-sensitive of the three
        # doget scopes — `read_block` streams RAW reads (see Scope.READ_DOGET).
        Scope.READ_DOGET,
    }
)


def role_ceiling(system_role: str) -> frozenset[Scope]:
    """Return the scope ceiling for a human's system_role.

    Raises ValueError on unknown role (via the SystemRole StrEnum constructor) —
    callers should already have validated the role string against the
    qiita.system_role enum.
    """
    return ROLE_IMPLIED_SCOPES[SystemRole(system_role)]


def reject_scopes_outside_ceiling(requested: list[str], ceiling: frozenset[Scope]) -> list[str]:
    """Return the subset of requested scopes that fall outside the ceiling.
    Empty list means the request is fully within the ceiling."""
    return sorted(set(requested) - ceiling)


def validate_scopes_against_ceiling(
    requested: list[str],
    ceiling: frozenset[Scope],
    *,
    ceiling_violation_detail: str,
) -> JSONResponse | None:
    """Validate `requested` against `VALID_SCOPES` and the supplied ceiling.

    Returns `None` when the request passes both checks. Otherwise returns the
    422 JSONResponse the route should hand back — body shape is the same on
    both rejection paths (`{"detail": ..., "rejected_scopes": [...]}`); only
    the ceiling-violation detail varies between callers (PAT mint vs.
    service-account create), which is why it's a required keyword argument.
    """
    unknown = [s for s in requested if s not in VALID_SCOPES]
    if unknown:
        return JSONResponse(
            status_code=422,
            content={"detail": "unknown scopes", "rejected_scopes": sorted(unknown)},
        )
    rejected = reject_scopes_outside_ceiling(requested, ceiling)
    if rejected:
        return JSONResponse(
            status_code=422,
            content={"detail": ceiling_violation_detail, "rejected_scopes": rejected},
        )
    return None


# The lifecycle scope that governs each definition kind's output equivalences and settings
# edits.
KIND_LIFECYCLE_SCOPE: Mapping[DefinitionKind, Scope] = {
    DefinitionKind.MASK: Scope.MASK_DEFINITION_LIFECYCLE,
    DefinitionKind.ALIGNMENT: Scope.ALIGNMENT_DEFINITION_LIFECYCLE,
    DefinitionKind.PROCESSING: Scope.PROCESSING_LIFECYCLE,
}
