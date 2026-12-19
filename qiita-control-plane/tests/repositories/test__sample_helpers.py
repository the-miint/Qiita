"""Tests for the cross-entity helpers in repositories._sample_helpers.

Covers parse_text_for_data_type (pure-unit), write_global_metadata_or_diagnose
and write_local_metadata_or_diagnose (DB-bound): happy paths for each
supported data_type, every collision sub-case from the global write
function (six SlotOccupiedError leaves) and the same-study + cross-
kind subset reachable from the local write function (four leaves; the
*DifferentStudy variants are unreachable on a single-study local row),
the strict-mode LocalWriteOnGloballyLinkedFieldError guard,
StudyFieldConflictError and non-target UniqueViolation pass-through,
transaction rollback of a freshly-created study_field on collision,
and a prep_sample-spec sanity test that proves
PREP_SAMPLE_METADATA_SPEC's identifiers and callables are correctly
bound.

Known coverage gap: the collision sub-cases are driven from a single
thread against an already-committed occupant row; the savepoint /
concurrent-delete race (the slot occupant vanishing between the savepoint
rollback and the diagnostic SELECT, yielding TransientWriteRaceError)
is not exercised under genuinely concurrent writers.
"""

import secrets
from datetime import date
from decimal import Decimal

import asyncpg
import pytest
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX
from qiita_common.models import (
    MISSING_REASON_VALUE_COLUMN,
    FieldDataType,
    FieldNearMatch,
    FieldWriteOutcome,
    MissingReasonRef,
    TerminologyTermRef,
    Tier,
)
from qiita_common.models.biosample import (
    BIOSAMPLE_DISPLAY_GEOGRAPHIC_LOCATION_LATITUDE,
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE,
    BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LONGITUDE,
)

from qiita_control_plane.repositories._sample_helpers import (
    BIOSAMPLE_COORDINATE_DEGREE_BOUNDS,
    GLOBAL_METADATA_VALUE_COLUMN,
    MAX_PG_NUMERIC_INTEGER_DIGITS,
    MAX_PG_NUMERIC_SCALE_DIGITS,
    METADATA_VALUE_COLUMNS_SELECT,
    NEAR_MATCH_MAX_PER_NAME,
    ChecklistRequirementRow,
    ConflictingValueDifferentStudyError,
    ConflictingValueSameStudyError,
    DuplicateGlobalFieldTargetError,
    DuplicateValueDifferentStudyError,
    DuplicateValueSameStudyError,
    FieldRow,
    GlobalMetadataRow,
    LocalWriteOnGloballyLinkedFieldError,
    MetadataChecklistUnknownError,
    MetadataColumnClassification,
    MetadataFieldTierError,
    MetadataParseError,
    MetadataRow,
    MetadataUnknownFieldsError,
    OwnerSampleIdMetadataWriteError,
    ResolvedField,
    SampleEntityKind,
    SampleMetadataFieldResult,
    SampleMetadataWriteResult,
    SlotOccupiedByMissingReasonError,
    SlotOccupiedByTypedValueError,
    StudyFieldAlreadyExistsError,
    StudyFieldConflictError,
    TransientWriteRaceError,
    ValueRewriteOnUniqueFieldError,
    _fetch_slot_occupant,
    _get_or_create_globally_linked_study_field,
    _get_or_create_local_study_field,
    _insert_metadata,
    _near_match_key,
    _near_matches_by_column,
    _update_metadata,
    classify_metadata_columns,
    coordinate_degree_bound,
    create_study_field,
    create_study_field_and_read_back,
    fetch_biosample_checklist_requirements,
    fetch_entity_idxs_by_unique_field_values,
    fetch_entity_is_linked_to_study,
    fetch_entity_to_study_links_by_entity_idxs,
    fetch_global_fields,
    fetch_global_fields_by_keys,
    fetch_global_metadata,
    fetch_local_metadata,
    fetch_metadata_checklist_idx_by_name,
    fetch_missing_value_reason_idxs_by_names,
    fetch_study_field,
    fetch_study_fields_by_display_names,
    fetch_study_fields_for_study,
    fetch_terminology_term_idxs_by_term_ids,
    insert_entity_to_study,
    link_entity_to_studies,
    parse_text_for_data_type,
    preflight_sample_metadata,
    validate_primary_secondary_studies,
    write_global_metadata_or_diagnose,
    write_local_metadata_or_diagnose,
    write_resolved_metadata_entries,
    write_sample_metadata,
)
from qiita_control_plane.repositories.biosample_metadata import (
    BIOSAMPLE_METADATA_SPEC,
    insert_owner_biosample_id_metadata,
)
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.study_access import CallerMetadataTiers
from qiita_control_plane.testing.db_seeds import (
    NCBI_TAXONOMY_METAGENOME_TERM_ID,
    fetch_seeded_metagenome_term,
    retire_biosample_to_study_link,
    retire_prep_sample_to_study_link,
    seed_biosample_global_field,
    seed_global_field_for_spec,
    seed_globally_linked_study_field,
    seed_local_study_field,
    seed_prep_sample_global_field,
    seed_study,
)
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE
from qiita_control_plane.testing.unique_names import unique_field_name

from .conftest import (
    _create_biosample_with_link,
    _create_linked_entity_for_spec,
    _create_local_field,
    _create_plain_field,
    _create_prep_sample_with_link,
    _seed_global_field_for_spec,
    _seed_secondary_studies_for_entity,
    _seed_unlinked_entity_for_spec,
    _set_unique_in_study,
    _write_value,
)

pytestmark = pytest.mark.db


# ---------------------------------------------------------------------------
# Helpers used across multiple tests in this module
# ---------------------------------------------------------------------------


async def _seed_global(ctx, data_type: FieldDataType, label: str = "gf") -> int:
    """Create a biosample_global_field of the given data_type and track it
    for cleanup. Used by every test in this module that needs a global
    field to target.
    """
    # Token suffix defends against unique-name collisions across re-runs.
    suffix = secrets.token_hex(4)
    gf_idx = await seed_biosample_global_field(
        ctx["pool"],
        internal_name=f"{label}_{suffix}",
        display_name=f"{label} {suffix}",
        data_type=data_type,
        created_by_idx=ctx["principal_idx"],
    )
    ctx["created"]["biosample_global_field"].append(gf_idx)
    return gf_idx


async def _commit_write(
    ctx,
    *,
    bs_idx: int,
    study_idx: int,
    gf_idx: int,
    display_name: str,
    data_type: FieldDataType,
    value,
    caller_idx: int | None = None,
    on_conflict: str = "raise",
):
    """Run write_global_metadata_or_diagnose inside its own committed
    transaction, track the resulting rows for cleanup, and return the
    SampleMetadataWriteResult.
    """
    caller_idx = caller_idx if caller_idx is not None else ctx["principal_idx"]
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            result = await write_global_metadata_or_diagnose(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=bs_idx,
                study_idx=study_idx,
                global_field_idx=gf_idx,
                display_name=display_name,
                data_type=data_type,
                value=value,
                caller_idx=caller_idx,
                on_conflict=on_conflict,
            )
    return result


async def _create_second_study_and_link_biosample(ctx, bs_idx):
    """Seed a second study and link the biosample to it (active link).
    Used by the two different-study collision tests.
    """
    # Second study owned by the ctx principal so role-typed FK triggers pass.
    second_study_idx = await seed_study(
        ctx["pool"], owner_idx=ctx["principal_idx"], title=f"second-{secrets.token_hex(4)}"
    )
    ctx["created"]["studies"].append(second_study_idx)
    async with ctx["pool"].acquire() as conn:
        await conn.execute(
            "INSERT INTO qiita.biosample_to_study"
            " (biosample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
            bs_idx,
            second_study_idx,
            ctx["principal_idx"],
        )
    return second_study_idx


async def _fetch_metadata_row(pool, metadata_idx):
    """Return the full biosample_metadata row as a dict, for full-row asserts."""
    row = await pool.fetchrow(
        "SELECT biosample_idx, biosample_study_field_idx, global_field_idx,"
        " value_text, value_numeric, value_boolean, value_date,"
        " value_terminology_term_idx, value_missing_reason_idx,"
        " is_owner_biosample_id, created_by_idx"
        " FROM qiita.biosample_metadata WHERE idx = $1",
        metadata_idx,
    )
    return dict(row)


def _expected_metadata_row(
    *,
    bs_idx,
    study_field_idx,
    gf_idx,
    data_type: FieldDataType,
    value,
    caller_idx,
):
    """Build the expected biosample_metadata row dict for a value-bearing
    INSERT through the orchestrator. The value lands in the column named
    by GLOBAL_METADATA_VALUE_COLUMN[data_type]; the other typed columns
    are NULL, and missing-reason / terminology / is_owner_biosample_id
    are also NULL/false because the orchestrator does not set them.
    """
    # Start with everything cleared, then fill the one value column.
    row = {
        "biosample_idx": bs_idx,
        "biosample_study_field_idx": study_field_idx,
        "global_field_idx": gf_idx,
        "value_text": None,
        "value_numeric": None,
        "value_boolean": None,
        "value_date": None,
        "value_terminology_term_idx": None,
        "value_missing_reason_idx": None,
        "is_owner_biosample_id": False,
        "created_by_idx": caller_idx,
    }
    column_for_type = {
        FieldDataType.TEXT: "value_text",
        FieldDataType.NUMERIC: "value_numeric",
        FieldDataType.DATE: "value_date",
        FieldDataType.TERMINOLOGY: "value_terminology_term_idx",
    }
    row[column_for_type[data_type]] = value
    return row


async def _retire_entity_to_study_link(ctx, spec, entity_idx: int) -> None:
    """Retire the entity's link to ctx['study_idx'] with the seed helper
    matching spec.entity_kind, leaving the entity's own row active.
    """
    if spec.entity_kind is SampleEntityKind.BIOSAMPLE:
        await retire_biosample_to_study_link(
            ctx["pool"],
            biosample_idx=entity_idx,
            study_idx=ctx["study_idx"],
            retired_by_idx=ctx["principal_idx"],
        )
    else:
        await retire_prep_sample_to_study_link(
            ctx["pool"],
            prep_sample_idx=entity_idx,
            study_idx=ctx["study_idx"],
            retired_by_idx=ctx["principal_idx"],
        )


# ---------------------------------------------------------------------------
# Happy path: each supported data_type lands the row and returns the result
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_text_returns_result_and_persists(ctx):
    """First global-linked write of a text value: get-or-create makes the
    study field, the value lands in value_text, and the result flags the
    study field as newly created.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "text_happy")
    display_name = unique_field_name("happy_text")

    # Single call, fresh display_name -> get-or-create creates the study_field.
    result = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="hello",
    )

    # Result names the new study_field as created and the persisted row
    # carries the typed value plus the denormalized global_field_idx.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=gf_idx,
        data_type=FieldDataType.TEXT,
        value="hello",
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_global_metadata_or_diagnose_numeric_returns_result_and_persists(ctx):
    """Global-linked NUMERIC happy path: the Decimal lands in
    value_numeric and the sibling value_* columns stay NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.NUMERIC, "num_happy")
    display_name = unique_field_name("happy_num")

    # Single call, fresh display_name -> get-or-create creates the study_field.
    result = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
        value=Decimal("3.14"),
    )

    # Result names the new study_field as created and the persisted row
    # carries the typed Decimal value with siblings NULL.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=gf_idx,
        data_type=FieldDataType.NUMERIC,
        value=Decimal("3.14"),
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_global_metadata_or_diagnose_date_returns_result_and_persists(ctx):
    """Global-linked DATE happy path: the date lands in value_date and
    the sibling value_* columns stay NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.DATE, "date_happy")
    display_name = unique_field_name("happy_date")

    # Single call, fresh display_name -> get-or-create creates the study_field.
    result = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.DATE,
        value=date(2026, 5, 15),
    )

    # Result names the new study_field as created and the persisted row
    # carries the typed date with siblings NULL.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=gf_idx,
        data_type=FieldDataType.DATE,
        value=date(2026, 5, 15),
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_global_metadata_or_diagnose_missing_reason_persists(ctx):
    """Tests the case where the caller writes a MissingReasonRef against a
    typed global field: the row carries value_missing_reason_idx populated
    and every value_* typed column NULL, regardless of the field's
    data_type.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    # Use a NUMERIC field so any "leak" into a typed column would violate
    # the data-type contract; the missing-reason exemption is what allows
    # this row to land.
    gf_idx = await _seed_global(ctx, FieldDataType.NUMERIC, "missing_happy")
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name = unique_field_name("missing_global")

    result = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
        value=MissingReasonRef(idx=reason_idx, name="any_name"),
    )

    # value_missing_reason_idx populated; every typed value column NULL.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = {
        "biosample_idx": bs_idx,
        "biosample_study_field_idx": result.study_field_idx,
        "global_field_idx": gf_idx,
        "value_text": None,
        "value_numeric": None,
        "value_boolean": None,
        "value_date": None,
        "value_terminology_term_idx": None,
        "value_missing_reason_idx": reason_idx,
        "is_owner_biosample_id": False,
        "created_by_idx": ctx["principal_idx"],
    }
    assert actual == expected


# ---------------------------------------------------------------------------
# Collision: same-study sub-cases (caller is the contributing study)
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_raises_duplicate_value_same_study(ctx):
    """One biosample + global field holds only one value across all
    studies. The same study re-writing that field with the same value through
    a second field name is rejected by the cross-study unique index and
    classified as a same-study duplicate (idempotent re-confirm; nothing
    written).
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "dup_same_study")

    # Two display_names in the SAME study, both bound to the same global
    # field. The second write goes through a different study_field
    # (different display_name) so unique_per_field does not fire first;
    # only the cross-study partial unique index can reject the second
    # INSERT.
    display_name_first = unique_field_name("dup_same_study_a")
    display_name_second = unique_field_name("dup_same_study_b")

    # First write commits the (biosample, global field) slot under ctx's study.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Second write under the SAME study and SAME global field, but via
    # a DIFFERENT display_name (different study_field). Same study + same
    # value -> DuplicateValueSameStudyError.
    with pytest.raises(DuplicateValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TEXT,
                    value="v1",
                    caller_idx=ctx["principal_idx"],
                )

    # Payload names the existing slot occupant and the contributing study.
    exc = excinfo.value
    assert exc.entity_kind == SampleEntityKind.BIOSAMPLE
    assert exc.entity_idx == bs_idx
    assert exc.global_field_idx == gf_idx
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value == "v1"
    assert exc.attempted_value == "v1"
    assert exc.contributing_study_idx == ctx["study_idx"]
    assert exc.attempted_study_idx == ctx["study_idx"]


async def test_write_global_metadata_or_diagnose_raises_conflicting_value_same_study(ctx):
    """As the same-study duplicate case, but the same study writes a
    different value through a second field name: classified as a
    same-study conflict (an INSERT was asked for where a row exists;
    correction needs PATCH or DELETE+INSERT).
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "conf_same_study")

    # Two display_names in the SAME study, both bound to the same global
    # field. Different display_name on the second write means a
    # different study_field, so unique_per_field does not fire first;
    # the cross-study partial unique index rejects the second INSERT.
    display_name_first = unique_field_name("conf_same_study_a")
    display_name_second = unique_field_name("conf_same_study_b")

    # First write commits the slot with value "v1".
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Second write under the SAME study and SAME global field with a
    # DIFFERENT value -> ConflictingValueSameStudyError.
    with pytest.raises(ConflictingValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TEXT,
                    value="v2",
                    caller_idx=ctx["principal_idx"],
                )

    # Payload names existing v1 and the attempted v2.
    exc = excinfo.value
    assert exc.existing_value == "v1"
    assert exc.attempted_value == "v2"
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.contributing_study_idx == ctx["study_idx"]


# ---------------------------------------------------------------------------
# Collision: different-study sub-cases (caller's study != contributing study)
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_raises_duplicate_value_cross_study(ctx):
    """A second study writes the same value for the same biosample +
    global field; classified as a duplicate contributed by another
    study — the desired state exists but this study does not own the row.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "dup_diff_study")
    display_name_a = unique_field_name("dup_diff_study_a")
    display_name_b = unique_field_name("dup_diff_study_b")

    # First study writes the slot; ctx["study_idx"] is the contributing study.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_a,
        data_type=FieldDataType.TEXT,
        value="vX",
    )

    # Second study attempts to write the SAME value through ITS OWN field;
    # collides on the partial unique index -> DuplicateValueDifferentStudyError.
    with pytest.raises(DuplicateValueDifferentStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=second_study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_b,
                    data_type=FieldDataType.TEXT,
                    value="vX",
                    caller_idx=ctx["principal_idx"],
                )

    # Payload distinguishes the contributing study from the caller's study.
    exc = excinfo.value
    assert exc.existing_value == "vX"
    assert exc.attempted_value == "vX"
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.contributing_study_idx == ctx["study_idx"]
    assert exc.attempted_study_idx == second_study_idx


async def test_write_global_metadata_or_diagnose_raises_conflicting_value_cross_study(ctx):
    """A second study writes a different value for the same biosample +
    global field; the genuine cross-study conflict — the field's
    canonical value is in dispute.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "conf_diff_study")
    display_name_a = unique_field_name("conf_diff_study_a")
    display_name_b = unique_field_name("conf_diff_study_b")

    # First study writes the slot with vX.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_a,
        data_type=FieldDataType.TEXT,
        value="vX",
    )

    # Second study attempts to write a DIFFERENT value -> the real cross-
    # study conflict.
    with pytest.raises(ConflictingValueDifferentStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=second_study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_b,
                    data_type=FieldDataType.TEXT,
                    value="vY",
                    caller_idx=ctx["principal_idx"],
                )

    # Payload names the existing vX, the attempted vY, and both studies.
    exc = excinfo.value
    assert exc.existing_value == "vX"
    assert exc.attempted_value == "vY"
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.contributing_study_idx == ctx["study_idx"]
    assert exc.attempted_study_idx == second_study_idx


# ---------------------------------------------------------------------------
# Collision: slot held by missing-reason row
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_slot_held_by_missing_reason_raises(ctx):
    """The slot is already held by a row that records the value as
    intentionally missing (value_missing_reason_idx set); a later write
    is rejected with no typed value to compare against.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "missing_reason")

    # Two display_names in the same study, both bound to the same global
    # field. The pre-seeded missing-reason row goes through the first
    # study_field; the write_global_metadata_or_diagnose call goes through
    # the second so unique_per_field does not fire first.
    display_name_first = unique_field_name("missing_reason_a")
    display_name_second = unique_field_name("missing_reason_b")

    # Pre-seed a globally-linked study_field so the missing-reason metadata
    # row has a study_field to attach to.
    study_field_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample_study_field"
        "  (study_idx, biosample_global_field_idx, display_name, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        ctx["study_idx"],
        gf_idx,
        display_name_first,
        ctx["principal_idx"],
    )

    # Seed a missing-value reason so the metadata row has something to
    # reference.
    reason_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        f"reason_{secrets.token_hex(4)}",
    )
    ctx["created"]["missing_value_reason"].append(reason_idx)

    # Seed the missing-reason metadata row directly. The trigger denormalizes
    # global_field_idx onto the row from the study_field; this occupies the
    # partial unique slot.
    seeded_meta_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample_metadata"
        "  (biosample_idx, biosample_study_field_idx,"
        "   value_missing_reason_idx, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        bs_idx,
        study_field_idx,
        reason_idx,
        ctx["principal_idx"],
    )

    # write_global_metadata_or_diagnose now sees the slot occupied via the
    # second display_name's path; the diagnostic SELECT sees
    # value_missing_reason_idx populated and raises
    # SlotOccupiedByMissingReasonError.
    with pytest.raises(SlotOccupiedByMissingReasonError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TEXT,
                    value="anything",
                    caller_idx=ctx["principal_idx"],
                )

    # Payload carries the missing-reason idx and no typed existing_value.
    exc = excinfo.value
    assert exc.existing_metadata_idx == seeded_meta_idx
    assert exc.existing_value is None
    assert exc.existing_missing_reason_idx == reason_idx


async def test_write_global_metadata_or_diagnose_missing_reason_dup_same_study(ctx):
    """Tests the case where the slot already holds a missing-reason row
    and the caller re-attempts the same missing-reason from the same
    study: the write raises DuplicateValueSameStudyError with the existing
    missing-reason idx reported as the existing value.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.NUMERIC, "miss_dup_same")
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name_first = unique_field_name("miss_dup_same_a")
    display_name_second = unique_field_name("miss_dup_same_b")

    # First write seeds the missing-reason row through the first display_name.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.NUMERIC,
        value=MissingReasonRef(idx=reason_idx, name="ignored"),
    )

    # Second write under the same study via a different display_name with
    # the same missing-reason -> DuplicateValueSameStudyError.
    with pytest.raises(DuplicateValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.NUMERIC,
                    value=MissingReasonRef(idx=reason_idx, name="ignored"),
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value is None
    assert exc.existing_missing_reason_idx == reason_idx
    assert exc.contributing_study_idx == ctx["study_idx"]


async def test_write_global_metadata_or_diagnose_missing_reason_conflict_diff_study(ctx):
    """Tests the case where the slot holds a missing-reason from one study
    and a different study attempts a different missing-reason: the write
    raises ConflictingValueDifferentStudyError with the original study
    reported as the contributing study.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.NUMERIC, "miss_conf_x")
    reason_a_idx = await _seed_missing_value_reason(ctx, f"reason_a_{secrets.token_hex(4)}")
    reason_b_idx = await _seed_missing_value_reason(ctx, f"reason_b_{secrets.token_hex(4)}")
    display_name_first = unique_field_name("miss_conf_a")
    display_name_second = unique_field_name("miss_conf_b")

    # First write through the original study seeds missing-reason A.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.NUMERIC,
        value=MissingReasonRef(idx=reason_a_idx, name="ignored_a"),
    )

    # Link biosample to a second study so the cross-study path is reachable.
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)

    # Second write from the second study attempts a different
    # missing-reason -> ConflictingValueDifferentStudyError.
    with pytest.raises(ConflictingValueDifferentStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=second_study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.NUMERIC,
                    value=MissingReasonRef(idx=reason_b_idx, name="ignored_b"),
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value is None
    assert exc.existing_missing_reason_idx == reason_a_idx
    assert exc.contributing_study_idx == ctx["study_idx"]


async def test_write_global_metadata_or_diagnose_raises_slot_occupied_by_typed_value(ctx):
    """Tests the case where the slot holds a typed value and the caller
    attempts to record a missing-reason marker: the write raises
    SlotOccupiedByTypedValueError carrying the typed existing value.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "typed_then_missing")
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name_first = unique_field_name("typed_first")
    display_name_second = unique_field_name("missing_second")

    # First write seeds a typed value through the first display_name.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.TEXT,
        value="typed_value",
    )

    # Second write through a different display_name attempts a
    # missing-reason against the typed-occupant slot ->
    # SlotOccupiedByTypedValueError.
    with pytest.raises(SlotOccupiedByTypedValueError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TEXT,
                    value=MissingReasonRef(idx=reason_idx, name="ignored"),
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value == "typed_value"
    assert exc.existing_missing_reason_idx is None


async def test_write_global_metadata_or_diagnose_reports_a_boolean_occupant(ctx):
    """Tests the case where the occupied slot holds a boolean value: the raised
    error carries the stored bool itself, so a false value is distinguishable
    from an absent one on every typed column the diagnosis can read.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.BOOLEAN, "bool_then_missing")
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name_first = unique_field_name("bool_first")
    display_name_second = unique_field_name("missing_second")

    # First write seeds a false boolean through the first display_name.
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_first,
        data_type=FieldDataType.BOOLEAN,
        value=False,
    )

    # Second write through a different display_name attempts a missing-reason
    # against the boolean-occupant slot.
    with pytest.raises(SlotOccupiedByTypedValueError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.BOOLEAN,
                    value=MissingReasonRef(idx=reason_idx, name="ignored"),
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value is False
    assert exc.existing_missing_reason_idx is None


# ---------------------------------------------------------------------------
# Pass-through: StudyFieldConflictError and non-target UniqueViolationError
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_propagates_study_field_conflict_error(ctx):
    """When the field name already exists in the study but is bound to a
    different global field, get-or-create raises StudyFieldConflictError
    and the write passes it through unclassified.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_a = await _seed_global(ctx, FieldDataType.TEXT, "sfconf_a")
    gf_b = await _seed_global(ctx, FieldDataType.TEXT, "sfconf_b")
    display_name = unique_field_name("sfconf")

    # Pre-create a study_field at this (study, display_name) bound to gf_a.
    await ctx["pool"].execute(
        "INSERT INTO qiita.biosample_study_field"
        "  (study_idx, biosample_global_field_idx, display_name, created_by_idx)"
        " VALUES ($1, $2, $3, $4)",
        ctx["study_idx"],
        gf_a,
        display_name,
        ctx["principal_idx"],
    )

    # write_global_metadata_or_diagnose for gf_b at the same display_name
    # surfaces StudyFieldConflictError from get_or_create unchanged.
    with pytest.raises(StudyFieldConflictError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_b,
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="anything",
                    caller_idx=ctx["principal_idx"],
                )
    assert excinfo.value.expected_global_field_idx == gf_b
    assert excinfo.value.found_global_field_idx == gf_a


async def test_write_global_metadata_or_diagnose_propagates_non_target_unique_violation(ctx):
    """The "non-target" case: a UniqueViolation on a constraint other
    than the cross-study global-field slot index this function diagnoses
    (here the per-field uniqueness constraint, hit by re-writing through
    the same field name). It is re-raised verbatim, not classified into a
    typed subclass.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "non_target")
    display_name = unique_field_name("non_target")

    # First write commits a (biosample, study_field) row.
    await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Second write via the same study_field collides on
    # biosample_metadata_unique_per_field. That constraint is NOT the spec's
    # global_field_unique_index_name, so the orchestrator re-raises the
    # original UniqueViolationError without classifying.
    with pytest.raises(asyncpg.UniqueViolationError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="v2",
                    caller_idx=ctx["principal_idx"],
                )

    # The constraint name is NOT the global-field partial index, and the
    # exception is NOT one of our typed subclasses.
    assert excinfo.value.constraint_name != (BIOSAMPLE_METADATA_SPEC.global_field_unique_index_name)
    assert not isinstance(excinfo.value, DuplicateValueSameStudyError)
    assert not isinstance(excinfo.value, ConflictingValueSameStudyError)


# ---------------------------------------------------------------------------
# Rollback: a freshly-created study_field rolls back with the failed write
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_rolls_back_new_study_field_on_collision(ctx):
    """When the colliding write goes through a brand-new field that
    get-or-create just created, the savepoint wrapping the mint and the
    INSERT rolls that new study_field row back — it must not survive.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "rollback")

    # Seed: first study writes the slot. ctx["study_idx"] is contributing.
    display_name_a = unique_field_name("rollback_a")
    await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name_a,
        data_type=FieldDataType.TEXT,
        value="vX",
    )

    # Second study attempts to write with a NEW display_name. The get-or-create
    # would create a new study_field in the second study; the INSERT then
    # collides; the typed exception propagates; the transaction rolls back;
    # the freshly-created study_field must NOT survive.
    display_name_b = unique_field_name("rollback_b")
    with pytest.raises(ConflictingValueDifferentStudyError):
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=second_study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_b,
                    data_type=FieldDataType.TEXT,
                    value="vY",
                    caller_idx=ctx["principal_idx"],
                )

    # No study_field exists at (second_study_idx, display_name_b) — the
    # outer transaction rolled the get-or-create's INSERT back.
    row = await ctx["pool"].fetchrow(
        "SELECT idx FROM qiita.biosample_study_field WHERE study_idx = $1 AND display_name = $2",
        second_study_idx,
        display_name_b,
    )
    assert row is None


# ---------------------------------------------------------------------------
# prep_sample spec sanity (Pattern 1: transaction-rollback)
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_prep_sample_spec(postgres_pool):
    """Drive write_global_metadata_or_diagnose against PREP_SAMPLE_METADATA_SPEC
    to confirm its identifiers and callables are correctly bound: one
    happy-path write, then one same-study collision diagnoses against the
    prep_sample tables (proving the diagnostic SELECT's interpolated
    spec.metadata_table / study_field_table / study_field_idx_column /
    entity_key_column resolve to the prep_sample side).
    """
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            # Minimal user-kind principal + study + biosample + biosample_to_study
            # link, all inline. Pattern 1: nothing commits.
            token = secrets.token_hex(4)
            principal_idx = await conn.fetchval(
                "INSERT INTO qiita.principal (display_name, created_by_idx)"
                " VALUES ($1, $2) RETURNING idx",
                f"ps-{token}",
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                principal_idx,
                f"ps-{token}@test.local",
            )
            study_idx = await conn.fetchval(
                "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
                " VALUES ($1, $2, $1) RETURNING idx",
                principal_idx,
                f"ps-{token}",
            )
            biosample_idx = await conn.fetchval(
                "INSERT INTO qiita.biosample (owner_idx, created_by_idx)"
                " VALUES ($1, $1) RETURNING idx",
                principal_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.biosample_to_study"
                " (biosample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                biosample_idx,
                study_idx,
                principal_idx,
            )

            # Resolve the seeded prep_protocol and create a sequenced prep_sample
            # + its per-study link. The biosample_to_study link above satisfies
            # the prep_sample_to_study_reject_without_biosample_link trigger.
            protocol_idx = await conn.fetchval(
                "SELECT idx FROM qiita.prep_protocol WHERE name = 'short_read_metagenomics'",
            )
            prep_sample_idx = await conn.fetchval(
                "INSERT INTO qiita.prep_sample"
                "  (biosample_idx, owner_idx, prep_protocol_idx,"
                "   processing_kind, created_by_idx)"
                " VALUES ($1, $2, $3, 'sequenced'::qiita.processing_kind, $2)"
                " RETURNING idx",
                biosample_idx,
                principal_idx,
                protocol_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.prep_sample_to_study"
                " (prep_sample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                prep_sample_idx,
                study_idx,
                principal_idx,
            )

            # Seed a TEXT-typed prep_sample_global_field for the write to target.
            gf_idx = await conn.fetchval(
                "INSERT INTO qiita.prep_sample_global_field"
                "  (internal_name, display_name, data_type, created_by_idx)"
                " VALUES ($1, $2, 'text', $3) RETURNING idx",
                f"gf_{token}",
                f"GF {token}",
                principal_idx,
            )

            # Happy path: PREP_SAMPLE_METADATA_SPEC drives the write via the
            # first display_name.
            display_name_first = f"PS Field A {token}"
            display_name_second = f"PS Field B {token}"
            result = await write_global_metadata_or_diagnose(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=prep_sample_idx,
                study_idx=study_idx,
                global_field_idx=gf_idx,
                display_name=display_name_first,
                data_type=FieldDataType.TEXT,
                value="prep_v1",
                caller_idx=principal_idx,
            )
            assert result.study_field_created is True

            # Second write under the SAME study and SAME global field via
            # a DIFFERENT display_name (different study_field) so the
            # cross-study partial unique index fires instead of
            # unique_per_field. Same value -> DuplicateValueSameStudyError.
            # Proves the diagnostic SELECT's interpolated identifiers
            # (prep_sample_metadata table, prep_sample_idx key column,
            # prep_sample_study_field table, prep_sample_study_field_idx
            # column) resolve to the prep_sample side.
            with pytest.raises(DuplicateValueSameStudyError) as excinfo:
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=PREP_SAMPLE_METADATA_SPEC,
                    entity_idx=prep_sample_idx,
                    study_idx=study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TEXT,
                    value="prep_v1",
                    caller_idx=principal_idx,
                )
            assert excinfo.value.entity_kind == SampleEntityKind.PREP_SAMPLE
            assert excinfo.value.entity_idx == prep_sample_idx
            assert excinfo.value.existing_value == "prep_v1"
            assert excinfo.value.contributing_study_idx == study_idx
        finally:
            # Pattern 1: never commit; transaction rolls back at finally.
            await tr.rollback()


# ---------------------------------------------------------------------------
# write_local_metadata_or_diagnose: helper + happy path
# ---------------------------------------------------------------------------


async def _commit_local_write(
    ctx,
    *,
    bs_idx: int,
    study_idx: int,
    display_name: str,
    data_type: FieldDataType,
    value,
    caller_idx: int | None = None,
    required: bool = False,
    on_conflict: str = "raise",
):
    """Run write_local_metadata_or_diagnose inside its own committed
    transaction, track the resulting rows for cleanup, and return the
    SampleMetadataWriteResult.
    """
    caller_idx = caller_idx if caller_idx is not None else ctx["principal_idx"]
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            result = await write_local_metadata_or_diagnose(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=bs_idx,
                study_idx=study_idx,
                display_name=display_name,
                data_type=data_type,
                value=value,
                caller_idx=caller_idx,
                required=required,
                on_conflict=on_conflict,
            )
    return result


async def test_write_local_metadata_or_diagnose_text_returns_result_and_persists(ctx):
    """First local (study-private) text write: get-or-create makes a
    local study field, the value lands in value_text, and
    global_field_idx stays NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_text_happy")

    # Single call, fresh display_name -> get-or-create creates a purely-
    # local study_field; INSERT writes value_text and leaves
    # global_field_idx NULL.
    result = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="hello",
    )

    # Result names the new study_field as created and the persisted row
    # carries the typed value with global_field_idx NULL.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=None,
        data_type=FieldDataType.TEXT,
        value="hello",
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_local_metadata_or_diagnose_numeric_returns_result_and_persists(ctx):
    """Local NUMERIC happy path: the Decimal lands in value_numeric and
    global_field_idx stays NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_num_happy")

    # Single call writes a Decimal value into the value_numeric column.
    result = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
        value=Decimal("3.14"),
    )

    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=None,
        data_type=FieldDataType.NUMERIC,
        value=Decimal("3.14"),
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_local_metadata_or_diagnose_date_returns_result_and_persists(ctx):
    """Local DATE happy path: the date lands in value_date and
    global_field_idx stays NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_date_happy")

    # Single call writes a date value into the value_date column.
    result = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.DATE,
        value=date(2026, 5, 15),
    )

    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=result.study_field_idx,
        gf_idx=None,
        data_type=FieldDataType.DATE,
        value=date(2026, 5, 15),
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


async def test_write_local_metadata_or_diagnose_missing_reason_persists(ctx):
    """Tests the case where the caller writes a MissingReasonRef through a
    purely-local study field: value_missing_reason_idx is populated and
    every value_* typed column stays NULL.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name = unique_field_name("local_missing")

    result = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value=MissingReasonRef(idx=reason_idx, name="any_name"),
    )

    # Full-row assert: missing-reason column populated; global_field_idx
    # and every typed value column NULL.
    assert result.study_field_created is True
    actual = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    expected = {
        "biosample_idx": bs_idx,
        "biosample_study_field_idx": result.study_field_idx,
        "global_field_idx": None,
        "value_text": None,
        "value_numeric": None,
        "value_boolean": None,
        "value_date": None,
        "value_terminology_term_idx": None,
        "value_missing_reason_idx": reason_idx,
        "is_owner_biosample_id": False,
        "created_by_idx": ctx["principal_idx"],
    }
    assert actual == expected


# ---------------------------------------------------------------------------
# write_local_metadata_or_diagnose: collision sub-cases
# ---------------------------------------------------------------------------


async def test_write_local_metadata_or_diagnose_raises_duplicate_value(ctx):
    """Re-writing the same value through the same local field hits the
    per-field uniqueness constraint; classified as a local duplicate.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_dup")

    # First write commits a value through the new local study_field.
    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Second write via the same display_name -> get-or-create returns the
    # same study_field; INSERT collides on unique_per_field; same value
    # -> DuplicateValueSameStudyError (single-study local row -> the
    # contributing study is trivially the caller's).
    with pytest.raises(DuplicateValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="v1",
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.entity_kind == SampleEntityKind.BIOSAMPLE
    assert exc.entity_idx == bs_idx
    assert exc.attempted_study_idx == ctx["study_idx"]
    assert exc.contributing_study_idx == ctx["study_idx"]
    assert exc.study_field_idx == first.study_field_idx
    assert exc.display_name == display_name
    assert exc.global_field_idx is None
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value == "v1"
    assert exc.attempted_value == "v1"


async def test_write_local_metadata_or_diagnose_upsert_outcomes_on_unique_field(ctx):
    """Tests the case where upserts run through a unique_in_study field: the
    value is minted once, a write offering a different one is refused rather
    than overwriting it, and a re-send of what is already stored is reported
    untouched.

    The re-send is the case one INSERT breaks the slot index and the
    study-local uniqueness index together, and the outcome follows what
    occupies the caller's own slot, never whichever of the two indexes
    PostgreSQL happened to name.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("unique_upsert")

    # Minted flagged up front; the writes below resolve this same row by name.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
            required=False,
            unique_in_study=True,
        )

    async def _upsert(value):
        return await _commit_local_write(
            ctx,
            bs_idx=bs_idx,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            data_type=FieldDataType.TEXT,
            value=value,
            on_conflict="upsert",
        )

    inserted = await _upsert("A")
    with pytest.raises(ValueRewriteOnUniqueFieldError):
        await _upsert("B")
    # The re-send breaks both indexes at once: the slot holds the caller's own
    # row, and that row holds the very value being written.
    unchanged = await _upsert("A")

    assert inserted == SampleMetadataWriteResult(
        metadata_idx=inserted.metadata_idx,
        study_field_idx=field_idx,
        study_field_created=False,
        outcome=FieldWriteOutcome.INSERTED,
    )
    assert unchanged == SampleMetadataWriteResult(
        metadata_idx=inserted.metadata_idx,
        study_field_idx=field_idx,
        study_field_created=False,
        outcome=FieldWriteOutcome.UNCHANGED,
    )
    row = await _fetch_metadata_row(ctx["pool"], inserted.metadata_idx)
    assert row["value_text"] == "A"


async def test_write_local_metadata_or_diagnose_non_unique_value_rewrite_still_upserts(ctx):
    """Tests the case where an upsert changes a stored value through a field
    that declares no uniqueness policy: the refusal is keyed on the policy, so
    without it the overwrite proceeds and reports UPDATED.

    Control for the refusal above; without it that test could pass because
    upsert stopped overwriting anything at all.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("plain_upsert")

    async def _upsert(value):
        return await _commit_local_write(
            ctx,
            bs_idx=bs_idx,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            data_type=FieldDataType.TEXT,
            value=value,
            on_conflict="upsert",
        )

    inserted = await _upsert("A")
    updated = await _upsert("B")

    assert updated == SampleMetadataWriteResult(
        metadata_idx=inserted.metadata_idx,
        study_field_idx=inserted.study_field_idx,
        study_field_created=False,
        outcome=FieldWriteOutcome.UPDATED,
    )
    row = await _fetch_metadata_row(ctx["pool"], inserted.metadata_idx)
    assert row["value_text"] == "B"


async def test_write_local_metadata_or_diagnose_unique_value_rewrite_after_relax(ctx):
    """Tests the case where the field's uniqueness policy is cleared in SQL
    between the two writes: the refusal reads the policy as it stands, so the
    rewrite that was refused under the flag proceeds once it is gone.

    This is the route around the refusal, and it is deliberate — SQL is where
    such a correction belongs.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("uniq_relaxed")

    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
            required=False,
            unique_in_study=True,
        )

    async def _upsert(value):
        return await _commit_local_write(
            ctx,
            bs_idx=bs_idx,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            data_type=FieldDataType.TEXT,
            value=value,
            on_conflict="upsert",
        )

    inserted = await _upsert("A")
    with pytest.raises(ValueRewriteOnUniqueFieldError):
        await _upsert("B")

    await _set_unique_in_study(ctx, BIOSAMPLE_METADATA_SPEC, field_idx, False)
    relaxed = await _upsert("B")

    assert relaxed == SampleMetadataWriteResult(
        metadata_idx=inserted.metadata_idx,
        study_field_idx=field_idx,
        study_field_created=False,
        outcome=FieldWriteOutcome.UPDATED,
    )
    row = await _fetch_metadata_row(ctx["pool"], inserted.metadata_idx)
    assert row["value_text"] == "B"


async def test_write_local_metadata_or_diagnose_raises_conflicting_value(ctx):
    """Re-writing a different value through the same local field;
    classified as a local conflict.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_conf")

    # First write commits value "v1".
    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Second write with a different value -> ConflictingValueSameStudyError.
    with pytest.raises(ConflictingValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="v2",
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_value == "v1"
    assert exc.attempted_value == "v2"
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.study_field_idx == first.study_field_idx


async def test_write_local_metadata_or_diagnose_slot_held_by_missing_reason_raises(ctx):
    """The local slot is already held by a missing-reason row; a later
    write is rejected with no typed value to compare against.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_missing_reason")

    # Pre-seed a purely-local study_field directly (skipping the
    # orchestrator) and a missing-reason metadata row pointing at it.
    study_field_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample_study_field"
        "  (study_idx, display_name, data_type, required, created_by_idx)"
        " VALUES ($1, $2, 'text', false, $3) RETURNING idx",
        ctx["study_idx"],
        display_name,
        ctx["principal_idx"],
    )

    # Seed a missing-value reason so the metadata row has something to
    # reference.
    reason_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        f"reason_{secrets.token_hex(4)}",
    )
    ctx["created"]["missing_value_reason"].append(reason_idx)

    # Seed the missing-reason metadata row directly to occupy the slot.
    seeded_meta_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample_metadata"
        "  (biosample_idx, biosample_study_field_idx,"
        "   value_missing_reason_idx, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        bs_idx,
        study_field_idx,
        reason_idx,
        ctx["principal_idx"],
    )

    # write_local_metadata_or_diagnose collides on unique_per_field; the
    # diagnostic SELECT sees the missing-reason row -> raises
    # SlotOccupiedByMissingReasonError.
    with pytest.raises(SlotOccupiedByMissingReasonError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="anything",
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == seeded_meta_idx
    assert exc.existing_value is None
    assert exc.existing_missing_reason_idx == reason_idx


async def test_write_local_metadata_or_diagnose_raises_slot_occupied_by_typed_value(ctx):
    """Tests the case where the local slot holds a typed value and the
    caller attempts a missing-reason write: the write raises
    SlotOccupiedByTypedValueError carrying the typed existing value.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    display_name = unique_field_name("local_typed_first")

    # First write commits a typed value through the new local study_field.
    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="typed_value",
    )

    # Second write via the same display_name attempts a missing-reason
    # against the typed-occupant slot -> SlotOccupiedByTypedValueError.
    with pytest.raises(SlotOccupiedByTypedValueError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value=MissingReasonRef(idx=reason_idx, name="ignored"),
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.existing_metadata_idx == first.metadata_idx
    assert exc.existing_value == "typed_value"
    assert exc.existing_missing_reason_idx is None


# ---------------------------------------------------------------------------
# write_local_metadata_or_diagnose: strict-mode guard
# ---------------------------------------------------------------------------


async def test_write_local_metadata_or_diagnose_raises_on_globally_linked_field(ctx):
    """Strict-mode guard: a local-only write is refused before any
    INSERT when the resolved field turns out to be bound to a global
    field (writing through it would silently enter the cross-study slot).
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "strict_mode")
    display_name = unique_field_name("strict_mode")

    # Pre-seed a study_field at this (study, display_name) that is bound
    # to a global field. write_local then resolves this row in its
    # get-or-create lookup branch.
    study_field_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.biosample_study_field"
        "  (study_idx, biosample_global_field_idx, display_name, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        ctx["study_idx"],
        gf_idx,
        display_name,
        ctx["principal_idx"],
    )

    # write_local sees the resolved row's biosample_global_field_idx is
    # non-None and refuses the write before any INSERT runs.
    with pytest.raises(LocalWriteOnGloballyLinkedFieldError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="anything",
                    caller_idx=ctx["principal_idx"],
                )

    exc = excinfo.value
    assert exc.entity_kind == SampleEntityKind.BIOSAMPLE
    assert exc.study_idx == ctx["study_idx"]
    assert exc.display_name == display_name
    assert exc.study_field_idx == study_field_idx
    assert exc.found_global_field_idx == gf_idx

    # No metadata row landed: the strict-mode raise fires before any INSERT.
    count = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND biosample_study_field_idx = $2",
        bs_idx,
        study_field_idx,
    )
    assert count == 0


# ---------------------------------------------------------------------------
# write_local_metadata_or_diagnose: prep_sample spec sanity
# ---------------------------------------------------------------------------


async def test_write_local_metadata_or_diagnose_prep_sample_spec(postgres_pool):
    """Drive write_local_metadata_or_diagnose against PREP_SAMPLE_METADATA_SPEC
    to confirm the new spec fields and the prep_sample get-or-create-local
    are correctly bound: one happy-path write followed by one same-value
    collision diagnoses against the prep_sample tables.
    """
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            # Minimal user-kind principal + study + biosample + biosample_to_study
            # link, all inline. Pattern 1: nothing commits.
            token = secrets.token_hex(4)
            principal_idx = await conn.fetchval(
                "INSERT INTO qiita.principal (display_name, created_by_idx)"
                " VALUES ($1, $2) RETURNING idx",
                f"psl-{token}",
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                principal_idx,
                f"psl-{token}@test.local",
            )
            study_idx = await conn.fetchval(
                "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
                " VALUES ($1, $2, $1) RETURNING idx",
                principal_idx,
                f"psl-{token}",
            )
            biosample_idx = await conn.fetchval(
                "INSERT INTO qiita.biosample (owner_idx, created_by_idx)"
                " VALUES ($1, $1) RETURNING idx",
                principal_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.biosample_to_study"
                " (biosample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                biosample_idx,
                study_idx,
                principal_idx,
            )

            # Resolve the seeded prep_protocol and create a sequenced prep_sample
            # + its per-study link.
            protocol_idx = await conn.fetchval(
                "SELECT idx FROM qiita.prep_protocol WHERE name = 'short_read_metagenomics'",
            )
            prep_sample_idx = await conn.fetchval(
                "INSERT INTO qiita.prep_sample"
                "  (biosample_idx, owner_idx, prep_protocol_idx,"
                "   processing_kind, created_by_idx)"
                " VALUES ($1, $2, $3, 'sequenced'::qiita.processing_kind, $2)"
                " RETURNING idx",
                biosample_idx,
                principal_idx,
                protocol_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.prep_sample_to_study"
                " (prep_sample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                prep_sample_idx,
                study_idx,
                principal_idx,
            )

            # Happy path: PREP_SAMPLE_METADATA_SPEC drives the local write.
            display_name = f"PSL Field {token}"
            result = await write_local_metadata_or_diagnose(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=prep_sample_idx,
                study_idx=study_idx,
                display_name=display_name,
                data_type=FieldDataType.TEXT,
                value="local_v1",
                caller_idx=principal_idx,
            )
            assert result.study_field_created is True

            # Second write via the same display_name with the same value
            # -> DuplicateValueSameStudyError via the prep_sample-spec
            # diagnostic. Proves the SELECT's interpolated identifiers
            # resolve to the prep_sample side.
            with pytest.raises(DuplicateValueSameStudyError) as excinfo:
                await write_local_metadata_or_diagnose(
                    conn,
                    spec=PREP_SAMPLE_METADATA_SPEC,
                    entity_idx=prep_sample_idx,
                    study_idx=study_idx,
                    display_name=display_name,
                    data_type=FieldDataType.TEXT,
                    value="local_v1",
                    caller_idx=principal_idx,
                )
            assert excinfo.value.entity_kind == SampleEntityKind.PREP_SAMPLE
            assert excinfo.value.entity_idx == prep_sample_idx
            assert excinfo.value.existing_value == "local_v1"
            assert excinfo.value.attempted_study_idx == study_idx
            assert excinfo.value.contributing_study_idx == study_idx
            assert excinfo.value.global_field_idx is None
        finally:
            # Pattern 1: never commit; transaction rolls back at finally.
            await tr.rollback()


# ---------------------------------------------------------------------------
# parse_text_for_data_type (pure-unit; shared by biosample and prep_sample
# composer pre-flights)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "data_type, text_value, expected",
    [
        (FieldDataType.TEXT, "hello", "hello"),
        (FieldDataType.TEXT, "  spaced  ", "spaced"),
        (FieldDataType.NUMERIC, "3.14", Decimal("3.14")),
        (FieldDataType.NUMERIC, " 42 ", Decimal("42")),
        (FieldDataType.DATE, "2026-05-06", date(2026, 5, 6)),
        (FieldDataType.DATE, " 2026-01-01 ", date(2026, 1, 1)),
        (FieldDataType.BOOLEAN, "true", True),
        (FieldDataType.BOOLEAN, "false", False),
        (FieldDataType.BOOLEAN, "True", True),
        (FieldDataType.BOOLEAN, "FALSE", False),
        (FieldDataType.BOOLEAN, "  true  ", True),
    ],
)
def test_parse_text_for_data_type_returns_expected(data_type, text_value, expected):
    """Valid text coerces to the typed Python value (str / Decimal / date /
    bool) with surrounding whitespace stripped.
    """
    assert parse_text_for_data_type("field_x", data_type, text_value) == expected


@pytest.mark.parametrize(
    "text_value, expected_stored_text",
    [
        ("5", "5"),
        ("5.0", "5.0"),
        ("5.000", "5.000"),
        ("1e3", "1000"),
        ("1.5E+1", "15"),
        ("1.5E-1", "0.15"),
        ("-0", "0"),
        ("-0.00", "0.00"),
        ("NaN", "NaN"),
        ("-NaN", "NaN"),
        ("sNaN", "NaN"),
        ("Infinity", "Infinity"),
        ("-Infinity", "-Infinity"),
    ],
)
def test_parse_text_for_data_type_numeric_canonicalizes(text_value, expected_stored_text):
    """Tests the case where NUMERIC text arrives in a form the database
    normalizes on input: the parsed Decimal already carries the stored
    representation, so exponent notation resolves to plain digits, every NaN
    flavor collapses to one, and a negative zero drops its sign while keeping
    its scale. Asserted on the rendered text because Decimal equality ignores
    scale and reports two representations of one number as equal.
    """
    parsed = parse_text_for_data_type("field_x", FieldDataType.NUMERIC, text_value)
    assert format(parsed, "f") == expected_stored_text


@pytest.mark.parametrize(
    "text_value",
    [
        f"1e{MAX_PG_NUMERIC_INTEGER_DIGITS - 1}",
        f"1e-{MAX_PG_NUMERIC_SCALE_DIGITS}",
    ],
)
def test_parse_text_for_data_type_numeric_accepts_widest_storable(text_value):
    """Tests the case where NUMERIC text sits exactly at a digit bound the
    database can still store: it parses rather than being turned away with the
    values one digit wider. Asserted on numeric equality because the stored
    text runs to tens of thousands of digits.
    """
    parsed = parse_text_for_data_type("field_x", FieldDataType.NUMERIC, text_value)
    assert parsed == Decimal(text_value)


@pytest.mark.parametrize(
    "data_type, text_value",
    [
        (FieldDataType.NUMERIC, "abc"),
        (FieldDataType.NUMERIC, ""),
        # Past either digit bound the database cannot store the value, and
        # rendering it costs one character per digit of a caller-set exponent.
        (FieldDataType.NUMERIC, f"1e{MAX_PG_NUMERIC_INTEGER_DIGITS}"),
        (FieldDataType.NUMERIC, f"1e-{MAX_PG_NUMERIC_SCALE_DIGITS + 1}"),
        (FieldDataType.NUMERIC, "1e999999999"),
        (FieldDataType.NUMERIC, "1e-999999999"),
        (FieldDataType.DATE, "not-a-date"),
        (FieldDataType.DATE, "2026/05/06"),
        (FieldDataType.BOOLEAN, "yes"),
        (FieldDataType.BOOLEAN, "1"),
        (FieldDataType.BOOLEAN, "t"),
        (FieldDataType.BOOLEAN, ""),
        (FieldDataType.BOOLEAN, "true false"),
    ],
)
def test_parse_text_for_data_type_raises_parse_error(data_type, text_value):
    """Uncoercible text raises MetadataParseError carrying display_name,
    data_type, and the raw text for a field-scoped 422.
    """
    with pytest.raises(MetadataParseError) as excinfo:
        parse_text_for_data_type("field_x", data_type, text_value)
    assert excinfo.value.field_key == "field_x"
    assert excinfo.value.data_type == data_type
    assert excinfo.value.text_value == text_value


_LAT_BOUND = Decimal(90)
_LON_BOUND = Decimal(180)


@pytest.mark.parametrize(
    "bound, text_value, expected",
    [
        (_LAT_BOUND, "90", Decimal("90")),
        (_LAT_BOUND, "-90.000", Decimal("-90.000")),
        (_LON_BOUND, "180", Decimal("180")),
        (_LON_BOUND, "-180", Decimal("-180")),
        (_LON_BOUND, "1.2e2", Decimal("120")),
    ],
)
def test_parse_text_for_data_type_degree_bound_accepts_its_bounds(bound, text_value, expected):
    """Tests the case where a coordinate sits on or inside its degree bound: it
    parses like any other number.
    """
    parsed = parse_text_for_data_type(
        "field_x", FieldDataType.NUMERIC, text_value, degree_bound=bound
    )
    assert parsed == expected


@pytest.mark.parametrize(
    "bound, text_value",
    [
        (_LAT_BOUND, "90.0001"),
        (_LAT_BOUND, "-91"),
        (_LON_BOUND, "180.5"),
        (_LON_BOUND, "-1e3"),
        (_LAT_BOUND, "NaN"),
        (_LAT_BOUND, "sNaN"),
        (_LON_BOUND, "Infinity"),
        (_LON_BOUND, "-Infinity"),
    ],
)
def test_parse_text_for_data_type_degree_bound_rejects_out_of_range(bound, text_value):
    """Tests the case where a coordinate is past its degree bound or not finite:
    it names no place, so it is a parse error, not a stored number.
    """
    with pytest.raises(MetadataParseError) as excinfo:
        parse_text_for_data_type("field_x", FieldDataType.NUMERIC, text_value, degree_bound=bound)
    assert excinfo.value.field_key == "field_x"
    assert excinfo.value.reason == f"not a coordinate between -{bound} and {bound} degrees"


@pytest.mark.parametrize(
    "entity_kind, internal_name, expected",
    [
        (SampleEntityKind.BIOSAMPLE, BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE, _LAT_BOUND),
        (SampleEntityKind.BIOSAMPLE, BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LONGITUDE, _LON_BOUND),
        (SampleEntityKind.BIOSAMPLE, "depth", None),
        (SampleEntityKind.BIOSAMPLE, None, None),
        (SampleEntityKind.PREP_SAMPLE, BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE, None),
    ],
)
def test_coordinate_degree_bound_is_biosample_coordinate_only(entity_kind, internal_name, expected):
    """Tests the case where a field is not a biosample coordinate global: a
    non-coordinate global, a purely-local field, and a prep_sample field of the
    same internal_name carry no bound.
    """
    assert coordinate_degree_bound(entity_kind, internal_name) == expected


def test_parse_text_for_data_type_raises_not_implemented():
    """Tests the case where the data_type is TERMINOLOGY, which the caller
    resolves against its terminology before dispatching here — reaching the
    parser with it is a bug, so the closed-set guard raises rather than
    coercing the term id to text.
    """
    with pytest.raises(NotImplementedError):
        parse_text_for_data_type("field_x", FieldDataType.TERMINOLOGY, "x")


def test_global_metadata_value_column_covers_every_data_type():
    """Tests the case where a FieldDataType member has no value_* column
    mapped: every member must appear, since an unmapped one is mintable as a
    field but unwritable as a value.
    """
    assert set(GLOBAL_METADATA_VALUE_COLUMN) == set(FieldDataType)


def test_metadata_value_columns_select_names_every_mapped_column():
    """Tests the case where a mapped value column is missing from the shared
    SELECT fragment — the read would decode a row whose column was never
    fetched.
    """
    selected = {fragment.strip() for fragment in METADATA_VALUE_COLUMNS_SELECT.split(",")}
    expected = {
        f"m.{column}"
        for column in (*GLOBAL_METADATA_VALUE_COLUMN.values(), MISSING_REASON_VALUE_COLUMN)
    }
    assert selected == expected


# ---------------------------------------------------------------------------
# Diagnostic-fetch lost-race: occupant vanished before it could be inspected
# ---------------------------------------------------------------------------


async def test__fetch_slot_occupant_global_path_raises_transient_write_race(ctx):
    """A diagnostic SELECT that finds no occupant means the colliding row
    was concurrently deleted-and-committed between the savepoint rollback
    and this read; the helper raises TransientWriteRaceError (a benign
    retry signal), not RuntimeError (a schema-corruption claim). The
    global-path discriminator (global_field_idx kwarg) selects the
    global_field_idx WHERE filter and slot_summary label.
    """
    # Sentinel idxs with no metadata row model the occupant having been
    # deleted-and-committed in the race window; the SELECT returns nothing.
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(TransientWriteRaceError) as excinfo:
            await _fetch_slot_occupant(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=2_000_000_000,
                global_field_idx=2_000_000_000,
            )
    assert (excinfo.value.row_label, excinfo.value.slot_summary) == (
        "biosample_metadata",
        "biosample_idx=2000000000, global_field_idx=2000000000",
    )


async def test__fetch_slot_occupant_local_path_raises_transient_write_race(ctx):
    """Local-path twin: a no-occupant diagnostic SELECT on the
    unique-per-field constraint path raises TransientWriteRaceError
    rather than RuntimeError, for the same concurrent-delete reason.
    The local-path discriminator (study_field_idx kwarg) selects the
    spec.study_field_idx_column WHERE filter and slot_summary label.
    """
    # Sentinel idxs with no metadata row; same race model as the global twin.
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(TransientWriteRaceError) as excinfo:
            await _fetch_slot_occupant(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=2_000_000_000,
                study_field_idx=2_000_000_000,
            )
    assert (excinfo.value.row_label, excinfo.value.slot_summary) == (
        "prep_sample_metadata",
        "prep_sample_idx=2000000000, prep_sample_study_field_idx=2000000000",
    )


async def test__fetch_slot_occupant_rejects_both_or_neither_idx(ctx):
    """Tests the case where the caller passes both or neither of the
    two idx kwargs: the XOR guard rejects the call with ValueError
    before any DB roundtrip.
    """
    async with ctx["pool"].acquire() as conn:
        # Both kwargs passed -> caller bug, no DB roundtrip.
        with pytest.raises(ValueError, match="exactly one of"):
            await _fetch_slot_occupant(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=1,
                global_field_idx=1,
                study_field_idx=1,
            )
        # Neither kwarg passed -> caller bug, no DB roundtrip.
        with pytest.raises(ValueError, match="exactly one of"):
            await _fetch_slot_occupant(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=1,
            )


# ---------------------------------------------------------------------------
# fetch_global_fields_by_keys (spec-parameterized over both entities)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec, seed_global_field, created_key",
    [
        (BIOSAMPLE_METADATA_SPEC, seed_biosample_global_field, "biosample_global_field"),
        (PREP_SAMPLE_METADATA_SPEC, seed_prep_sample_global_field, "prep_sample_global_field"),
    ],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_fields_by_keys_returns_matching(
    ctx, spec, seed_global_field, created_key
):
    # Seed two global fields with collision-resistant names.
    suffix = secrets.token_hex(4)
    name_a = f"Test Field A {suffix}"
    name_b = f"Test Field B {suffix}"
    idx_a = await seed_global_field(
        ctx["pool"],
        internal_name=f"tfa_{suffix}",
        display_name=name_a,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    idx_b = await seed_global_field(
        ctx["pool"],
        internal_name=f"tfb_{suffix}",
        display_name=name_b,
        data_type=FieldDataType.NUMERIC,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"][created_key].extend([idx_a, idx_b])

    # Fetch both names; verify the dict carries both rows with correct fields.
    async with ctx["pool"].acquire() as conn:
        result = await fetch_global_fields_by_keys(conn, spec=spec, keys=[name_a, name_b])

    expected = {
        name_a: FieldRow(
            idx=idx_a,
            display_name=name_a,
            data_type=FieldDataType.TEXT,
            terminology_idx=None,
            global_field_idx=idx_a,
            internal_name=f"tfa_{suffix}",
        ),
        name_b: FieldRow(
            idx=idx_b,
            display_name=name_b,
            data_type=FieldDataType.NUMERIC,
            terminology_idx=None,
            global_field_idx=idx_b,
            internal_name=f"tfb_{suffix}",
        ),
    }
    assert result == expected


@pytest.mark.parametrize(
    "spec, seed_global_field, created_key",
    [
        (BIOSAMPLE_METADATA_SPEC, seed_biosample_global_field, "biosample_global_field"),
        (PREP_SAMPLE_METADATA_SPEC, seed_prep_sample_global_field, "prep_sample_global_field"),
    ],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_fields_by_keys_omits_unknown(ctx, spec, seed_global_field, created_key):
    # Seed one global field; ask for it plus a name that does not exist.
    suffix = secrets.token_hex(4)
    known_name = f"Known Field {suffix}"
    unknown_name = f"Unknown Field {suffix}"
    idx = await seed_global_field(
        ctx["pool"],
        internal_name=f"kf_{suffix}",
        display_name=known_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"][created_key].append(idx)

    async with ctx["pool"].acquire() as conn:
        result = await fetch_global_fields_by_keys(conn, spec=spec, keys=[known_name, unknown_name])

    # Only the known name appears; unknown is silently absent.
    expected = {
        known_name: FieldRow(
            idx=idx,
            display_name=known_name,
            data_type=FieldDataType.TEXT,
            terminology_idx=None,
            global_field_idx=idx,
            internal_name=f"kf_{suffix}",
        ),
    }
    assert result == expected


# ---------------------------------------------------------------------------
# global-field display_name uniqueness (schema constraint)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "seed_global_field, created_key",
    [
        (seed_biosample_global_field, "biosample_global_field"),
        (seed_prep_sample_global_field, "prep_sample_global_field"),
    ],
    ids=["biosample", "prep_sample"],
)
async def test_global_field_display_name_unique(ctx, seed_global_field, created_key):
    """Tests the case where two global fields in one table share a display_name:
    the UNIQUE(display_name) constraint rejects the second insert, so a
    display_name resolves to at most one global-field row.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Dup Field {suffix}"
    idx = await seed_global_field(
        ctx["pool"],
        internal_name=f"dup_a_{suffix}",
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"][created_key].append(idx)

    # A second row with a distinct internal_name but the same display_name is
    # rejected by the display_name uniqueness constraint.
    with pytest.raises(asyncpg.UniqueViolationError):
        await seed_global_field(
            ctx["pool"],
            internal_name=f"dup_b_{suffix}",
            display_name=display_name,
            data_type=FieldDataType.TEXT,
            created_by_idx=SYSTEM_PRINCIPAL_IDX,
        )


# ---------------------------------------------------------------------------
# fetch_study_fields_by_display_names (spec-parameterized over both entities)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_fields_by_display_names_returns_local_and_linked(ctx, spec):
    """Tests the case where a study carries both a purely-local study field
    and a globally-linked one: the fetch returns each as a FieldRow, with
    global_field_idx and internal_name None for the local field and the FK plus
    the linked global's internal_name for the linked one, the linked row's
    inherited data_type resolved via the global field, and unknown names
    omitted.
    """
    study_idx = ctx["study_idx"]
    created_by = ctx["principal_idx"]

    # Purely-local field owns its own NUMERIC data_type; the globally-linked
    # field is bound to a seeded DATE global field under a distinct label, so
    # its data_type must come back inherited through the COALESCE join.
    local_name = unique_field_name()
    linked_name = unique_field_name()
    global_field = await _seed_global_field_for_spec(ctx, spec, FieldDataType.DATE)

    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            local_idx, _, _ = await _get_or_create_local_study_field(
                conn,
                spec=spec,
                study_idx=study_idx,
                display_name=local_name,
                created_by_idx=created_by,
                data_type=FieldDataType.NUMERIC,
            )
            linked_idx, _ = await _get_or_create_globally_linked_study_field(
                conn,
                spec=spec,
                study_idx=study_idx,
                global_field_idx=global_field.idx,
                display_name=linked_name,
                created_by_idx=created_by,
            )

    async with ctx["pool"].acquire() as conn:
        result = await fetch_study_fields_by_display_names(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_names=[local_name, linked_name, unique_field_name()],
        )

    expected = {
        local_name: FieldRow(
            idx=local_idx,
            display_name=local_name,
            data_type=FieldDataType.NUMERIC,
            terminology_idx=None,
            global_field_idx=None,
            internal_name=None,
            unique_in_study=False,
        ),
        linked_name: FieldRow(
            idx=linked_idx,
            display_name=linked_name,
            data_type=FieldDataType.DATE,
            terminology_idx=None,
            global_field_idx=global_field.idx,
            internal_name=global_field.internal_name,
            unique_in_study=False,
        ),
    }
    assert result == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_fields_by_display_names_scoped_to_study(ctx, spec):
    """Tests the case where a matching display_name exists only in a different
    study: the fetch is scoped to study_idx, so the field is absent from the
    result. Empty input short-circuits to an empty dict.
    """
    # Seed a field in ctx's study, then query a freshly-seeded other study.
    field_name = unique_field_name()
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            field_idx, _, _ = await _get_or_create_local_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=field_name,
                created_by_idx=ctx["principal_idx"],
            )

    other_study_idx = await seed_study(
        ctx["pool"], owner_idx=ctx["principal_idx"], title=f"other-{secrets.token_hex(4)}"
    )
    ctx["created"]["studies"].append(other_study_idx)

    async with ctx["pool"].acquire() as conn:
        scoped = await fetch_study_fields_by_display_names(
            conn, spec=spec, study_idx=other_study_idx, display_names=[field_name]
        )
        empty = await fetch_study_fields_by_display_names(
            conn, spec=spec, study_idx=ctx["study_idx"], display_names=[]
        )

    assert scoped == {}
    assert empty == {}


# ---------------------------------------------------------------------------
# fetch_missing_value_reason_idxs_by_names
# ---------------------------------------------------------------------------


async def _seed_missing_value_reason(ctx, name: str) -> int:
    """Insert one qiita.missing_value_reason row, track for cleanup, return idx."""
    idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.missing_value_reason (name) VALUES ($1) RETURNING idx",
        name,
    )
    ctx["created"]["missing_value_reason"].append(idx)
    return idx


async def test_fetch_missing_value_reason_idxs_by_names_returns_idxs(ctx):
    """Tests the case where every requested name has a matching row: the
    returned dict carries name -> idx for each one.
    """
    suffix = secrets.token_hex(4)
    name_a = f"mv_a_{suffix}"
    name_b = f"mv_b_{suffix}"
    idx_a = await _seed_missing_value_reason(ctx, name_a)
    idx_b = await _seed_missing_value_reason(ctx, name_b)

    async with ctx["pool"].acquire() as conn:
        result = await fetch_missing_value_reason_idxs_by_names(conn, [name_a, name_b])

    assert result == {name_a: idx_a, name_b: idx_b}


async def test_fetch_missing_value_reason_idxs_by_names_empty_input(ctx):
    """Tests the case where the names iterable is empty: returns an empty
    dict.
    """
    async with ctx["pool"].acquire() as conn:
        result = await fetch_missing_value_reason_idxs_by_names(conn, [])

    assert result == {}


async def test_fetch_missing_value_reason_idxs_by_names_no_matches(ctx):
    """Tests the case where no requested name has a matching row: returns
    an empty dict.
    """
    suffix = secrets.token_hex(4)
    async with ctx["pool"].acquire() as conn:
        result = await fetch_missing_value_reason_idxs_by_names(
            conn, [f"no_such_reason_{suffix}_x", f"no_such_reason_{suffix}_y"]
        )

    assert result == {}


# ---------------------------------------------------------------------------
# _get_or_create_globally_linked_study_field (parametrized over both specs)
# ---------------------------------------------------------------------------


async def _seed_global_field(
    ctx,
    *,
    spec,
    internal_name: str,
    display_name: str,
    data_type: FieldDataType,
    terminology_idx: int | None = None,
) -> int:
    """Seed a *_global_field row for the entity named by spec, track for
    cleanup, return its idx. terminology_idx is forwarded; the *_global_field
    CHECK enforces the iff coupling with data_type=TERMINOLOGY.
    """
    idx = await seed_global_field_for_spec(
        ctx["pool"],
        spec=spec,
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        terminology_idx=terminology_idx,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"][f"{spec.entity_kind}_global_field"].append(idx)
    return idx


async def _seed_local_study_field(ctx, *, spec, display_name: str, required: bool = False) -> int:
    """Seed a purely-local *_study_field row via the shared seeder, return
    its idx.
    """
    idx = await seed_local_study_field(
        ctx["pool"],
        spec=spec,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        created_by_idx=ctx["principal_idx"],
        required=required,
    )
    return idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_globally_linked_study_field_creates_new_row(ctx, spec):
    # Seed a global field the new study_field will be linked to.
    suffix = secrets.token_hex(4)
    display_name = f"Linked Field {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"link_{suffix}",
        display_name=display_name,
        data_type=FieldDataType.NUMERIC,
    )

    # Upsert a globally-linked study field at the same display_name.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx, created = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_idx,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )

    # First call inserts the row; created flag must report True.
    assert created is True

    # Verify the inheritance-CHECK-compliant row shape: global link populated,
    # data_type / required / terminology_idx / tier_override all NULL.
    row = await ctx["pool"].fetchrow(
        f"SELECT study_idx, {spec.study_field_global_fk_column},"
        f" display_name, description, data_type, required,"
        f" terminology_idx, tier_override, created_by_idx"
        f" FROM {spec.study_field_table} WHERE idx = $1",
        idx,
    )
    expected = {
        "study_idx": ctx["study_idx"],
        spec.study_field_global_fk_column: global_idx,
        "display_name": display_name,
        "description": None,
        "data_type": None,
        "required": None,
        "terminology_idx": None,
        "tier_override": None,
        "created_by_idx": ctx["principal_idx"],
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_globally_linked_study_field_returns_existing(ctx, spec):
    # Seed a global field and call the upsert twice with the same args.
    suffix = secrets.token_hex(4)
    display_name = f"Linked Field {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"link_{suffix}",
        display_name=display_name,
        data_type=FieldDataType.TEXT,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        first_idx, first_created = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_idx,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )
        second_idx, second_created = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_idx,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )

    # First call inserts; second call resolves via the fallback SELECT branch.
    assert first_created is True
    assert second_created is False
    assert first_idx == second_idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_globally_linked_study_field_raises_on_local_collision(ctx, spec):
    # Pre-seed a purely-local row at (study_idx, display_name) via the
    # per-entity local helper. The upsert must detect the existing row is
    # purely-local (FK column IS NULL) and raise.
    suffix = secrets.token_hex(4)
    display_name = f"Collision Field {suffix}"
    await _seed_local_study_field(ctx, spec=spec, display_name=display_name, required=True)

    # Seed a global field the caller wants to link to.
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"col_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TEXT,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await _get_or_create_globally_linked_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                global_field_idx=global_idx,
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
            )
    assert excinfo.value.entity_kind == spec.entity_kind
    assert excinfo.value.found_global_field_idx is None
    assert excinfo.value.expected_global_field_idx == global_idx
    assert excinfo.value.display_name == display_name


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_globally_linked_study_field_raises_on_global_mismatch(ctx, spec):
    # Two distinct global fields; pre-seed a study field bound to the first.
    suffix = secrets.token_hex(4)
    global_a = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"ma_{suffix}",
        display_name=f"Global A {suffix}",
        data_type=FieldDataType.TEXT,
    )
    global_b = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"mb_{suffix}",
        display_name=f"Global B {suffix}",
        data_type=FieldDataType.TEXT,
    )

    # Shared study-local display_name pointing at global_a.
    display_name = f"Field {suffix}"
    async with ctx["pool"].acquire() as conn, conn.transaction():
        existing_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_a,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )

    # Asking for the same display_name with global_b must raise; the row
    # already binds to global_a.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await _get_or_create_globally_linked_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                global_field_idx=global_b,
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
            )
    assert excinfo.value.entity_kind == spec.entity_kind
    assert excinfo.value.found_global_field_idx == global_a
    assert excinfo.value.expected_global_field_idx == global_b


# ---------------------------------------------------------------------------
# _get_or_create_local_study_field (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_local_study_field_creates_purely_local(ctx, spec):
    field_name = unique_field_name()

    # Create a new local field with required=True (composer's intended use).
    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx, created, resolved_row = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=field_name,
            created_by_idx=ctx["principal_idx"],
            required=True,
        )

    # First call inserts the row; created flag reports True and the resolved
    # global_field_idx is None because the create branch always produces a
    # purely-local row.
    assert created is True
    assert resolved_row[spec.study_field_global_fk_column] is None

    # Verify the row reflects the local-field defaults plus the explicit required.
    row = await ctx["pool"].fetchrow(
        f"SELECT study_idx, {spec.study_field_global_fk_column},"
        f" display_name, description, data_type, required,"
        f" terminology_idx, tier_override, created_by_idx"
        f" FROM {spec.study_field_table} WHERE idx = $1",
        idx,
    )
    expected = {
        "study_idx": ctx["study_idx"],
        spec.study_field_global_fk_column: None,
        "display_name": field_name,
        "description": None,
        "data_type": "text",
        "required": True,
        "terminology_idx": None,
        "tier_override": None,
        "created_by_idx": ctx["principal_idx"],
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_local_study_field_stores_unique_in_study(ctx, spec):
    """Tests the case where the create branch is asked for a study-locally
    unique field: the flag reaches the stored row.
    """
    field_name = unique_field_name()

    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx, created, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=field_name,
            created_by_idx=ctx["principal_idx"],
            unique_in_study=True,
        )

    assert created is True
    stored = await ctx["pool"].fetchval(
        f"SELECT unique_in_study FROM {spec.study_field_table} WHERE idx = $1",
        idx,
    )
    assert stored is True


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_local_study_field_unique_in_study_defaults_false(ctx, spec):
    """Tests the case where the create branch is not asked for uniqueness:
    an implicitly-minted field carries no study-local uniqueness policy.
    """
    field_name = unique_field_name()

    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=field_name,
            created_by_idx=ctx["principal_idx"],
        )

    stored = await ctx["pool"].fetchval(
        f"SELECT unique_in_study FROM {spec.study_field_table} WHERE idx = $1",
        idx,
    )
    assert stored is False


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__get_or_create_local_study_field_returns_existing(ctx, spec):
    field_name = unique_field_name()

    # First call inserts; second call with the same (study_idx, display_name)
    # must return the same idx without inserting a new row.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        (
            first_idx,
            first_created,
            first_row,
        ) = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=field_name,
            created_by_idx=ctx["principal_idx"],
        )
        (
            second_idx,
            second_created,
            second_row,
        ) = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=field_name,
            created_by_idx=ctx["principal_idx"],
        )

    # First call inserts (created=True); second call resolves via the
    # fallback SELECT branch (created=False) and converges on the same idx.
    # Both calls resolve to a purely-local row, so the global FK is None on
    # both returned rows — and the create and lookup branches describe the
    # same row identically, which is what lets a caller judge either one.
    assert first_created is True
    assert second_created is False
    assert first_idx == second_idx
    assert first_row[spec.study_field_global_fk_column] is None
    assert second_row[spec.study_field_global_fk_column] is None
    assert dict(first_row) == dict(second_row)

    # Confirm the DB only has one row for this (study, display_name).
    count = await ctx["pool"].fetchval(
        f"SELECT count(*) FROM {spec.study_field_table} WHERE study_idx = $1 AND display_name = $2",
        ctx["study_idx"],
        field_name,
    )
    assert count == 1


# ---------------------------------------------------------------------------
# _insert_metadata (parametrized over both specs and all data_types)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
@pytest.mark.parametrize(
    "data_type, value, value_column",
    [
        (FieldDataType.TEXT, "TYPED-VAL", "value_text"),
        (FieldDataType.NUMERIC, Decimal("3.14"), "value_numeric"),
        (FieldDataType.DATE, date(2026, 5, 6), "value_date"),
    ],
    ids=["text", "numeric", "date"],
)
async def test__insert_metadata_writes_typed_value(ctx, spec, data_type, value, value_column):
    """Happy path: one insert per (spec, data_type); the row lands in
    exactly the matching value_* column and the others stay NULL.
    """
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )

    # Local field of the matching data_type so the field-contract trigger
    # accepts the value column choice.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=unique_field_name(value_column),
            created_by_idx=ctx["principal_idx"],
            data_type=data_type,
            required=True,
        )

    # Insert via the shared typed inserter.
    async with ctx["pool"].acquire() as conn:
        meta_idx = await _insert_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_field_idx=field_idx,
            data_type=data_type,
            value=value,
            created_by_idx=ctx["principal_idx"],
        )

    # Full-row assert: the matching value_* column carries the value, the
    # other two typed columns are NULL. The spec drives both table name
    # and entity key column so one assertion shape covers both arms.
    row = await ctx["pool"].fetchrow(
        f"SELECT {spec.entity_key_column}, {spec.study_field_idx_column},"
        f" value_text, value_numeric, value_date, created_by_idx"
        f" FROM {spec.metadata_table} WHERE idx = $1",
        meta_idx,
    )
    expected = {
        spec.entity_key_column: entity_idx,
        spec.study_field_idx_column: field_idx,
        "value_text": None,
        "value_numeric": None,
        "value_date": None,
        "created_by_idx": ctx["principal_idx"],
    }
    expected[value_column] = value
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__insert_metadata_writes_missing_reason_value(ctx, spec):
    """Tests the case where the value is a MissingReasonRef: the row lands
    with value_missing_reason_idx populated and every typed value column
    NULL, regardless of the field's data_type.
    """
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")

    # Local NUMERIC field so a typed-column write would violate the
    # data-type contract; the missing-reason exemption is what lets the
    # row land.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=unique_field_name("missing_insert"),
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
            required=True,
        )

    async with ctx["pool"].acquire() as conn:
        meta_idx = await _insert_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_field_idx=field_idx,
            data_type=FieldDataType.NUMERIC,
            value=MissingReasonRef(idx=reason_idx, name="ignored_in_insert"),
            created_by_idx=ctx["principal_idx"],
        )

    # Full-row assert: missing-reason column carries the FK; every typed
    # value column is NULL.
    row = await ctx["pool"].fetchrow(
        f"SELECT {spec.entity_key_column}, {spec.study_field_idx_column},"
        f" value_text, value_numeric, value_date, value_missing_reason_idx,"
        f" created_by_idx"
        f" FROM {spec.metadata_table} WHERE idx = $1",
        meta_idx,
    )
    expected = {
        spec.entity_key_column: entity_idx,
        spec.study_field_idx_column: field_idx,
        "value_text": None,
        "value_numeric": None,
        "value_date": None,
        "value_missing_reason_idx": reason_idx,
        "created_by_idx": ctx["principal_idx"],
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__insert_metadata_unsupported_data_type_raises(ctx, spec, monkeypatch):
    """Tests the case where a data_type has no value_* column mapped: the
    shared inserter raises NotImplementedError rather than silently writing
    NULL into every value column. Every real FieldDataType member is mapped,
    so the gap is staged by removing one. Exercised without touching the DB
    because the guard fires before any INSERT.
    """
    monkeypatch.delitem(GLOBAL_METADATA_VALUE_COLUMN, FieldDataType.TEXT)

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(NotImplementedError):
            await _insert_metadata(
                conn,
                spec=spec,
                entity_idx=1,
                study_field_idx=1,
                data_type=FieldDataType.TEXT,
                value="ignored",
                created_by_idx=ctx["principal_idx"],
            )


# ---------------------------------------------------------------------------
# fetch_global_metadata (parametrized over both specs)
# ---------------------------------------------------------------------------


async def _seed_globally_linked_metadata(
    ctx,
    *,
    spec,
    entity_idx: int,
    internal_name: str,
    display_name: str,
    description: str | None,
    data_type: FieldDataType,
    value,
    terminology_idx: int | None = None,
):
    """Test helper: seed a *_global_field for the entity named by spec,
    link a study field to it, and write one metadata row of the matching
    typed-column flavor via the shared inserter. Returns the global field
    idx for callers that want to inspect or extend the row.
    terminology_idx is required when data_type=TERMINOLOGY.
    """
    # Seed the global field; *_global_field rows persist beyond the test
    # so the helper tracks them on the cleanup dict.
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        terminology_idx=terminology_idx,
    )
    # The seed helper omits description; set it via UPDATE when needed so
    # the seed helper surface stays small. spec.global_field_table is a
    # frozen constant, never caller-reached, so identifier interpolation
    # is safe.
    if description is not None:
        await ctx["pool"].execute(
            f"UPDATE {spec.global_field_table} SET description = $2 WHERE idx = $1",
            global_idx,
            description,
        )

    # Link a per-study field to the global field via the shared upsert,
    # then write the typed value via the shared inserter; the field-
    # contract trigger rejects mismatches so the typed-column choice
    # must agree with data_type.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_idx,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )
        await _insert_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_field_idx=field_idx,
            data_type=data_type,
            value=value,
            created_by_idx=ctx["principal_idx"],
        )
    return global_idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_metadata_typed_values(ctx, spec):
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    suffix = secrets.token_hex(4)

    # One globally-linked row per typed data_type on the same entity, with
    # both boolean polarities so a false value cannot be mistaken for an
    # absent one. Names are tagged with a suffix to dodge UNIQUE collisions.
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"host_subject_id_{suffix}",
        display_name=f"Host Subject ID {suffix}",
        description="Host's stable identifier",
        data_type=FieldDataType.TEXT,
        value="HOST-7",
    )
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"latitude_{suffix}",
        display_name=f"Latitude {suffix}",
        description=None,
        data_type=FieldDataType.NUMERIC,
        value=Decimal("32.7"),
    )
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"collection_date_{suffix}",
        display_name=f"Collection Date {suffix}",
        description="Date the sample was collected",
        data_type=FieldDataType.DATE,
        value=date(2026, 5, 6),
    )
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"is_control_{suffix}",
        display_name=f"Is Control {suffix}",
        description="Whether the sample is a control",
        data_type=FieldDataType.BOOLEAN,
        value=True,
    )
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"is_pooled_{suffix}",
        display_name=f"Is Pooled {suffix}",
        description=None,
        data_type=FieldDataType.BOOLEAN,
        value=False,
    )

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=entity_idx, tiers=ADMIN_EVERYWHERE
    )

    expected = {
        f"host_subject_id_{suffix}": GlobalMetadataRow(
            internal_name=f"host_subject_id_{suffix}",
            display_name=f"Host Subject ID {suffix}",
            description="Host's stable identifier",
            data_type=FieldDataType.TEXT,
            value="HOST-7",
        ),
        f"latitude_{suffix}": GlobalMetadataRow(
            internal_name=f"latitude_{suffix}",
            display_name=f"Latitude {suffix}",
            description=None,
            data_type=FieldDataType.NUMERIC,
            value=Decimal("32.7"),
        ),
        f"collection_date_{suffix}": GlobalMetadataRow(
            internal_name=f"collection_date_{suffix}",
            display_name=f"Collection Date {suffix}",
            description="Date the sample was collected",
            data_type=FieldDataType.DATE,
            value=date(2026, 5, 6),
        ),
        f"is_control_{suffix}": GlobalMetadataRow(
            internal_name=f"is_control_{suffix}",
            display_name=f"Is Control {suffix}",
            description="Whether the sample is a control",
            data_type=FieldDataType.BOOLEAN,
            value=True,
        ),
        f"is_pooled_{suffix}": GlobalMetadataRow(
            internal_name=f"is_pooled_{suffix}",
            display_name=f"Is Pooled {suffix}",
            description=None,
            data_type=FieldDataType.BOOLEAN,
            value=False,
        ),
    }
    assert result == expected


@pytest.mark.parametrize("spec", [BIOSAMPLE_METADATA_SPEC], ids=["biosample"])
async def test_fetch_global_metadata_excludes_purely_local_rows(ctx, spec):
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)

    # One globally-linked row to confirm appears in the result.
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=bs_idx,
        internal_name=f"global_only_{suffix}",
        display_name=f"Global Only {suffix}",
        description=None,
        data_type=FieldDataType.TEXT,
        value="KEEP",
    )

    # One purely-local field plus a metadata row (not flagged as
    # owner-id) and one purely-local field flagged as owner-id. Both
    # are biosample_metadata rows with global_field_idx IS NULL via the
    # field-contract trigger; both must be filtered out by the read.
    local_field_idx = await _create_local_field(ctx, suffix=f"plain_{suffix}")
    owner_id_field_idx = await _create_local_field(ctx, suffix=f"owner_{suffix}")
    async with ctx["pool"].acquire() as conn:
        await _insert_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_field_idx=local_field_idx,
            data_type=FieldDataType.TEXT,
            value="LOCAL-VAL",
            created_by_idx=ctx["principal_idx"],
        )
        await insert_owner_biosample_id_metadata(
            conn,
            biosample_idx=bs_idx,
            biosample_study_field_idx=owner_id_field_idx,
            value_text="OWNER-ID-VAL",
            created_by_idx=ctx["principal_idx"],
        )

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=bs_idx, tiers=ADMIN_EVERYWHERE
    )

    # Only the globally-linked row appears; both purely-local rows are filtered.
    expected = {
        f"global_only_{suffix}": GlobalMetadataRow(
            internal_name=f"global_only_{suffix}",
            display_name=f"Global Only {suffix}",
            description=None,
            data_type=FieldDataType.TEXT,
            value="KEEP",
        ),
    }
    assert result == expected


# ---------------------------------------------------------------------------
# fetch_local_metadata
# ---------------------------------------------------------------------------


async def _seed_local_metadata(ctx, *, spec, entity_idx, display_name, value):
    """Seed a purely-local study_field plus one TEXT metadata row for
    entity_idx; returns the study_field idx."""
    field_idx = await _seed_local_study_field(ctx, spec=spec, display_name=display_name)
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _insert_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_field_idx=field_idx,
            data_type=FieldDataType.TEXT,
            value=value,
            created_by_idx=ctx["principal_idx"],
        )
    return field_idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_local_metadata_returns_local_excludes_global(ctx, spec):
    """Tests the case where an entity carries both a purely-local value and a
    globally-linked value on the study: fetch_local_metadata returns only the
    local one, keyed by display_name, and omits the globally-linked row.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    suffix = secrets.token_hex(4)
    local_name = f"Local Field {suffix}"

    await _seed_local_metadata(
        ctx, spec=spec, entity_idx=entity_idx, display_name=local_name, value="LOCAL-VAL"
    )
    # A globally-linked row on the same entity must NOT appear in the local read.
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"global_{suffix}",
        display_name=f"Global {suffix}",
        description=None,
        data_type=FieldDataType.TEXT,
        value="GLOBAL-VAL",
    )

    result = await fetch_local_metadata(
        ctx["pool"],
        spec=spec,
        entity_idx=entity_idx,
        study_idx=ctx["study_idx"],
        tiers=ADMIN_EVERYWHERE,
    )

    expected = {
        local_name: MetadataRow(
            display_name=local_name,
            description=None,
            data_type=FieldDataType.TEXT,
            value="LOCAL-VAL",
        )
    }
    assert result == expected


async def test_fetch_local_metadata_scopes_to_study(ctx):
    """Tests the case where a biosample linked to two studies carries a
    purely-local value in each: fetch_local_metadata returns only the value
    whose study_field belongs to the requested study.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    suffix = secrets.token_hex(4)
    first_name = f"First Study Field {suffix}"
    second_name = f"Second Study Field {suffix}"

    # One local value in the primary study (its study_field is on ctx study).
    await _seed_local_metadata(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        display_name=first_name,
        value="FIRST",
    )
    # One local value in the second study, seeded on that study's own field.
    second_field_idx = await seed_local_study_field(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        study_idx=second_study_idx,
        display_name=second_name,
        created_by_idx=ctx["principal_idx"],
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _insert_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_field_idx=second_field_idx,
            data_type=FieldDataType.TEXT,
            value="SECOND",
            created_by_idx=ctx["principal_idx"],
        )

    first_result = await fetch_local_metadata(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        study_idx=ctx["study_idx"],
        tiers=ADMIN_EVERYWHERE,
    )
    second_result = await fetch_local_metadata(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        study_idx=second_study_idx,
        tiers=ADMIN_EVERYWHERE,
    )

    assert first_result == {
        first_name: MetadataRow(
            display_name=first_name, description=None, data_type=FieldDataType.TEXT, value="FIRST"
        )
    }
    assert second_result == {
        second_name: MetadataRow(
            display_name=second_name, description=None, data_type=FieldDataType.TEXT, value="SECOND"
        )
    }


async def test_fetch_local_metadata_includes_owner_sample_id_row(ctx):
    """Tests the case where a biosample carries an owner-sample-id row: it is a
    study-local value and fetch_local_metadata returns it like any other (the
    caller, not this read, gates study-member access).
    """
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)
    owner_field_name = f"Owner Sample Name {suffix}"
    owner_field_idx = await _seed_local_study_field(
        ctx, spec=BIOSAMPLE_METADATA_SPEC, display_name=owner_field_name
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await insert_owner_biosample_id_metadata(
            conn,
            biosample_idx=bs_idx,
            biosample_study_field_idx=owner_field_idx,
            value_text="OWNER-123",
            created_by_idx=ctx["principal_idx"],
        )

    result = await fetch_local_metadata(
        ctx["pool"],
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        study_idx=ctx["study_idx"],
        tiers=ADMIN_EVERYWHERE,
    )
    assert result == {
        owner_field_name: MetadataRow(
            display_name=owner_field_name,
            description=None,
            data_type=FieldDataType.TEXT,
            value="OWNER-123",
        )
    }


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_metadata_preserves_link_retired_rows(ctx, spec):
    is_biosample = spec.entity_kind is SampleEntityKind.BIOSAMPLE
    entity_idx = await (
        _create_biosample_with_link(ctx) if is_biosample else _create_prep_sample_with_link(ctx)
    )
    suffix = secrets.token_hex(4)

    # Seed one globally-linked metadata row, then retire the underlying
    # entity-to-study link. The retirement does not touch global_field_idx
    # on the metadata row — the canonical global value is preserved so
    # studies other than the retiring one (and admins) continue to read it
    # through the global field. Per-study read access on the retired link
    # is governed by the study_access predicate at the route boundary, not
    # by schema mutation here.
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"preserved_{suffix}",
        display_name=f"Preserved {suffix}",
        description=None,
        data_type=FieldDataType.TEXT,
        value="PRESERVED",
    )
    await _retire_entity_to_study_link(ctx, spec, entity_idx)

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=entity_idx, tiers=ADMIN_EVERYWHERE
    )

    # The row still satisfies global_field_idx IS NOT NULL and surfaces
    # unchanged through the cross-study read.
    expected = {
        f"preserved_{suffix}": GlobalMetadataRow(
            internal_name=f"preserved_{suffix}",
            display_name=f"Preserved {suffix}",
            description=None,
            data_type=FieldDataType.TEXT,
            value="PRESERVED",
        ),
    }
    assert result == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_metadata_empty_when_none_exist(ctx, spec):
    # An entity with no metadata rows of any kind returns an empty dict.
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=entity_idx, tiers=ADMIN_EVERYWHERE
    )
    assert result == {}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_metadata_surfaces_missing_reason_rows(ctx, spec):
    """Tests the case where a globally-linked metadata row records an
    intentionally-missing entry (value_missing_reason_idx populated): the
    fetch returns a MissingReasonRef carrying the reason's idx and name.
    """
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    suffix = secrets.token_hex(4)
    reason_name = f"reason_{suffix}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    # Seed two globally-linked rows on the same entity: one typed value
    # and one intentionally-missing entry on a different field. Both are
    # written through _insert_metadata so the production dispatch handles
    # the value-column routing.
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"host_subject_id_{suffix}",
        display_name=f"Host Subject ID {suffix}",
        description=None,
        data_type=FieldDataType.TEXT,
        value="HOST-9",
    )
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=f"latitude_{suffix}",
        display_name=f"Latitude {suffix}",
        description=None,
        data_type=FieldDataType.NUMERIC,
        value=MissingReasonRef(idx=reason_idx, name=reason_name),
    )

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=entity_idx, tiers=ADMIN_EVERYWHERE
    )

    expected = {
        f"host_subject_id_{suffix}": GlobalMetadataRow(
            internal_name=f"host_subject_id_{suffix}",
            display_name=f"Host Subject ID {suffix}",
            description=None,
            data_type=FieldDataType.TEXT,
            value="HOST-9",
        ),
        f"latitude_{suffix}": GlobalMetadataRow(
            internal_name=f"latitude_{suffix}",
            display_name=f"Latitude {suffix}",
            description=None,
            data_type=FieldDataType.NUMERIC,
            value=MissingReasonRef(idx=reason_idx, name=reason_name),
        ),
    }
    assert result == expected


async def test_missing_value_reason_name_rejects_empty_string(postgres_pool):
    """Tests the case where a direct insert tries to seed an empty-string
    reason name: the layered CHECK rejects it with CheckViolationError,
    pairing the application-side MissingReasonRef.name min_length=1 guard.
    """
    with pytest.raises(asyncpg.CheckViolationError):
        await postgres_pool.execute("INSERT INTO qiita.missing_value_reason (name) VALUES ('')")


# ---------------------------------------------------------------------------
# validate_primary_secondary_studies (pure-unit)
# ---------------------------------------------------------------------------


def test_validate_primary_secondary_studies_accepts_disjoint():
    # Primary not in secondaries; the guard returns silently.
    validate_primary_secondary_studies(1, [2, 3])


def test_validate_primary_secondary_studies_accepts_empty_secondaries():
    # Empty list is the common single-study case; guard returns silently.
    validate_primary_secondary_studies(1, [])


def test_validate_primary_secondary_studies_rejects_primary_in_secondaries():
    # Primary present in the secondary list; the guard raises with the
    # canonical message format the composers share.
    with pytest.raises(ValueError, match="must not appear in secondary_study_idxs"):
        validate_primary_secondary_studies(1, [2, 1, 3])


# ---------------------------------------------------------------------------
# insert_entity_to_study (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_insert_entity_to_study_links_entity(ctx, spec):
    # Seed an entity not yet linked to ctx['study_idx'].
    entity_idx = await _seed_unlinked_entity_for_spec(ctx, spec)

    # Write the (entity, study) link via the parameterized helper.
    async with ctx["pool"].acquire() as conn:
        returned_created_at = await insert_entity_to_study(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            created_by_idx=ctx["principal_idx"],
        )

    # Verify the link row matches the expected non-retired shape and carries
    # the created_at the helper returned. The column list is built from the
    # spec so the assertion stays entity-agnostic.
    row = await ctx["pool"].fetchrow(
        f"SELECT {spec.link_entity_key_column}, study_idx, created_by_idx, created_at, retired"
        f" FROM {spec.link_table}"
        f" WHERE {spec.link_entity_key_column} = $1 AND study_idx = $2",
        entity_idx,
        ctx["study_idx"],
    )
    expected = {
        spec.link_entity_key_column: entity_idx,
        "study_idx": ctx["study_idx"],
        "created_by_idx": ctx["principal_idx"],
        "created_at": returned_created_at,
        "retired": False,
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_insert_entity_to_study_rejects_duplicate(ctx, spec):
    # First link succeeds via the parameterized helper.
    entity_idx = await _seed_unlinked_entity_for_spec(ctx, spec)
    async with ctx["pool"].acquire() as conn:
        await insert_entity_to_study(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            created_by_idx=ctx["principal_idx"],
        )

    # Second insert of the same (entity, study) pair must raise on the PK.
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(asyncpg.UniqueViolationError):
            await insert_entity_to_study(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                created_by_idx=ctx["principal_idx"],
            )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_insert_entity_to_study_on_conflict_ignore_is_idempotent(ctx, spec):
    """on_conflict="ignore" is the ENA-import registration path's building
    block: re-registering an already-linked (entity, study) pair on re-import
    is the expected case, not an error -- unlike the "raise" default pinned
    above. The insert returns the new row's created_at, and the skipped one None."""
    entity_idx = await _seed_unlinked_entity_for_spec(ctx, spec)

    returned_created_ats = []
    for _ in range(2):
        async with ctx["pool"].acquire() as conn:
            returned_created_at = await insert_entity_to_study(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                created_by_idx=ctx["principal_idx"],
                on_conflict="ignore",
            )
        returned_created_ats.append(returned_created_at)

    rows = await ctx["pool"].fetch(
        f"SELECT created_at FROM {spec.link_table}"
        f" WHERE {spec.link_entity_key_column} = $1 AND study_idx = $2",
        entity_idx,
        ctx["study_idx"],
    )
    # One stored row, whose created_at the first call returned; the second
    # call skipped it and returned None.
    stored_created_ats = [r["created_at"] for r in rows]
    assert returned_created_ats == [*stored_created_ats, None]


# ---------------------------------------------------------------------------
# fetch_entity_is_linked_to_study (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_is_linked_to_study_retired_link(ctx, spec):
    """Tests the case where the entity's only link to the study is retired: the
    read reports the entity as unlinked even though the link row still exists,
    so retirement withdraws study-scoped access rather than merely annotating
    it.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)

    # The freshly-written link is non-retired, so the read finds it.
    linked_while_active = await fetch_entity_is_linked_to_study(
        ctx["pool"], spec=spec, entity_idx=entity_idx, study_idx=ctx["study_idx"]
    )
    assert linked_while_active is True

    # Retiring that same link flips the answer; nothing else about the pair
    # changes, so the retirement predicate is the only thing under test.
    await _retire_entity_to_study_link(ctx, spec, entity_idx)
    linked_after_retire = await fetch_entity_is_linked_to_study(
        ctx["pool"], spec=spec, entity_idx=entity_idx, study_idx=ctx["study_idx"]
    )
    assert linked_after_retire is False


# ---------------------------------------------------------------------------
# fetch_entity_to_study_links_by_entity_idxs (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_to_study_links_by_entity_idxs(ctx, spec):
    """Tests the case where, of the entities asked for, one's link to the study is
    active, one's is retired, one has no link, and one is linked only to another
    study, while another entity linked to the study is not asked for: the first two
    come back keyed by entity idx, each with its own retirement, and the rest are
    absent.
    """
    active_idx = await _create_linked_entity_for_spec(ctx, spec)
    retired_idx = await _create_linked_entity_for_spec(ctx, spec)
    await _retire_entity_to_study_link(ctx, spec, retired_idx)
    unlinked_idx = await _seed_unlinked_entity_for_spec(ctx, spec)
    # An entity linked to the study that the read is not asked about
    await _create_linked_entity_for_spec(ctx, spec)

    # An entity whose only link is to another study
    elsewhere_idx = await _seed_unlinked_entity_for_spec(ctx, spec)
    (other_study_idx,) = await _seed_secondary_studies_for_entity(ctx, spec, elsewhere_idx, 1)
    async with ctx["pool"].acquire() as conn:
        await insert_entity_to_study(
            conn,
            spec=spec,
            entity_idx=elsewhere_idx,
            study_idx=other_study_idx,
            created_by_idx=ctx["principal_idx"],
        )

    links = await fetch_entity_to_study_links_by_entity_idxs(
        ctx["pool"],
        spec=spec,
        study_idx=ctx["study_idx"],
        entity_idxs=[active_idx, retired_idx, unlinked_idx, elsewhere_idx],
    )

    # created_at is table-defaulted, so the expected rows take it from the actual ones
    actual = {entity_idx: dict(row) for entity_idx, row in links.items()}
    expected = {
        entity_idx: {
            "entity_idx": entity_idx,
            "created_by_idx": ctx["principal_idx"],
            "created_at": actual.get(entity_idx, {}).get("created_at"),
            "retired": retired,
        }
        for entity_idx, retired in [(active_idx, False), (retired_idx, True)]
    }
    assert actual == expected


# ---------------------------------------------------------------------------
# link_entity_to_studies (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_link_entity_to_studies_links_primary_and_unique_secondaries(ctx, spec):
    """Helper links the entity to primary_study_idx plus every unique
    secondary. Passing a repeated secondary does not trip the link
    table's primary key — the helper dedups before iterating, which is
    the bug-prevention layer the composers share.
    """
    # Seed the entity and two additional studies it can be linked to.
    entity_idx = await _seed_unlinked_entity_for_spec(ctx, spec)
    sec_a, sec_b = await _seed_secondary_studies_for_entity(ctx, spec, entity_idx, count=2)

    # Pass sec_a twice; the helper must collapse the duplicate so the
    # second sec_a INSERT is never attempted.
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            await link_entity_to_studies(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                primary_study_idx=ctx["study_idx"],
                secondary_study_idxs=[sec_a, sec_b, sec_a],
                caller_idx=ctx["principal_idx"],
            )
    # The persisted link set is exactly {primary, sec_a, sec_b}.
    rows = await ctx["pool"].fetch(
        f"SELECT study_idx FROM {spec.link_table} WHERE {spec.link_entity_key_column} = $1",
        entity_idx,
    )
    assert {r["study_idx"] for r in rows} == {ctx["study_idx"], sec_a, sec_b}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_link_entity_to_studies_empty_secondaries_links_primary_only(ctx, spec):
    # Common single-study case; helper writes one link row.
    entity_idx = await _seed_unlinked_entity_for_spec(ctx, spec)

    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            await link_entity_to_studies(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                primary_study_idx=ctx["study_idx"],
                secondary_study_idxs=[],
                caller_idx=ctx["principal_idx"],
            )

    rows = await ctx["pool"].fetch(
        f"SELECT study_idx FROM {spec.link_table} WHERE {spec.link_entity_key_column} = $1",
        entity_idx,
    )
    assert [r["study_idx"] for r in rows] == [ctx["study_idx"]]


# ---------------------------------------------------------------------------
# preflight_sample_metadata (parametrized over both specs)
# ---------------------------------------------------------------------------


def _global_resolved(field_row, *, caller_key=None, study_field_idx=None):
    """The ResolvedField preflight_sample_metadata emits for a global-field
    match on field_row (a FieldRow from _seed_global_field_for_spec). caller_key
    defaults to the field's display_name (display-name resolution); pass it for
    internal-name resolution. study_field_idx is None on a direct global match
    and the alias row's idx when a study-local alias was resolved.
    """
    return ResolvedField(
        caller_key=caller_key if caller_key is not None else field_row.display_name,
        global_field_idx=field_row.global_field_idx,
        study_field_idx=study_field_idx,
        canonical_display=field_row.display_name,
        data_type=field_row.data_type,
        terminology_idx=field_row.terminology_idx,
        internal_name=field_row.internal_name,
    )


def _local_resolved(field_row, *, caller_key=None):
    """The ResolvedField preflight_sample_metadata emits for a purely-local
    study-field match on field_row (a FieldRow carrying the local row's idx and
    own data_type). caller_key defaults to the field's display_name.
    """
    return ResolvedField(
        caller_key=caller_key if caller_key is not None else field_row.display_name,
        global_field_idx=None,
        study_field_idx=field_row.idx,
        canonical_display=field_row.display_name,
        data_type=field_row.data_type,
        terminology_idx=field_row.terminology_idx,
        internal_name=None,
    )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_returns_parsed_pairs(ctx, spec):
    """Resolves each display_name to its global-field row and parses each
    text value into the typed Python form matching its data_type. The
    returned list mirrors input order."""
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)

    metadata = {gf_row.display_name: "  hello  "}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn, spec=spec, study_idx=ctx["study_idx"], metadata=metadata, tiers=ADMIN_EVERYWHERE
        )

    # parse_text_for_data_type strips outer whitespace for the TEXT arm.
    assert resolved == [(_global_resolved(gf_row), "hello")]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_raises_unknown_with_spec_entity_kind(ctx, spec):
    """Unknown display_names raise MetadataUnknownFieldsError carrying
    spec.entity_kind so the error message names the right domain."""
    metadata = {"definitely_not_a_field_xyz123": "value"}

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataUnknownFieldsError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata=metadata,
                tiers=ADMIN_EVERYWHERE,
            )

    # The unknown-name list is preserved verbatim, and the exception
    # message interpolates spec.entity_kind so it reads naturally for
    # whichever entity the call targeted.
    assert excinfo.value.field_keys == ["definitely_not_a_field_xyz123"]
    assert spec.entity_kind.value in str(excinfo.value)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_raises_parse_error(ctx, spec):
    """Bad text-for-data_type input raises MetadataParseError after the
    unknown-name check passes."""
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.NUMERIC)

    metadata = {gf_row.display_name: "not_a_number"}
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataParseError):
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata=metadata,
                tiers=ADMIN_EVERYWHERE,
            )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_routes_missing_marker(ctx, spec):
    """Tests the case where a metadata text value matches a known
    missing-reason name: the corresponding entry resolves to a
    MissingReasonRef carrying the reason's idx and name.
    """
    # Seed a NUMERIC field: missing-marker recognition is the only way
    # for a non-numeric text to resolve in this slot.
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.NUMERIC)
    suffix = secrets.token_hex(4)
    reason_name = f"mv_marker_{suffix}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    metadata = {gf_row.display_name: reason_name}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata=metadata,
            known_missing_reasons={reason_name: reason_idx},
            tiers=ADMIN_EVERYWHERE,
        )

    assert resolved == [
        (_global_resolved(gf_row), MissingReasonRef(idx=reason_idx, name=reason_name))
    ]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_unchanged_for_typed_values_with_empty_map(ctx, spec):
    """Tests the case where known_missing_reasons is empty: typed parsing
    runs and produces typed Python values.
    """
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)

    metadata = {gf_row.display_name: "  hello  "}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata=metadata,
            known_missing_reasons={},
            tiers=ADMIN_EVERYWHERE,
        )

    # Outer whitespace is stripped from the TEXT value.
    assert resolved == [(_global_resolved(gf_row), "hello")]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_recognizes_padded_marker(ctx, spec):
    """Tests the case where a TEXT-field metadata value is a missing-reason
    name with surrounding whitespace: the value resolves to a MissingReasonRef
    (carrying the stripped reason name), not a literal text value.
    """
    # TEXT field: without stripped marker recognition, a padded marker
    # would be silently stored as a literal text value via parse_text_for_data_type.
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    suffix = secrets.token_hex(4)
    reason_name = f"mv_marker_{suffix}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    metadata = {gf_row.display_name: f"  {reason_name}  "}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata=metadata,
            known_missing_reasons={reason_name: reason_idx},
            tiers=ADMIN_EVERYWHERE,
        )

    assert resolved == [
        (_global_resolved(gf_row), MissingReasonRef(idx=reason_idx, name=reason_name))
    ]


def test_parse_text_for_data_type_unchanged_for_missing_reason_name():
    """Tests the case where a text value matches a known missing-reason
    name: parse_text_for_data_type raises MetadataParseError when the
    field is NUMERIC. Marker recognition is not performed at this layer.
    """
    with pytest.raises(MetadataParseError):
        parse_text_for_data_type("temp_c", FieldDataType.NUMERIC, "not collected")


# ---------------------------------------------------------------------------
# write_resolved_metadata_entries (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_resolved_metadata_entries_writes_each_entry(ctx, spec):
    """Each resolved global entry produces one metadata row bound to the input
    study_idx; values land in the value_text column for TEXT entries."""
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    gf_first = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_second = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    resolved_metadata = [
        (_global_resolved(gf_first), "alpha"),
        (_global_resolved(gf_second), "beta"),
    ]

    # Write all entries inside one committed transaction so the rows
    # persist for the post-call SELECT below.
    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            results = await write_resolved_metadata_entries(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                caller_idx=ctx["principal_idx"],
                resolved_metadata=resolved_metadata,
                tiers=ADMIN_EVERYWHERE,
            )

    # One global-scope INSERTED result per entry, in input order.
    assert results == [
        SampleMetadataFieldResult(
            field_key=gf_first.display_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="alpha",
            internal_name=gf_first.internal_name,
        ),
        SampleMetadataFieldResult(
            field_key=gf_second.display_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="beta",
            internal_name=gf_second.internal_name,
        ),
    ]

    # Recover the persisted values, ordered so the comparison is deterministic.
    rows = await ctx["pool"].fetch(
        "SELECT m.value_text"
        f" FROM {spec.metadata_table} m"
        f" WHERE m.{spec.entity_key_column} = $1"
        f" ORDER BY m.value_text",
        entity_idx,
    )

    assert [r["value_text"] for r in rows] == ["alpha", "beta"]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_resolved_metadata_entries_empty_input_is_noop(ctx, spec):
    """Empty resolved_metadata writes nothing; the helper short-circuits
    without touching the DB."""
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )

    async with ctx["pool"].acquire() as conn:
        async with conn.transaction():
            results = await write_resolved_metadata_entries(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                caller_idx=ctx["principal_idx"],
                resolved_metadata=[],
                tiers=ADMIN_EVERYWHERE,
            )

    # Empty input yields no results and touches no rows.
    assert results == []
    count = await ctx["pool"].fetchval(
        f"SELECT COUNT(*) FROM {spec.metadata_table} WHERE {spec.entity_key_column} = $1",
        entity_idx,
    )
    assert count == 0


# ---------------------------------------------------------------------------
# fetch_terminology_term_idxs_by_term_ids
# ---------------------------------------------------------------------------


async def test_fetch_terminology_term_idxs_by_term_ids_returns_idx_and_labels(ctx):
    """Tests the case where every requested term_id has a matching row in
    the named terminology: the returned dict carries term_id -> (idx,
    label, alternate_label) for each one.
    """
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]

    async with ctx["pool"].acquire() as conn:
        result = await fetch_terminology_term_idxs_by_term_ids(
            conn, terminology_idx=terminology_idx, term_ids=["256318", "408170"]
        )

    # The seeded label pairing is fixed by the migration; assert the full
    # returned shape against the expected tuples by re-looking up the idxs
    # since they are GENERATED ALWAYS.
    rows = await ctx["pool"].fetch(
        "SELECT term_id, idx, label, alternate_label FROM qiita.terminology_term"
        " WHERE terminology_idx = $1 AND term_id = ANY($2::text[])",
        terminology_idx,
        ["256318", "408170"],
    )
    expected = {r["term_id"]: (r["idx"], r["label"], r["alternate_label"]) for r in rows}
    assert result == expected


async def test_fetch_terminology_term_idxs_by_term_ids_empty_input(ctx):
    """Tests the case where the term_ids iterable is empty: returns an
    empty dict and short-circuits without touching the DB.
    """
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]

    async with ctx["pool"].acquire() as conn:
        result = await fetch_terminology_term_idxs_by_term_ids(
            conn, terminology_idx=terminology_idx, term_ids=[]
        )

    assert result == {}


async def test_fetch_terminology_term_idxs_by_term_ids_no_matches(ctx):
    """Tests the case where no requested term_id has a matching row in
    the named terminology: returns an empty dict.
    """
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]
    suffix = secrets.token_hex(4)

    async with ctx["pool"].acquire() as conn:
        result = await fetch_terminology_term_idxs_by_term_ids(
            conn,
            terminology_idx=terminology_idx,
            term_ids=[f"no_such_term_{suffix}_a", f"no_such_term_{suffix}_b"],
        )

    assert result == {}


# ---------------------------------------------------------------------------
# preflight_sample_metadata terminology routing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_routes_terminology_term(ctx, spec):
    """Tests the case where a TERMINOLOGY-typed field's text value matches
    a qiita.terminology_term row in the field's terminology: preflight
    emits a TerminologyTermRef carrying the resolved term and the field's
    data_type is reflected on the ResolvedField.
    """
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]
    global_row = await _seed_global_field_for_spec(
        ctx, spec, data_type=FieldDataType.TERMINOLOGY, terminology_idx=terminology_idx
    )

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata={global_row.display_name: NCBI_TAXONOMY_METAGENOME_TERM_ID},
            tiers=ADMIN_EVERYWHERE,
        )

    expected_ref = TerminologyTermRef(
        idx=term_row["idx"], term_id=term_row["term_id"], label=term_row["label"]
    )
    assert resolved == [(_global_resolved(global_row), expected_ref)]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_unresolved_terminology_raises(ctx, spec):
    """Tests the case where a TERMINOLOGY-typed field's text value does
    not match any qiita.terminology_term row in the field's terminology:
    preflight raises MetadataParseError carrying the unresolved text and
    the field's display_name.
    """
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]
    global_row = await _seed_global_field_for_spec(
        ctx, spec, data_type=FieldDataType.TERMINOLOGY, terminology_idx=terminology_idx
    )
    bogus_term = f"no_such_term_{secrets.token_hex(4)}"

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataParseError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata={global_row.display_name: bogus_term},
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.field_key == global_row.display_name
    assert excinfo.value.data_type is FieldDataType.TERMINOLOGY
    assert excinfo.value.text_value == bogus_term
    assert excinfo.value.reason == "no matching terminology term"


# ---------------------------------------------------------------------------
# preflight_sample_metadata allow_local partitioning (parametrized over specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_partitions_global_and_local(ctx, spec):
    """Tests the case where allow_local is True and metadata names both a
    global field and an existing purely-local study field: both resolve into
    one ordered list — the global entry then the local one (parsed against the
    local field's own data_type) — mirroring input order.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    local_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )

    # Global name first, local name second; the list preserves that order.
    metadata = {gf_row.display_name: "hi", local_name: "42"}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata=metadata,
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    local_field_row = FieldRow(
        idx=local_idx,
        display_name=local_name,
        data_type=FieldDataType.NUMERIC,
        terminology_idx=None,
        global_field_idx=None,
        internal_name=None,
    )
    assert resolved == [
        (_global_resolved(gf_row), "hi"),
        (_local_resolved(local_field_row), Decimal("42")),
    ]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_raises_unknown(ctx, spec):
    """Tests the case where allow_local is True and a name matches neither a
    global field nor an existing study-local field: MetadataUnknownFieldsError
    collects every such name.
    """
    bogus = f"no_field_{secrets.token_hex(4)}"
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataUnknownFieldsError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata={bogus: "v"},
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.field_keys == [bogus]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_writes_alias_through(ctx, spec):
    """Tests the case where allow_local is True and a metadata name resolves to
    a lone study-local alias (a study field linked to a global field, its
    global's own label absent from the input): it resolves at global scope,
    written through to that global field while recording the alias row.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    alias_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        alias_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=alias_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata={alias_name: "hello"},
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    # The alias row carries the inherited data_type (TEXT) and its target
    # global via global_field_idx; it resolves at global scope, recording the
    # existing alias study_field_idx.
    alias_row = FieldRow(
        idx=alias_idx,
        display_name=alias_name,
        data_type=FieldDataType.TEXT,
        terminology_idx=None,
        global_field_idx=gf_row.idx,
        internal_name=gf_row.internal_name,
    )
    assert resolved == [(_global_resolved(alias_row, study_field_idx=alias_idx), "hello")]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_raises_on_alias_and_global_label(ctx, spec):
    """Tests the case where the input names both a global field's own label and
    a study-local alias to that same global field: writing one global field
    from two columns is rejected with DuplicateGlobalFieldTargetError.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    alias_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        alias_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=alias_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(DuplicateGlobalFieldTargetError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=study_idx,
                metadata={gf_row.display_name: "1", alias_name: "2"},
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.global_field_idx == gf_row.idx
    assert set(excinfo.value.field_keys) == {gf_row.display_name, alias_name}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_raises_on_two_aliases_same_global(ctx, spec):
    """Tests the case where the input names two distinct study-local aliases
    that both link to the same global field: rejected with
    DuplicateGlobalFieldTargetError even though the global's own label is absent.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    alias_a = unique_field_name()
    alias_b = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        a_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=alias_a,
            created_by_idx=ctx["principal_idx"],
        )
        b_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=alias_b,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(DuplicateGlobalFieldTargetError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=study_idx,
                metadata={alias_a: "1", alias_b: "2"},
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.global_field_idx == gf_row.idx
    assert set(excinfo.value.field_keys) == {alias_a, alias_b}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_routes_missing_marker(ctx, spec):
    """Tests the case where allow_local is True and an existing local field's
    value matches a known missing-reason name: it resolves at local scope to a
    MissingReasonRef.
    """
    study_idx = ctx["study_idx"]
    local_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )
    suffix = secrets.token_hex(4)
    reason_name = f"mv_marker_{suffix}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata={local_name: reason_name},
            known_missing_reasons={reason_name: reason_idx},
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    local_field_row = FieldRow(
        idx=local_idx,
        display_name=local_name,
        data_type=FieldDataType.NUMERIC,
        terminology_idx=None,
        global_field_idx=None,
        internal_name=None,
    )
    assert resolved == [
        (_local_resolved(local_field_row), MissingReasonRef(idx=reason_idx, name=reason_name))
    ]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_raises_on_purely_local_shadow(ctx, spec):
    """Tests the case where a metadata name is a global field and also has a
    purely-local study field of that name: the ambiguous both-global-and-local
    column is rejected with StudyFieldConflictError.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    # A purely-local study field sharing the global field's display_name.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=gf_row.display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=study_idx,
                metadata={gf_row.display_name: "v"},
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.display_name == gf_row.display_name
    assert excinfo.value.expected_global_field_idx == gf_row.idx
    assert excinfo.value.found_global_field_idx is None


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_raises_on_different_global_shadow(ctx, spec):
    """Tests the case where a metadata name is a global field but the study
    holds a field of that name linked to a DIFFERENT global field: rejected
    with StudyFieldConflictError naming both global idxs.
    """
    study_idx = ctx["study_idx"]
    gf_target = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_other = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    # A study field sharing gf_target's display_name but linked to gf_other.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        shadow_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_other.idx,
            display_name=gf_target.display_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=study_idx,
                metadata={gf_target.display_name: "v"},
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.expected_global_field_idx == gf_target.idx
    assert excinfo.value.found_global_field_idx == gf_other.idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_allow_local_same_global_puppet_resolves(ctx, spec):
    """Tests the case where a metadata name is a global field and the study
    already holds that global field's own puppet (a study field linked to the
    same global field): the value resolves normally at global scope.
    """
    study_idx = ctx["study_idx"]
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    async with ctx["pool"].acquire() as conn, conn.transaction():
        puppet_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=gf_row.display_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata={gf_row.display_name: "hello"},
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    assert resolved == [(_global_resolved(gf_row), "hello")]


# ---------------------------------------------------------------------------
# preflight_sample_metadata global-internal-name resolution (both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_resolves_global(ctx, spec):
    """Tests the case where global_internal_names is set and a metadata key is a
    global field's internal_name: it resolves at global scope, keyed on the
    caller's internal_name while canonical_display stays the display_name.
    """
    internal_name = f"gf_int_{secrets.token_hex(4)}"
    gf_row = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.TEXT, internal_name=internal_name
    )

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata={internal_name: "hello"},
            global_internal_names=True,
            tiers=ADMIN_EVERYWHERE,
        )

    assert resolved == [(_global_resolved(gf_row, caller_key=internal_name), "hello")]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_falls_through_to_local(ctx, spec):
    """Tests the case where global_internal_names is set with allow_local: a
    global internal_name resolves at global scope, and a key matching no global
    internal_name falls through to an existing study-local field by display_name.
    """
    study_idx = ctx["study_idx"]
    internal_name = f"gf_int_{secrets.token_hex(4)}"
    gf_row = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.TEXT, internal_name=internal_name
    )
    local_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )

    # Global internal_name first, local display_name second; order preserved.
    metadata = {internal_name: "hi", local_name: "42"}
    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata=metadata,
            allow_local=True,
            global_internal_names=True,
            tiers=ADMIN_EVERYWHERE,
        )

    local_field_row = FieldRow(
        idx=local_idx,
        display_name=local_name,
        data_type=FieldDataType.NUMERIC,
        terminology_idx=None,
        global_field_idx=None,
        internal_name=None,
    )
    assert resolved == [
        (_global_resolved(gf_row, caller_key=internal_name), "hi"),
        (_local_resolved(local_field_row), Decimal("42")),
    ]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_rejects_global_display_name(
    ctx, spec
):
    """Tests the case where global_internal_names is set and a key is a global
    field's display_name (not its internal_name) with no local match: internal
    resolution does not accept display names for globals, so it raises unknown.
    """
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataUnknownFieldsError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata={gf_row.display_name: "v"},
                global_internal_names=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.field_keys == [gf_row.display_name]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_suppresses_shadow(ctx, spec):
    """Tests the case where a global field's internal_name coincides with a
    study-local field's display_name bound to a DIFFERENT global: with
    global_internal_names the internal-name match wins (no StudyFieldConflictError,
    no misroute), whereas plain display-name resolution routes to the other global.
    """
    study_idx = ctx["study_idx"]
    collide = f"collide_{secrets.token_hex(4)}"
    # The global whose internal_name is the colliding token.
    gf_internal = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.TEXT, internal_name=collide
    )
    # A different global, aliased in-study under display_name == collide.
    gf_other = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    async with ctx["pool"].acquire() as conn, conn.transaction():
        alias_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_other.idx,
            display_name=collide,
            created_by_idx=ctx["principal_idx"],
        )

    # Flag on: the internal-name match wins, resolving to the internal global.
    async with ctx["pool"].acquire() as conn:
        resolved_internal = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata={collide: "v"},
            allow_local=True,
            global_internal_names=True,
            tiers=ADMIN_EVERYWHERE,
        )
    assert resolved_internal == [(_global_resolved(gf_internal, caller_key=collide), "v")]

    # Flag off (contrast): the same key is a display_name matching the other
    # global's in-study alias, proving the suppression above is flag-driven.
    alias_row = FieldRow(
        idx=alias_idx,
        display_name=collide,
        data_type=FieldDataType.TEXT,
        terminology_idx=None,
        global_field_idx=gf_other.idx,
        internal_name=gf_other.internal_name,
    )
    async with ctx["pool"].acquire() as conn:
        resolved_display = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=study_idx,
            metadata={collide: "v"},
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )
    assert resolved_display == [(_global_resolved(alias_row, study_field_idx=alias_idx), "v")]


async def _seed_field_named(ctx, spec, display_name: str, global_field_idx: int | None) -> None:
    """Seed a study field named display_name on ctx's study: purely local when
    global_field_idx is None, else linked to that global field."""
    if global_field_idx is None:
        await seed_local_study_field(
            ctx["pool"],
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )
    else:
        await seed_globally_linked_study_field(
            ctx["pool"],
            spec=spec,
            study_idx=ctx["study_idx"],
            global_field_idx=global_field_idx,
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
        )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
@pytest.mark.parametrize("linked_to_other_global", [False, True], ids=["local", "other-global"])
async def test_preflight_sample_metadata_global_internal_names_display_name_field_taken(
    ctx, spec, linked_to_other_global
):
    """Tests the case where, with global_internal_names, a key matches a global
    field by internal_name and the study already has a field named for that
    global's display_name that is purely local or linked to another global:
    StudyFieldConflictError is raised, naming the key."""
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_other = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    found = gf_other.idx if linked_to_other_global else None
    await _seed_field_named(ctx, spec, gf_row.display_name, found)

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                metadata={gf_row.internal_name: "v"},
                allow_local=True,
                global_internal_names=True,
                tiers=ADMIN_EVERYWHERE,
            )

    error = excinfo.value
    outcome = (
        error.display_name,
        error.caller_key,
        error.expected_global_field_idx,
        error.found_global_field_idx,
    )
    assert outcome == (gf_row.display_name, gf_row.internal_name, gf_row.idx, found)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_display_name_field_same_global(
    ctx, spec
):
    """Tests the case where, with global_internal_names, a key matches a global
    field by internal_name and the study's field named for that global's
    display_name is linked to the same global: the key resolves to the global."""
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    await _seed_field_named(ctx, spec, gf_row.display_name, gf_row.idx)

    async with ctx["pool"].acquire() as conn:
        resolved = await preflight_sample_metadata(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            metadata={gf_row.internal_name: "v"},
            allow_local=True,
            global_internal_names=True,
            tiers=ADMIN_EVERYWHERE,
        )

    assert resolved == [(_global_resolved(gf_row, caller_key=gf_row.internal_name), "v")]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_preflight_sample_metadata_global_internal_names_duplicate_target(ctx, spec):
    """Tests the case where two keys target one global under global_internal_names:
    the global's internal_name and a study-local alias's display_name both resolve
    to it, which is rejected with DuplicateGlobalFieldTargetError.
    """
    study_idx = ctx["study_idx"]
    internal_name = f"gf_int_{secrets.token_hex(4)}"
    gf_row = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.TEXT, internal_name=internal_name
    )
    alias_name = unique_field_name()
    async with ctx["pool"].acquire() as conn, conn.transaction():
        alias_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_row.idx,
            display_name=alias_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(DuplicateGlobalFieldTargetError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=spec,
                study_idx=study_idx,
                metadata={internal_name: "1", alias_name: "2"},
                allow_local=True,
                global_internal_names=True,
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.global_field_idx == gf_row.idx
    assert set(excinfo.value.field_keys) == {internal_name, alias_name}


# ---------------------------------------------------------------------------
# classify_metadata_columns and near matching
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("collection_date", "collection date"),
        ("Collection Date", "collection date"),
        ("  COLLECTION__DATE ", "collection date"),
        ("collection\tdate", "collection date"),
    ],
)
def test__near_match_key(name, expected):
    """Tests the case where a name differs from another only by case, by
    underscores for spaces, or by repeated or surrounding whitespace: its key
    ignores all of these."""
    assert _near_match_key(name) == expected


@pytest.mark.parametrize(
    ("header", "name", "expected"),
    [
        ("Collection Date", "collection_date", True),
        ("colection_date", "collection_date", True),
        ("sample_type", "sample_time", False),
        ("ph", "temp", False),
        # The pair just above the cutoff (ratio 0.867) and the pair just below it (0.848).
        ("collection_time", "collection_type", True),
        ("collection_method", "collection_depth", False),
    ],
)
def test__near_matches_by_column_cutoff(header, name, expected):
    """Tests the case where a header equals a field name once normalized, is a
    typo of it, or is a different name, including pairs either side of the
    cutoff: only names at or above the cutoff are near matches."""
    candidate = FieldNearMatch(name=name, source="study", name_kind="display_name")
    near = _near_matches_by_column([header], [candidate])
    assert near == {header: [candidate] if expected else []}


def test__near_matches_by_column_keeps_the_closest():
    """Tests the case where more field names resemble a column than are offered:
    the closest are kept, the earlier one on a tie, and listed in field order."""
    names = [
        "sample_field_x9",  # 0.897
        "sample_field_1",  # 1.0
        "sample_field_2",  # 0.929
        "sample_field_3",  # 0.929
        "sample_field_10",  # 0.966
        "sample_field_4",  # 0.929
        "sample_field_5",  # 0.929
    ]
    candidates = [FieldNearMatch(name=n, source="study", name_kind="display_name") for n in names]

    near = _near_matches_by_column(["sample_field_1"], candidates)

    expected = [
        "sample_field_1",
        "sample_field_2",
        "sample_field_3",
        "sample_field_10",
        "sample_field_4",
    ]
    assert (NEAR_MATCH_MAX_PER_NAME, [m.name for m in near["sample_field_1"]]) == (5, expected)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_classify_metadata_columns(ctx, spec):
    """Tests the case where the columns fill a global field directly, a study
    field linked to a global, and a purely-local field, and others name no field:
    the first three resolve as preflight_sample_metadata resolves them, and each
    of the rest is new, with the global and study-local names that it resembles,
    all in input order."""
    study_idx = ctx["study_idx"]
    gf_direct = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_aliased = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_resembled = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    alias_name = unique_field_name("classify_alias")
    local_name = unique_field_name("classify_local")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        alias_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_aliased.idx,
            display_name=alias_name,
            created_by_idx=ctx["principal_idx"],
        )
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )

    # A new name with no near match, one equal to a global field's names once
    # normalized, and a typo of the local field's name.
    unrelated_column = unique_field_name("brand_new")
    resembling_column = gf_resembled.display_name.replace(" ", "_").upper()
    typo_column = local_name[:-1]
    columns = [
        unrelated_column,
        gf_direct.display_name,
        resembling_column,
        alias_name,
        typo_column,
        local_name,
    ]
    async with ctx["pool"].acquire() as conn:
        classification = await classify_metadata_columns(
            conn, spec=spec, study_idx=study_idx, columns=columns, tiers=ADMIN_EVERYWHERE
        )

    alias_row = FieldRow(
        idx=alias_idx,
        display_name=alias_name,
        data_type=FieldDataType.TEXT,
        terminology_idx=None,
        global_field_idx=gf_aliased.idx,
        internal_name=gf_aliased.internal_name,
    )
    local_row = FieldRow(
        idx=local_idx,
        display_name=local_name,
        data_type=FieldDataType.NUMERIC,
        terminology_idx=None,
        global_field_idx=None,
        internal_name=None,
    )
    expected = MetadataColumnClassification(
        resolved={
            gf_direct.display_name: _global_resolved(gf_direct),
            alias_name: _global_resolved(alias_row, study_field_idx=alias_idx),
            local_name: _local_resolved(local_row),
        },
        new_columns={
            unrelated_column: [],
            resembling_column: [
                FieldNearMatch(
                    name=gf_resembled.display_name, source="global", name_kind="display_name"
                ),
                FieldNearMatch(
                    name=gf_resembled.internal_name, source="global", name_kind="internal_name"
                ),
            ],
            typo_column: [
                FieldNearMatch(name=local_name, source="study", name_kind="display_name")
            ],
        },
    )
    expected_orders = (
        [gf_direct.display_name, alias_name, local_name],
        [unrelated_column, resembling_column, typo_column],
    )
    actual_orders = (list(classification.resolved), list(classification.new_columns))
    assert (classification, actual_orders) == (expected, expected_orders)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_classify_metadata_columns_global_internal_names(ctx, spec):
    """Tests the case where the columns are keyed on global internal_names: a
    column that is a global's internal_name resolves to it, and a column that is
    another global's display_name is new, with that global's names offered and
    labeled by namespace."""
    gf_keyed = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_displayed = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    columns = [gf_keyed.internal_name, gf_displayed.display_name]

    async with ctx["pool"].acquire() as conn:
        classification = await classify_metadata_columns(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            columns=columns,
            tiers=ADMIN_EVERYWHERE,
            global_internal_names=True,
        )

    expected = MetadataColumnClassification(
        resolved={
            gf_keyed.internal_name: _global_resolved(gf_keyed, caller_key=gf_keyed.internal_name)
        },
        new_columns={
            gf_displayed.display_name: [
                FieldNearMatch(
                    name=gf_displayed.display_name, source="global", name_kind="display_name"
                ),
                FieldNearMatch(
                    name=gf_displayed.internal_name, source="global", name_kind="internal_name"
                ),
            ]
        },
    )
    assert classification == expected


async def test_classify_metadata_columns_raises_on_repeated_column(ctx):
    """Tests the case where a column appears twice: the classification raises
    ValueError naming it, before any field is looked up."""
    repeated_name = unique_field_name("classify_repeated")

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(ValueError) as excinfo:
            await classify_metadata_columns(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=ctx["study_idx"],
                columns=[repeated_name, "other", repeated_name],
                tiers=ADMIN_EVERYWHERE,
            )

    assert str(excinfo.value) == f"metadata columns must not repeat: {[repeated_name]}"


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_classify_metadata_columns_raises_on_conflict(ctx, spec):
    """Tests the case where a column is a global field's display_name and the
    study holds a field of that name linked to a different global: the
    classification raises StudyFieldConflictError rather than classifying it."""
    study_idx = ctx["study_idx"]
    gf_target = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    gf_other = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=gf_other.idx,
            display_name=gf_target.display_name,
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await classify_metadata_columns(
                conn,
                spec=spec,
                study_idx=study_idx,
                columns=[gf_target.display_name],
                tiers=ADMIN_EVERYWHERE,
            )

    error = excinfo.value
    actual = (error.display_name, error.expected_global_field_idx, error.found_global_field_idx)
    assert actual == (gf_target.display_name, gf_target.idx, gf_other.idx)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_classify_metadata_columns_raises_on_field_above_tier(ctx, spec):
    """Tests the case where a column names a study-local field whose tier is
    above the caller's: the classification raises MetadataFieldTierError naming
    that column and the tier its field requires."""
    study_idx = ctx["study_idx"]
    restricted_name = unique_field_name("classify_restricted")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=restricted_name,
            created_by_idx=ctx["principal_idx"],
            tier_override=Tier.ADMIN,
        )
    member = CallerMetadataTiers(study_tiers={study_idx: Tier.MEMBER}, default=Tier.PUBLIC)

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataFieldTierError) as excinfo:
            await classify_metadata_columns(
                conn, spec=spec, study_idx=study_idx, columns=[restricted_name], tiers=member
            )

    assert excinfo.value.refused == {restricted_name: Tier.ADMIN}


# ---------------------------------------------------------------------------
# write_resolved_metadata_entries: local scope
# ---------------------------------------------------------------------------


async def test_write_resolved_metadata_entries_persists_local(ctx):
    """Tests the case where a resolved local entry is written: the value
    lands in a metadata row against its existing purely-local study_field,
    with global_field_idx NULL and no field created here.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    local_name = unique_field_name("local_entry")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    # The field is pre-resolved: the local-scope entry writes to local_idx
    # directly and must not create a study_field.
    field_row = FieldRow(
        idx=local_idx,
        display_name=local_name,
        data_type=FieldDataType.TEXT,
        terminology_idx=None,
        global_field_idx=None,
        internal_name=None,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        results = await write_resolved_metadata_entries(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_idx=ctx["study_idx"],
            caller_idx=ctx["principal_idx"],
            resolved_metadata=[(_local_resolved(field_row), "hello")],
            tiers=ADMIN_EVERYWHERE,
        )

    # One local-scope INSERTED result for the single entry.
    assert results == [
        SampleMetadataFieldResult(
            field_key=local_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="hello",
            internal_name=None,
        )
    ]

    metadata_idx = await ctx["pool"].fetchval(
        "SELECT idx FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND biosample_study_field_idx = $2",
        bs_idx,
        local_idx,
    )
    actual = await _fetch_metadata_row(ctx["pool"], metadata_idx)
    # A purely-local write leaves global_field_idx NULL (no global link).
    expected = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=local_idx,
        gf_idx=None,
        data_type=FieldDataType.TEXT,
        value="hello",
        caller_idx=ctx["principal_idx"],
    )
    assert actual == expected


# ---------------------------------------------------------------------------
# _insert_metadata terminology persistence
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test__insert_metadata_writes_terminology_term_value(ctx, spec):
    """Tests the case where the value is a TerminologyTermRef: the row
    lands with value_terminology_term_idx populated and every other
    value_* column NULL.
    """
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]
    # Seed entity + a TERMINOLOGY-typed local study field bound to the
    # NCBI Taxonomy terminology so the value_terminology_term_idx write
    # satisfies the field contract.
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        field_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=unique_field_name("term_insert"),
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TERMINOLOGY,
            required=True,
            terminology_idx=terminology_idx,
        )

    async with ctx["pool"].acquire() as conn:
        meta_idx = await _insert_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_field_idx=field_idx,
            data_type=FieldDataType.TERMINOLOGY,
            value=TerminologyTermRef(
                idx=term_row["idx"],
                term_id=term_row["term_id"],
                label=term_row["label"],
            ),
            created_by_idx=ctx["principal_idx"],
        )

    # Full-row assert: value_terminology_term_idx carries the FK; every
    # other typed value_* column is NULL.
    row = await ctx["pool"].fetchrow(
        f"SELECT {spec.entity_key_column}, {spec.study_field_idx_column},"
        f" value_text, value_numeric, value_date, value_terminology_term_idx,"
        f" value_missing_reason_idx, created_by_idx"
        f" FROM {spec.metadata_table} WHERE idx = $1",
        meta_idx,
    )
    expected = {
        spec.entity_key_column: entity_idx,
        spec.study_field_idx_column: field_idx,
        "value_text": None,
        "value_numeric": None,
        "value_date": None,
        "value_terminology_term_idx": term_row["idx"],
        "value_missing_reason_idx": None,
        "created_by_idx": ctx["principal_idx"],
    }
    assert dict(row) == expected


# ---------------------------------------------------------------------------
# write_*_metadata_or_diagnose terminology collisions
# ---------------------------------------------------------------------------


async def test_write_global_metadata_or_diagnose_terminology_dup_same_study(ctx):
    """Tests the case where the slot already holds the same terminology
    term and the same study attempts to re-write it through a different
    display_name (same global_field): the second call raises
    DuplicateValueSameStudyError with the same term as attempted_value.
    """
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]
    ref = TerminologyTermRef(
        idx=term_row["idx"], term_id=term_row["term_id"], label=term_row["label"]
    )
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)
    display_name_first = f"Terminology Field A {suffix}"
    display_name_second = f"Terminology Field B {suffix}"

    # First write commits via the spec-driven helper; the second uses a
    # different display_name (so a fresh study_field is created, bound to
    # the same global_field) and trips the cross-study partial unique
    # index on (entity, global_field_idx). The diagnose path classifies
    # the equal-term-idx case as a same-study duplicate.
    await _seed_globally_linked_metadata(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        internal_name=f"term_{suffix}",
        display_name=display_name_first,
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=ref,
        terminology_idx=terminology_idx,
    )
    gf_idx = ctx["created"]["biosample_global_field"][-1]

    with pytest.raises(DuplicateValueSameStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TERMINOLOGY,
                    value=ref,
                    caller_idx=ctx["principal_idx"],
                )
    assert excinfo.value.attempted_value == ref
    assert excinfo.value.existing_value == term_row["idx"]


async def test_write_global_metadata_or_diagnose_terminology_conflict_diff_study(ctx):
    """Tests the case where the slot holds one terminology term contributed
    by one study and a second study attempts to write a different term in
    the same terminology: ConflictingValueDifferentStudyError fires with
    the two terms surfaced as the existing and attempted values.
    """
    term_a = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_a["terminology_idx"]
    term_b = await ctx["pool"].fetchrow(
        "SELECT idx, term_id, label FROM qiita.terminology_term"
        " WHERE terminology_idx = $1 AND term_id = '646099'",
        terminology_idx,
    )
    ref_a = TerminologyTermRef(idx=term_a["idx"], term_id=term_a["term_id"], label=term_a["label"])
    ref_b = TerminologyTermRef(idx=term_b["idx"], term_id=term_b["term_id"], label=term_b["label"])
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    suffix = secrets.token_hex(4)
    display_name_first = f"Terminology Field A {suffix}"
    display_name_second = f"Terminology Field B {suffix}"

    # First study commits term A; second study uses a different display_name
    # (fresh study_field bound to the same global_field) and attempts term B,
    # tripping the cross-study partial unique index — different-study conflict.
    await _seed_globally_linked_metadata(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        internal_name=f"term_{suffix}",
        display_name=display_name_first,
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=ref_a,
        terminology_idx=terminology_idx,
    )
    gf_idx = ctx["created"]["biosample_global_field"][-1]

    with pytest.raises(ConflictingValueDifferentStudyError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=second_study_idx,
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TERMINOLOGY,
                    value=ref_b,
                    caller_idx=ctx["principal_idx"],
                )
    assert excinfo.value.existing_value == term_a["idx"]
    assert excinfo.value.attempted_value == ref_b


async def test_write_global_metadata_or_diagnose_terminology_attempted_against_missing_slot(ctx):
    """Tests the case where the slot holds a missing-reason row and the
    caller attempts to write a terminology term:
    SlotOccupiedByMissingReasonError fires (cross-kind: existing-missing
    + attempted-non-missing).
    """
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]
    ref = TerminologyTermRef(
        idx=term_row["idx"], term_id=term_row["term_id"], label=term_row["label"]
    )
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)
    display_name_first = f"Terminology Field A {suffix}"
    display_name_second = f"Terminology Field B {suffix}"

    # Seed a missing-reason row in the slot via the spec-driven helper;
    # the second write uses a different display_name (fresh study_field
    # bound to the same global_field) so the cross-study partial unique
    # fires and the diagnose path classifies the existing-missing case.
    await _seed_globally_linked_metadata(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        internal_name=f"term_{suffix}",
        display_name=display_name_first,
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=MissingReasonRef(idx=reason_idx, name="ignored"),
        terminology_idx=terminology_idx,
    )
    gf_idx = ctx["created"]["biosample_global_field"][-1]

    with pytest.raises(SlotOccupiedByMissingReasonError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TERMINOLOGY,
                    value=ref,
                    caller_idx=ctx["principal_idx"],
                )
    assert excinfo.value.existing_missing_reason_idx == reason_idx
    assert excinfo.value.attempted_value == ref


async def test_write_global_metadata_or_diagnose_missing_attempted_against_terminology_slot(ctx):
    """Tests the case where the slot holds a terminology term and the
    caller attempts to write a missing-reason marker:
    SlotOccupiedByTypedValueError fires (cross-kind: existing-typed +
    attempted-missing, where the typed value is a terminology term idx).
    """
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    terminology_idx = term_row["terminology_idx"]
    ref = TerminologyTermRef(
        idx=term_row["idx"], term_id=term_row["term_id"], label=term_row["label"]
    )
    reason_idx = await _seed_missing_value_reason(ctx, f"reason_{secrets.token_hex(4)}")
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)
    display_name_first = f"Terminology Field A {suffix}"
    display_name_second = f"Terminology Field B {suffix}"

    # Seed a terminology row in the slot; the second write uses a different
    # display_name (fresh study_field bound to the same global_field) so the
    # cross-study partial unique fires and the diagnose path classifies the
    # symmetric cross-kind case (existing-typed + attempted-missing).
    await _seed_globally_linked_metadata(
        ctx,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=bs_idx,
        internal_name=f"term_{suffix}",
        display_name=display_name_first,
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=ref,
        terminology_idx=terminology_idx,
    )
    gf_idx = ctx["created"]["biosample_global_field"][-1]
    missing_ref = MissingReasonRef(idx=reason_idx, name="ignored")

    with pytest.raises(SlotOccupiedByTypedValueError) as excinfo:
        async with ctx["pool"].acquire() as conn:
            async with conn.transaction():
                await write_global_metadata_or_diagnose(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    global_field_idx=gf_idx,
                    display_name=display_name_second,
                    data_type=FieldDataType.TERMINOLOGY,
                    value=missing_ref,
                    caller_idx=ctx["principal_idx"],
                )
    # existing_value is the terminology_term idx (int); attempted_value is the missing-reason Ref.
    assert excinfo.value.existing_value == term_row["idx"]
    assert excinfo.value.attempted_value == missing_ref


# ---------------------------------------------------------------------------
# fetch_global_metadata surfaces terminology rows
# ---------------------------------------------------------------------------


async def _seeded_term_without_alternate_label(ctx) -> tuple[TerminologyTermRef, int]:
    """The seeded NCBI Taxonomy term, for which the source supplies no second
    name, paired with its terminology_idx. Inserts nothing, so it registers
    nothing for cleanup."""
    term_row = await fetch_seeded_metagenome_term(ctx["pool"])
    ref = TerminologyTermRef(
        idx=term_row["idx"], term_id=term_row["term_id"], label=term_row["label"]
    )
    return ref, term_row["terminology_idx"]


async def _seeded_term_with_alternate_label(ctx) -> tuple[TerminologyTermRef, int]:
    """A term carrying a second name, minted into the seeded terminology under
    a unique term_id, paired with its terminology_idx. The minted row is
    registered for cleanup, since it outlives the test otherwise."""
    terminology_idx = (await fetch_seeded_metagenome_term(ctx["pool"]))["terminology_idx"]
    term_id = f"alt_term_{secrets.token_hex(4)}"
    term_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.terminology_term (terminology_idx, term_id, label, alternate_label)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        terminology_idx,
        term_id,
        "Homo sapiens",
        "human",
    )
    ctx["created"]["terminology_term"].append(term_idx)

    ref = TerminologyTermRef(
        idx=term_idx, term_id=term_id, label="Homo sapiens", alternate_label="human"
    )
    return ref, terminology_idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
@pytest.mark.parametrize(
    "make_term",
    [_seeded_term_without_alternate_label, _seeded_term_with_alternate_label],
    ids=["no_alternate_label", "with_alternate_label"],
)
async def test_fetch_global_metadata_surfaces_terminology_term_rows(ctx, spec, make_term):
    """Tests the case where the entity carries one TERMINOLOGY-typed row:
    fetch returns a TerminologyTermRef carrying the term's identity, including
    the alternate label for a term that has one.
    """
    ref, terminology_idx = await make_term(ctx)
    entity_idx = await (
        _create_biosample_with_link(ctx)
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else _create_prep_sample_with_link(ctx)
    )
    suffix = secrets.token_hex(4)
    internal_name = f"term_{suffix}"
    display_name = f"Terminology Field {suffix}"
    await _seed_globally_linked_metadata(
        ctx,
        spec=spec,
        entity_idx=entity_idx,
        internal_name=internal_name,
        display_name=display_name,
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=ref,
        terminology_idx=terminology_idx,
    )

    result = await fetch_global_metadata(
        ctx["pool"], spec=spec, entity_idx=entity_idx, tiers=ADMIN_EVERYWHERE
    )

    expected = {
        internal_name: GlobalMetadataRow(
            internal_name=internal_name,
            display_name=display_name,
            description=None,
            data_type=FieldDataType.TERMINOLOGY,
            value=ref,
        )
    }
    assert result == expected


# ---------------------------------------------------------------------------
# write_sample_metadata (the resolve + preflight + write composer)
# ---------------------------------------------------------------------------


async def test_write_sample_metadata_writes_global_and_local(ctx):
    """Tests the case where allow_local is True and metadata names both a
    global field and an existing purely-local study field: one globally-linked
    row and one purely-local row persist, each carrying its value.
    """
    entity_idx = await _create_biosample_with_link(ctx)
    gf_row = await _seed_global_field_for_spec(ctx, BIOSAMPLE_METADATA_SPEC, FieldDataType.TEXT)
    local_name = unique_field_name("ws_local")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        results = await write_sample_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            metadata={gf_row.display_name: "g", local_name: "l"},
            caller_idx=ctx["principal_idx"],
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    # Per-field results come back in the caller's metadata key order: the
    # global field first, the local field second, each scoped and INSERTED.
    assert results == [
        SampleMetadataFieldResult(
            field_key=gf_row.display_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="g",
            internal_name=gf_row.internal_name,
        ),
        SampleMetadataFieldResult(
            field_key=local_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="l",
            internal_name=None,
        ),
    ]

    # The global entry carries the global_field_idx; the local entry leaves
    # it NULL. ORDER BY value_text puts "g" (global) before "l" (local).
    rows = await ctx["pool"].fetch(
        "SELECT value_text, global_field_idx FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 ORDER BY value_text",
        entity_idx,
    )
    expected = [
        {"value_text": "g", "global_field_idx": gf_row.idx},
        {"value_text": "l", "global_field_idx": None},
    ]
    assert [dict(r) for r in rows] == expected


async def test_write_sample_metadata_upsert_reports_outcomes(ctx):
    """Tests the case where the same field is written repeatedly under
    on_conflict="upsert": write_sample_metadata reports INSERTED on the first
    write, UPDATED when the value changes, and UNCHANGED when it repeats.
    """
    entity_idx = await _create_biosample_with_link(ctx)
    gf_row = await _seed_global_field_for_spec(ctx, BIOSAMPLE_METADATA_SPEC, FieldDataType.TEXT)

    # Each write commits in its own transaction so the next one collides with
    # the persisted slot; the returned result reports what the upsert did.
    async def _upsert(value):
        async with ctx["pool"].acquire() as conn, conn.transaction():
            return await write_sample_metadata(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                metadata={gf_row.display_name: value},
                caller_idx=ctx["principal_idx"],
                allow_local=False,
                on_conflict="upsert",
                tiers=ADMIN_EVERYWHERE,
            )

    inserted = await _upsert("v1")
    updated = await _upsert("v2")
    unchanged = await _upsert("v2")

    assert inserted == [
        SampleMetadataFieldResult(
            field_key=gf_row.display_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="v1",
            internal_name=gf_row.internal_name,
        )
    ]
    assert updated == [
        SampleMetadataFieldResult(
            field_key=gf_row.display_name,
            outcome=FieldWriteOutcome.UPDATED,
            value="v2",
            internal_name=gf_row.internal_name,
        )
    ]
    assert unchanged == [
        SampleMetadataFieldResult(
            field_key=gf_row.display_name,
            outcome=FieldWriteOutcome.UNCHANGED,
            value="v2",
            internal_name=gf_row.internal_name,
        )
    ]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
@pytest.mark.parametrize(
    "first_text, second_text, expected_outcome, expected_stored_text",
    [
        ("5", "5.0", FieldWriteOutcome.UPDATED, "5.0"),
        ("5", "5.000", FieldWriteOutcome.UPDATED, "5.000"),
        ("5.0", "5.0", FieldWriteOutcome.UNCHANGED, "5.0"),
        ("1000", "1e3", FieldWriteOutcome.UNCHANGED, "1000"),
        ("0", "-0", FieldWriteOutcome.UNCHANGED, "0"),
        ("NaN", "NaN", FieldWriteOutcome.UNCHANGED, "NaN"),
    ],
)
async def test_write_sample_metadata_upsert_numeric_compares_stored_form(
    ctx, spec, first_text, second_text, expected_outcome, expected_stored_text
):
    """Tests the case where a NUMERIC field is rewritten with a value that is
    numerically equal to the one already in the slot but written differently.
    A differing scale carries measurement precision, so it counts as a change
    and overwrites; a form the database normalizes to what is already stored
    (exponent notation, a negative zero, a repeated NaN) counts as no change
    and leaves the row untouched. Every case reports the stored form, and a
    repeat of the same request converges rather than rewriting forever.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.NUMERIC)

    # Each write commits in its own transaction so the second collides with
    # the persisted slot rather than joining the first write's transaction.
    async def _upsert(value):
        async with ctx["pool"].acquire() as conn, conn.transaction():
            return await write_sample_metadata(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                metadata={gf_row.display_name: value},
                caller_idx=ctx["principal_idx"],
                allow_local=False,
                on_conflict="upsert",
                tiers=ADMIN_EVERYWHERE,
            )

    await _upsert(first_text)
    second = await _upsert(second_text)

    # The result is compared with its value rendered rather than as a Decimal:
    # Decimal equality cannot see scale, and NaN is not even equal to itself,
    # so a direct comparison would pass the scale cases and fail the NaN one
    # for reasons unrelated to what is being tested.
    rendered = [(r.field_key, r.scope, r.outcome, format(r.value, "f")) for r in second]
    assert rendered == [(gf_row.display_name, "global", expected_outcome, expected_stored_text)]

    stored_text = await ctx["pool"].fetchval(
        f"SELECT value_numeric::text FROM {spec.metadata_table}"
        f" WHERE {spec.entity_key_column} = $1",
        entity_idx,
    )
    assert stored_text == expected_stored_text


async def test_write_sample_metadata_global_internal_names_echoes_caller_key(ctx):
    """Tests the case where write_sample_metadata runs with global_internal_names:
    the result echoes the caller's internal_name as field_key, and the minted
    study-local alias carries the global field's canonical display_name rather
    than the internal name the caller keyed on.
    """
    entity_idx = await _create_biosample_with_link(ctx)
    internal_name = f"gf_int_{secrets.token_hex(4)}"
    gf_row = await _seed_global_field_for_spec(
        ctx, BIOSAMPLE_METADATA_SPEC, FieldDataType.TEXT, internal_name=internal_name
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        results = await write_sample_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            metadata={internal_name: "hello"},
            caller_idx=ctx["principal_idx"],
            allow_local=False,
            global_internal_names=True,
            tiers=ADMIN_EVERYWHERE,
        )

    # The result key is the caller's internal_name, not the display_name.
    assert results == [
        SampleMetadataFieldResult(
            field_key=internal_name,
            outcome=FieldWriteOutcome.INSERTED,
            value="hello",
            internal_name=internal_name,
        )
    ]

    # The minted study-local alias is labeled with the global's display_name,
    # never the internal name the caller keyed on.
    alias_display = await ctx["pool"].fetchval(
        "SELECT sf.display_name FROM qiita.biosample_study_field sf"
        " JOIN qiita.biosample_metadata m ON m.biosample_study_field_idx = sf.idx"
        " WHERE m.biosample_idx = $1",
        entity_idx,
    )
    assert alias_display == gf_row.display_name


async def test_write_sample_metadata_rejects_owner_sample_id_field(ctx):
    """Tests the case where metadata names a field serving as the biosample's
    owner-sample-id field: write_sample_metadata raises
    OwnerSampleIdMetadataWriteError rather than overwriting that value.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    suffix = secrets.token_hex(4)
    owner_field_name = f"Owner Sample Name {suffix}"
    owner_field_idx = await _seed_local_study_field(
        ctx, spec=BIOSAMPLE_METADATA_SPEC, display_name=owner_field_name
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await insert_owner_biosample_id_metadata(
            conn,
            biosample_idx=bs_idx,
            biosample_study_field_idx=owner_field_idx,
            value_text="OWNER-123",
            created_by_idx=ctx["principal_idx"],
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(OwnerSampleIdMetadataWriteError) as excinfo:
            async with conn.transaction():
                await write_sample_metadata(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=bs_idx,
                    study_idx=ctx["study_idx"],
                    metadata={owner_field_name: "HACKED"},
                    caller_idx=ctx["principal_idx"],
                    allow_local=True,
                    on_conflict="upsert",
                    tiers=ADMIN_EVERYWHERE,
                )
    assert excinfo.value.display_name == owner_field_name
    assert excinfo.value.study_field_idx == owner_field_idx


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_sample_metadata_global_only_writes_entry(ctx, spec):
    """Tests the case where allow_local is False and metadata names a global
    field: one globally-linked metadata row persists with its value.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)

    async with ctx["pool"].acquire() as conn, conn.transaction():
        await write_sample_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            metadata={gf_row.display_name: "val"},
            caller_idx=ctx["principal_idx"],
            allow_local=False,
            tiers=ADMIN_EVERYWHERE,
        )

    rows = await ctx["pool"].fetch(
        f"SELECT value_text, global_field_idx FROM {spec.metadata_table}"
        f" WHERE {spec.entity_key_column} = $1",
        entity_idx,
    )
    assert [dict(r) for r in rows] == [{"value_text": "val", "global_field_idx": gf_row.idx}]


async def test_write_sample_metadata_allow_local_false_rejects_local_field(ctx):
    """Tests the case where allow_local is False and metadata names an
    existing purely-local study field: MetadataUnknownFieldsError, since only
    global fields are admitted with local writes disabled.
    """
    entity_idx = await _create_biosample_with_link(ctx)
    local_name = unique_field_name("ws_reject")
    async with ctx["pool"].acquire() as conn, conn.transaction():
        local_idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataUnknownFieldsError) as excinfo:
            async with conn.transaction():
                await write_sample_metadata(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=entity_idx,
                    study_idx=ctx["study_idx"],
                    metadata={local_name: "x"},
                    caller_idx=ctx["principal_idx"],
                    allow_local=False,
                    tiers=ADMIN_EVERYWHERE,
                )
    assert excinfo.value.field_keys == [local_name]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_sample_metadata_raises_unknown_field(ctx, spec):
    """Tests the case where a metadata name matches neither a global field
    nor an existing study-local field: MetadataUnknownFieldsError names it.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    bogus = f"no_field_{secrets.token_hex(4)}"

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataUnknownFieldsError) as excinfo:
            async with conn.transaction():
                await write_sample_metadata(
                    conn,
                    spec=spec,
                    entity_idx=entity_idx,
                    study_idx=ctx["study_idx"],
                    metadata={bogus: "v"},
                    caller_idx=ctx["principal_idx"],
                    allow_local=True,
                    tiers=ADMIN_EVERYWHERE,
                )
    assert excinfo.value.field_keys == [bogus]


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_sample_metadata_resolves_missing_reason(ctx, spec):
    """Tests the case where known_missing_reasons is not supplied and a value
    matches a missing_value_reason name: the value is resolved here and lands
    as value_missing_reason_idx rather than value_text.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)
    reason_name = f"not_collected_{secrets.token_hex(4)}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    async with ctx["pool"].acquire() as conn, conn.transaction():
        await write_sample_metadata(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=ctx["study_idx"],
            metadata={gf_row.display_name: reason_name},
            caller_idx=ctx["principal_idx"],
            allow_local=True,
            tiers=ADMIN_EVERYWHERE,
        )

    row = await ctx["pool"].fetchrow(
        f"SELECT value_text, value_missing_reason_idx FROM {spec.metadata_table}"
        f" WHERE {spec.entity_key_column} = $1",
        entity_idx,
    )
    assert dict(row) == {"value_text": None, "value_missing_reason_idx": reason_idx}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_write_sample_metadata_rejects_non_transactional_connection(ctx, spec):
    """Tests the case where the connection has no open transaction: the
    fail-fast guard raises RuntimeError before any DB write.
    """
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    gf_row = await _seed_global_field_for_spec(ctx, spec, FieldDataType.TEXT)

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(RuntimeError, match="transaction"):
            await write_sample_metadata(
                conn,
                spec=spec,
                entity_idx=entity_idx,
                study_idx=ctx["study_idx"],
                metadata={gf_row.display_name: "v"},
                caller_idx=ctx["principal_idx"],
                allow_local=True,
                tiers=ADMIN_EVERYWHERE,
            )


# ---------------------------------------------------------------------------
# Idempotent upsert (on_conflict="upsert") — global path
# ---------------------------------------------------------------------------


async def _biosample_metadata_count(ctx, bs_idx, gf_idx):
    """Count globally-linked metadata rows on a biosample for one global field
    — asserts an upsert overwrote the single slot rather than adding a row."""
    return await ctx["pool"].fetchval(
        "SELECT COUNT(*) FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = $2",
        bs_idx,
        gf_idx,
    )


async def test_write_global_metadata_or_diagnose_upsert_empty_slot_inserts(ctx):
    """Upsert into an unoccupied slot behaves like a plain insert and reports
    INSERTED."""
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_insert")

    result = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=unique_field_name("upsert_insert"),
        data_type=FieldDataType.TEXT,
        value="v1",
        on_conflict="upsert",
    )

    assert result.outcome == FieldWriteOutcome.INSERTED
    row = await _fetch_metadata_row(ctx["pool"], result.metadata_idx)
    assert row["value_text"] == "v1"


async def test_write_global_metadata_or_diagnose_upsert_same_value_unchanged(ctx):
    """A same-study re-write of the same value through the same field is a
    no-op: the pre-existing row is reported UNCHANGED and untouched."""
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_same")
    display_name = unique_field_name("upsert_same")

    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )
    # Same display_name re-write trips the per-field constraint; under upsert
    # that routes into diagnosis and resolves to the unchanged slot.
    second = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UNCHANGED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] == "v1"
    assert await _biosample_metadata_count(ctx, bs_idx, gf_idx) == 1


async def test_write_global_metadata_or_diagnose_upsert_different_value_updates(ctx):
    """A same-study re-write of a different value through the same field
    overwrites the existing row in place and reports UPDATED."""
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_diff")
    display_name = unique_field_name("upsert_diff")

    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )
    second = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v2",
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UPDATED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] == "v2"
    assert await _biosample_metadata_count(ctx, bs_idx, gf_idx) == 1


async def test_write_global_metadata_or_diagnose_upsert_missing_to_real_updates(ctx):
    """Overwriting an intentionally-missing marker with a real value (the
    'collected at last' case) clears value_missing_reason_idx and populates
    the typed column, reported UPDATED."""
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_m2r")
    display_name = unique_field_name("upsert_m2r")
    reason_name = f"not_collected_{secrets.token_hex(4)}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value=MissingReasonRef(idx=reason_idx, name=reason_name),
    )
    second = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="real",
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UPDATED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] == "real"
    assert row["value_missing_reason_idx"] is None


async def test_write_global_metadata_or_diagnose_upsert_real_to_missing_updates(ctx):
    """Overwriting a real value with an intentionally-missing marker (a
    retraction) clears the typed column and populates
    value_missing_reason_idx, reported UPDATED."""
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_r2m")
    display_name = unique_field_name("upsert_r2m")
    reason_name = f"withdrawn_{secrets.token_hex(4)}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="real",
    )
    second = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value=MissingReasonRef(idx=reason_idx, name=reason_name),
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UPDATED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] is None
    assert row["value_missing_reason_idx"] == reason_idx


async def test_write_global_metadata_or_diagnose_upsert_through_second_alias(ctx):
    """Tests the case where an upsert resolves to a value the study already
    holds through a different study-local alias of the same global field. The
    existing row is overwritten in place, the result names the alias the value
    is attached to, and the alias minted for the losing INSERT does not
    survive.
    """
    bs_idx = await _create_biosample_with_link(ctx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "alias_upsert")

    # Seed the slot through one alias of the global field.
    first_display_name = unique_field_name("alias_upsert_a")
    first = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=first_display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )

    # Upsert the same global field under a second, never-used display_name: the
    # mint succeeds, the INSERT collides on (biosample, global field), and the
    # overwrite lands on the row the first alias owns.
    second_display_name = unique_field_name("alias_upsert_b")
    second = await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=second_display_name,
        data_type=FieldDataType.TEXT,
        value="v2",
        on_conflict="upsert",
    )

    expected_result = SampleMetadataWriteResult(
        metadata_idx=first.metadata_idx,
        study_field_idx=first.study_field_idx,
        study_field_created=False,
        outcome=FieldWriteOutcome.UPDATED,
    )
    assert second == expected_result
    actual_row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    expected_row = _expected_metadata_row(
        bs_idx=bs_idx,
        study_field_idx=first.study_field_idx,
        gf_idx=gf_idx,
        data_type=FieldDataType.TEXT,
        value="v2",
        caller_idx=ctx["principal_idx"],
    )
    assert actual_row == expected_row
    assert await _biosample_metadata_count(ctx, bs_idx, gf_idx) == 1

    # The alias minted for the losing INSERT rolled back with it.
    orphan_row = await ctx["pool"].fetchrow(
        "SELECT idx FROM qiita.biosample_study_field WHERE study_idx = $1 AND display_name = $2",
        ctx["study_idx"],
        second_display_name,
    )
    assert orphan_row is None


async def test_write_global_metadata_or_diagnose_upsert_foreign_study_still_raises(ctx):
    """Upsert never overwrites a value contributed by another study: a
    different study writing the same global slot still raises the cross-study
    conflict, so one study cannot clobber another's contribution."""
    bs_idx = await _create_biosample_with_link(ctx)
    second_study_idx = await _create_second_study_and_link_biosample(ctx, bs_idx)
    gf_idx = await _seed_global(ctx, FieldDataType.TEXT, "upsert_foreign")

    # ctx's study contributes the slot value.
    await _commit_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        gf_idx=gf_idx,
        display_name=unique_field_name("upsert_foreign_a"),
        data_type=FieldDataType.TEXT,
        value="owned",
    )

    # The second study attempts to overwrite via its own field; even under
    # upsert this is a foreign contribution and must raise, not overwrite.
    with pytest.raises(ConflictingValueDifferentStudyError):
        await _commit_write(
            ctx,
            bs_idx=bs_idx,
            study_idx=second_study_idx,
            gf_idx=gf_idx,
            display_name=unique_field_name("upsert_foreign_b"),
            data_type=FieldDataType.TEXT,
            value="stolen",
            on_conflict="upsert",
        )

    # The owning study's value is intact.
    row = await ctx["pool"].fetchrow(
        "SELECT value_text FROM qiita.biosample_metadata"
        " WHERE biosample_idx = $1 AND global_field_idx = $2",
        bs_idx,
        gf_idx,
    )
    assert row["value_text"] == "owned"


async def test_write_global_metadata_or_diagnose_upsert_prep_sample_spec(postgres_pool):
    """Upsert drives PREP_SAMPLE_METADATA_SPEC too: a same-study re-write of a
    different value overwrites the prep_sample_metadata row in place. Pattern 1
    (transaction-rollback); mirrors the raise-mode prep sanity test."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            token = secrets.token_hex(4)
            principal_idx = await conn.fetchval(
                "INSERT INTO qiita.principal (display_name, created_by_idx)"
                " VALUES ($1, $2) RETURNING idx",
                f"ps-{token}",
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                principal_idx,
                f"ps-{token}@test.local",
            )
            study_idx = await conn.fetchval(
                "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
                " VALUES ($1, $2, $1) RETURNING idx",
                principal_idx,
                f"ps-{token}",
            )
            biosample_idx = await conn.fetchval(
                "INSERT INTO qiita.biosample (owner_idx, created_by_idx)"
                " VALUES ($1, $1) RETURNING idx",
                principal_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.biosample_to_study"
                " (biosample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                biosample_idx,
                study_idx,
                principal_idx,
            )
            protocol_idx = await conn.fetchval(
                "SELECT idx FROM qiita.prep_protocol WHERE name = 'short_read_metagenomics'",
            )
            prep_sample_idx = await conn.fetchval(
                "INSERT INTO qiita.prep_sample"
                "  (biosample_idx, owner_idx, prep_protocol_idx,"
                "   processing_kind, created_by_idx)"
                " VALUES ($1, $2, $3, 'sequenced'::qiita.processing_kind, $2)"
                " RETURNING idx",
                biosample_idx,
                principal_idx,
                protocol_idx,
            )
            await conn.execute(
                "INSERT INTO qiita.prep_sample_to_study"
                " (prep_sample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
                prep_sample_idx,
                study_idx,
                principal_idx,
            )
            gf_idx = await conn.fetchval(
                "INSERT INTO qiita.prep_sample_global_field"
                "  (internal_name, display_name, data_type, created_by_idx)"
                " VALUES ($1, $2, 'text', $3) RETURNING idx",
                f"gf_{token}",
                f"GF {token}",
                principal_idx,
            )
            display_name = f"PS Field {token}"

            first = await write_global_metadata_or_diagnose(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=prep_sample_idx,
                study_idx=study_idx,
                global_field_idx=gf_idx,
                display_name=display_name,
                data_type=FieldDataType.TEXT,
                value="prep_v1",
                caller_idx=principal_idx,
            )
            second = await write_global_metadata_or_diagnose(
                conn,
                spec=PREP_SAMPLE_METADATA_SPEC,
                entity_idx=prep_sample_idx,
                study_idx=study_idx,
                global_field_idx=gf_idx,
                display_name=display_name,
                data_type=FieldDataType.TEXT,
                value="prep_v2",
                caller_idx=principal_idx,
                on_conflict="upsert",
            )

            assert second.outcome == FieldWriteOutcome.UPDATED
            assert second.metadata_idx == first.metadata_idx
            value_text = await conn.fetchval(
                "SELECT value_text FROM qiita.prep_sample_metadata WHERE idx = $1",
                first.metadata_idx,
            )
            assert value_text == "prep_v2"
        finally:
            await tr.rollback()


# ---------------------------------------------------------------------------
# Idempotent upsert (on_conflict="upsert") — local path
# ---------------------------------------------------------------------------


async def test_write_local_metadata_or_diagnose_upsert_same_value_unchanged(ctx):
    """A same-study re-write of the same local value is a no-op reported
    UNCHANGED."""
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_upsert_same")

    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )
    second = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UNCHANGED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] == "v1"
    assert row["global_field_idx"] is None


@pytest.mark.parametrize(
    "data_type, first_value, second_value",
    [
        (FieldDataType.TEXT, "v1", "v2"),
        # False first: the falsy value is the one INSERTed and compared, where a
        # value mistaken for absent would trip the exactly-one-value CHECK.
        (FieldDataType.BOOLEAN, False, True),
    ],
    ids=["text", "boolean"],
)
async def test_write_local_metadata_or_diagnose_upsert_different_value_updates(
    ctx, data_type, first_value, second_value
):
    """A same-study re-write of a different local value overwrites the row in
    place and reports UPDATED; the field stays purely-local."""
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("local_upsert_diff")

    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=data_type,
        value=first_value,
    )
    second = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=data_type,
        value=second_value,
        on_conflict="upsert",
    )

    assert second.outcome == FieldWriteOutcome.UPDATED
    assert second.metadata_idx == first.metadata_idx
    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row[GLOBAL_METADATA_VALUE_COLUMN[data_type]] == second_value
    assert row["global_field_idx"] is None


# ---------------------------------------------------------------------------
# _update_metadata (direct): kind-change column clearing + vanished-row race
# ---------------------------------------------------------------------------


async def test__update_metadata_kind_change_clears_old_column(ctx):
    """A kind-changing overwrite (typed -> missing-reason) NULLs the old typed
    column and populates value_missing_reason_idx in one statement, so the
    exactly-one-value CHECK still holds."""
    bs_idx = await _create_biosample_with_link(ctx)
    display_name = unique_field_name("upd_kind")
    reason_name = f"nc_{secrets.token_hex(4)}"
    reason_idx = await _seed_missing_value_reason(ctx, reason_name)

    first = await _commit_local_write(
        ctx,
        bs_idx=bs_idx,
        study_idx=ctx["study_idx"],
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        value="v1",
    )
    # The existing row populates value_text; the overwrite is a missing-reason.
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _update_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            metadata_idx=first.metadata_idx,
            data_type=FieldDataType.TEXT,
            value=MissingReasonRef(idx=reason_idx, name=reason_name),
            existing_value_column="value_text",
        )

    row = await _fetch_metadata_row(ctx["pool"], first.metadata_idx)
    assert row["value_text"] is None
    assert row["value_missing_reason_idx"] == reason_idx


async def test__update_metadata_raises_transient_write_race_on_missing_row(ctx):
    """When the target row has already vanished (a concurrent delete won the
    race), the UPDATE matches nothing and _update_metadata signals a retry."""
    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(TransientWriteRaceError):
            await _update_metadata(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                metadata_idx=987654321,
                data_type=FieldDataType.TEXT,
                value="x",
                existing_value_column="value_text",
            )


# ---------------------------------------------------------------------------
# create_study_field (parametrized over both specs)
# ---------------------------------------------------------------------------


async def _fetch_raw_study_field(ctx, *, spec, idx: int) -> dict:
    """Read the raw *_study_field columns for idx, aliasing the entity-specific
    global FK column to a stable name so the assertion is spec-independent.
    """
    row = await ctx["pool"].fetchrow(
        f"SELECT study_idx, {spec.study_field_global_fk_column} AS global_field_idx,"
        f" display_name, description, data_type, required,"
        f" terminology_idx, tier_override, created_by_idx"
        f" FROM {spec.study_field_table} WHERE idx = $1",
        idx,
    )
    return dict(row)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_local(ctx, spec):
    """Tests the case where create_study_field mints a purely-local field,
    leaving the global FK NULL.
    """
    display_name = f"Local {secrets.token_hex(4)}"
    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )

    actual = await _fetch_raw_study_field(ctx, spec=spec, idx=idx)
    expected = {
        "study_idx": ctx["study_idx"],
        "global_field_idx": None,
        "display_name": display_name,
        "description": None,
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "created_by_idx": ctx["principal_idx"],
    }
    assert actual == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_globally_linked(ctx, spec):
    """Tests the case where create_study_field mints a globally-linked field:
    the row populates the global FK and leaves every inherited column NULL.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Linked {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"gl_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TEXT,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_idx,
            description="linked field",
        )

    actual = await _fetch_raw_study_field(ctx, spec=spec, idx=idx)
    expected = {
        "study_idx": ctx["study_idx"],
        "global_field_idx": global_idx,
        "display_name": display_name,
        "description": "linked field",
        "data_type": None,
        "required": None,
        "terminology_idx": None,
        "tier_override": None,
        "created_by_idx": ctx["principal_idx"],
    }
    assert actual == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_raise_inherited_kwarg_on_linked(ctx, spec):
    """Tests the case where a globally-linked create is passed an inherited
    column (tier_override): the linked branch rejects it rather than silently
    dropping the value.
    """
    suffix = secrets.token_hex(4)
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"gl_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TEXT,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(ValueError, match="globally-linked study field"):
            await create_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=f"Linked {suffix}",
                created_by_idx=ctx["principal_idx"],
                global_field_idx=global_idx,
                tier_override=Tier.ADMIN,
            )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_raise_already_exists_local(ctx, spec):
    """Tests the case where a purely-local field already occupies
    (study_idx, display_name): strict create raises rather than reusing it.
    """
    display_name = f"Dup Local {secrets.token_hex(4)}"
    existing_idx = await _seed_local_study_field(ctx, spec=spec, display_name=display_name)
    existing_row_sql = f"SELECT * FROM {spec.study_field_table} WHERE idx = $1"
    before = await ctx["pool"].fetchrow(existing_row_sql, existing_idx)

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldAlreadyExistsError) as excinfo:
            await create_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
                data_type=FieldDataType.TEXT,
            )
    assert excinfo.value.entity_kind == spec.entity_kind
    assert excinfo.value.study_idx == ctx["study_idx"]
    assert excinfo.value.display_name == display_name
    # The raise left the pre-existing row untouched.
    after = await ctx["pool"].fetchrow(existing_row_sql, existing_idx)
    assert dict(after) == dict(before)


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_raise_already_exists_linked(ctx, spec):
    """Tests the case where a globally-linked field already exists with
    the name and a second create is attempted with the same name and same global link;
    this raises AlreadyExists rather than returning the existing row.
    Trying to link the same name to a different global would instead raise
    StudyFieldConflictError.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Dup Linked {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"dl_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TEXT,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_idx,
        )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldAlreadyExistsError):
            await create_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
                global_field_idx=global_idx,
            )


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_raise_conflict_on_different_global(ctx, spec):
    """Tests the case where a field linked to one global already occupies the
    name and a second create tries to link the same name to a *different* global:
    StudyFieldConflictError propagates, not AlreadyExists.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Diff Global {suffix}"
    global_a = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"da_{suffix}",
        display_name=f"Global A {suffix}",
        data_type=FieldDataType.TEXT,
    )
    global_b = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"db_{suffix}",
        display_name=f"Global B {suffix}",
        data_type=FieldDataType.TEXT,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_a,
        )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await create_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
                global_field_idx=global_b,
            )
    assert excinfo.value.found_global_field_idx == global_a
    assert excinfo.value.expected_global_field_idx == global_b


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_raise_conflict_on_local_shadow(ctx, spec):
    """Tests the case where a purely-local field shadows the name a linked
    create targets: StudyFieldConflictError propagates from the primitive.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Shadow {suffix}"
    await _seed_local_study_field(ctx, spec=spec, display_name=display_name)
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"sh_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.TEXT,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        with pytest.raises(StudyFieldConflictError) as excinfo:
            await create_study_field(
                conn,
                spec=spec,
                study_idx=ctx["study_idx"],
                display_name=display_name,
                created_by_idx=ctx["principal_idx"],
                global_field_idx=global_idx,
            )
    assert excinfo.value.found_global_field_idx is None
    assert excinfo.value.expected_global_field_idx == global_idx


# ---------------------------------------------------------------------------
# fetch_study_field (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_field_local(ctx, spec):
    """Tests the case where fetch_study_field reads back a purely-local field:
    the row carries its own data_type / required and a NULL global FK.
    """
    display_name = f"Fetch Local {secrets.token_hex(4)}"
    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.NUMERIC,
        )

    row = await fetch_study_field(ctx["pool"], spec=spec, idx=idx)
    expected = {
        "idx": idx,
        "study_idx": ctx["study_idx"],
        spec.study_field_global_fk_column: None,
        "display_name": display_name,
        "description": None,
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "unique_in_study": False,
        "created_by_idx": ctx["principal_idx"],
        # created_at is DB-assigned; copy it from the actual row.
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_field_globally_linked_inherits(ctx, spec):
    """Tests the case where fetch_study_field reads back a globally-linked
    field: data_type / required are COALESCEd from the global-field row even
    though the study-field columns are NULL.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Fetch Linked {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"fl_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.NUMERIC,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_idx,
        )

    row = await fetch_study_field(ctx["pool"], spec=spec, idx=idx)
    expected = {
        "idx": idx,
        "study_idx": ctx["study_idx"],
        spec.study_field_global_fk_column: global_idx,
        "display_name": display_name,
        "description": None,
        # data_type / required inherited from the global row via COALESCE.
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "unique_in_study": False,
        "created_by_idx": ctx["principal_idx"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }
    assert dict(row) == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_field_returns_none_when_missing(ctx, spec):
    """Tests the case where the idx matches no row: fetch returns None."""
    result = await fetch_study_field(ctx["pool"], spec=spec, idx=987654321)
    assert result is None


async def test_fetch_study_field_for_update_outside_transaction_raises(ctx):
    """Tests the case where for_update is asked for on a bare connection: the
    guard raises rather than taking a row lock the ending statement immediately
    releases, which would leave the caller unprotected and unaware of it.

    Unparametrized: the guard runs before any SQL, so the spec it would have
    read the row through is not part of what fails.
    """
    async with ctx["pool"].acquire() as conn:
        with pytest.raises(RuntimeError, match="transaction"):
            await fetch_study_field(
                conn, spec=BIOSAMPLE_METADATA_SPEC, idx=987654321, for_update=True
            )


# ---------------------------------------------------------------------------
# create_study_field_and_read_back (spec-parameterized over both entities)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_create_study_field_and_read_back_globally_linked(ctx, spec):
    """Tests the case where the create is globally linked: the returned Record
    carries the resolved column values, with data_type / required COALESCEd
    from the global-field row that the stored study-field columns leave NULL.
    """
    suffix = secrets.token_hex(4)
    display_name = f"Created Linked {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"cl_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.NUMERIC,
    )

    async with ctx["pool"].acquire() as conn, conn.transaction():
        record = await create_study_field_and_read_back(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_idx,
            description="linked",
        )

    expected = {
        # Auto-generated; copy actual into expected so the equality confirms
        # presence without pinning the minted idx or the DB-assigned timestamp.
        "idx": record["idx"],
        "created_at": record["created_at"],
        "updated_at": record["updated_at"],
        "study_idx": ctx["study_idx"],
        spec.study_field_global_fk_column: global_idx,
        "display_name": display_name,
        "description": "linked",
        "data_type": FieldDataType.NUMERIC,
        "required": False,
        "terminology_idx": None,
        "tier_override": None,
        "unique_in_study": False,
        "created_by_idx": ctx["principal_idx"],
    }
    assert dict(record) == expected


# ---------------------------------------------------------------------------
# fetch_study_fields_for_study (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_fields_for_study_orders_and_resolves(ctx, spec):
    """Tests the case where a study carries a purely-local and a globally-linked
    field: both come back ordered by display_name, the linked one with
    data_type / required COALESCEd from its global-field row.
    """
    suffix = secrets.token_hex(4)
    # Prefixes fix the sort order independently of insertion order.
    local_name = f"AAA Local {suffix}"
    linked_name = f"ZZZ Linked {suffix}"
    global_idx = await _seed_global_field(
        ctx,
        spec=spec,
        internal_name=f"lfs_{suffix}",
        display_name=f"Global {suffix}",
        data_type=FieldDataType.NUMERIC,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        linked_idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=linked_name,
            created_by_idx=ctx["principal_idx"],
            global_field_idx=global_idx,
        )
        local_idx = await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=local_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    rows = await fetch_study_fields_for_study(ctx["pool"], spec=spec, study_idx=ctx["study_idx"])
    expected = [
        {
            "idx": local_idx,
            "study_idx": ctx["study_idx"],
            spec.study_field_global_fk_column: None,
            "display_name": local_name,
            "description": None,
            "data_type": FieldDataType.TEXT,
            "required": False,
            "terminology_idx": None,
            "tier_override": None,
            "unique_in_study": False,
            "created_by_idx": ctx["principal_idx"],
            # created_at is DB-assigned; copy it from the actual row.
            "created_at": rows[0]["created_at"],
            "updated_at": rows[0]["updated_at"],
        },
        {
            "idx": linked_idx,
            "study_idx": ctx["study_idx"],
            spec.study_field_global_fk_column: global_idx,
            "display_name": linked_name,
            "description": None,
            "data_type": FieldDataType.NUMERIC,
            "required": False,
            "terminology_idx": None,
            "tier_override": None,
            "unique_in_study": False,
            "created_by_idx": ctx["principal_idx"],
            "created_at": rows[1]["created_at"],
            "updated_at": rows[1]["updated_at"],
        },
    ]
    assert [dict(row) for row in rows] == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_fields_for_study_no_fields_empty(ctx, spec):
    """Tests the case where the study carries no fields of the entity's kind:
    the read yields an empty list rather than raising.
    """
    rows = await fetch_study_fields_for_study(ctx["pool"], spec=spec, study_idx=ctx["study_idx"])
    assert rows == []


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_study_fields_for_study_scoped_to_study(ctx, spec):
    """Tests the case where a field exists on a different study: the read is
    scoped to the requested study_idx and excludes it.
    """
    display_name = f"Scoped {secrets.token_hex(4)}"
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await create_study_field(
            conn,
            spec=spec,
            study_idx=ctx["study_idx"],
            display_name=display_name,
            created_by_idx=ctx["principal_idx"],
            data_type=FieldDataType.TEXT,
        )

    other_study_idx = await ctx["pool"].fetchval(
        "SELECT COALESCE(MAX(idx), 0) + 100000 FROM qiita.study"
    )
    rows = await fetch_study_fields_for_study(ctx["pool"], spec=spec, study_idx=other_study_idx)
    assert rows == []


# ---------------------------------------------------------------------------
# fetch_global_fields (parametrized over both specs)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_global_fields_orders_by_internal_name(ctx, spec):
    """Tests the case where the registry holds the seeded rows: the read returns
    every stored column of every row, ordered by internal_name rather than by
    insertion order.
    """
    # Prefixes fix the sort order independently of insertion order.
    suffix = secrets.token_hex(4)
    later = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.TEXT, internal_name=f"zzz_{suffix}"
    )
    earlier = await _seed_global_field_for_spec(
        ctx, spec, FieldDataType.NUMERIC, internal_name=f"aaa_{suffix}"
    )

    rows = await fetch_global_fields(ctx["pool"], spec=spec)

    seeded = [dict(row) for row in rows if row["idx"] in {earlier.idx, later.idx}]
    expected = [
        {
            "idx": earlier.idx,
            "internal_name": f"aaa_{suffix}",
            "display_name": earlier.display_name,
            "description": None,
            "data_type": FieldDataType.NUMERIC,
            "default_tier": Tier.PUBLIC,
            "required": False,
            "terminology_idx": None,
            "created_by_idx": ctx["principal_idx"],
            "created_at": seeded[0]["created_at"],
        },
        {
            "idx": later.idx,
            "internal_name": f"zzz_{suffix}",
            "display_name": later.display_name,
            "description": None,
            "data_type": FieldDataType.TEXT,
            "default_tier": Tier.PUBLIC,
            "required": False,
            "terminology_idx": None,
            "created_by_idx": ctx["principal_idx"],
            "created_at": seeded[1]["created_at"],
        },
    ]
    assert seeded == expected


# ---------------------------------------------------------------------------
# fetch_biosample_checklist_requirements
# ---------------------------------------------------------------------------


async def test_fetch_biosample_checklist_requirements(postgres_pool):
    """Tests the case where a checklist requires fields with and without units:
    every seeded requirement comes back, each paired with the biosample field
    supplying its value, and only the fields that declare a unit carry one."""
    checklist_idx = await fetch_metadata_checklist_idx_by_name(postgres_pool, "ERC000024")

    result = await fetch_biosample_checklist_requirements(
        postgres_pool, metadata_checklist_idx=checklist_idx
    )

    expected = {
        ChecklistRequirementRow(
            checklist_field_name="collection date",
            internal_name="collection_date",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="geographic location (country and/or sea)",
            internal_name="geographic_location_country_or_sea",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="geographic location (latitude)",
            internal_name="geographic_location_latitude",
            unit="DD",
        ),
        ChecklistRequirementRow(
            checklist_field_name="geographic location (longitude)",
            internal_name="geographic_location_longitude",
            unit="DD",
        ),
        ChecklistRequirementRow(
            checklist_field_name="broad-scale environmental context",
            internal_name="broad_scale_environmental_context_verbatim",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="local environmental context",
            internal_name="local_environmental_context_verbatim",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="environmental medium",
            internal_name="environmental_medium_verbatim",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="depth",
            internal_name="depth_m",
            unit="m",
        ),
    }
    assert set(result) == expected


async def test_fetch_biosample_checklist_requirements_root_checklist(postgres_pool):
    """Tests the case where the checklist is the root one: it requires only its
    own two fields, and none of the descendants' are returned -- the parent link
    records lineage, not an inherited field set."""
    checklist_idx = await fetch_metadata_checklist_idx_by_name(postgres_pool, "ERC000011")

    result = await fetch_biosample_checklist_requirements(
        postgres_pool, metadata_checklist_idx=checklist_idx
    )

    expected = {
        ChecklistRequirementRow(
            checklist_field_name="collection date",
            internal_name="collection_date",
            unit=None,
        ),
        ChecklistRequirementRow(
            checklist_field_name="geographic location (country and/or sea)",
            internal_name="geographic_location_country_or_sea",
            unit=None,
        ),
    }
    assert set(result) == expected


async def test_fetch_biosample_checklist_requirements_excludes_prep_sample(postgres_pool):
    """Tests the case where a checklist carries a prep-sample-side requirement
    alongside its biosample ones: only the biosample-side rows come back, so a
    prep-sample row cannot reach a caller asking for biosample fields."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            # Pattern 1: nothing commits. No migration seeds a prep-sample-side
            # requirement, so the row the filter excludes has to be made here.
            checklist_idx = await fetch_metadata_checklist_idx_by_name(conn, "ERC000011")
            prep_field_idx = await conn.fetchval(
                "SELECT idx FROM qiita.prep_sample_global_field ORDER BY idx LIMIT 1"
            )
            assert prep_field_idx is not None, "no prep-sample global field to bind"
            checklist_field_idx = await conn.fetchval(
                "INSERT INTO qiita.checklist_field (name) VALUES ($1) RETURNING idx",
                f"probe prep field {secrets.token_hex(4)}",
            )
            await conn.execute(
                "INSERT INTO qiita.metadata_checklist_requirement"
                " (metadata_checklist_idx, prep_sample_global_field_idx,"
                "  checklist_field_idx)"
                " VALUES ($1, $2, $3)",
                checklist_idx,
                prep_field_idx,
                checklist_field_idx,
            )

            result = await fetch_biosample_checklist_requirements(
                conn, metadata_checklist_idx=checklist_idx
            )

            expected = {
                ChecklistRequirementRow(
                    checklist_field_name="collection date",
                    internal_name="collection_date",
                    unit=None,
                ),
                ChecklistRequirementRow(
                    checklist_field_name="geographic location (country and/or sea)",
                    internal_name="geographic_location_country_or_sea",
                    unit=None,
                ),
            }
            assert set(result) == expected
        finally:
            await tr.rollback()


async def test_fetch_biosample_checklist_requirements_none_on_biosample_side(postgres_pool):
    """Tests the case where the checklist exists but requires nothing of the
    biosample: the read returns empty rather than raising, which is what
    separates it from an idx matching no checklist at all."""
    async with postgres_pool.acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            # Pattern 1: nothing commits. Every seeded checklist has biosample
            # requirements, so a bare one has to be made here.
            bare_idx = await conn.fetchval(
                "INSERT INTO qiita.metadata_checklist (name) VALUES ($1) RETURNING idx",
                f"PROBE{secrets.token_hex(4)}",
            )

            result = await fetch_biosample_checklist_requirements(
                conn, metadata_checklist_idx=bare_idx
            )

            assert result == []
        finally:
            await tr.rollback()


async def test_fetch_biosample_checklist_requirements_unknown_checklist(postgres_pool):
    """Tests the case where the idx matches no checklist: the read raises rather
    than returning empty, so an empty list cannot be mistaken for a checklist
    that exists and happens to require nothing."""
    known_idx = await fetch_metadata_checklist_idx_by_name(postgres_pool, "ERC000014")
    unknown_idx = -known_idx

    with pytest.raises(MetadataChecklistUnknownError) as exc_info:
        await fetch_biosample_checklist_requirements(
            postgres_pool, metadata_checklist_idx=unknown_idx
        )

    assert exc_info.value.identifier == unknown_idx


# ---------------------------------------------------------------------------
# fetch_entity_idxs_by_unique_field_values (spec-parameterized over both entities)
# ---------------------------------------------------------------------------


async def _seed_unique_value(ctx, spec, *, suffix, value):
    """Seed a linked entity carrying `value` through a unique_in_study text
    field. Returns (field_idx, entity_idx).

    The value is written before the policy is switched on, so the propagation
    trigger is what stamps the metadata row's denormalized flag -- the same
    path a real study takes when it declares an existing field unique.
    """
    field_idx = await _create_plain_field(ctx, spec, suffix=suffix)
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    await _write_value(
        ctx,
        spec,
        entity_idx=entity_idx,
        field_idx=field_idx,
        data_type=FieldDataType.TEXT,
        value=value,
    )
    await _set_unique_in_study(ctx, spec, field_idx, True)
    return field_idx, entity_idx


async def _fetch_unique(ctx, spec, field_idx, values, tiers=ADMIN_EVERYWHERE):
    """Run the batched unique-field fetch on its own connection."""
    async with ctx["pool"].acquire() as conn:
        found = await fetch_entity_idxs_by_unique_field_values(
            conn,
            spec=spec,
            study_field_idx=field_idx,
            data_type=FieldDataType.TEXT,
            values=values,
            tiers=tiers,
        )
    return found


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_idxs_by_unique_field_values(ctx, spec):
    """Tests the case where a unique_in_study field carries several of the
    values on different entities: each hit maps to its own entity's idx, and a
    value that no entity carries through the field is absent from the result.
    """
    field_idx, first_entity = await _seed_unique_value(
        ctx, spec, suffix="uniq-hit", value="Sample 1"
    )
    second_entity = await _create_linked_entity_for_spec(ctx, spec)
    await _write_value(
        ctx,
        spec,
        entity_idx=second_entity,
        field_idx=field_idx,
        data_type=FieldDataType.TEXT,
        value="Sample 2",
    )

    found = await _fetch_unique(ctx, spec, field_idx, ["Sample 1", "Sample 2", "Sample 3"])

    expected = {"Sample 1": first_entity, "Sample 2": second_entity}
    assert found == expected


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_idxs_by_unique_field_values_hidden_omitted(ctx, spec):
    """Tests the case where the matching value sits above the caller's tier: it
    is absent from the result, exactly as a value that no entity carries, so the
    lookup cannot confirm a hidden value; a caller at the field's tier finds it.
    """
    field_idx, entity_idx = await _seed_unique_value(
        ctx, spec, suffix="uniq-hidden", value="Sample 1"
    )
    await ctx["pool"].execute(
        f"UPDATE {spec.study_field_table} SET tier_override = $2::qiita.tier WHERE idx = $1",
        field_idx,
        Tier.ADMIN,
    )
    member = CallerMetadataTiers(study_tiers={ctx["study_idx"]: Tier.MEMBER}, default=Tier.PUBLIC)

    hidden = await _fetch_unique(ctx, spec, field_idx, ["Sample 1"], tiers=member)
    shown = await _fetch_unique(ctx, spec, field_idx, ["Sample 1"])

    assert (hidden, shown) == ({}, {"Sample 1": entity_idx})


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_idxs_by_unique_field_values_not_unique_empty(ctx, spec):
    """Tests the case where the field does not declare unique_in_study: every
    metadata row under it carries the flag false, so the query's own
    unique_in_study term filters them all out and the result is empty rather
    than an arbitrary match.

    Without the term the same call would return the entity, so a caller that
    skipped the flag check would act on a value that may repeat.
    """
    field_idx = await _create_plain_field(ctx, spec, suffix="uniq-unflagged")
    entity_idx = await _create_linked_entity_for_spec(ctx, spec)
    await _write_value(
        ctx,
        spec,
        entity_idx=entity_idx,
        field_idx=field_idx,
        data_type=FieldDataType.TEXT,
        value="Sample 1",
    )

    found = await _fetch_unique(ctx, spec, field_idx, ["Sample 1"])

    assert found == {}


@pytest.mark.parametrize(
    "spec",
    [BIOSAMPLE_METADATA_SPEC, PREP_SAMPLE_METADATA_SPEC],
    ids=["biosample", "prep_sample"],
)
async def test_fetch_entity_idxs_by_unique_field_values_scoped_to_its_field(ctx, spec):
    """Tests the case where two unique_in_study fields in the same study carry
    the same value: each resolves only through its own field, so naming the
    field is what scopes the search and no study_idx term is needed.
    """
    first_field, first_entity = await _seed_unique_value(
        ctx, spec, suffix="uniq-scope-a", value="Shared"
    )
    second_field, second_entity = await _seed_unique_value(
        ctx, spec, suffix="uniq-scope-b", value="Shared"
    )

    via_first = await _fetch_unique(ctx, spec, first_field, ["Shared"])
    via_second = await _fetch_unique(ctx, spec, second_field, ["Shared"])

    assert (via_first, via_second) == ({"Shared": first_entity}, {"Shared": second_entity})


# ---------------------------------------------------------------------------
# Coordinate degree bound through preflight_sample_metadata
# ---------------------------------------------------------------------------


async def test_biosample_coordinate_bounds_name_seeded_numeric_globals(ctx):
    """Tests the case where a bound's internal_name drifts from the seeded
    global: the bound would silently never fire, so each must name a NUMERIC
    biosample global.
    """
    rows = await ctx["pool"].fetch(
        "SELECT internal_name, data_type FROM qiita.biosample_global_field"
        " WHERE internal_name = ANY($1::text[])",
        list(BIOSAMPLE_COORDINATE_DEGREE_BOUNDS),
    )
    assert {r["internal_name"]: r["data_type"] for r in rows} == dict.fromkeys(
        BIOSAMPLE_COORDINATE_DEGREE_BOUNDS, FieldDataType.NUMERIC.value
    )


async def _latitude_alias(ctx) -> str:
    """A study-local field under a new display name, linked to the latitude global."""
    alias = unique_field_name()
    global_field_idx = await ctx["pool"].fetchval(
        "SELECT idx FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE,
    )
    async with ctx["pool"].acquire() as conn, conn.transaction():
        await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=ctx["study_idx"],
            global_field_idx=global_field_idx,
            display_name=alias,
            created_by_idx=ctx["principal_idx"],
        )
    return alias


@pytest.mark.parametrize("keyed_by", ["display_name", "internal_name", "alias"])
async def test_preflight_sample_metadata_bounds_latitude_however_keyed(ctx, keyed_by):
    """Tests the case where a latitude past 90 reaches the global latitude by its
    display name, by its internal_name, or through a study-local alias: the
    bound follows the resolved global, so every route rejects it.
    """
    key = {
        "display_name": BIOSAMPLE_DISPLAY_GEOGRAPHIC_LOCATION_LATITUDE,
        "internal_name": BIOSAMPLE_FIELD_GEOGRAPHIC_LOCATION_LATITUDE,
        "alias": await _latitude_alias(ctx) if keyed_by == "alias" else None,
    }[keyed_by]

    async with ctx["pool"].acquire() as conn:
        with pytest.raises(MetadataParseError) as excinfo:
            await preflight_sample_metadata(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=ctx["study_idx"],
                metadata={key: "200"},
                allow_local=True,
                global_internal_names=keyed_by == "internal_name",
                tiers=ADMIN_EVERYWHERE,
            )

    assert excinfo.value.field_key == key
    assert "degrees" in excinfo.value.reason
