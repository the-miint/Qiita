"""DB-tier checks of the pre-flight control templates in `control_types.yml`
and of the `control_source` global field a created control carries."""

import uuid

import pytest
from qiita_common.control_types import load_preflight_control_templates
from qiita_common.models import (
    BIOSAMPLE_FIELD_CONTROL_SOURCE,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    BIOSAMPLE_FIELD_TAXON_ID,
    FieldDataType,
    Tier,
)

from qiita_control_plane.repositories._sample_helpers import (
    fetch_biosample_checklist_requirements,
    fetch_metadata_checklist_idx_by_name,
)
from qiita_control_plane.repositories.biosample import (
    BiosampleImportResult,
    import_biosample_from_owner_biosample_id,
)
from qiita_control_plane.testing.db_seeds import seed_study, seed_user_principal
from qiita_control_plane.testing.tiers import ADMIN_EVERYWHERE

pytestmark = pytest.mark.db

_TEMPLATES = load_preflight_control_templates()


@pytest.mark.parametrize("preflight_sample_type", sorted(_TEMPLATES))
async def test_load_preflight_control_templates_cover_checklist(
    postgres_pool, preflight_sample_type
):
    """Tests the case where a template's checklist is read from the database:
    it exists, and the template supplies every biosample field it requires plus
    the taxon_id ENA needs; qiita_sample_type comes from the term key."""
    template = _TEMPLATES[preflight_sample_type]
    checklist_idx = await fetch_metadata_checklist_idx_by_name(
        postgres_pool, template.metadata_checklist
    )
    requirements = await fetch_biosample_checklist_requirements(
        postgres_pool, metadata_checklist_idx=checklist_idx
    )

    # Every required field, plus taxon_id, must be supplied by the template
    needed = {r.internal_name for r in requirements} | {BIOSAMPLE_FIELD_TAXON_ID}
    supplied = set(template.fixed_metadata) | {BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE}
    assert needed - supplied == set()


@pytest.mark.parametrize("preflight_sample_type", sorted(_TEMPLATES))
async def test_load_preflight_control_templates_create_biosample(
    postgres_pool, preflight_sample_type
):
    """Tests the case where a biosample is created from a template the way a
    new control is: every value is accepted by the write path. Rolled back."""
    template = _TEMPLATES[preflight_sample_type]
    metadata = {
        **template.fixed_metadata,
        BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE: template.qiita_sample_type_term_id,
        BIOSAMPLE_FIELD_CONTROL_SOURCE: "preflight_sha256=0;input_sample_idx=1;run=R;plate=P",
    }

    async with postgres_pool.acquire() as conn:
        transaction = conn.transaction()
        await transaction.start()
        try:
            # Seed the caller and study inside the transaction so nothing persists
            caller_idx = await seed_user_principal(conn, prefix="ctdb", suffix="caller")
            study_idx = await seed_study(conn, owner_idx=caller_idx, title="control templates")
            checklist_idx = await fetch_metadata_checklist_idx_by_name(
                conn, template.metadata_checklist
            )
            result = await import_biosample_from_owner_biosample_id(
                conn,
                primary_study_idx=study_idx,
                owner_idx=caller_idx,
                owner_biosample_id_field_name="constructed_sample_name",
                owner_biosample_id_value=str(uuid.uuid4()),
                caller_idx=caller_idx,
                metadata=metadata,
                tiers=ADMIN_EVERYWHERE,
                metadata_checklist_idx=checklist_idx,
                global_internal_names=True,
            )
        finally:
            await transaction.rollback()

    expected = BiosampleImportResult(
        biosample_idx=result.biosample_idx,
        owner_id_biosample_study_field_idx=result.owner_id_biosample_study_field_idx,
        owner_id_biosample_study_field_created=True,
        deferred_metadata=None,
    )
    assert result == expected


async def test_control_source_global_field(postgres_pool):
    """Tests the case where the control_source field is read back: it is a
    text field, readable at the admin tier only, and not required."""
    row = await postgres_pool.fetchrow(
        "SELECT data_type::text, default_tier::text, required"
        " FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_CONTROL_SOURCE,
    )

    actual = None if row is None else dict(row)
    expected = {
        "data_type": FieldDataType.TEXT,
        "default_tier": Tier.ADMIN,
        "required": False,
    }
    assert actual == expected
