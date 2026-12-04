"""DB-tier checks of the preflight control templates in `control_types.yml`
and of the `control_source` global field a created control carries."""

import pytest
from qiita_common.control_types import load_preflight_control_templates
from qiita_common.models import (
    BIOSAMPLE_FIELD_CONTROL_SOURCE,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    BIOSAMPLE_FIELD_TAXON_ID,
    FieldDataType,
    Tier,
)
from run_preflight import InputSampleIdentifiers, InputSampleIdentity

from qiita_control_plane.preflight_presubmit import (
    ControlBiosampleToCreate,
    _create_control_biosample,
)
from qiita_control_plane.repositories._sample_helpers import (
    fetch_biosample_checklist_requirements,
    fetch_metadata_checklist_idx_by_name,
)
from qiita_control_plane.repositories.biosample import fetch_biosamples_by_idxs
from qiita_control_plane.testing.db_seeds import seed_study, seed_user_principal
from qiita_control_plane.testing.postgres import rolled_back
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
    """Tests the case where a control biosample is created from a template:
    every value is accepted by the write path, and the biosample carries the
    template's checklist. Rolled back."""
    template = _TEMPLATES[preflight_sample_type]
    identity = InputSampleIdentity(
        input_sample_idx=1,
        sample_name=None,
        sample_type=preflight_sample_type,
        biosample=InputSampleIdentifiers(None, None, None, None),
        primary_project_idx=1,
        secondary_project_idxs=(),
        effective_do_not_use=False,
        locator="input_sample_idx=1;run=R;plate=P",
    )

    async with rolled_back(postgres_pool) as conn:
        # Seed the caller and study inside the transaction so nothing persists
        caller_idx = await seed_user_principal(conn, prefix="ctdb", suffix="caller")
        study_idx = await seed_study(conn, owner_idx=caller_idx, title="control templates")
        checklist_idx = await fetch_metadata_checklist_idx_by_name(
            conn, template.metadata_checklist
        )
        control_biosample_to_create = ControlBiosampleToCreate(identity, study_idx, (), template)

        biosample_idx = await _create_control_biosample(
            conn,
            control_biosample_to_create,
            caller_idx=caller_idx,
            tiers=ADMIN_EVERYWHERE,
            preflight_sha256="0",
            metadata_checklist_idx=checklist_idx,
        )
        rows = await fetch_biosamples_by_idxs(conn, [biosample_idx])

    actual = {idx: row["metadata_checklist_name"] for idx, row in rows.items()}
    expected = {biosample_idx: template.metadata_checklist}
    assert actual == expected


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
