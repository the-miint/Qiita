"""Route tests for the study-local field surface that hold for every
sample-family entity alike.

Parameterized over SAMPLE_FIELD_SURFACES so one statement of a behavior covers
both entities' routes; a case that needs one entity's own bindings belongs in
that entity's own module instead.
"""

from decimal import Decimal

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.api_paths import URL_BIOSAMPLE_BY_STUDY
from qiita_common.http_headers import ETAG_HEADER
from qiita_common.models import FieldDataType, Tier
from qiita_common.models.biosample import BIOSAMPLE_DISPLAY_HOST_TAXON_ID

from qiita_control_plane.routes import _helpers as route_helpers
from qiita_control_plane.testing.db_seeds import seed_terminology, set_study_default_tier
from qiita_control_plane.testing.db_teardown import delete_idxs, teardown_entity_graph
from qiita_control_plane.testing.unique_names import unique_field_name

from .conftest import (
    _STUDY_FIELD_MEMBER_FLOOR_AUTHZ,
    SAMPLE_FIELD_SURFACES,
    STUDY_FIELD_CREATE_AUTHZ_CASES,
    _seed_authz_case_study,
    _seed_field_global,
    assert_study_field_authz,
    etag_for_row,
    get_study_field,
    patch_study_field,
    post_study_field,
    seed_sample_with_value,
)

pytestmark = pytest.mark.db

# The two shapes of lock contention a study-field edit answers as transient: a
# wait that ran out, and a tie the database broke by aborting this side.
CONTENTION_ERRORS = [asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError]


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture: route-keyed clients plus a `created` tracker.

    Tracks what outlives the entity sweep: the terminologies and both entities'
    global fields, which the study-local rows point at, plus the studies and
    samples the uniqueness cases seed.
    """
    created: dict = {
        "terminology": [],
        "prep_sample": [],
        "biosample": [],
        "biosample_global_field": [],
        "prep_sample_global_field": [],
        "study": [],
    }
    yield {**role_keyed_clients, "created": created}

    pool = role_keyed_clients["pool"]
    await teardown_entity_graph(
        pool,
        study_idxs=created["study"],
        biosample_idxs=created["biosample"],
        prep_sample_idxs=created["prep_sample"],
    )
    # Global fields outlive the study-local rows that link to them.
    await delete_idxs(pool, "biosample_global_field", created["biosample_global_field"])
    await delete_idxs(pool, "prep_sample_global_field", created["prep_sample_global_field"])
    # Terminologies are referenced by the fields deleted above.
    await delete_idxs(pool, "terminology", created["terminology"])


def _surface_id(surface):
    """Pytest id for the parametrize decorator: the entity's wire idx key."""
    return surface.idx_key.removesuffix("_study_field_idx")


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_create_study_field_accepts_unique_in_study(ctx, surface):
    """Tests the case where a purely-local field of an eligible type is created
    with study-local uniqueness: the flag comes back on the 201 body.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uis-ok"
    )
    display_name = unique_field_name("Local")

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        unique_in_study=True,
    )

    assert resp.status_code == 201, resp.text
    assert resp.json()["unique_in_study"] is True


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_create_study_field_defaults_unique_in_study_false(ctx, surface):
    """Tests the case where a field is created without asking for uniqueness:
    the stored policy is off, and the response says so.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uis-def"
    )

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Local"),
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 201, resp.text
    assert resp.json()["unique_in_study"] is False


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("data_type", ["boolean", "terminology", "numeric", "date"])
async def test_create_study_field_rejects_unique_on_ineligible_type(ctx, surface, data_type):
    """Tests the case where a field of a type that cannot carry the policy asks
    for study-local uniqueness: the wire model refuses it before the database is
    reached, and says which rule was broken rather than reporting a database
    rejection.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uis-inelig"
    )
    # A terminology field is rejected for want of terminology_idx before
    # uniqueness is considered, so supply one to reach the rule under test.
    extra = {}
    if data_type == "terminology":
        extra["terminology_idx"] = await _seed_terminology(ctx)

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Local"),
        data_type=data_type,
        unique_in_study=True,
        **extra,
    )

    assert resp.status_code == 422, resp.text
    assert "unique_in_study requires data_type" in resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_create_study_field_rejects_unique_on_linked_field(ctx, surface):
    """Tests the case where a globally-linked field asks for study-local
    uniqueness: the linked mode refuses it alongside the inherited columns.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uis-linked"
    )

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Linked"),
        **{surface.global_fk_key: 1},
        unique_in_study=True,
    )

    assert resp.status_code == 422, resp.text
    assert "unique_in_study" in resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_list_study_fields_reports_unique_in_study(ctx, surface):
    """Tests the case where a flagged field is read back through the list
    route: the stored policy travels on the read, not just the create.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uis-list"
    )
    display_name = unique_field_name("Local")
    await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        unique_in_study=True,
    )

    resp = await ctx["user"].get(surface.url_template.format(study_idx=study_idx))

    assert resp.status_code == 200, resp.text
    listed = {row["display_name"]: row["unique_in_study"] for row in resp.json()}
    assert listed[display_name] is True


# ===========================================================================
# PATCH /api/v1/study/{study_idx}/{entity}-field/{study_field_idx}
# ===========================================================================


async def _seed_terminology(ctx):
    """Insert a terminology row and return its idx, for a field that needs one."""
    terminology_idx = await seed_terminology(ctx["pool"], name=unique_field_name("Term"))
    ctx["created"]["terminology"].append(terminology_idx)
    return terminology_idx


async def _seed_editable_field(ctx, surface, *, study_idx, data_type=FieldDataType.TEXT, **body):
    """Create one purely-local field on `study_idx` and return its idx."""
    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Editable"),
        data_type=data_type,
        **body,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()[surface.idx_key]


async def _etag(ctx, surface, study_field_idx):
    """The ETag the edit route will compare an If-Match against."""
    table = surface.metadata_spec.study_field_table
    return await etag_for_row(ctx["pool"], table=table, row_idx=study_field_idx)


async def _stored_values(ctx, surface, study_field_idx):
    """Every value stored through one field, as (value_text, value_numeric)
    pairs ordered by row, so an assertion states which column holds the value
    rather than only what the value reads as.
    """
    spec = surface.metadata_spec
    rows = await ctx["pool"].fetch(
        f"SELECT value_text, value_numeric FROM {spec.metadata_table}"
        f" WHERE {spec.study_field_idx_column} = $1 ORDER BY idx",
        study_field_idx,
    )
    return [(row["value_text"], row["value_numeric"]) for row in rows]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("case", STUDY_FIELD_CREATE_AUTHZ_CASES)
async def test_patch_study_field_authz(
    ctx, surface, case, no_biosample_write_client, no_prep_sample_write_client
):
    """Tests the case where each row of the access matrix reaches the edit
    route: the gate matches the create route's, at the same MEMBER floor.
    """
    # Both no-scope clients are async fixtures, so neither can be materialized
    # on demand from inside the test; each is requested and the surface's own
    # binding picks which one this entity's route should be denied by.
    no_scope_client = {
        "no_biosample_write_client": no_biosample_write_client,
        "no_prep_sample_write_client": no_prep_sample_write_client,
    }[surface.no_write_scope_fixture]

    async def send(ctx_, surface_, client, study_idx):
        # The field is seeded by the wet client, which clears the gate on every
        # seeded study; the case's own client is the one being judged. The
        # nonexistent-study row has no field to seed, and the study gate
        # answers before the idx in the path is resolved.
        if case == "nonexistent_study":
            return await patch_study_field(
                surface=surface_,
                client=client,
                study_idx=study_idx,
                study_field_idx=1,
                if_match='"unused"',
                description="edited",
            )
        resp = await post_study_field(
            surface=surface_,
            client=ctx_["wet"],
            study_idx=study_idx,
            display_name=unique_field_name("Authz"),
            data_type=FieldDataType.TEXT,
        )
        assert resp.status_code == 201, resp.text
        field_idx = resp.json()[surface_.idx_key]
        return await patch_study_field(
            surface=surface_,
            client=client,
            study_idx=study_idx,
            study_field_idx=field_idx,
            if_match=await _etag(ctx_, surface_, field_idx),
            description="edited",
        )

    await assert_study_field_authz(
        ctx,
        case=case,
        cases=_STUDY_FIELD_MEMBER_FLOOR_AUTHZ,
        surface=surface,
        no_scope_client=no_scope_client,
        send=send,
        success_status=200,
    )


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_edits_and_returns_new_etag(ctx, surface):
    """Tests the case where a cosmetic edit succeeds: the body reflects the
    change and the ETag moves, so a caller's next If-Match is the new one.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-ok"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)
    before = await _etag(ctx, surface, field_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=before,
        description="edited",
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["description"] == "edited"
    assert resp.headers[ETAG_HEADER] != before
    assert resp.headers[ETAG_HEADER] == await _etag(ctx, surface, field_idx)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_without_if_match_428(ctx, surface):
    """Tests the case where a caller omits If-Match: the edit is refused
    rather than applied without concurrency control.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-428"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=None,
        description="edited",
    )

    assert resp.status_code == 428, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_stale_if_match_412(ctx, surface):
    """Tests the case where a caller's ETag predates someone else's edit: the
    second write is refused instead of silently overwriting the first.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-412"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)
    stale = await _etag(ctx, surface, field_idx)
    first = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=stale,
        description="first",
    )
    assert first.status_code == 200, first.text

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=stale,
        description="second",
    )

    assert resp.status_code == 412, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_enables_unique_in_study(ctx, surface):
    """Tests the case where a study decides after the fact that a field
    identifies its samples: the policy is switched on and reads back.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-uniq"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["unique_in_study"] is True


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("data_type", ["boolean", "numeric", "date"])
async def test_patch_study_field_unique_on_ineligible_type_422(ctx, surface, data_type):
    """Tests the case where uniqueness is asked for on a field whose type cannot
    carry it: the stored type decides, since the body carries no type of its own.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-inelig"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx, data_type=data_type)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 422, resp.text
    assert "requires data_type to be one of" in resp.json()["detail"]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize(
    "attribute,value",
    [("unique_in_study", True), ("required", True), ("data_type", "text")],
)
async def test_patch_study_field_inherited_attribute_on_linked_422(ctx, surface, attribute, value):
    """Tests the case where an attribute the global field owns is set on a
    linked row: it is refused, since the linked row stores none of them.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-linked"
    )
    global_idx = await _seed_field_global(ctx, surface=surface, label="pat")
    created = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Linked"),
        **{surface.global_fk_key: global_idx},
    )
    assert created.status_code == 201, created.text
    field_idx = created.json()[surface.idx_key]

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        **{attribute: value},
    )

    assert resp.status_code == 422, resp.text
    assert "linked to a global field" in resp.json()["detail"]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_display_name_collision_409(ctx, surface):
    """Tests the case where a rename takes a name another field on the study
    already holds: the study's field names stay distinct.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-dup"
    )
    taken = unique_field_name("Taken")
    first = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=taken,
        data_type=FieldDataType.TEXT,
    )
    assert first.status_code == 201, first.text
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        display_name=taken,
    )

    assert resp.status_code == 409, resp.text
    assert "already exists on this study" in resp.json()["detail"]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_from_another_study_404(ctx, surface):
    """Tests the case where the field exists but belongs to a different study:
    the answer is 404, not 403, so it does not confirm the field elsewhere.
    """
    owning_study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-own"
    )
    other_study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-other"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=owning_study_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=other_study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        description="edited",
    )

    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_absent_404(ctx, surface):
    """Tests the case where the field idx names no row at all."""
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="pat-absent"
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=2_000_000_000,
        if_match='"unused"',
        description="edited",
    )

    assert resp.status_code == 404, resp.text


# ===========================================================================
# GET /api/v1/study/{study_idx}/{entity}-field/{study_field_idx}
# ===========================================================================


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_get_study_field_returns_the_row_and_an_etag(ctx, surface):
    """Tests the case where one field is read by idx: the body is the same
    shape the list route returns for that row, and the header carries the tag.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="get-ok"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    resp = await get_study_field(
        surface=surface, client=ctx["user"], study_idx=study_idx, study_field_idx=field_idx
    )

    assert resp.status_code == 200, resp.text
    listed = await ctx["user"].get(surface.url_template.format(study_idx=study_idx))
    assert resp.json() in listed.json()
    assert resp.headers[ETAG_HEADER] == await _etag(ctx, surface, field_idx)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_get_study_field_etag_is_accepted_as_if_match(ctx, surface):
    """Tests the case where a caller edits a field using only what HTTP gave
    it: the read's ETag is the If-Match the edit wants, with no out-of-band
    knowledge of how the tag is built.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="get-rt"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    read = await get_study_field(
        surface=surface, client=ctx["user"], study_idx=study_idx, study_field_idx=field_idx
    )
    assert read.status_code == 200, read.text

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=read.headers[ETAG_HEADER],
        description="edited",
    )

    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_create_study_field_etag_is_accepted_as_if_match(ctx, surface):
    """Tests the case where a caller edits the field it just minted: the
    create response's ETag is enough, so minting and editing need no read
    between them.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="post-rt"
    )
    created = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=unique_field_name("Minted"),
        data_type=FieldDataType.TEXT,
    )
    assert created.status_code == 201, created.text

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=created.json()[surface.idx_key],
        if_match=created.headers[ETAG_HEADER],
        description="edited",
    )

    assert resp.status_code == 200, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_get_study_field_from_another_study_404(ctx, surface):
    """Tests the case where a field is addressed under a study that does not
    hold it: the read answers 404 rather than confirming it exists elsewhere.
    """
    holding_study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="get-holder"
    )
    other_study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="get-other"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=holding_study_idx)

    resp = await get_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=other_study_idx,
        study_field_idx=field_idx,
    )

    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_get_study_field_absent_404(ctx, surface):
    """Tests the case where no field carries the path's idx: the read answers
    404 with the same wording an out-of-study field gets.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="get-absent"
    )

    resp = await get_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=2_000_000_000,
    )

    assert resp.status_code == 404, resp.text


# ===========================================================================
# unique_in_study over existing values
# ===========================================================================


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_enable_unique_over_duplicates_409(ctx, surface):
    """Tests the case where a study tries to declare a field unique after two
    of its samples already share a value: the change is refused whole, so the
    field never ends up claiming a distinctness its data does not have.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-dup"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)
    for _ in range(2):
        await seed_sample_with_value(
            ctx, surface, study_idx=study_idx, study_field_idx=field_idx, value="Sample 1"
        )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 409, resp.text
    assert "already share a value" in resp.json()["detail"]
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is False


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_enable_unique_over_missing_marker_422(ctx, surface):
    """Tests the case where a study tries to declare a field unique while one
    of its samples carries a missing-value marker: a field that identifies
    samples cannot hold a sample it has not named.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-miss"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        missing_reason_name="not applicable",
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 422, resp.text
    assert "carries a missing-value marker" in resp.json()["detail"]
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is False


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_unique_on_published_sample_409(ctx, surface):
    """Tests the case where a field the caller wants to declare unique already
    holds a value on a published sample: publication freezes the policy, and
    the refusal names publication rather than reaching the caller as a 500.

    Only the declaring direction reaches publication. Clearing the policy is
    refused before the write, which the relax test below pins.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-pub"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx, unique_in_study=False)
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value="Sample 1",
        publish=True,
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 409, resp.text
    assert "published" in resp.json()["detail"]
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is False


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("publish", [False, True], ids=["unpublished", "published"])
async def test_patch_study_field_relax_unique_in_study_422(ctx, surface, publish):
    """Tests the case where an edit would clear a field's uniqueness policy:
    the API declares the policy but never withdraws it, so the edit is refused
    and the stored policy is untouched.

    The published arm pins the order: this refusal answers before publication
    does, because it is judged ahead of the write the publication lock guards.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-relax"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx, unique_in_study=True)
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value="Sample 1",
        publish=publish,
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=False,
    )

    assert resp.status_code == 422, resp.text
    assert "cannot be withdrawn" in resp.json()["detail"]
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is True


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("stored", [False, True], ids=["plain", "unique"])
async def test_patch_study_field_unique_in_study_no_op_allowed(ctx, surface, stored):
    """Tests the case where an edit re-sends the policy the field already
    carries: there is no transition to refuse, so the edit lands.

    Without this, the relax refusal could be reading the body alone and
    refusing every `false` a client re-sends with the rest of a field.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-noop-flag"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, unique_in_study=stored
    )
    renamed = unique_field_name("Renamed")

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        display_name=renamed,
        unique_in_study=stored,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["display_name"] == renamed
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is stored


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_resends_unique_on_published_sample(ctx, surface):
    """Tests the case where a published field's other attributes are edited
    while its uniqueness policy is re-sent unchanged: the propagation trigger
    treats that as no change, so the edit lands rather than being frozen.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-noop"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx, unique_in_study=True)
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value="Sample 1",
        publish=True,
    )
    renamed = unique_field_name("Renamed")

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        display_name=renamed,
        unique_in_study=True,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["display_name"] == renamed
    assert await _stored_attribute(ctx, surface, field_idx, "unique_in_study") is True


# =============================================================================
# Widening a field's declared type to text
# =============================================================================


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widens_to_text(ctx, surface):
    """Tests the case where a numeric field is redeclared text: the value it
    already holds is carried into value_text rather than stranded, the body
    reports the new type, and the ETag moves.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-ok"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.NUMERIC
    )
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value=Decimal("1.50"),
        data_type=FieldDataType.NUMERIC,
    )
    before = await _etag(ctx, surface, field_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=before,
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["data_type"] == "text"
    assert resp.headers[ETAG_HEADER] != before
    assert await _stored_values(ctx, surface, field_idx) == [("1.50", None)]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widens_and_enables_unique_in_study(ctx, surface):
    """Tests the case where one request widens a boolean field and declares it
    unique: eligibility is judged against the type the field ends at, not the
    closed value set it started from.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-uniq"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.BOOLEAN
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=FieldDataType.TEXT,
        unique_in_study=True,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["data_type"] == "text"
    assert resp.json()["unique_in_study"] is True


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widen_terminology_422(ctx, surface):
    """Tests the case where a terminology field is asked to become text: the
    type has no text form, so the request is refused rather than guessed at,
    and the answer names the type it refused rather than describing the one
    type that reaches this arm today.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-term"
    )
    terminology_idx = await seed_terminology(ctx["pool"], name=unique_field_name("widen-term"))
    ctx["created"]["terminology"].append(terminology_idx)
    field_idx = await _seed_editable_field(
        ctx,
        surface,
        study_idx=study_idx,
        data_type=FieldDataType.TERMINOLOGY,
        terminology_idx=terminology_idx,
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "cannot be widened" in detail
    assert FieldDataType.TERMINOLOGY.value in detail


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("target", ["numeric", "boolean", "date", "terminology"])
async def test_patch_study_field_narrowing_target_422(ctx, surface, target):
    """Tests the case where a caller names any target but text: only widening
    is expressible, so the body is refused before the route runs.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-narrow"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=target,
    )

    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widen_already_text_unchanged(ctx, surface):
    """Tests the case where a text field is asked to become text: the state
    asked for already holds, so nothing is written and the caller's tag stays
    good, keeping a retry harmless.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-noop"
    )
    field_idx = await _seed_editable_field(ctx, surface, study_idx=study_idx)
    before = await _etag(ctx, surface, field_idx)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=before,
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 200, resp.text
    assert resp.json()["data_type"] == "text"
    assert resp.headers[ETAG_HEADER] == before


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widen_published_409(ctx, surface):
    """Tests the case where a field's values sit on a published sample: the
    move would rewrite frozen rows, so the widen is refused whole and the
    declaration is left alone.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-pub"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.NUMERIC
    )
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value=Decimal("2"),
        data_type=FieldDataType.NUMERIC,
        publish=True,
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 409, resp.text
    assert await _stored_values(ctx, surface, field_idx) == [(None, Decimal("2"))]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widen_retired_link_409(ctx, surface):
    """Tests the case where a field's values sit on a sample whose link to the
    study has been retired: the move is an ordinary write those rows refuse, so
    the widen is refused whole and names retirement rather than publication.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-ret"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.NUMERIC
    )
    await seed_sample_with_value(
        ctx,
        surface,
        study_idx=study_idx,
        study_field_idx=field_idx,
        value=Decimal("2"),
        data_type=FieldDataType.NUMERIC,
        retire_link=True,
    )

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 409, resp.text
    # The clause, not the whole message: what is under test is which of the two
    # freezes the answer names, not the wording around it.
    assert "no longer linked to this study" in resp.json()["detail"]
    assert await _stored_values(ctx, surface, field_idx) == [(None, Decimal("2"))]


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("error", CONTENTION_ERRORS, ids=lambda cls: cls.__name__)
async def test_patch_study_field_widen_contention_503(ctx, surface, error, monkeypatch):
    """Tests the case where the widen cannot have the metadata table, its wait
    running out or the database aborting it to break a tie with a concurrent
    write: the caller is told the condition is transient rather than receiving
    an unclassified failure.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="wid-cont"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.NUMERIC
    )

    async def _contended(conn, **kwargs):
        raise error("contended")

    monkeypatch.setattr(route_helpers, "widen_study_field_to_text", _contended)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


# same-pattern-ok: the sibling of the widen case above, differing only in which
# call is made to fail and which policy the body sends; this repo marks route
# twins rather than factoring them behind a helper.
@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("error", CONTENTION_ERRORS, ids=lambda cls: cls.__name__)
async def test_patch_study_field_unique_contention_503(ctx, surface, error, monkeypatch):
    """Tests the case where the uniqueness propagation cannot have the metadata
    table, its wait running out or the database aborting it to break a tie with
    a concurrent write: the caller is told the condition is transient rather
    than receiving an unclassified failure.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="uniq-cont"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.TEXT
    )

    async def _contended(conn, **kwargs):
        raise error("contended")

    monkeypatch.setattr(route_helpers, "update_study_field", _contended)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


# same-pattern-ok: the third of the sibling set above, differing only in which
# call is made to fail; this repo marks route twins rather than factoring them
# behind a helper.
@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize("error", CONTENTION_ERRORS, ids=lambda cls: cls.__name__)
async def test_patch_study_field_row_read_contention_503(ctx, surface, error, monkeypatch):
    """Tests the case where the field's own row cannot be locked for the edit,
    the bound the locking keys put in force having run out against another edit
    of the same field: the caller is told the condition is transient rather
    than receiving an unclassified failure.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="read-cont"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.TEXT
    )

    async def _contended(conn, **kwargs):
        raise error("contended")

    monkeypatch.setattr(route_helpers, "fetch_study_field_in_study", _contended)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        unique_in_study=True,
    )

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "1"


# Short enough that a write blocked on the field row fails within the test
# rather than stalling the suite until the request's own timeout.
CONTENDED_WRITE_LOCK_TIMEOUT = "1000ms"


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_study_field_widen_admits_a_concurrent_write(ctx, surface, monkeypatch):
    """Tests the case where a value is written through a field while that
    field's widen holds its row: the write is not made to wait on the row, so
    the two cannot block each other, and the value it stored is carried into
    value_text by the move rather than stranded in the column the declaration
    stops naming.

    The error, if any, comes from the database: the patched call runs the real
    widen, and the writer is a real second connection taking real locks. What
    the patch decides is only when the writer acts, which the route offers no
    seam for on its own.
    """
    spec = surface.metadata_spec
    owner_idx = ctx["wet_session"]["principal_idx"]
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.ADMIN, case="admits"
    )
    holder_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.TEXT
    )
    target_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=FieldDataType.NUMERIC
    )
    entity_idx = await seed_sample_with_value(
        ctx, surface, study_idx=study_idx, study_field_idx=holder_idx, value="held"
    )

    nowait_sql = f"SELECT idx FROM {spec.study_field_table} WHERE idx = $1 FOR UPDATE NOWAIT"
    insert_sql = (
        f"INSERT INTO {spec.metadata_table} ({spec.entity_key_column},"
        f" {spec.study_field_idx_column}, value_numeric, created_by_idx)"
        " VALUES ($1, $2, $3, $4)"
    )
    seam_ran = False
    original_widen = route_helpers.widen_study_field_to_text

    async def _write_then_widen(conn, **kwargs):
        nonlocal seam_ran
        seam_ran = True

        # The route's preflight is holding the field row at this point, so a
        # mode that conflicts with it is refused. Without this the writer below
        # could pass for the wrong reason -- no lock held at all.
        async with ctx["pool"].acquire() as probe, probe.transaction():
            with pytest.raises(asyncpg.LockNotAvailableError):
                await probe.fetchval(nowait_sql, target_idx)

        # The fact under test: this INSERT takes FOR KEY SHARE on the row the
        # preflight holds, and must not be made to wait for it.
        async with ctx["pool"].acquire() as writer, writer.transaction():
            await writer.execute(f"SET LOCAL lock_timeout = '{CONTENDED_WRITE_LOCK_TIMEOUT}'")
            await writer.execute(insert_sql, entity_idx, target_idx, Decimal("2.5"), owner_idx)

        return await original_widen(conn, **kwargs)

    monkeypatch.setattr(route_helpers, "widen_study_field_to_text", _write_then_widen)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=target_idx,
        if_match=await _etag(ctx, surface, target_idx),
        data_type=FieldDataType.TEXT,
    )

    # Without this the patch could stop being reached -- the route no longer
    # calling it, say -- and the test would pass having staged nothing.
    assert seam_ran
    assert resp.status_code == 200, resp.text
    assert await _stored_values(ctx, surface, target_idx) == [("2.5", None)]


# ---------------------------------------------------------------------------
# A field's tier bounds who may create, link, or edit it
# ---------------------------------------------------------------------------


async def _stored_attribute(ctx, surface, field_idx, attribute):
    """Read one attribute straight from the field's row, to show what an edit
    left there."""
    return await ctx["pool"].fetchval(
        f"SELECT {attribute} FROM {surface.metadata_spec.study_field_table} WHERE idx = $1",
        field_idx,
    )


async def _fields_named(ctx, surface, *, study_idx: int, display_name: str) -> int:
    return await ctx["pool"].fetchval(
        f"SELECT count(*) FROM {surface.metadata_spec.study_field_table}"
        f" WHERE study_idx = $1 AND display_name = $2",
        study_idx,
        display_name,
    )


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize(("tier", "expected"), [(Tier.MEMBER, 403), (Tier.ADMIN, 201)])
async def test_create_field_with_tier_override_requires_admin(ctx, surface, tier, expected):
    """Tests the case where a create sets the field's tier: only an admin may,
    even when the tier it sets is below the caller's own.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=tier, case=f"tier-create-{tier}"
    )
    display_name = unique_field_name("TierSet")

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        tier_override=Tier.VIEWER,
    )

    assert resp.status_code == expected, resp.text
    if expected == 403:
        # Refused for the tier change, not by the route's floor.
        assert "tier_override" in resp.json()["detail"]
    created = await _fields_named(ctx, surface, study_idx=study_idx, display_name=display_name)
    assert created == (1 if expected == 201 else 0)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_create_local_field_above_caller_tier_refused(ctx, surface):
    """Tests the case where a field with no override would inherit an admin
    study default: a member may not create a field whose values they could not
    read, and nothing is created.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.MEMBER, case="tier-create-admin-default"
    )
    await set_study_default_tier(ctx["pool"], study_idx=study_idx, tier=Tier.ADMIN)
    display_name = unique_field_name("AboveTier")

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
    )

    assert resp.status_code == 403, resp.text
    assert display_name in resp.json()["detail"]
    assert await _fields_named(ctx, surface, study_idx=study_idx, display_name=display_name) == 0


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize(("global_tier", "expected"), [(Tier.ADMIN, 403), (Tier.PUBLIC, 201)])
async def test_member_links_a_global_field_only_within_their_tier(
    ctx, surface, global_tier, expected
):
    """Tests the case where a member links the study to a global field: a
    public one is linked, and one whose default tier is admin is refused with
    no link created.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.MEMBER, case=f"tier-link-{global_tier}"
    )
    suffix = unique_field_name("link_global").lower()
    global_idx = await surface.seed_global_field(
        ctx["pool"],
        internal_name=suffix,
        display_name=f"Link Global {suffix}",
        data_type=FieldDataType.TEXT,
        created_by_idx=ctx["wet_session"]["principal_idx"],
        default_tier=global_tier,
    )
    ctx["created"][surface.global_created_key].append(global_idx)
    display_name = unique_field_name("LinkAbove")

    resp = await post_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        display_name=display_name,
        **{surface.global_fk_key: global_idx},
    )

    assert resp.status_code == expected, resp.text
    if expected == 403:
        assert display_name in resp.json()["detail"]
    created = await _fields_named(ctx, surface, study_idx=study_idx, display_name=display_name)
    assert created == (1 if expected == 201 else 0)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize(("tier", "expected"), [(Tier.MEMBER, 403), (Tier.ADMIN, 200)])
async def test_patch_field_tier_override_requires_admin(ctx, surface, tier, expected):
    """Tests the case where an edit changes a field's tier: only an admin may,
    and a member's attempt leaves it as it was.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=tier, case=f"tier-patch-{tier}"
    )
    created = await post_study_field(
        surface=surface,
        client=ctx["wet"],
        study_idx=study_idx,
        display_name=unique_field_name("TierEdit"),
        data_type=FieldDataType.TEXT,
    )
    assert created.status_code == 201, created.text
    field_idx = created.json()[surface.idx_key]

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        tier_override=Tier.PUBLIC,
    )

    assert resp.status_code == expected, resp.text
    if expected == 403:
        assert "tier_override" in resp.json()["detail"]
    stored = await _stored_attribute(ctx, surface, field_idx, "tier_override")
    assert stored == (None if expected == 403 else Tier.PUBLIC)


# Each attribute that is judged against the field's values, with the type that
# a field is created with and a value of the attribute that changes it.
_VALUE_POLICY_EDITS = pytest.mark.parametrize(
    ("attribute", "created_type", "sent"),
    [
        ("unique_in_study", FieldDataType.TEXT, True),
        ("data_type", FieldDataType.NUMERIC, FieldDataType.TEXT),
    ],
    ids=["unique_in_study", "data_type"],
)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@pytest.mark.parametrize(("tier", "expected"), [(Tier.MEMBER, 403), (Tier.ADMIN, 200)])
@_VALUE_POLICY_EDITS
async def test_patch_field_value_policy_requires_admin(
    ctx, surface, tier, expected, attribute, created_type, sent
):
    """Tests the case where an edit changes a policy that is judged against
    every value that the field holds: only an admin may, and a member's attempt
    leaves the field as it was.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=tier, case=f"policy-patch-{attribute}-{tier}"
    )
    created = await post_study_field(
        surface=surface,
        client=ctx["wet"],
        study_idx=study_idx,
        display_name=unique_field_name("PolicyEdit"),
        data_type=created_type,
    )
    assert created.status_code == 201, created.text
    field_idx = created.json()[surface.idx_key]
    before = created.json()[attribute]

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        **{attribute: sent},
    )

    assert resp.status_code == expected, resp.text
    if expected == 403:
        # The admin-only rule names the attribute; the field-tier rule would
        # name the field.
        assert attribute in resp.json()["detail"]
    stored = await _stored_attribute(ctx, surface, field_idx, attribute)
    assert stored == (before if expected == 403 else sent)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
@_VALUE_POLICY_EDITS
async def test_member_policy_refusal_does_not_depend_on_the_field_values(
    ctx, surface, attribute, created_type, sent
):
    """Tests the case where a member names a policy attribute on a field whose
    values refuse the change for an admin: two of them share a value, or one
    sits on a published sample. The member gets the 403 that names the
    attribute, the same as on a field with no values, and the field is
    unchanged. The owner's same edit, refused for the values, is the control.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.MEMBER, case=f"policy-values-{attribute}"
    )
    field_idx = await _seed_editable_field(
        ctx, surface, study_idx=study_idx, data_type=created_type
    )
    if attribute == "unique_in_study":
        for _ in range(2):
            await seed_sample_with_value(
                ctx, surface, study_idx=study_idx, study_field_idx=field_idx, value="Sample 1"
            )
    else:
        await seed_sample_with_value(
            ctx,
            surface,
            study_idx=study_idx,
            study_field_idx=field_idx,
            value=Decimal("2"),
            data_type=FieldDataType.NUMERIC,
            publish=True,
        )
    before = await _stored_attribute(ctx, surface, field_idx, attribute)

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        **{attribute: sent},
    )

    assert resp.status_code == 403, resp.text
    detail = resp.json()["detail"]
    assert detail.startswith(f"setting {attribute} on a {surface.metadata_spec.entity_kind}")
    assert await _stored_attribute(ctx, surface, field_idx, attribute) == before

    control = await patch_study_field(
        surface=surface,
        client=ctx["wet"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        **{attribute: sent},
    )
    assert control.status_code == 409, control.text
    assert await _stored_attribute(ctx, surface, field_idx, attribute) == before


_BIOSAMPLE_FIELD_SURFACE = next(
    s for s in SAMPLE_FIELD_SURFACES if s.metadata_spec.owner_sample_id_flag_column is not None
)


@pytest.mark.parametrize(("tier", "expected"), [(Tier.MEMBER, 403), (Tier.ADMIN, 200)])
@pytest.mark.parametrize("attribute", ["display_name", "description"])
async def test_owner_id_field_edit_requires_admin(ctx, tier, expected, attribute):
    """Tests the case where an edit touches the field that holds the study's
    owner biosample ids. An import finds that field by its display_name, so
    only an admin may edit it, and a member's attempt leaves it as it was.
    """
    surface = _BIOSAMPLE_FIELD_SURFACE
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=tier, case=f"owner-id-edit-{attribute}-{tier}"
    )
    owner_id_field = unique_field_name("OwnerId")
    imported = await ctx["wet"].post(
        URL_BIOSAMPLE_BY_STUDY.format(study_idx=study_idx),
        json={
            "owner_idx": ctx["wet_session"]["principal_idx"],
            "owner_biosample_id_field_name": owner_id_field,
            "owner_biosample_id_value": "s1",
            "metadata": {BIOSAMPLE_DISPLAY_HOST_TAXON_ID: "not applicable"},
        },
    )
    assert imported.status_code == 201, imported.text
    ctx["created"]["biosample"].append(imported.json()["biosample_idx"])
    field_idx = await ctx["pool"].fetchval(
        f"SELECT idx FROM {surface.metadata_spec.study_field_table}"
        " WHERE study_idx = $1 AND display_name = $2",
        study_idx,
        owner_id_field,
    )
    before = await _stored_attribute(ctx, surface, field_idx, attribute)
    sent = unique_field_name("OwnerIdEdit")

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        **{attribute: sent},
    )

    assert resp.status_code == expected, resp.text
    if expected == 403:
        assert "owner sample ids" in resp.json()["detail"]
    stored = await _stored_attribute(ctx, surface, field_idx, attribute)
    assert stored == (before if expected == 403 else sent)


@pytest.mark.parametrize("surface", SAMPLE_FIELD_SURFACES, ids=_surface_id)
async def test_patch_field_above_caller_tier_refused(ctx, surface):
    """Tests the case where a member edits a field that requires admin: a
    member may not touch a field whose values they could not read, so even a
    description edit is refused and nothing changes.
    """
    study_idx = await _seed_authz_case_study(
        ctx, owner_key="wet", grant_tier=Tier.MEMBER, case="tier-patch-above"
    )
    display_name = unique_field_name("AdminField")
    created = await post_study_field(
        surface=surface,
        client=ctx["wet"],
        study_idx=study_idx,
        display_name=display_name,
        data_type=FieldDataType.TEXT,
        tier_override=Tier.ADMIN,
    )
    assert created.status_code == 201, created.text
    field_idx = created.json()[surface.idx_key]

    resp = await patch_study_field(
        surface=surface,
        client=ctx["user"],
        study_idx=study_idx,
        study_field_idx=field_idx,
        if_match=await _etag(ctx, surface, field_idx),
        description="edited by a member",
    )

    assert resp.status_code == 403, resp.text
    assert display_name in resp.json()["detail"]
    assert await _stored_attribute(ctx, surface, field_idx, "description") is None
