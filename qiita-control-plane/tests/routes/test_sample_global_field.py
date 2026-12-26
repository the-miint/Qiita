"""Integration tests for the global sample-field registry routes and the
per-field term list.

Both entities' registries are read by the same handler shape over the same
generic repository read, so every behavior is asserted once here and
parametrized over the two entity surfaces rather than duplicated per entity.
"""

import secrets

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope
from qiita_common.models import (
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    FieldDataType,
    GlobalFieldTermsRefusal,
    TerminologyTermObsoletionKind,
)

from qiita_control_plane.main import app
from qiita_control_plane.repositories import _sample_helpers
from qiita_control_plane.testing.db_seeds import delete_terminology_cascade, seed_terminology
from qiita_control_plane.testing.db_teardown import delete_idxs

from .conftest import (
    BIOSAMPLE_FIELD_SURFACE,
    PREP_SAMPLE_FIELD_SURFACE,
    SampleFieldSurface,
    _seed_field_global,
    sibling_field_surface,
)

pytestmark = pytest.mark.db

SURFACES = [
    pytest.param(BIOSAMPLE_FIELD_SURFACE, id="biosample"),
    pytest.param(PREP_SAMPLE_FIELD_SURFACE, id="prep_sample"),
]

# The columns the route returns, so a whole-response comparison can be built
# straight from the table.
_REGISTRY_COLUMNS = (
    "idx",
    "internal_name",
    "display_name",
    "description",
    "data_type",
    "default_tier",
    "required",
    "terminology_idx",
    "created_by_idx",
    "created_at",
)


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture: role-keyed clients plus a `created` tracker for the
    rows the seeds add. A global field's terminology FK is ON DELETE RESTRICT,
    so the fields drop before the terminology they point at, which drops with
    its terms."""
    created: dict = {
        "biosample_global_field": [],
        "prep_sample_global_field": [],
        "terminology": [],
    }
    yield {**role_keyed_clients, "created": created}
    pool = role_keyed_clients["pool"]
    await delete_idxs(pool, "biosample_global_field", created["biosample_global_field"])
    await delete_idxs(pool, "prep_sample_global_field", created["prep_sample_global_field"])
    for terminology_idx in created["terminology"]:
        await delete_terminology_cascade(pool, terminology_idx)


async def _registry_rows(pool, *, surface: SampleFieldSurface, actual: list[dict]) -> list[dict]:
    """Read the registry straight from its table in the order the route sorts
    it, shaped as the route's response bodies.

    Each row's created_at is the server-generated timestamp, so it is copied
    from the paired body in `actual` rather than re-serialized here; a row-count
    mismatch fails on the strict zip before the comparison."""
    columns = ", ".join(_REGISTRY_COLUMNS)
    rows = await pool.fetch(
        f"SELECT {columns} FROM {surface.global_field_table} ORDER BY internal_name"
    )

    # Every column carries its own name on the wire but the row's own idx, which
    # takes the entity-qualified spelling; created_at comes from the body.
    expected = []
    for row, actual_row in zip(rows, actual, strict=True):
        body = {column: row[column] for column in _REGISTRY_COLUMNS}
        body[surface.global_idx_key] = body.pop("idx")
        body["created_at"] = actual_row["created_at"]
        expected.append(body)
    return expected


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_fields_returns_every_row(ctx, surface):
    """Tests the case where a caller with the entity read scope lists the
    registry: every stored row comes back, ordered by internal_name, including
    one seeded after the migrations so the response is not purely migration
    content."""
    await _seed_field_global(ctx, surface=surface, label="reg")

    resp = await ctx["user"].get(surface.global_field_url)

    assert resp.status_code == 200, resp.text
    actual = resp.json()
    expected = await _registry_rows(ctx["pool"], surface=surface, actual=actual)
    assert actual == expected


async def test_list_global_fields_biosample_host_taxon_id_is_not_required(ctx):
    """An absent host_taxon_id means no host, so the seeded field must not be required."""
    resp = await ctx["user"].get(BIOSAMPLE_FIELD_SURFACE.global_field_url)

    assert resp.status_code == 200, resp.text
    host = next(row for row in resp.json() if row["internal_name"] == BIOSAMPLE_FIELD_HOST_TAXON_ID)
    assert host["required"] is False


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_fields_carries_description_and_terminology(ctx, surface):
    """Tests the case where a registry row fills the two columns the schema
    leaves nullable — a description and a terminology binding: both round-trip,
    so a caller can tell a terminology-typed field from a free-text one and read
    which terminology it draws on."""
    suffix = secrets.token_hex(4)
    terminology_idx = await seed_terminology(ctx["pool"], name=f"gf-term-{suffix}")
    ctx["created"]["terminology"].append(terminology_idx)
    global_idx = await surface.seed_global_field(
        ctx["pool"],
        internal_name=f"term_{suffix}",
        display_name=f"Term {suffix}",
        data_type=FieldDataType.TERMINOLOGY,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
        terminology_idx=terminology_idx,
    )
    ctx["created"][surface.global_created_key].append(global_idx)
    # The seeder deliberately has no description parameter, so set it here.
    description = f"Seeded description {suffix}"
    await ctx["pool"].execute(
        f"UPDATE {surface.global_field_table} SET description = $1 WHERE idx = $2",
        description,
        global_idx,
    )

    resp = await ctx["user"].get(surface.global_field_url)

    assert resp.status_code == 200, resp.text
    actual = {row[surface.global_idx_key]: row for row in resp.json()}[global_idx]
    expected = {
        surface.global_idx_key: global_idx,
        "internal_name": f"term_{suffix}",
        "display_name": f"Term {suffix}",
        "description": description,
        "data_type": FieldDataType.TERMINOLOGY,
        "default_tier": "public",
        "required": False,
        "terminology_idx": terminology_idx,
        "created_by_idx": SYSTEM_PRINCIPAL_IDX,
        "created_at": actual["created_at"],
    }
    assert actual == expected


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_fields_anonymous_401(ctx, surface):
    """Tests the case where an unauthenticated caller hits the route: the
    require_human gate rejects with 401 before any registry read."""
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.get(surface.global_field_url)
    assert resp.status_code == 401


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_fields_scope_is_the_whole_gate(ctx, surface, make_pat_client):
    """Tests the case where the caller holds exactly one entity read scope and
    no study grants: the entity's own scope admits it with no study check, the
    sibling entity's scope does not satisfy it, and neither scope is a 403 —
    which is what pins each registry to its own scope rather than to either."""
    own_scope_client = await make_pat_client(label="gf-own-scope", scopes=[surface.read_scope])
    other_scope_client = await make_pat_client(
        label="gf-other-scope", scopes=[sibling_field_surface(surface).read_scope]
    )
    no_scope_client = await make_pat_client(label="gf-no-scope", scopes=[Scope.SELF_PROFILE])

    own = await own_scope_client.get(surface.global_field_url)
    other = await other_scope_client.get(surface.global_field_url)
    none = await no_scope_client.get(surface.global_field_url)

    assert (own.status_code, other.status_code, none.status_code) == (200, 403, 403), (
        f"own={own.text} other={other.text} none={none.text}"
    )


async def _seed_terminology_field(
    ctx, *, surface: SampleFieldSurface, terms: list[tuple[str, str, bool]]
) -> str:
    """Seed a terminology holding `terms` as (term_id, label, is_obsolete),
    inserted in the order given, and a global field of `surface`'s entity bound
    to it; return the field's internal_name."""
    suffix = secrets.token_hex(4)
    version = "1.0.0"
    terminology_idx = await seed_terminology(
        ctx["pool"], name=f"gf-terms-{suffix}", version=version
    )
    ctx["created"]["terminology"].append(terminology_idx)
    # An obsolete row must carry its obsoletion kind and version, by the table's
    # terminology_term_obsoletion_columns_aligned CHECK.
    await ctx["pool"].executemany(
        "INSERT INTO qiita.terminology_term"
        " (terminology_idx, term_id, label, is_obsolete, obsoletion_kind, obsoleted_in_version)"
        " VALUES ($1, $2, $3, $4,"
        "  CASE WHEN $4 THEN $5::qiita.terminology_term_obsoletion_kind END,"
        "  CASE WHEN $4 THEN $6 END)",
        [
            (
                terminology_idx,
                *term,
                str(TerminologyTermObsoletionKind.SOURCE_DEPRECATED),
                version,
            )
            for term in terms
        ],
    )
    internal_name = f"terms_{suffix}"
    global_idx = await surface.seed_global_field(
        ctx["pool"],
        internal_name=internal_name,
        display_name=f"Terms {suffix}",
        data_type=FieldDataType.TERMINOLOGY,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
        terminology_idx=terminology_idx,
    )
    ctx["created"][surface.global_created_key].append(global_idx)
    return internal_name


def _term_url(surface: SampleFieldSurface, internal_name: str) -> str:
    return surface.global_field_term_url.format(internal_name=internal_name)


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_field_terms_in_byte_order_with_obsolete(ctx, surface):
    """Tests the case where a terminology-typed field's terms are listed: each
    comes back as its term_id, label, alternate_label and is_obsolete, obsolete
    ones included, in byte order of term_id. The ids are chosen so a locale
    collation (case-folded, underscore-blind) would order them differently."""
    terms = [
        ("ab", "ab label", False),
        ("a_b", "a_b label", True),
        ("B", "B label", False),
        ("a", "a label", False),
    ]
    internal_name = await _seed_terminology_field(ctx, surface=surface, terms=terms)

    resp = await ctx["user"].get(_term_url(surface, internal_name))

    assert resp.status_code == 200, resp.text
    assert resp.json() == [
        {"term_id": "B", "label": "B label", "alternate_label": None, "is_obsolete": False},
        {"term_id": "a", "label": "a label", "alternate_label": None, "is_obsolete": False},
        {"term_id": "a_b", "label": "a_b label", "alternate_label": None, "is_obsolete": True},
        {"term_id": "ab", "label": "ab label", "alternate_label": None, "is_obsolete": False},
    ]


# The terms bound to `qiita sample type`, in byte order of term_id. A migration
# that adds a term adds it here.
_SEEDED_QIITA_SAMPLE_TYPE_TERMS = [
    ("air", "air", None),
    ("air_filter", "air filter", None),
    ("anaerobic_digester_content", "anaerobic digester content", None),
    ("anal_swab", "anal swab", None),
    ("animal_feed", "animal feed", None),
    ("aquarium_water", "aquarium water", None),
    ("artificial_sea_water", "artificial sea water", None),
    ("bacterial_isolate", "bacterial isolate", None),
    ("biofilm", "biofilm", None),
    ("bladder_mucosa", "bladder mucosa", None),
    ("blood", "blood", None),
    ("bone", "bone", None),
    ("breast_milk", "breast milk", None),
    ("breast_tissue", "breast tissue", None),
    ("bronchoalveolar_lavage_fluid", "bronchoalveolar lavage fluid", None),
    ("cerebrospinal_fluid", "cerebrospinal fluid", "CSF"),
    ("cloacal_swab", "cloacal swab", None),
    ("colon_content", "colon content", None),
    ("colon_mucosa", "colon mucosa", None),
    ("control_blank", "control blank", None),
    ("control_katharoseq", "control katharoseq", None),
    ("control_mock_community", "control mock community", None),
    ("control_sea_water", "control sea water", None),
    ("control_spike_in", "control spike in", None),
    ("control_sterile_water", "control sterile water", None),
    ("dental_plaque", "dental plaque", None),
    ("dust", "dust", None),
    ("earwax", "earwax", None),
    ("estuarine_water_filter", "estuarine water filter", None),
    ("feces", "feces", None),
    ("fermented_food", "fermented food", None),
    ("fingernail", "fingernail", None),
    ("food", "food", None),
    ("fresh_water", "fresh water", None),
    ("fruit", "fruit", None),
    ("hair", "hair", None),
    ("honey", "honey", None),
    ("in_vitro_gut_model", "in vitro gut model", None),
    ("intestine_aspirate", "intestine aspirate", None),
    ("intestine_swab", "intestine swab", None),
    ("leaf", "leaf", None),
    ("lung_tissue", "lung tissue", None),
    ("marine_sediment", "marine sediment", None),
    ("meconium", "meconium", None),
    ("menstrual_fluid", "menstrual fluid", None),
    ("mesenteric_fat", "mesenteric fat", None),
    ("mouth", "mouth", None),
    ("mucus", "mucus", None),
    ("nasal_mucus", "nasal mucus", None),
    ("oral_swab", "oral swab", None),
    ("oropharynx_mucus", "oropharynx mucus", None),
    ("plasma", "plasma", None),
    ("rectal_swab", "rectal swab", None),
    ("rhizome", "rhizome", None),
    ("root", "root", None),
    ("saliva", "saliva", None),
    ("sea_water", "sea water", None),
    ("sea_water_filter", "sea water filter", None),
    ("sediment", "sediment", None),
    ("serum", "serum", None),
    ("skin", "skin", None),
    ("soil", "soil", None),
    ("sputum", "sputum", None),
    ("stem", "stem", None),
    ("stomach_content", "stomach content", None),
    ("surface", "surface", None),
    ("tears", "tears", None),
    ("tissue", "tissue", None),
    ("tumor", "tumor", None),
    ("unknown", "unknown", None),
    ("urine", "urine", None),
    ("vaginal_mucus", "vaginal mucus", None),
    ("vaginal_swab", "vaginal swab", None),
    ("waste_water", "waste water", None),
    ("whole_gut", "whole gut", None),
    ("whole_organism", "whole organism", None),
]


async def test_list_global_field_terms_qiita_sample_type(ctx):
    """Tests the case where the seeded global `qiita sample type` field's terms
    are listed by its internal_name: every seeded term comes back."""
    url = _term_url(BIOSAMPLE_FIELD_SURFACE, BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE)

    resp = await ctx["user"].get(url)

    assert resp.status_code == 200, resp.text
    assert resp.json() == [
        {"term_id": term_id, "label": label, "alternate_label": alt, "is_obsolete": False}
        for term_id, label, alt in _SEEDED_QIITA_SAMPLE_TYPE_TERMS
    ]


async def _anonymous_get(ctx, url: str):
    app.state.pool = ctx["pool"]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        return await anon.get(url)


@pytest.mark.parametrize("anonymous", [False, True], ids=["user", "anonymous"])
@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_field_terms_404_alike_for_unknown_and_non_terminology(
    ctx, surface, anonymous
):
    """Tests the case where the field does not exist, or exists but is not
    terminology-typed: the same 404 for both, naming neither existence nor data
    type, whether or not the caller is logged in."""
    unknown = f"no_such_field_{secrets.token_hex(4)}"
    global_idx = await _seed_field_global(ctx, surface=surface, label="noterm")
    non_terminology = await ctx["pool"].fetchval(
        f"SELECT internal_name FROM {surface.global_field_table} WHERE idx = $1", global_idx
    )
    entity = surface.metadata_spec.entity_kind

    for internal_name in (unknown, non_terminology):
        url = _term_url(surface, internal_name)
        resp = await (_anonymous_get(ctx, url) if anonymous else ctx["user"].get(url))

        assert resp.status_code == 404, resp.text
        assert resp.json()["detail"] == (
            f"no terminology-typed {entity} global field {internal_name!r}"
        )


async def test_list_global_field_terms_is_scoped_to_its_entity(ctx):
    """Tests the case where a biosample global field's internal_name is asked of
    the prep_sample registry: 404, since each prefix reads only its own table."""
    url = _term_url(PREP_SAMPLE_FIELD_SURFACE, BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE)

    resp = await ctx["user"].get(url)

    assert resp.status_code == 404, resp.text


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_field_terms_cap_boundary(ctx, surface, monkeypatch):
    """Tests the case at the response cap: a terminology holding exactly the
    cap's number of terms is listed, and one more term turns it into a 409
    with reason too_many_terms, naming the cap. The cap is
    lowered so the boundary is cheap to seed."""
    monkeypatch.setattr(_sample_helpers, "MAX_GLOBAL_FIELD_TERMS", 3)
    terms = [(f"t{i}", f"term {i}", False) for i in range(3)]
    internal_name = await _seed_terminology_field(ctx, surface=surface, terms=terms)
    url = _term_url(surface, internal_name)

    at_cap = await ctx["user"].get(url)
    terminology_idx = ctx["created"]["terminology"][-1]
    await ctx["pool"].execute(
        "INSERT INTO qiita.terminology_term (terminology_idx, term_id, label)"
        " VALUES ($1, 't3', 'term 3')",
        terminology_idx,
    )
    over_cap = await ctx["user"].get(url)

    assert at_cap.status_code == 200, at_cap.text
    assert len(at_cap.json()) == 3
    assert over_cap.status_code == 409, over_cap.text
    detail = over_cap.json()["detail"]
    assert detail["reason"] == GlobalFieldTermsRefusal.TOO_MANY_TERMS
    assert "has more than 3 terms" in detail["detail"]


def test_list_global_field_terms_declares_its_errors():
    """Tests the case where the OpenAPI spec is read: both term routes declare
    the 404 and 409 they answer."""
    paths = app.openapi()["paths"]

    for surface in (BIOSAMPLE_FIELD_SURFACE, PREP_SAMPLE_FIELD_SURFACE):
        responses = paths[surface.global_field_term_url]["get"]["responses"]
        assert {"404", "409"} <= responses.keys(), surface.global_field_term_url


@pytest.mark.parametrize("surface", SURFACES)
async def test_list_global_field_terms_anonymous(ctx, surface):
    """Tests the case where an unauthenticated caller lists a field's terms: 200."""
    internal_name = await _seed_terminology_field(
        ctx, surface=surface, terms=[("x", "x label", False)]
    )
    resp = await _anonymous_get(ctx, _term_url(surface, internal_name))
    assert resp.status_code == 200, resp.text
    assert [t["term_id"] for t in resp.json()] == ["x"]
