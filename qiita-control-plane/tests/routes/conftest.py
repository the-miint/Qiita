"""Shared fixtures and helpers for control-plane route tests.

Holds the three-role AsyncClient triple, a factory that mints a PAT carrying a
caller-chosen scope set, and the pair that drives the ineligible-owner
cases — `IneligibilityKind`, which tests parametrize over, and
`resolve_ineligible_owner_idx`, which turns one of its kinds into a principal
idx a route will reject with 422. Each route test owns its own `ctx`, because
what a route needs seeded differs per route; teardown does not, and goes
through the ordered sweep.
"""

import asyncio
import itertools
import json
import secrets
import uuid
from collections.abc import Awaitable, Callable
from enum import StrEnum
from functools import partial
from typing import Literal, NamedTuple, get_args

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_BIOSAMPLE_GLOBAL_FIELD_LIST,
    URL_BIOSAMPLE_GLOBAL_FIELD_TERM,
    URL_BIOSAMPLE_STUDY_FIELD_BY_IDX,
    URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    URL_BIOSAMPLE_STUDY_LIST,
    URL_PREP_SAMPLE_GLOBAL_FIELD_LIST,
    URL_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    URL_PREP_SAMPLE_STUDY_FIELD_BY_IDX,
    URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
    URL_PREP_SAMPLE_STUDY_LIST,
)
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, Scope, SystemRole, TokenOrigin
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    FieldDataType,
    StudyRecordView,
    WorkTicketFailureStage,
    WorkTicketState,
)
from qiita_common.models.reference import Tier

from qiita_control_plane.auth.guards import no_read_path_detail, resource_not_found_detail
from qiita_control_plane.repositories._sample_helpers import EntityMetadataSpec, SampleEntityKind
from qiita_control_plane.repositories.alignment_definition import mint_alignment_definition
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.block import MASK_SAMPLE_COMPLETED
from qiita_control_plane.repositories.exported_entity import EntityKind
from qiita_control_plane.repositories.mask_definition import mint_mask_definition
from qiita_control_plane.repositories.prep_sample import set_prep_sample_retired
from qiita_control_plane.repositories.prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC
from qiita_control_plane.routes import _helpers as route_helpers
from qiita_control_plane.testing.db_seeds import (
    disable_principal,
    fetch_export_entity_id,
    retire_biosample,
    retire_biosample_to_study_link,
    retire_prep_sample_to_study_link,
    retire_principal,
    seed_biosample,
    seed_biosample_global_field,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_global_field,
    seed_prep_sample_to_study_link,
    seed_sequenced_prep_sample,
    seed_sequenced_sample_subtype,
    seed_service_principal,
    seed_study,
    seed_study_access,
    seed_user_principal,
    set_study_default_tier,
)
from qiita_control_plane.testing.db_teardown import (
    delete_output_equivalences,
    delete_principal,
    teardown_entity_graph,
)
from qiita_control_plane.testing.unique_names import unique_field_name

# Bounds each wait a test makes on a request task, so a request that never
# returns fails the test instead of hanging the suite.
_REQUEST_TIMEOUT_S = 15


@pytest.fixture(scope="session")
def ingest_root(tmp_path_factory):
    """The one directory route tests may name a host path under.

    `submit_work_ticket` refuses an action_context host path that falls outside
    `Settings.path_ingest_roots`, so a test submitting one needs a root that
    exists on the machine running the suite. Session-scoped: the directory is
    shared, the files under it are per-test (`ingest_file`).
    """
    return tmp_path_factory.mktemp("ingest-root")


@pytest.fixture
def ingest_file(ingest_root):
    """Create a file under `ingest_root` and return its absolute path as a str.

    The submit gate also refuses a path it can prove absent, so a test that
    wants a submission to reach the *next* gate has to put a real file there.
    """

    def _make(name: str) -> str:
        path = ingest_root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
        return str(path)

    return _make


@pytest.fixture
def ingest_dir(ingest_root):
    """`ingest_file`'s directory twin — for the run-folder-shaped context keys
    (`bcl_input_dir`) the gate resolves the same way."""

    def _make(name: str) -> str:
        path = ingest_root / name
        path.mkdir(parents=True, exist_ok=True)
        return str(path)

    return _make


@pytest.fixture(autouse=True)
def _route_settings(ingest_root):
    """Stash a route-sufficient Settings on the app before every route test.

    `qiita_control_plane.main.app` is a module-level SINGLETON, and the route
    fixtures below only ever set `app.state.pool` — never `app.state.settings`. Any
    route whose dependencies read Settings (e.g. `create_upload` →
    `get_flight_signing_key`) therefore only worked when some *other* test module on
    the same xdist worker had already stashed Settings on the shared app and leaked
    it (`test_landing.py` does exactly that). Under `pytest -n auto --dist worksteal`
    the worker assignment shifts with the test set, so that leak is load-bearing and
    invisible: add tests anywhere in the suite and a route test can start 500ing with
    "Settings not initialized" for reasons entirely unrelated to it.

    This makes the route tests own their Settings instead of inheriting one by
    accident. Save/restore the prior value so we don't leak in turn.
    """
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    had_prior = hasattr(app.state, "settings")
    prior = getattr(app.state, "settings", None)
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=b"\x00" * 32,
        data_plane_url="unused",
        path_ingest_roots=(ingest_root,),
    )
    try:
        yield
    finally:
        if had_prior:
            app.state.settings = prior
        else:
            del app.state.settings


# ---------------------------------------------------------------------------
# Three-role AsyncClient triple
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def role_keyed_clients(
    postgres_pool,
    human_admin_session,
    regular_user_session,
    wet_lab_admin_session,
):
    """Yield {pool, admin, user, wet, admin_session, user_session, wet_session}.

    Sets app.state.pool so route-internal Depends(get_db_pool) resolves to
    the same pool the test uses for direct SQL, then opens three role-keyed
    AsyncClients sharing one ASGITransport. Imported by every route test's
    `ctx` fixture; per-route `ctx` adds its own `created` dict on top.
    """
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    transport = ASGITransport(app=app)
    async with (
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {human_admin_session['token']}"},
        ) as admin,
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {regular_user_session['token']}"},
        ) as user,
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {wet_lab_admin_session['token']}"},
        ) as wet,
    ):
        yield {
            "pool": postgres_pool,
            "admin": admin,
            "user": user,
            "wet": wet,
            "admin_session": human_admin_session,
            "user_session": regular_user_session,
            "wet_session": wet_lab_admin_session,
        }


# ---------------------------------------------------------------------------
# PAT-minting client factory for missing-scope tests
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def make_pat_client(postgres_pool, regular_user_session):
    """Factory: mint an ad-hoc PAT against the regular_user principal with the
    caller-supplied scope set, return an entered AsyncClient.

    Used by the per-route no-scope fixtures (e.g., no_study_write_client) to
    drive the require_scope guard with a token that omits one specific scope.
    The factory tracks every client it opens and closes them all at fixture
    teardown so individual fixtures need only call the factory.
    """
    from qiita_control_plane.auth.token import mint_api_token
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    opened: list[AsyncClient] = []

    async def _factory(*, label: str, scopes: list[Scope]) -> AsyncClient:
        # Mint a fresh PAT against the regular_user principal_idx.
        plaintext, _ = await mint_api_token(
            postgres_pool,
            principal_idx=regular_user_session["principal_idx"],
            label=label,
            scopes=scopes,
            origin=TokenOrigin.CLI,
        )
        # Open the client and remember it for teardown.
        client = AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {plaintext}"},
        )
        await client.__aenter__()
        opened.append(client)
        return client

    yield _factory

    # Close every client the factory handed out, in reverse order.
    for c in reversed(opened):
        await c.__aexit__(None, None, None)


# ---------------------------------------------------------------------------
# Shared sequencing-route fixtures and helpers
# ---------------------------------------------------------------------------
# Every sequencing-ingestion route gates on Scope.PREP_SAMPLE_WRITE and the
# WET_LAB_ADMIN role, so the three test files share one PAT-client pair and
# one instrument-run-id generator instead of redefining them per file.


@pytest_asyncio.fixture
async def no_biosample_write_client(make_pat_client):
    """A regular_user PAT with a scope set that excludes Scope.BIOSAMPLE_WRITE —
    drives the require_scope guard's missing-scope 403."""
    return await make_pat_client(label="bs-no-write", scopes=[Scope.SELF_PROFILE])


@pytest_asyncio.fixture
async def no_biosample_read_client(make_pat_client):
    """A regular_user PAT with a scope set that excludes Scope.BIOSAMPLE_READ
    so the require_scope guard's missing-scope 403 surfaces."""
    return await make_pat_client(label="bs-no-read", scopes=[Scope.SELF_PROFILE])


@pytest_asyncio.fixture
async def no_prep_sample_write_client(make_pat_client):
    """A regular_user PAT with a scope set that excludes Scope.PREP_SAMPLE_WRITE
    so the require_scope guard's missing-scope 403 surfaces."""
    return await make_pat_client(label="no-prep-sample-write", scopes=[Scope.SELF_PROFILE])


@pytest_asyncio.fixture
async def no_prep_sample_read_client(make_pat_client):
    """A regular_user PAT with a scope set that excludes Scope.PREP_SAMPLE_READ
    so the require_scope guard's missing-scope 403 surfaces on the
    sequenced-sample read endpoints."""
    return await make_pat_client(label="no-prep-sample-read", scopes=[Scope.SELF_PROFILE])


@pytest_asyncio.fixture
async def regular_user_with_prep_sample_write_client(make_pat_client):
    """A regular_user PAT scoped to only SELF_PROFILE + PREP_SAMPLE_WRITE.

    Use when a test needs the *minimal* scope set to reach a downstream
    gate; the standard `ctx["user"]` client carries the full USER ceiling."""
    return await make_pat_client(
        label="user-with-prep-sample-write",
        scopes=[Scope.SELF_PROFILE, Scope.PREP_SAMPLE_WRITE],
    )


def unique_instrument_id(prefix: str) -> str:
    """Build a per-test sequencing_run.instrument_run_id with a caller-supplied
    prefix. Used by every test that seeds a sequencing_run so the unique
    constraint never collides across parallel test runs."""
    return f"{prefix}-{secrets.token_hex(6)}"


# ---------------------------------------------------------------------------
# Shared study-access fixtures and helpers
# ---------------------------------------------------------------------------
# The study-scoped roster reads (biosample and sequenced-sample list-idxs)
# share the same require_scope(STUDY_READ) gate and the same study_access
# seeding, so the missing-scope client and the grant helper live here
# instead of being redefined per file.


@pytest_asyncio.fixture
async def no_study_read_client(make_pat_client):
    """A regular_user PAT with a scope set that excludes Scope.STUDY_READ so
    the require_scope guard's missing-scope 403 surfaces on the study-scoped
    list-idxs routes."""
    return await make_pat_client(label="no-study-read", scopes=[Scope.SELF_PROFILE])


async def make_caller_own_run(ctx, run_idx: int, *, principal_idx: int) -> None:
    """Reassign a seeded run's creator, so an ownership-gated read can be exercised
    without re-seeding the whole run -> pool -> sample chain as that principal.

    The reads under /sequencing-run gate on `require_caller_owns_run()`, whose
    bypass admits wet_lab_admin+ — so a fixture seeded by the wet-admin client
    tests only the bypass. Flipping created_by_idx is what reaches the ownership
    branch. Function-scoped fixtures tear the run down, so the change cannot leak.
    """
    await ctx["pool"].execute(
        "UPDATE qiita.sequencing_run SET created_by_idx = $1 WHERE idx = $2",
        principal_idx,
        run_idx,
    )


async def _grant_study_access(ctx, *, study_idx, principal_idx, access_tier, granted_by_idx):
    """Insert a study_access row at the named tier."""
    await seed_study_access(
        ctx["pool"],
        study_idx=study_idx,
        principal_idx=principal_idx,
        access_tier=access_tier,
        granted_by_idx=granted_by_idx,
    )


async def _seed_study(
    ctx,
    *,
    owner_idx: int,
    suffix: str,
    default_tier: Tier | None = None,
    bioproject_accession: str | None = None,
) -> int:
    """Insert a minimal study owned by `owner_idx`, append its idx to
    `ctx['created']['study']` so the sweep is given it, and return the idx.

    The title is uniquified with `suffix` plus a random token so concurrent
    tests never collide. `default_tier` is the schema default (member) unless
    given; `bioproject_accession` is NULL unless given.
    """
    study_idx = await seed_study(
        ctx["pool"],
        owner_idx=owner_idx,
        title=f"route-study-{suffix}-{secrets.token_hex(4)}",
        default_tier=default_tier,
        bioproject_accession=bioproject_accession,
    )
    ctx["created"]["study"].append(study_idx)
    return study_idx


async def swap_grant_for_public_default(pool, *, study_idx: int, principal_idx: int) -> None:
    """Make `principal_idx` read `study_idx` through its public default alone:
    delete their grant and set the study's `default_tier` to public.

    For a fixture that seeds a reader with a grant. Raises if the reader held
    none, since then the swap would test nothing.
    """
    deleted = await pool.execute(
        "DELETE FROM qiita.study_access WHERE study_idx = $1 AND principal_idx = $2",
        study_idx,
        principal_idx,
    )
    if deleted != "DELETE 1":
        raise AssertionError(f"principal {principal_idx} held no grant on study {study_idx}")
    await set_study_default_tier(pool, study_idx=study_idx, tier=Tier.PUBLIC)


async def _finish(task: asyncio.Task):
    return await asyncio.wait_for(task, _REQUEST_TIMEOUT_S)


# ---------------------------------------------------------------------------
# Study-local fields: per-entity bindings and shared matrix drivers
# ---------------------------------------------------------------------------
# Every study-local field route carries the same gate — require_scope,
# require_study_exists, and require_study_access with a wet_lab_admin bypass —
# differing only in the tier floor (create and edit at MEMBER, list at VIEWER) and, for
# create, the conflict semantics. The global-field registry read drops the two
# study gates and keeps only the scope. Each entity supplies its bindings once
# and drives every matrix through the shared helpers below.


class SampleFieldSurface(NamedTuple):
    """One entity's bindings for its field routes, study-local and global."""

    url_template: str  # create and list share this study-scoped path
    by_idx_url_template: str  # the edit path, addressing one field under a study
    idx_key: str  # response key naming the study-local row
    global_fk_key: str  # request/response key naming the global-field link
    seed_global_field: Callable[..., Awaitable[int]]
    global_created_key: str  # ctx cleanup bucket for created global rows
    global_field_table: str
    global_field_url: str  # the registry read; no path parameter
    global_field_term_url: str  # one global field's terms, by {internal_name}
    read_scope: Scope  # what the registry read requires
    # Fixture name for a PAT client that lacks this entity's write scope. A
    # test requests both entities' fixtures and selects on this name, an async
    # fixture not being materializable on demand from inside a test body.
    no_write_scope_fixture: str
    # The production per-entity metadata bindings, so a seed that writes a
    # metadata row stays one definition rather than one per entity.
    metadata_spec: EntityMetadataSpec

    @property
    def global_idx_key(self) -> str:
        """The response key naming a registry row's own idx.

        The same spelling as the study-local row's link to it: both models
        alias one per-entity wire constant, so there is a single string here
        rather than two that could drift apart.
        """
        return self.global_fk_key


BIOSAMPLE_FIELD_SURFACE = SampleFieldSurface(
    url_template=URL_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    by_idx_url_template=URL_BIOSAMPLE_STUDY_FIELD_BY_IDX,
    idx_key="biosample_study_field_idx",
    global_fk_key="biosample_global_field_idx",
    seed_global_field=seed_biosample_global_field,
    global_created_key="biosample_global_field",
    global_field_table="qiita.biosample_global_field",
    global_field_url=URL_BIOSAMPLE_GLOBAL_FIELD_LIST,
    global_field_term_url=URL_BIOSAMPLE_GLOBAL_FIELD_TERM,
    read_scope=Scope.BIOSAMPLE_READ,
    no_write_scope_fixture="no_biosample_write_client",
    metadata_spec=BIOSAMPLE_METADATA_SPEC,
)
PREP_SAMPLE_FIELD_SURFACE = SampleFieldSurface(
    url_template=URL_PREP_SAMPLE_STUDY_FIELD_BY_STUDY,
    by_idx_url_template=URL_PREP_SAMPLE_STUDY_FIELD_BY_IDX,
    idx_key="prep_sample_study_field_idx",
    global_fk_key="prep_sample_global_field_idx",
    seed_global_field=seed_prep_sample_global_field,
    global_created_key="prep_sample_global_field",
    global_field_table="qiita.prep_sample_global_field",
    global_field_url=URL_PREP_SAMPLE_GLOBAL_FIELD_LIST,
    global_field_term_url=URL_PREP_SAMPLE_GLOBAL_FIELD_TERM,
    read_scope=Scope.PREP_SAMPLE_READ,
    no_write_scope_fixture="no_prep_sample_write_client",
    metadata_spec=PREP_SAMPLE_METADATA_SPEC,
)
SAMPLE_FIELD_SURFACES = (BIOSAMPLE_FIELD_SURFACE, PREP_SAMPLE_FIELD_SURFACE)

# The value column each declared type is written through, which the metadata
# field-contract trigger requires a row to match. Terminology is absent: its
# value is a term reference, which no caller here seeds.
VALUE_COLUMN_FOR_DATA_TYPE = {
    FieldDataType.TEXT: "value_text",
    FieldDataType.NUMERIC: "value_numeric",
    FieldDataType.BOOLEAN: "value_boolean",
    FieldDataType.DATE: "value_date",
}


async def seed_sample_with_value(
    ctx,
    surface: SampleFieldSurface,
    *,
    study_idx: int,
    study_field_idx: int,
    value: object | None = None,
    data_type: FieldDataType = FieldDataType.TEXT,
    missing_reason_name: str | None = None,
    publish: bool = False,
    retire_link: bool = False,
) -> int:
    """Seed one sample of `surface`'s entity holding one value through
    study_field_idx, and return that sample's idx.

    Exactly one of value / missing_reason_name carries the row's content, and
    data_type picks the column the value is written through, which must be the
    type the field was declared with. publish flips is_published on the
    prep_sample's study link, freezing every row that prep reaches against
    further UPDATE. retire_link retires the seeded sample's own link to the
    study, which freezes its values against a rewrite for a different reason.
    """
    assert (value is None) != (missing_reason_name is None), (
        "seed exactly one of value / missing_reason_name"
    )
    value_column = VALUE_COLUMN_FOR_DATA_TYPE[data_type]
    pool = ctx["pool"]
    spec = surface.metadata_spec
    owner_idx = ctx["wet_session"]["principal_idx"]

    # One seed serves both entities: the biosample surface keys its metadata on
    # the biosample, the prep_sample surface on the prep that references it.
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=owner_idx
    )
    ctx["created"]["biosample"].append(biosample_idx)
    ctx["created"]["prep_sample"].append(prep_sample_idx)
    entity_idx = {
        SampleEntityKind.BIOSAMPLE: biosample_idx,
        SampleEntityKind.PREP_SAMPLE: prep_sample_idx,
    }[spec.entity_kind]

    # Both link rows: the prep link's biosample-link precondition holds only
    # once the biosample link exists, and publication rides the prep link.
    await seed_biosample_to_study_link(
        pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
    )
    await seed_prep_sample_to_study_link(
        pool, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=owner_idx
    )

    missing_reason_idx = None
    if missing_reason_name is not None:
        missing_reason_idx = await pool.fetchval(
            "SELECT idx FROM qiita.missing_value_reason WHERE name = $1", missing_reason_name
        )
        assert missing_reason_idx is not None, (
            f"no missing_value_reason named {missing_reason_name!r}"
        )

    await pool.execute(
        f"INSERT INTO {spec.metadata_table}"
        f" ({spec.entity_key_column}, {spec.study_field_idx_column},"
        f" {value_column}, value_missing_reason_idx, created_by_idx)"
        " VALUES ($1, $2, $3, $4, $5)",
        entity_idx,
        study_field_idx,
        value,
        missing_reason_idx,
        owner_idx,
    )

    if publish:
        # The publish action: FALSE -> TRUE on the link. OLD.is_published is
        # still FALSE here, so the link's own lock permits this UPDATE.
        await pool.execute(
            "UPDATE qiita.prep_sample_to_study SET is_published = TRUE"
            " WHERE prep_sample_idx = $1 AND study_idx = $2",
            prep_sample_idx,
            study_idx,
        )

    if retire_link:
        # After the row exists: the same guard refuses a write through a
        # retired link, so retiring first would refuse this seed's own INSERT.
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE:
            await retire_biosample_to_study_link(
                pool,
                biosample_idx=biosample_idx,
                study_idx=study_idx,
                retired_by_idx=owner_idx,
            )
        else:
            await retire_prep_sample_to_study_link(
                pool,
                prep_sample_idx=prep_sample_idx,
                study_idx=study_idx,
                retired_by_idx=owner_idx,
            )

    return entity_idx


def sibling_field_surface(surface: SampleFieldSurface) -> SampleFieldSurface:
    """Return the other entity's field surface, for a case that must show one
    entity's binding does not satisfy the other's."""
    (sibling,) = [other for other in SAMPLE_FIELD_SURFACES if other is not surface]
    return sibling


async def post_study_field(*, surface: SampleFieldSurface, client, study_idx: int, **body):
    """POST one entity's create-field route."""
    resp = await client.post(surface.url_template.format(study_idx=study_idx), json=body)
    return resp


async def patch_study_field(
    *,
    surface: SampleFieldSurface,
    client,
    study_idx: int,
    study_field_idx: int,
    if_match: str | None,
    **body,
):
    """PATCH one entity's edit-field route and return the response untouched.

    if_match None omits the header, which is how the 428 case is driven.
    """
    headers = {} if if_match is None else {IF_MATCH_HEADER: if_match}
    return await client.patch(
        surface.by_idx_url_template.format(study_idx=study_idx, study_field_idx=study_field_idx),
        json=body,
        headers=headers,
    )


async def get_study_field(
    *, surface: SampleFieldSurface, client, study_idx: int, study_field_idx: int
):
    """GET one entity's read-field route and return the response untouched."""
    return await client.get(
        surface.by_idx_url_template.format(study_idx=study_idx, study_field_idx=study_field_idx)
    )


async def _seed_field_global(ctx, *, surface: SampleFieldSurface, label: str) -> int:
    """Seed one global field for `surface`'s entity and track it for cleanup."""
    suffix = secrets.token_hex(4)
    global_idx = await surface.seed_global_field(
        ctx["pool"],
        internal_name=f"{label}_{suffix}",
        display_name=f"Global {label} {suffix}",
        data_type=FieldDataType.TEXT,
        created_by_idx=SYSTEM_PRINCIPAL_IDX,
    )
    ctx["created"][surface.global_created_key].append(global_idx)
    return global_idx


# The access-matrix row whose study has a public default tier, read by a regular
# user who holds no grant on it. A public default admits a read and no write, so
# the row is allowed at the VIEWER floor and refused above it.
PUBLIC_DEFAULT_CASE = "public_default"


# case -> (study owner, tier granted to the regular user, calling client,
# expected status). A None owner means no study is seeded, so the path idx
# names a study that does not exist. A None status means the case is allowed
# and the driver's caller supplies the success status its route returns, which
# is what lets the create and edit routes share this table despite answering
# 201 and 200.
# The rows sit at the MEMBER floor, so a member grant is admitted and a viewer
# grant is the case below it. What a member may then create or edit is bounded
# by the field's tier, which the field-rule tests pin, not this table.
_STUDY_FIELD_MEMBER_FLOOR_AUTHZ: dict[str, tuple[str | None, Tier | None, str, int | None]] = {
    "owner": ("user", None, "user", None),
    "admin_grant": ("wet", Tier.ADMIN, "user", None),
    "member_grant": ("wet", Tier.MEMBER, "user", None),
    "wet_lab_admin_bypass": ("user", None, "wet", None),
    "no_access": ("wet", None, "user", 403),
    PUBLIC_DEFAULT_CASE: ("wet", None, "user", 403),
    "below_member_viewer": ("wet", Tier.VIEWER, "user", 403),
    "missing_scope": ("user", None, "no_scope", 403),
    "nonexistent_study": (None, None, "wet", 404),
}
STUDY_FIELD_MEMBER_FLOOR_AUTHZ_CASES = tuple(_STUDY_FIELD_MEMBER_FLOOR_AUTHZ)
# The create route's own name for the table it drives; the edit route drives
# the same rows.
STUDY_FIELD_CREATE_AUTHZ_CASES = STUDY_FIELD_MEMBER_FLOOR_AUTHZ_CASES


async def _seed_authz_case_study(ctx, *, owner_key: str | None, grant_tier, case: str) -> int:
    """Seed the study one access case needs and return the idx to put in the path.

    A None owner_key seeds nothing and returns an idx above every existing
    study, so the caller exercises the missing-study 404. Otherwise the study is
    owned by ctx[f'{owner_key}_session'] and, when grant_tier is given, the
    regular user gets a study_access row at that tier. The `PUBLIC_DEFAULT_CASE`
    study's default tier is public; every other study's is the schema default.
    """
    if owner_key is None:
        max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.study")
        return max_idx + 100_000

    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx[f"{owner_key}_session"]["principal_idx"],
        suffix=f"authz-{case}",
        default_tier=Tier.PUBLIC if case == PUBLIC_DEFAULT_CASE else None,
    )
    if grant_tier is not None:
        await _grant_study_access(
            ctx,
            study_idx=study_idx,
            principal_idx=ctx["user_session"]["principal_idx"],
            access_tier=grant_tier,
            granted_by_idx=ctx["wet_session"]["principal_idx"],
        )
    return study_idx


async def assert_study_field_authz(
    ctx,
    *,
    case: str,
    cases: dict[str, tuple[str | None, Tier | None, str, int | None]],
    surface: SampleFieldSurface,
    no_scope_client,
    send,
    success_status: int,
) -> None:
    """Drive one access case of a study-local field route and assert its status.

    `case` names a row of `cases`, which fixes the study's ownership, any grant
    to the regular user, the calling client, and the expected status; a None
    status means the case is allowed and `success_status` is expected instead.
    `send(ctx, surface, client, study_idx)` issues the route's request and
    returns the response, so one driver serves routes with different verbs,
    bodies, and success statuses. `no_scope_client` is a PAT client lacking the
    route's own scope.
    """
    owner_key, grant_tier, client_key, expected_status = cases[case]
    client = {"user": ctx["user"], "wet": ctx["wet"], "no_scope": no_scope_client}[client_key]
    study_idx = await _seed_authz_case_study(
        ctx, owner_key=owner_key, grant_tier=grant_tier, case=case
    )

    resp = await send(ctx, surface, client, study_idx)
    assert resp.status_code == (success_status if expected_status is None else expected_status), (
        resp.text
    )


async def _send_study_field_create(ctx, surface, client, study_idx):
    """Issue the create request one access case needs."""
    return await post_study_field(
        surface=surface,
        client=client,
        study_idx=study_idx,
        display_name=unique_field_name("Authz"),
        data_type=FieldDataType.TEXT,
    )


async def assert_study_field_create_authz(
    ctx,
    *,
    case: str,
    surface: SampleFieldSurface,
    no_scope_client,
) -> None:
    """Drive one access case of a study-local field create."""
    await assert_study_field_authz(
        ctx,
        case=case,
        cases=_STUDY_FIELD_MEMBER_FLOOR_AUTHZ,
        surface=surface,
        no_scope_client=no_scope_client,
        send=_send_study_field_create,
        success_status=201,
    )


# case -> (study owner, tier granted to the regular user, calling client,
# expected status) for the list route. Mirrors the create matrix but at the
# VIEWER floor, so a member grant must succeed here; that pair is what
# pins the two routes to different tiers.
_STUDY_FIELD_LIST_AUTHZ: dict[str, tuple[str | None, Tier | None, str, int | None]] = {
    "owner": ("user", None, "user", None),
    "viewer_grant": ("wet", Tier.VIEWER, "user", None),
    "member_grant": ("wet", Tier.MEMBER, "user", None),
    "admin_grant": ("wet", Tier.ADMIN, "user", None),
    "wet_lab_admin_bypass": ("user", None, "wet", None),
    "no_access": ("wet", None, "user", 403),
    PUBLIC_DEFAULT_CASE: ("wet", None, "user", None),
    "missing_scope": ("user", None, "no_scope", 403),
    "nonexistent_study": (None, None, "wet", 404),
}
STUDY_FIELD_LIST_AUTHZ_CASES = tuple(_STUDY_FIELD_LIST_AUTHZ)


async def assert_study_field_list_authz(
    ctx,
    *,
    case: str,
    surface: SampleFieldSurface,
    no_scope_client,
) -> None:
    """Drive one access case of a study-local field list and assert its status.

    `case` names a row of the list access matrix. `no_scope_client` is a PAT
    client lacking the route's read scope.
    """
    await assert_study_field_authz(
        ctx,
        case=case,
        cases=_STUDY_FIELD_LIST_AUTHZ,
        surface=surface,
        no_scope_client=no_scope_client,
        send=_send_study_field_list,
        success_status=200,
    )


async def _send_study_field_list(ctx, surface, client, study_idx):
    """Issue the list request one access case needs."""
    return await client.get(surface.url_template.format(study_idx=study_idx))


async def assert_study_field_get_authz(
    ctx,
    *,
    case: str,
    surface: SampleFieldSurface,
    no_scope_client,
) -> None:
    """Drive one access case of a study-local field read and assert its status.

    `case` names a row of the list access matrix, which the read shares: both
    return a field definition and no metadata value, so both sit at the viewer
    floor. `no_scope_client` is a PAT client lacking the route's read scope.
    """
    await assert_study_field_authz(
        ctx,
        case=case,
        cases=_STUDY_FIELD_LIST_AUTHZ,
        surface=surface,
        no_scope_client=no_scope_client,
        send=_send_study_field_get,
        success_status=200,
    )


async def _send_study_field_get(ctx, surface, client, study_idx):
    """Issue the read request one access case needs.

    The field is seeded by the wet client, which clears the gate on every
    seeded study; the case's own client is the one being judged. The
    nonexistent-study row has no study to seed into, so the seed fails and the
    request goes out against an unresolvable idx — the study gate answers
    before the path's field idx is looked up either way.
    """
    seeded = await post_study_field(
        surface=surface,
        client=ctx["wet"],
        study_idx=study_idx,
        display_name=unique_field_name("Authz"),
        data_type=FieldDataType.TEXT,
    )
    study_field_idx = seeded.json()[surface.idx_key] if seeded.status_code == 201 else 1
    return await get_study_field(
        surface=surface,
        client=client,
        study_idx=study_idx,
        study_field_idx=study_field_idx,
    )


# case -> expected status for the create's conflict / bad-reference surface.
_STUDY_FIELD_CREATE_CONFLICT: dict[str, int] = {
    "duplicate_name": 409,
    "different_global": 409,
    "unknown_global_fk": 422,
}
STUDY_FIELD_CREATE_CONFLICT_CASES = tuple(_STUDY_FIELD_CREATE_CONFLICT)


async def assert_study_field_create_conflict(
    ctx,
    *,
    case: str,
    surface: SampleFieldSurface,
) -> None:
    """Drive one conflict case of a study-local field create and assert its status.

    Each case builds its own precondition on a caller-owned study: a name
    already minted on the study, that name already bound to a different global
    field, or a global-field link naming no row at all.
    """
    expected_status = _STUDY_FIELD_CREATE_CONFLICT[case]
    study_idx = await _seed_study(
        ctx,
        owner_idx=ctx["user_session"]["principal_idx"],
        suffix=f"conflict-{case}",
    )
    display_name = unique_field_name("Conflict")

    if case == "unknown_global_fk":
        # Table name comes from the frozen surface constant, never from input.
        max_idx = await ctx["pool"].fetchval(
            f"SELECT COALESCE(MAX(idx), 0) FROM {surface.global_field_table}"
        )
        body = {"display_name": display_name, surface.global_fk_key: max_idx + 100_000}
    elif case == "different_global":
        # The first create binds the name to global A; the retry aims the same
        # name at global B, which the propagate guard refuses.
        global_a = await _seed_field_global(ctx, surface=surface, label="cfa")
        global_b = await _seed_field_global(ctx, surface=surface, label="cfb")
        first = await post_study_field(
            surface=surface,
            client=ctx["user"],
            study_idx=study_idx,
            display_name=display_name,
            **{surface.global_fk_key: global_a},
        )
        assert first.status_code == 201, first.text
        body = {"display_name": display_name, surface.global_fk_key: global_b}
    else:
        first = await post_study_field(
            surface=surface,
            client=ctx["user"],
            study_idx=study_idx,
            display_name=display_name,
            data_type=FieldDataType.TEXT,
        )
        assert first.status_code == 201, first.text
        body = {"display_name": display_name, "data_type": FieldDataType.TEXT}

    resp = await post_study_field(surface=surface, client=ctx["user"], study_idx=study_idx, **body)
    assert resp.status_code == expected_status, resp.text
    if case == "duplicate_name":
        assert "already" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# Study-scoped sample routes: shared access matrix
# ---------------------------------------------------------------------------


# case -> (study owner, tier granted to the regular user, calling client,
# expected status) for the study-scoped sample reads: every study read's VIEWER
# minimum, plus an unauthenticated row. "anon" names the
# unauthenticated client the driver builds rather than one the caller supplies.
# What each tier then sees of the biosample's or sequenced_sample's values is
# not this table's subject; the metadata visibility route tests pin that.
_STUDY_SCOPED_SAMPLE_READ_AUTHZ: dict[str, tuple[str | None, Tier | None, str, int | None]] = {
    "owner": ("user", None, "user", None),
    "viewer_grant": ("wet", Tier.VIEWER, "user", None),
    "member_grant": ("wet", Tier.MEMBER, "user", None),
    "admin_grant": ("wet", Tier.ADMIN, "user", None),
    "wet_lab_admin_bypass": ("user", None, "wet", None),
    "no_access": ("wet", None, "user", 403),
    PUBLIC_DEFAULT_CASE: ("wet", None, "user", None),
    "missing_scope": ("user", None, "no_scope", 403),
    "anonymous": ("user", None, "anon", 401),
    "nonexistent_study": (None, None, "wet", 404),
}
STUDY_SCOPED_SAMPLE_READ_AUTHZ_CASES = tuple(_STUDY_SCOPED_SAMPLE_READ_AUTHZ)

# The same shape for the study-scoped sample writes, at the MEMBER floor: the
# member and viewer grants pin the floor from either side. Which fields and
# values a member may then write is not this table's subject; the metadata
# visibility route tests pin that.
_STUDY_SCOPED_SAMPLE_WRITE_AUTHZ: dict[str, tuple[str | None, Tier | None, str, int | None]] = {
    "owner": ("user", None, "user", None),
    "admin_grant": ("wet", Tier.ADMIN, "user", None),
    "member_grant": ("wet", Tier.MEMBER, "user", None),
    "wet_lab_admin_bypass": ("user", None, "wet", None),
    "no_access": ("wet", None, "user", 403),
    PUBLIC_DEFAULT_CASE: ("wet", None, "user", 403),
    "below_member_viewer": ("wet", Tier.VIEWER, "user", 403),
    "missing_scope": ("user", None, "no_scope", 403),
    "anonymous": ("user", None, "anon", 401),
    "nonexistent_study": (None, None, "wet", 404),
}
STUDY_SCOPED_SAMPLE_WRITE_AUTHZ_CASES = tuple(_STUDY_SCOPED_SAMPLE_WRITE_AUTHZ)

# The write rows at the ADMIN floor instead: a member grant is the case below it.
_STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ: dict[str, tuple[str | None, Tier | None, str, int | None]] = {
    **{k: v for k, v in _STUDY_SCOPED_SAMPLE_WRITE_AUTHZ.items() if k != "member_grant"},
    "below_admin_member": ("wet", Tier.MEMBER, "user", 403),
}
STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ_CASES = tuple(_STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ)

# Path idx for the case whose study does not exist: no sample is seeded, and
# the study gate answers before anything reads this.
_UNUSED_SAMPLE_IDX = 1


async def _assert_study_scoped_sample_authz(
    ctx,
    *,
    cases: dict[str, tuple[str | None, Tier | None, str, int | None]],
    case: str,
    no_scope_client,
    seed_sample,
    send,
    success_status: int,
    required_scope: str,
) -> None:
    """Drive one access case of a study-scoped sample route and assert its status.

    `case` names a row of `cases`, one of the study-scoped sample tables above,
    which fixes the study's ownership, any grant to the regular user, the
    calling client, and the expected status; a None status means the case is
    allowed and `success_status` is expected instead.
    `seed_sample(ctx, study_idx)` seeds the sample the route addresses and
    returns its idx, and `send(client, study_idx, sample_idx)` issues the
    request, so one driver serves routes with different verbs and bodies.
    `no_scope_client` is a PAT client lacking the route's own scope, and
    `required_scope` is the scope it lacks: the missing-scope row asserts the
    refusal names it, so a route wired to a different scope inside the caller's
    ceiling is not mistaken for a correctly-wired one.

    The unauthenticated case drives the ASGI app directly, since every role
    client carries a token by construction.
    """
    owner_key, grant_tier, client_key, expected_status = cases[case]
    study_idx = await _seed_authz_case_study(
        ctx, owner_key=owner_key, grant_tier=grant_tier, case=case
    )
    # A case with no study has nothing to hang a sample off; the study gate
    # answers before the route reads the sample either way.
    sample_idx = _UNUSED_SAMPLE_IDX if owner_key is None else await seed_sample(ctx, study_idx)

    if client_key == "anon":
        # Deferred like every other reference to the app in this file: importing
        # it constructs the FastAPI application.
        from qiita_control_plane.main import app

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
            resp = await send(anon, study_idx, sample_idx)
    else:
        client = {"user": ctx["user"], "wet": ctx["wet"], "no_scope": no_scope_client}[client_key]
        resp = await send(client, study_idx, sample_idx)

    assert resp.status_code == (success_status if expected_status is None else expected_status), (
        resp.text
    )
    # Status alone does not say which scope was missing, and every scope in the
    # caller's role ceiling would refuse this client just as flatly.
    if client_key == "no_scope":
        assert required_scope in resp.json()["detail"], resp.text


async def assert_study_scoped_sample_read_authz(ctx, *, case: str, **kwargs) -> None:
    """Drive one access case of a study-scoped sample read (VIEWER floor)."""
    await _assert_study_scoped_sample_authz(
        ctx, cases=_STUDY_SCOPED_SAMPLE_READ_AUTHZ, case=case, **kwargs
    )


async def assert_study_scoped_sample_write_authz(ctx, *, case: str, **kwargs) -> None:
    """Drive one access case of a study-scoped sample write (MEMBER floor)."""
    await _assert_study_scoped_sample_authz(
        ctx, cases=_STUDY_SCOPED_SAMPLE_WRITE_AUTHZ, case=case, **kwargs
    )


async def assert_study_scoped_sample_admin_authz(ctx, *, case: str, **kwargs) -> None:
    """Drive one access case of a study-scoped sample route at the ADMIN floor."""
    await _assert_study_scoped_sample_authz(
        ctx, cases=_STUDY_SCOPED_SAMPLE_ADMIN_AUTHZ, case=case, **kwargs
    )


# ---------------------------------------------------------------------------
# One sample's study roster: shared driver for the biosample and prep_sample reads
# ---------------------------------------------------------------------------


class SampleStudyListSurface(NamedTuple):
    """One entity's bindings for the read of the studies that a single sample
    of it is linked to."""

    url_template: str
    idx_param: str  # the path placeholder naming the sample
    metadata_spec: EntityMetadataSpec
    read_scope: Scope  # what the read requires
    # The 403 detail for a regular user with no grant on any linked study, given
    # the sample's idx.
    regular_user_refusal: Callable[[int], str]
    # Whether a retired sample answers 404 rather than its roster.
    hides_retired_sample: bool


BIOSAMPLE_STUDY_LIST_SURFACE = SampleStudyListSurface(
    url_template=URL_BIOSAMPLE_STUDY_LIST,
    idx_param="biosample_idx",
    metadata_spec=BIOSAMPLE_METADATA_SPEC,
    read_scope=Scope.BIOSAMPLE_READ,
    regular_user_refusal=partial(no_read_path_detail, BIOSAMPLE_METADATA_SPEC.entity_kind),
    hides_retired_sample=True,
)
PREP_SAMPLE_STUDY_LIST_SURFACE = SampleStudyListSurface(
    url_template=URL_PREP_SAMPLE_STUDY_LIST,
    idx_param="prep_sample_idx",
    metadata_spec=PREP_SAMPLE_METADATA_SPEC,
    read_scope=Scope.PREP_SAMPLE_READ,
    regular_user_refusal=lambda _sample_idx: (
        f"requires system_role at least {str(SystemRole.WET_LAB_ADMIN)!r}"
    ),
    hides_retired_sample=False,
)

# How many studies each roster case links its sample to; the remaining cases
# need one study only so that the refusal is made on a real, linked sample.
_SAMPLE_STUDY_LIST_LINK_COUNTS = {
    "two_links": 2,
    "accessions": 1,
    "retired_link": 2,
    "retired_sample": 1,
    "no_links": 0,
    "regular_user": 1,
    "anonymous": 1,
    "missing_scope": 1,
}
SAMPLE_STUDY_LIST_CASES = (*_SAMPLE_STUDY_LIST_LINK_COUNTS, "missing_sample")


async def seed_sample_linked_to_studies(
    ctx, *, spec: EntityMetadataSpec, owner_idx: int, study_idxs: list[int]
) -> int:
    """Seed one biosample, plus a sequenced prep_sample of it for the
    prep_sample spec, link what was seeded (non-retired) to each study, track
    every row, and return the idx of the spec's entity.

    The biosample link goes first: a prep_sample_to_study link is rejected
    unless its biosample is already linked to the study.
    """
    pool = ctx["pool"]
    biosample_idx = await seed_biosample(pool, owner_idx=owner_idx, created_by_idx=owner_idx)
    ctx["created"]["biosample"].append(biosample_idx)
    is_prep_sample = spec.entity_kind == SampleEntityKind.PREP_SAMPLE
    prep_sample_idx = None
    if is_prep_sample:
        prep_sample_idx = await seed_sequenced_prep_sample(
            pool, biosample_idx=biosample_idx, owner_idx=owner_idx
        )
        ctx["created"]["prep_sample"].append(prep_sample_idx)

    # Biosample link first, then the prep link that depends on it.
    for study_idx in study_idxs:
        await seed_biosample_to_study_link(
            pool, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner_idx
        )
        if is_prep_sample:
            await seed_prep_sample_to_study_link(
                pool,
                prep_sample_idx=prep_sample_idx,
                study_idx=study_idx,
                created_by_idx=owner_idx,
            )
    sample_idx = prep_sample_idx if is_prep_sample else biosample_idx
    return sample_idx


async def study_list_item(
    pool, study_idx: int, record_view: StudyRecordView = StudyRecordView.FULL
) -> dict:
    """The study-list row that a study roster carries for one linked study at
    `record_view`, read from the tables. A public-view row has no study_idx."""
    row = await pool.fetchrow(
        "SELECT title, bioproject_accession, ena_study_accession FROM qiita.study WHERE idx = $1",
        study_idx,
    )
    item = {
        "export_entity_id": await fetch_export_entity_id(
            pool, kind=EntityKind.STUDY, entity_idx=study_idx
        ),
        **dict(row),
        "record_view": record_view,
    }
    if record_view is not StudyRecordView.PUBLIC:
        item = {"study_idx": study_idx, **item}
    return item


async def assert_sample_study_list(
    ctx, *, case: str, surface: SampleStudyListSurface, no_scope_client
) -> None:
    """Drive one case of a sample's study-roster read and assert its response.

    `case` names one of SAMPLE_STUDY_LIST_CASES. A read that succeeds is
    compared whole against the expected StudyListResponse. A refusal is compared
    by status and detail, so that it shows which gate refused. `no_scope_client`
    is a PAT client lacking the route's read scope.
    """
    spec = surface.metadata_spec
    owner_idx = ctx["wet_session"]["principal_idx"]

    # A missing sample answers 404 before anything is read.
    if case == "missing_sample":
        missing_idx = 2_000_000_000
        resp = await ctx["wet"].get(surface.url_template.format(**{surface.idx_param: missing_idx}))
        assert (resp.status_code, resp.json()) == (
            404,
            {"detail": resource_not_found_detail(spec.entity_kind, missing_idx)},
        )
        return

    # Seed the sample linked to the case's studies.
    study_idxs = [
        await _seed_study(ctx, owner_idx=owner_idx, suffix=f"roster-{case}-{i}")
        for i in range(_SAMPLE_STUDY_LIST_LINK_COUNTS[case])
    ]
    sample_idx = await seed_sample_linked_to_studies(
        ctx, spec=spec, owner_idx=owner_idx, study_idxs=study_idxs
    )
    url = surface.url_template.format(**{surface.idx_param: sample_idx})

    # Adjust the seeded state, and what the read should then return, per case.
    if case == "accessions":
        # idx-derived accessions keep the study UNIQUE constraints collision-free.
        study_idx = study_idxs[0]
        await ctx["pool"].execute(
            "UPDATE qiita.study SET bioproject_accession = $2, ena_study_accession = $3"
            " WHERE idx = $1",
            study_idx,
            f"PRJ-{study_idx}",
            f"ERP-{study_idx}",
        )
    elif case == "retired_link":
        retired_study_idx = study_idxs[1]
        if spec.entity_kind == SampleEntityKind.PREP_SAMPLE:
            await retire_prep_sample_to_study_link(
                ctx["pool"],
                prep_sample_idx=sample_idx,
                study_idx=retired_study_idx,
                retired_by_idx=owner_idx,
            )
        else:
            await retire_biosample_to_study_link(
                ctx["pool"],
                biosample_idx=sample_idx,
                study_idx=retired_study_idx,
                retired_by_idx=owner_idx,
            )
        study_idxs = study_idxs[:1]
    elif case == "retired_sample":
        # Retiring the sample hides its roster where the surface says so.
        if spec.entity_kind == SampleEntityKind.PREP_SAMPLE:
            async with ctx["pool"].acquire() as conn:
                await set_prep_sample_retired(
                    conn,
                    prep_sample_idx=sample_idx,
                    retired=True,
                    retired_by_idx=owner_idx,
                    reason=None,
                )
        else:
            await retire_biosample(ctx["pool"], biosample_idx=sample_idx, retired_by_idx=owner_idx)

    # Issue the read as the case's caller.
    if case == "anonymous":
        # Deferred like every other reference to the app in this file: importing
        # it constructs the FastAPI application.
        from qiita_control_plane.main import app

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
            resp = await anon.get(url)
    else:
        client = {"regular_user": ctx["user"], "missing_scope": no_scope_client}.get(
            case, ctx["wet"]
        )
        resp = await client.get(url)

    # A token lacking a scope that its role grants also gets a re-login hint
    # appended to the detail, so the scope refusal is matched on its prefix.
    if case == "missing_scope":
        scope_refused = resp.json()["detail"].startswith(
            f"missing required scope {str(surface.read_scope)!r}"
        )
        assert (resp.status_code, scope_refused) == (403, True), resp.text
        return
    refusals = {
        "regular_user": (403, surface.regular_user_refusal(sample_idx)),
        "anonymous": (401, "authentication required"),
    }
    if surface.hides_retired_sample:
        refusals["retired_sample"] = (404, resource_not_found_detail(spec.entity_kind, sample_idx))
    if case in refusals:
        refused_status, refused_detail = refusals[case]
        assert (resp.status_code, resp.json()) == (refused_status, {"detail": refused_detail})
        return
    expected_studies = [await study_list_item(ctx["pool"], s) for s in sorted(study_idxs)]
    expected = {
        "studies": expected_studies,
        "count": len(expected_studies),
        "truncated": False,
        "caller_system_role": SystemRole.WET_LAB_ADMIN,
    }
    assert (resp.status_code, resp.json()) == (200, expected)


# ---------------------------------------------------------------------------
# ETag helpers for If-Match PATCH routes
# ---------------------------------------------------------------------------


UpdatedAtEtagTable = Literal[
    "qiita.biosample",
    "qiita.biosample_study_field",
    "qiita.prep_sample_study_field",
    "qiita.study",
]


async def etag_for_row(pool, *, table: UpdatedAtEtagTable, row_idx: int) -> str:
    """Build the quoted ISO-8601 ETag a PATCH route emits for a row whose
    ETag is its own updated_at.

    A biosample's ETag equals its updated_at only while none of its read's
    metadata is newer (`routes._helpers.representation_etag`). Reads
    updated_at directly so the helper does not depend on the route's
    behavior; the on-the-wire wording matches the routes'.
    """
    # Python does not enforce Literal at runtime; the f-string below is raw SQL.
    if table not in get_args(UpdatedAtEtagTable):
        raise ValueError(f"etag_for_row rejects table: {table!r}")
    updated_at = await pool.fetchval(f"SELECT updated_at FROM {table} WHERE idx = $1", row_idx)
    return f'"{updated_at.isoformat()}"'


async def assert_submission_error_cleared_on_new_attempt(
    client, url: str, *, initial_etag: str
) -> dict:
    """Drive the shared clear-submission-error-on-new-attempt trigger and
    assert it fired, for any entity exposing the submission-tracking pair.

    Seeds a submission_error via one PATCH, then bumps last_submission_at
    alone via a second PATCH (using the first response's ETag as If-Match);
    asserts the trigger nulled the error. `initial_etag` is the row's current
    If-Match. Returns the final PATCH body so a caller can layer
    entity-specific assertions on top.
    """
    seed = await client.patch(
        url, json={"submission_error": "ENA timed out"}, headers={IF_MATCH_HEADER: initial_etag}
    )
    assert seed.status_code == 200, seed.text
    assert seed.json()["submission_error"] == "ENA timed out"

    bump = await client.patch(
        url,
        json={"last_submission_at": "2026-02-01T08:30:00+00:00"},
        headers={IF_MATCH_HEADER: seed.headers[ETAG_HEADER]},
    )
    assert bump.status_code == 200, bump.text
    body = bump.json()
    assert body["last_submission_at"] is not None
    assert body["submission_error"] is None
    return body


# ---------------------------------------------------------------------------
# Owner-eligibility 422 cases
# ---------------------------------------------------------------------------
# All ineligibility paths collapse to one 422 detail by design (avoids leaking
# principal-state to callers probing arbitrary owner_idx values). Each case
# locks in that the matching backend code path emits 422 — a regression where
# one input accidentally yields 500 / 409 / 201 surfaces here.


class IneligibilityKind(StrEnum):
    """One per non-eligible owner_idx shape. Pytest renders the StrEnum value
    as the parametrized test id (e.g., test_x[system_principal])."""

    SYSTEM_PRINCIPAL = "system_principal"
    NONEXISTENT = "nonexistent"
    SERVICE_ACCOUNT = "service_account"
    DISABLED = "disabled"
    RETIRED = "retired"
    INCOMPLETE_PROFILE = "incomplete_profile"


OWNER_INELIGIBILITY_KINDS = list(IneligibilityKind)


async def resolve_ineligible_owner_idx(
    pool,
    *,
    kind: IneligibilityKind,
    prefix: str,
    created: dict,
) -> int:
    """Resolve the owner_idx for one ineligibility kind, seeding a principal
    when the kind needs one.

    Caller passes the route-specific `prefix` (e.g., 'bs-route-elig',
    'st-route-elig') so seeded display_names stay scoped to the suite, and a
    `created` dict carrying the 'user_principals' and
    'service_account_principals' keys this appends to.
    """
    # The system principal exists but has no qiita.user row → is_user=False.
    if kind is IneligibilityKind.SYSTEM_PRINCIPAL:
        return SYSTEM_PRINCIPAL_IDX

    # An idx past the highest existing principal → fetch_user_eligibility None.
    if kind is IneligibilityKind.NONEXISTENT:
        max_idx = await pool.fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.principal")
        return max_idx + 100_000

    # Service-account-kind principal → is_user=False.
    if kind is IneligibilityKind.SERVICE_ACCOUNT:
        idx = await seed_service_principal(pool, prefix=prefix, suffix=str(kind))
        created["service_account_principals"].append(idx)
        return idx

    # Live user, then mark disabled / retired / leave with incomplete profile.
    if kind is IneligibilityKind.DISABLED:
        idx = await seed_user_principal(pool, prefix=prefix, suffix=str(kind))
        created["user_principals"].append(idx)
        await disable_principal(pool, idx)
        return idx
    if kind is IneligibilityKind.RETIRED:
        idx = await seed_user_principal(pool, prefix=prefix, suffix=str(kind))
        created["user_principals"].append(idx)
        await retire_principal(pool, idx)
        return idx
    if kind is IneligibilityKind.INCOMPLETE_PROFILE:
        idx = await seed_user_principal(
            pool, prefix=prefix, suffix=str(kind), profile_complete=False
        )
        created["user_principals"].append(idx)
        return idx

    # Closed-set fallback so a future kind without a branch fails loudly.
    raise AssertionError(f"unhandled IneligibilityKind: {kind}")


async def assert_owner_ineligibility_422(
    *,
    post_with_owner_idx: Callable[[int], Awaitable],
    expected_detail: str,
    owner_idx: int,
) -> None:
    """Drive `post_with_owner_idx` with the resolved owner_idx and assert the
    response is 422 with the expected detail.

    The caller wires up the route specifics (URL, body shape, study seed,
    wet_lab_admin client) inside `post_with_owner_idx`; this driver just
    invokes it and checks the surface contract.
    """
    resp = await post_with_owner_idx(owner_idx)
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == expected_detail


# ---------------------------------------------------------------------------
# Atomicity-test fixtures
# ---------------------------------------------------------------------------
# Used by tests that monkeypatch a helper (e.g., record_event) to raise, then
# assert the route's primary write rolled back when the route returned 500.


@pytest.fixture
def audit_failure():
    """Return an async coroutine that always raises. Pass it to
    monkeypatch.setattr(..., audit_failure) to simulate a failing audit
    insert during an atomicity test."""

    async def _failing(*args, **kwargs):
        raise RuntimeError("intentional audit failure")

    return _failing


@pytest.fixture
def study_link_gate_reports_live(monkeypatch):
    """Force the pre-write study-link gate to report a live link.

    Reproduces the window a mid-request retirement opens: the caller clears the
    gate on a link the database will refuse by the time the write runs. Patching
    the read is what makes that ordering deterministic instead of a race the test
    would have to win.
    """

    async def _linked(*_args, **_kwargs):
        return True

    monkeypatch.setattr(route_helpers, "fetch_entity_is_linked_to_study", _linked)


@pytest_asyncio.fixture
async def fail_safe_client(postgres_pool):
    """Yield an AsyncClient whose transport surfaces 5xx responses to the
    test instead of re-raising the underlying exception. Use when the test
    deliberately drives a route to a 500 (e.g., atomicity tests injecting
    an audit failure). Depends on postgres_pool so the app's pool state is
    initialized before the request runs."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


# ---------------------------------------------------------------------------
# One pool spanning two studies, with alignments over it
# ---------------------------------------------------------------------------
# Shared by the pool-alignment discovery reads and the human alignment mint,
# which are two halves of one contract: you discover a cohort, then sign a
# ticket for exactly it. Seeding them separately is how those two drift apart.


async def _mint_mask(pool, *, owner_idx: int, tag: str) -> int:
    async with pool.acquire() as conn:
        row = await mint_mask_definition(
            conn,
            filter_workflow="read-mask",
            filter_version="1.0.0",
            params={"filter_workflow": "read-mask", "t": tag},
            principal_idx=owner_idx,
        )
    return row["mask_idx"]


async def _mint_alignment(pool, *, owner_idx: int, tag: str, mask_idx: int) -> int:
    params = {
        "reference_idx": 1,
        "aligner": "minimap2",
        "mask_idx": mask_idx,
        "shard_ids": [0],
        "t": tag,
    }
    async with pool.acquire() as conn:
        row = await mint_alignment_definition(conn, params=params, principal_idx=owner_idx)
    return row["alignment_idx"]


async def _gate(pool, *, alignment_idx: int, prep_sample_idx: int, state: str) -> None:
    await pool.execute(
        "INSERT INTO qiita.alignment_sample (alignment_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)",
        alignment_idx,
        prep_sample_idx,
        state,
    )


@pytest_asyncio.fixture
async def pool_alignment_seed(role_keyed_clients):
    """One sequenced pool spanning two studies, deliberately awkward:

        ps_a → study_1            alignment_1: completed
        ps_b → study_2            alignment_1: completed,  alignment_2: completed
        ps_c → study_1            alignment_1: pending
        ps_d → study_1 (retired)  alignment_1: completed   ← orphaned by retirement
        ps_e → study_1 + study_2  alignment_1: completed   ← shared across both

    Every sample is masked ('completed') under the one mask both alignments read, so
    each completed alignment gate resolves to its own alignment
    (`definition_resolver`).

    `regular_user_session` holds Tier.VIEWER on study_1 only, so that caller may
    read ps_a, ps_c and ps_e and nothing else. That single shape exercises every
    decision in the discovery/mint contract at once — per-study tier narrowing,
    the orphan denial, the completion gate, and whole-alignment invisibility
    (alignment_2 touches only ps_b).

    **ps_e is what makes the any-of rule falsifiable.** Every other sample is
    linked to exactly one study, so a gate that required EVERY link to admit would
    return the same answer as the one that grants on ANY readable link — the two
    are indistinguishable without a sample that spans both. ps_e is readable under
    any-of and denied under all-of. Do not narrow it to one study.

    Seeds and tears down its own studies and their grants, so it composes with
    any module's `ctx`.
    """
    db = role_keyed_clients["pool"]
    owner = role_keyed_clients["wet_session"]["principal_idx"]
    reader = role_keyed_clients["user_session"]["principal_idx"]
    tracked = {"pool": db, "created": {"study": []}}

    study_1 = await _seed_study(tracked, owner_idx=owner, suffix="align-disc-1")
    study_2 = await _seed_study(tracked, owner_idx=owner, suffix="align-disc-2")
    # The reader can see study_1 and NOT study_2 — the whole point of the shape.
    await _grant_study_access(
        tracked,
        study_idx=study_1,
        principal_idx=reader,
        access_tier=Tier.VIEWER,
        granted_by_idx=owner,
    )

    samples: list[tuple[int, int, int]] = []  # (biosample, prep_sample, sequenced_sample)
    run_idx = pool_idx = None
    for i in range(5):
        bs, ps = await seed_biosample_with_sequenced_prep_sample(db, owner_idx=owner)
        run_idx, pool_idx, ss = await seed_sequenced_sample_subtype(
            db,
            prep_sample_idx=ps,
            owner_idx=owner,
            sequenced_pool_item_id=f"disc-{i}",
            sequencing_run_idx=run_idx,
            sequenced_pool_idx=pool_idx,
        )
        samples.append((bs, ps, ss))
    (bs_a, ps_a, _), (bs_b, ps_b, _), (bs_c, ps_c, _), (bs_d, ps_d, _), (bs_e, ps_e, _) = samples

    async def link(biosample_idx, prep_sample_idx, study_idx, *, retired=False):
        await seed_biosample_to_study_link(
            db, biosample_idx=biosample_idx, study_idx=study_idx, created_by_idx=owner
        )
        await seed_prep_sample_to_study_link(
            db, prep_sample_idx=prep_sample_idx, study_idx=study_idx, created_by_idx=owner
        )
        if retired:
            await retire_prep_sample_to_study_link(
                db, prep_sample_idx=prep_sample_idx, study_idx=study_idx, retired_by_idx=owner
            )

    await link(bs_a, ps_a, study_1)
    await link(bs_b, ps_b, study_2)
    await link(bs_c, ps_c, study_1)
    await link(bs_d, ps_d, study_1, retired=True)
    # Both, deliberately — see the docstring: this is the only sample that can
    # tell any-of from all-of.
    await link(bs_e, ps_e, study_1)
    await link(bs_e, ps_e, study_2)

    mask_idx = await _mint_mask(db, owner_idx=owner, tag=f"mask-{uuid.uuid4()}")
    await db.executemany(
        "INSERT INTO qiita.mask_sample (mask_idx, prep_sample_idx, state) VALUES ($1, $2, $3)",
        [(mask_idx, ps, MASK_SAMPLE_COMPLETED) for _, ps, _ in samples],
    )
    align_1 = await _mint_alignment(
        db, owner_idx=owner, tag=f"one-{uuid.uuid4()}", mask_idx=mask_idx
    )
    align_2 = await _mint_alignment(
        db, owner_idx=owner, tag=f"two-{uuid.uuid4()}", mask_idx=mask_idx
    )
    await _gate(db, alignment_idx=align_1, prep_sample_idx=ps_a, state="completed")
    await _gate(db, alignment_idx=align_1, prep_sample_idx=ps_b, state="completed")
    await _gate(db, alignment_idx=align_1, prep_sample_idx=ps_c, state="pending")
    await _gate(db, alignment_idx=align_1, prep_sample_idx=ps_d, state="completed")
    await _gate(db, alignment_idx=align_1, prep_sample_idx=ps_e, state="completed")
    await _gate(db, alignment_idx=align_2, prep_sample_idx=ps_b, state="completed")

    yield {
        "run_idx": run_idx,
        "pool_idx": pool_idx,
        "align_1": align_1,
        "align_2": align_2,
        "mask_idx": mask_idx,
        "ps_a": ps_a,
        "ps_b": ps_b,
        "ps_c": ps_c,
        "ps_d": ps_d,
        "ps_e": ps_e,
        "study_1": study_1,
        "study_2": study_2,
        "owner_idx": owner,
        "reader_idx": reader,
    }

    await teardown_entity_graph(
        db,
        study_idxs=[study_1, study_2],
        biosample_idxs=[bs for bs, _, _ in samples],
        prep_sample_idxs=[ps for _, ps, _ in samples],
    )
    await db.execute(
        "DELETE FROM qiita.alignment_definition WHERE alignment_idx = ANY($1::bigint[])",
        [align_1, align_2],
    )
    await db.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)
    await db.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await db.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)


@pytest_asyncio.fixture
async def public_alignment_seed(pool_alignment_seed, role_keyed_clients):
    """`pool_alignment_seed` with the reader's VIEWER grant on study_1 swapped for
    study_1's public default, so the reader reads study_1 through that default
    alone. study_2 keeps the member default and no grant: ps_b stays unreadable,
    and ps_e, linked to both, is the sample that a public study opens though a
    private one also holds it.
    """
    await swap_grant_for_public_default(
        role_keyed_clients["pool"],
        study_idx=pool_alignment_seed["study_1"],
        principal_idx=pool_alignment_seed["reader_idx"],
    )
    return pool_alignment_seed


@pytest_asyncio.fixture
async def alignment_group_world(pool_alignment_seed, role_keyed_clients):
    """`pool_alignment_seed` plus a group: `mask_2`, decided similar to the seed's mask,
    and `align_3`, `align_1`'s params on `mask_2`, so `align_1` and `align_3` are one
    alignment group by derivation (`align_2` stays apart: its params differ). No gate
    row is written under `mask_2` or `align_3`; each test writes the ones it needs.

    `gate(table, definition_idx, prep_sample_idx, state)` upserts a gate row, with
    the invalidation provenance an 'invalidated' row requires."""
    from qiita_common.models import DefinitionKind, OutputEquivalenceVerdict

    from qiita_control_plane.definition_similarity import decide_equivalence, open_equivalence

    seed = pool_alignment_seed
    pool = role_keyed_clients["pool"]
    owner = seed["owner_idx"]
    mask_2 = await _mint_mask(pool, owner_idx=owner, tag=f"mask-2-{uuid.uuid4()}")
    async with pool.acquire() as conn, conn.transaction():
        equivalence, _ = await open_equivalence(
            conn,
            kind=DefinitionKind.MASK,
            definition_idxs=[seed["mask_idx"], mask_2],
            principal_idx=owner,
        )
        await decide_equivalence(
            conn,
            output_equivalence_idx=equivalence["output_equivalence_idx"],
            verdict=OutputEquivalenceVerdict.SIMILAR,
            reason="same filter, reviewed against the mock community",
            principal_idx=owner,
        )
    params_1 = await pool.fetchval(
        "SELECT params FROM qiita.alignment_definition WHERE alignment_idx = $1", seed["align_1"]
    )
    params_1 = json.loads(params_1) if isinstance(params_1, str) else params_1
    async with pool.acquire() as conn:
        row = await mint_alignment_definition(
            conn, params={**params_1, "mask_idx": mask_2}, principal_idx=owner
        )
    align_3 = row["alignment_idx"]

    async def gate(table: str, definition_idx: int, prep_sample_idx: int, state: str) -> None:
        column = {"mask_sample": "mask_idx", "alignment_sample": "alignment_idx"}[table]
        invalidated = state == "invalidated"
        await pool.execute(
            f"INSERT INTO qiita.{table} ({column}, prep_sample_idx, state,"
            "   invalidated_at, invalidated_by_idx, invalidation_reason)"
            " VALUES ($1, $2, $3, CASE WHEN $4 THEN now() END, CASE WHEN $4 THEN $5::bigint END,"
            "         CASE WHEN $4 THEN 'withdrawn by a test' END)"
            f" ON CONFLICT ({column}, prep_sample_idx) DO UPDATE"
            "   SET state = EXCLUDED.state, invalidated_at = EXCLUDED.invalidated_at,"
            "       invalidated_by_idx = EXCLUDED.invalidated_by_idx,"
            "       invalidation_reason = EXCLUDED.invalidation_reason",
            definition_idx,
            prep_sample_idx,
            state,
            invalidated,
            owner,
        )

    yield {**seed, "mask_2": mask_2, "align_3": align_3, "gate": gate}

    await delete_output_equivalences(pool, [equivalence["output_equivalence_idx"]])
    # These two are this fixture's own parents; deleting them clears their swept
    # alignment_sample / mask_sample rows (ON DELETE CASCADE) ahead of the seed's sweep.
    await pool.execute("DELETE FROM qiita.alignment_definition WHERE alignment_idx = $1", align_3)
    await pool.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_2)


# Every one- and two-field subset of a lifecycle row's three provenance fields.
PARTIAL_PROVENANCE = [
    pytest.param(subset, id="+".join(subset))
    for n in (1, 2)
    for subset in itertools.combinations(("at", "by", "reason"), n)
]


def set_provenance(columns, subset, principal_idx):
    values = {"at": "now()", "by": str(principal_idx), "reason": "'why'"}
    return ", ".join(f"{columns[f]} = {values[f]}" for f in subset)


DEPRECATION_FIELDS = {
    "at": "deprecated_at",
    "by": "deprecated_by_idx",
    "reason": "deprecation_reason",
}
INVALIDATION_FIELDS = {
    "at": "invalidated_at",
    "by": "invalidated_by_idx",
    "reason": "invalidation_reason",
}


# ---------------------------------------------------------------------------
# Work tickets in any state, for the ticket read and dismissal tests
# ---------------------------------------------------------------------------


class TicketCaller(NamedTuple):
    """A fresh human principal and a client carrying a token of its role's ceiling."""

    principal_idx: int
    client: AsyncClient


# One container step, enough for `/run` to read the action's definition.
_TICKET_ENV_STEPS = [
    {
        "kind": "step",
        "name": "noop",
        "step_type": "singleton",
        "container": "qiita/noop:1.0.0",
        "entrypoint": "/opt/qiita/noop.sh",
        "inputs": [],
        "outputs": [],
        "baseline_resources": {"cpu": 1, "mem_gb": 1, "walltime": "PT1M"},
    }
]


class TicketEnv:
    """Seeds fresh principals, actions and work tickets, and deletes them at teardown.

    Tickets are written directly in the state a test names, so a test of a read
    route needs no dispatch. Principals are fresh per test, so a read of the caller's
    own tickets sees only what the test seeded. A test that seeds study, prep_sample, pool
    or block targets calls `delete_tickets` before tearing those down."""

    def __init__(self, pool) -> None:
        self.pool = pool
        self.principals: list[int] = []
        self.clients: list[AsyncClient] = []
        self.actions: list[tuple[str, str]] = []
        self.references: list[int] = []
        self.tickets: list[int] = []

    async def caller(
        self, role: SystemRole = SystemRole.USER, *, scopes: list[Scope] | None = None
    ) -> TicketCaller:
        from qiita_control_plane.auth.scopes import ROLE_IMPLIED_SCOPES
        from qiita_control_plane.auth.token import mint_api_token
        from qiita_control_plane.main import app

        principal_idx = await seed_user_principal(
            self.pool, prefix="ticket-env", suffix=role.value, system_role=role
        )
        self.principals.append(principal_idx)
        plaintext, _ = await mint_api_token(
            self.pool,
            principal_idx=principal_idx,
            label="ticket-env",
            scopes=list(ROLE_IMPLIED_SCOPES[role]) if scopes is None else scopes,
            origin=TokenOrigin.CLI,
        )
        client = AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {plaintext}"},
        )
        await client.__aenter__()
        self.clients.append(client)
        return TicketCaller(principal_idx, client)

    async def action(
        self,
        target_kind: str = "reference",
        *,
        human_roles: list[str] | None = None,
        service: bool = False,
        scopes: list[str] | None = None,
        enabled: bool = True,
        action_id: str = "ticket-env-action",
        description: str | None = None,
    ) -> tuple[str, str]:
        """An action version; by default enabled, for every human role, requiring no
        scope."""
        version = f"v-{uuid.uuid4()}"
        await self.pool.execute(
            "INSERT INTO qiita.action"
            " (action_id, version, target_kind, scopes, audience, steps, enabled,"
            "  disabled_at, disabled_by_idx,"
            "  description, cpu_ceiling, mem_ceiling_gb, walltime_ceiling)"
            " VALUES ($1, $2, $3::qiita.scope_target_kind, $4::text[], $5::jsonb, $8::jsonb,"
            "         $6, CASE WHEN $6 THEN NULL ELSE now() END,"
            f"         CASE WHEN $6 THEN NULL ELSE {SYSTEM_PRINCIPAL_IDX} END,"
            "         $7, 1, 1, '1 minute')",
            action_id,
            version,
            target_kind,
            scopes or [],
            json.dumps(
                {
                    "service": service,
                    "human_roles": (
                        [role.value for role in SystemRole] if human_roles is None else human_roles
                    ),
                }
            ),
            enabled,
            description,
            json.dumps(_TICKET_ENV_STEPS),
        )
        self.actions.append((action_id, version))
        return action_id, version

    async def ticket(
        self,
        originator: int,
        *,
        state: str = WorkTicketState.COMPLETED.value,
        failure_type: str | None = None,
        follow_on_error: str | None = None,
        target: dict | None = None,
        action: tuple[str, str] | None = None,
    ) -> int:
        """A work ticket in `state`. `target` holds the scope_target_kind and its idx
        columns; omitted, a fresh reference (one each, so in-flight tickets do not
        collide on the per-reference unique index). A FAILED ticket needs
        `failure_type`; `follow_on_error` also records the follow-on it refused."""
        if target is None:
            reference_idx = await self.pool.fetchval(
                "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
                " VALUES ($1, '1.0', 'sequence_reference', 'pending', $2) RETURNING reference_idx",
                f"ticket-env-{uuid.uuid4()}",
                originator,
            )
            self.references.append(reference_idx)
            target = {"scope_target_kind": "reference", "reference_idx": reference_idx}
        if action is None:
            action = await self.action(target["scope_target_kind"])
        columns = {
            "action_id": action[0],
            "action_version": action[1],
            "originator_principal_idx": originator,
            "state": state,
            **target,
        }
        if failure_type is not None:
            columns |= {
                "failure_type": failure_type,
                "failure_stage": WorkTicketFailureStage.FINALIZE.value,
                "failure_reason": "boom",
            }
        if follow_on_error is not None:
            columns |= {
                "on_success": json.dumps({"action_id": "next", "action_version": "1.0.0"}),
                "follow_on_error": follow_on_error,
            }
        names = list(columns)
        idx = await self.pool.fetchval(
            f"INSERT INTO qiita.work_ticket ({', '.join(names)})"
            f" VALUES ({', '.join(f'${i}' for i in range(1, len(names) + 1))})"
            " RETURNING work_ticket_idx",
            *columns.values(),
        )
        self.tickets.append(idx)
        return idx

    async def delete_tickets(self) -> None:
        if self.tickets:
            await self.pool.execute(
                "DELETE FROM qiita.work_ticket WHERE work_ticket_idx = ANY($1::bigint[])",
                self.tickets,
            )
            self.tickets.clear()

    async def close(self) -> None:
        for client in reversed(self.clients):
            await client.__aexit__(None, None, None)
        await self.delete_tickets()
        # Tickets other code created for these principals (a follow-on, a resubmit).
        if self.principals:
            await self.pool.execute(
                "DELETE FROM qiita.work_ticket WHERE originator_principal_idx = ANY($1::bigint[])",
                self.principals,
            )
        for action_id, version in self.actions:
            await self.pool.execute(
                "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
                action_id,
                version,
            )
        if self.references:
            await self.pool.execute(
                "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
                self.references,
            )
        if self.principals:
            async with self.pool.acquire() as conn, conn.transaction():
                await conn.execute(
                    "DELETE FROM qiita.api_token WHERE principal_idx = ANY($1)", self.principals
                )
                # auth_event is append-only (a BEFORE DELETE trigger raises), so the
                # trigger is disabled around the one DELETE, inside its transaction.
                await conn.execute(
                    "ALTER TABLE qiita.auth_event DISABLE TRIGGER auth_event_no_delete"
                )
                await conn.execute(
                    "DELETE FROM qiita.auth_event"
                    " WHERE principal_idx = ANY($1::bigint[]) OR actor_principal_idx = ANY($1)",
                    self.principals,
                )
                await conn.execute(
                    "ALTER TABLE qiita.auth_event ENABLE TRIGGER auth_event_no_delete"
                )
            await delete_principal(self.pool, self.principals)


@pytest_asyncio.fixture
async def ticket_env(postgres_pool, monkeypatch):
    """A `TicketEnv`, with the app set up for the ticket routes: `/run` finds a
    compute backend client and its dispatch does nothing."""
    from qiita_control_plane.dispatch import build_dispatch_semaphore
    from qiita_control_plane.main import app
    from qiita_control_plane.testing.dispatch import opened_data_plane_gate

    async def _no_run(_app, _idx, **_kwargs):
        return None

    monkeypatch.setattr("qiita_control_plane.dispatch._run_and_log", _no_run)
    app.state.pool = postgres_pool
    saved_client = getattr(app.state, "compute_backend_client", None)
    app.state.compute_backend_client = object()
    app.state.running_dispatches = set()
    app.state.dispatch_semaphore = build_dispatch_semaphore()
    app.state.data_plane_gate = opened_data_plane_gate()
    env = TicketEnv(postgres_pool)
    try:
        yield env
    finally:
        pending = list(app.state.running_dispatches)
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        app.state.compute_backend_client = saved_client
        await env.close()
