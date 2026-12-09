"""Tests for the single-sample host-filter resolver.

The resolver's whole job is to be fail-closed: anything it cannot determine must
come back UNRESOLVED, never as "no filtering". So the cases below pair each
happy path with the ambiguity next to it — a host with a profile vs. the same
host without one, a deliberate 'not applicable' vs. an uninformative 'not
collected'. The distinction between the last two is the one that matters most:
both are missing-reasons, and reading the second as "no host" is exactly how an
un-depleted human sample would slip through.

DB-bound: the resolver reads the trigger-maintained global_field_idx, and the
trigger is the thing that makes the cross-study read work, so mocking the query
out would test nothing.
"""

import secrets

import asyncpg
import pytest
import pytest_asyncio
from qiita_common.control_types import ControlKind, load_control_types
from qiita_common.models import (
    BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
    BIOSAMPLE_DISPLAY_TAXON_ID,
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    BIOSAMPLE_FIELD_TAXON_ID,
    MISSING_REASON_CONTROL_SAMPLE,
    NCBI_TAXONOMY_METAGENOME_TERM_ID,
    Platform,
)

from qiita_control_plane import host_filter_resolver as resolver_module
from qiita_control_plane.host_filter_resolver import (
    HostFilterOutcome,
    is_control_sample,
    resolve_host_filter,
    resolve_host_filter_many,
)
from qiita_control_plane.repositories._sample_helpers import (
    _get_or_create_globally_linked_study_field,
)
from qiita_control_plane.repositories.biosample import insert_biosample
from qiita_control_plane.repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC
from qiita_control_plane.repositories.host_filter_profile import insert_host_filter_profile
from qiita_control_plane.testing.db_seeds import (
    NCBI_TAXONOMY_HUMAN_TERM_ID,
    fetch_missing_value_reason_idx,
    fetch_ncbi_taxonomy_term,
    seed_biosample_sample_type,
    seed_host_reference,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db


@pytest_asyncio.fixture
async def ctx(postgres_pool):
    """Seed a principal, a study, a host reference pair, and a study field bound
    to the seeded `host_taxon_id` global field.

    The study field must be GLOBALLY LINKED, not local: it is that link the
    biosample_metadata trigger follows to populate `global_field_idx`, which is
    the column the resolver reads. A purely-local field with the same name would
    leave global_field_idx NULL and the resolver would (correctly) see nothing.
    """
    pool = postgres_pool
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(pool, prefix="hfr", suffix=suffix)
    study_idx = await pool.fetchval(
        "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
        " VALUES ($1, $2, $1) RETURNING idx",
        principal_idx,
        f"hfr-{suffix}",
    )

    host_gf_idx = await pool.fetchval(
        "SELECT idx FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_HOST_TAXON_ID,
    )
    assert host_gf_idx is not None, f"{BIOSAMPLE_FIELD_HOST_TAXON_ID} global field should be seeded"

    async with pool.acquire() as conn, conn.transaction():
        field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=host_gf_idx,
            display_name=BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
            created_by_idx=principal_idx,
        )

    rype_idx = await seed_host_reference(
        pool, name=f"hfr-rype-{suffix}", created_by_idx=principal_idx
    )
    minimap2_idx = await seed_host_reference(
        pool, name=f"hfr-mm2-{suffix}", created_by_idx=principal_idx
    )

    taxon_gf_idx = await pool.fetchval(
        "SELECT idx FROM qiita.biosample_global_field WHERE internal_name = $1",
        BIOSAMPLE_FIELD_TAXON_ID,
    )
    async with pool.acquire() as conn, conn.transaction():
        taxon_field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=taxon_gf_idx,
            display_name=BIOSAMPLE_DISPLAY_TAXON_ID,
            created_by_idx=principal_idx,
        )

    human_term = await fetch_ncbi_taxonomy_term(pool, NCBI_TAXONOMY_HUMAN_TERM_ID)
    human_term_idx = human_term["idx"] if human_term else None
    assert human_term_idx is not None, "NCBI 9606 should be seeded by migration"

    # Two profiles for the same host: one carrying both stages, one that stops
    # after rype. Between them they pin that the SECOND STAGE IS OPTIONAL and
    # that the resolver reports whichever the platform's profile declares. They
    # do NOT pin any platform<->stage coupling — the schema deliberately leaves
    # which stages a (host, platform) runs to config rather than a CHECK, so the
    # resolver must report what the row says, not what the platform implies.
    async with pool.acquire() as conn:
        await insert_host_filter_profile(
            conn,
            host_term_idx=human_term_idx,
            platform=Platform.ILLUMINA,
            rype_reference_idx=rype_idx,
            minimap2_reference_idx=minimap2_idx,
            principal_idx=principal_idx,
        )
        await insert_host_filter_profile(
            conn,
            host_term_idx=human_term_idx,
            platform=Platform.PACBIO_SMRT,
            rype_reference_idx=rype_idx,
            principal_idx=principal_idx,
        )

    # `studies` / `biosample_study_field` hold rows seeded by tests that need a
    # SECOND study (the cross-study uniqueness test); the auto-seeded pair above
    # is torn down separately at the end.
    created: dict[str, list[int]] = {
        "biosample": [],
        "studies": [],
    }
    state = {
        "pool": pool,
        "principal_idx": principal_idx,
        "study_idx": study_idx,
        "host_gf_idx": host_gf_idx,
        "field_idx": field_idx,
        "taxon_field_idx": taxon_field_idx,
        "rype_idx": rype_idx,
        "minimap2_idx": minimap2_idx,
        "human_term_idx": human_term_idx,
        "created": created,
    }
    yield state

    await teardown_entity_graph(
        pool,
        study_idxs=[study_idx, *created["studies"]],
        biosample_idxs=created["biosample"],
        prep_sample_idxs=[],
    )
    await pool.execute(
        "DELETE FROM qiita.host_filter_profile WHERE created_by_idx = $1", principal_idx
    )
    await pool.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
        [rype_idx, minimap2_idx],
    )
    await delete_principal(pool, [principal_idx])


async def _make_biosample(ctx):
    """Create a biosample linked to the fixture's study, tracked for cleanup."""
    from qiita_control_plane.repositories._sample_helpers import insert_entity_to_study

    async with ctx["pool"].acquire() as conn, conn.transaction():
        bs_idx = await insert_biosample(
            conn, owner_idx=ctx["principal_idx"], created_by_idx=ctx["principal_idx"]
        )
        await insert_entity_to_study(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_idx=ctx["study_idx"],
            created_by_idx=ctx["principal_idx"],
        )
    ctx["created"]["biosample"].append(bs_idx)
    return bs_idx


async def _set_host_term(ctx, biosample_idx, term_idx):
    """Write host_taxon_id as a terminology term on the biosample."""
    await ctx["pool"].execute(
        "INSERT INTO qiita.biosample_metadata"
        " (biosample_idx, biosample_study_field_idx, value_terminology_term_idx,"
        "  created_by_idx)"
        " VALUES ($1, $2, $3, $4)",
        biosample_idx,
        ctx["field_idx"],
        term_idx,
        ctx["principal_idx"],
    )


async def _set_host_missing_reason(ctx, biosample_idx, reason_name):
    """Write host_taxon_id as a missing-reason on the biosample."""
    reason_idx = await fetch_missing_value_reason_idx(ctx["pool"], reason_name)
    assert reason_idx is not None, f"missing_value_reason {reason_name!r} should be seeded"
    await ctx["pool"].execute(
        "INSERT INTO qiita.biosample_metadata"
        " (biosample_idx, biosample_study_field_idx, value_missing_reason_idx,"
        "  created_by_idx)"
        " VALUES ($1, $2, $3, $4)",
        biosample_idx,
        ctx["field_idx"],
        reason_idx,
        ctx["principal_idx"],
    )


async def _set_taxon(ctx, biosample_idx, term_id):
    """Write the biosample's own taxon_id as the NCBI term `term_id`."""
    term = await fetch_ncbi_taxonomy_term(ctx["pool"], term_id)
    assert term is not None, f"NCBI {term_id} should be seeded"
    await ctx["pool"].execute(
        "INSERT INTO qiita.biosample_metadata"
        " (biosample_idx, biosample_study_field_idx, value_terminology_term_idx,"
        "  created_by_idx)"
        " VALUES ($1, $2, $3, $4)",
        biosample_idx,
        ctx["taxon_field_idx"],
        term["idx"],
        ctx["principal_idx"],
    )


async def _set_sample_type(ctx, biosample_idx, term_id):
    await seed_biosample_sample_type(
        ctx["pool"],
        biosample_idx=biosample_idx,
        study_idx=ctx["study_idx"],
        created_by_idx=ctx["principal_idx"],
        term_id=term_id,
    )


async def _resolve(ctx, biosample_idx):
    return await resolve_host_filter(
        ctx["pool"], biosample_idx=biosample_idx, platform=Platform.ILLUMINA
    )


# ---------------------------------------------------------------------------
# FILTER — the host has a profile on this platform
# ---------------------------------------------------------------------------


async def test_host_with_short_read_profile_filters_against_both_stages(ctx):
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)

    assert res.outcome is HostFilterOutcome.FILTER
    assert res.host_term_idx == ctx["human_term_idx"]
    assert res.rype_reference_idx == ctx["rype_idx"]
    assert res.minimap2_reference_idx == ctx["minimap2_idx"]


async def test_a_repoint_moves_resolution_and_so_the_mask_identity(ctx):
    """A host-DB rebuild reaches the next submission through the profile alone: after
    a repoint the same biosample resolves to the new build, and the mask that it would
    mint is a different one. Rolled back, so the shared human profile is left as it was."""
    from qiita_control_plane.block_planner import _MASK_FILTER_VERSION, _MASK_FILTER_WORKFLOW
    from qiita_control_plane.repositories.host_filter_profile import (
        get_host_filter_profile,
        repoint_host_filter_profile,
    )
    from qiita_control_plane.runner._mask import _build_mask_params

    def mask_params(res):
        return _build_mask_params(
            action_id=_MASK_FILTER_WORKFLOW,
            action_version=_MASK_FILTER_VERSION,
            prep_protocol_idx=None,
            instrument_model=None,
            adapter_set_hash=None,
            host_rype_reference_idx=res.rype_reference_idx,
            host_minimap2_reference_idx=res.minimap2_reference_idx,
            resolved_lima=None,
            resolved_syndna=None,
        )

    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])
    async with ctx["pool"].acquire() as conn:
        tr = conn.transaction()
        await tr.start()
        try:
            new_rype = await seed_host_reference(
                conn,
                name=f"hfr-rebuilt-{secrets.token_hex(4)}",
                created_by_idx=ctx["principal_idx"],
            )
            before = await resolve_host_filter(
                conn, biosample_idx=bs_idx, platform=Platform.ILLUMINA
            )
            profile = await get_host_filter_profile(
                conn, host_term_idx=ctx["human_term_idx"], platform=Platform.ILLUMINA
            )
            await repoint_host_filter_profile(
                conn,
                current=profile,
                rype_reference_idx=new_rype,
                minimap2_reference_idx=profile.minimap2_reference_idx,
                reason="EBV-clean rebuild",
                changed_by_idx=ctx["principal_idx"],
            )
            after = await resolve_host_filter(
                conn, biosample_idx=bs_idx, platform=Platform.ILLUMINA
            )
        finally:
            await tr.rollback()

    assert (before.rype_reference_idx, after.rype_reference_idx) == (ctx["rype_idx"], new_rype)
    assert after.minimap2_reference_idx == before.minimap2_reference_idx == ctx["minimap2_idx"]
    assert mask_params(after) != mask_params(before)


async def test_host_with_long_read_profile_has_no_minimap2_stage(ctx):
    """The same host on a long-read platform resolves to a rype-only profile.
    minimap2_reference_idx is None, not the illumina profile's value — the
    platform, not the organism, decides the aligner tier."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    res = await resolve_host_filter(
        ctx["pool"], biosample_idx=bs_idx, platform=Platform.PACBIO_SMRT
    )

    assert res.outcome is HostFilterOutcome.FILTER
    assert res.rype_reference_idx == ctx["rype_idx"]
    assert res.minimap2_reference_idx is None


# ---------------------------------------------------------------------------
# UNRESOLVED — fail-closed
# ---------------------------------------------------------------------------


async def test_host_with_no_profile_on_this_platform_is_unresolved(ctx):
    """A known host on a platform we have no build for. This must NOT silently
    become pass-through: the sample HAS a host, we just cannot deplete it yet."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    res = await resolve_host_filter(
        ctx["pool"], biosample_idx=bs_idx, platform=Platform.OXFORD_NANOPORE
    )

    assert res.outcome is HostFilterOutcome.UNRESOLVED
    # The term rides along even on the failure, so the caller can say WHICH host
    # lacks a build and offer a fix.
    assert res.host_term_idx == ctx["human_term_idx"]
    assert res.rype_reference_idx is None
    assert "no host_filter_profile" in res.reason


async def test_absent_host_taxon_id_passes_through(ctx):
    """No host_taxon_id row means the sample has no host."""
    bs_idx = await _make_biosample(ctx)

    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)

    assert res.outcome is HostFilterOutcome.PASS_THROUGH
    assert res.host_term_idx is None
    assert "no host" in res.reason


_HUMAN_GUT_METAGENOME = "408170"
_SEAWATER_METAGENOME = "1561972"


async def test_absent_host_with_a_host_implying_taxon_is_unresolved(ctx):
    """An absent host means no host unless the sample's own taxon implies one: a
    hand-created human gut sample must not slip through undepleted."""
    bs_idx = await _make_biosample(ctx)
    await _set_taxon(ctx, bs_idx, _HUMAN_GUT_METAGENOME)

    res = await _resolve(ctx, bs_idx)

    assert res.outcome is HostFilterOutcome.UNRESOLVED
    assert _HUMAN_GUT_METAGENOME in res.reason
    assert BIOSAMPLE_FIELD_HOST_TAXON_ID in res.reason


@pytest.mark.parametrize("taxon", [_SEAWATER_METAGENOME, NCBI_TAXONOMY_METAGENOME_TERM_ID, None])
async def test_absent_host_with_a_hostless_unmapped_or_absent_taxon_passes_through(ctx, taxon):
    bs_idx = await _make_biosample(ctx)
    if taxon is not None:
        await _set_taxon(ctx, bs_idx, taxon)

    res = await _resolve(ctx, bs_idx)

    assert res.outcome is HostFilterOutcome.PASS_THROUGH
    assert res.host_absent is True


async def test_a_host_implying_taxon_does_not_refuse_a_control(ctx):
    bs_idx = await _make_biosample(ctx)
    await _set_taxon(ctx, bs_idx, _HUMAN_GUT_METAGENOME)
    await _set_sample_type(ctx, bs_idx, "control_blank")

    res = await _resolve(ctx, bs_idx)

    assert res.outcome is HostFilterOutcome.CONTROL


async def test_batch_refuses_an_absent_host_with_a_host_implying_taxon(ctx):
    implied = await _make_biosample(ctx)
    await _set_taxon(ctx, implied, _HUMAN_GUT_METAGENOME)
    hostless = await _make_biosample(ctx)
    await _set_taxon(ctx, hostless, _SEAWATER_METAGENOME)

    batch = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[implied, hostless], platform=Platform.ILLUMINA
    )

    assert batch[implied] == await _resolve(ctx, implied)
    assert batch[implied].outcome is HostFilterOutcome.UNRESOLVED
    assert batch[hostless].outcome is HostFilterOutcome.PASS_THROUGH


@pytest.mark.parametrize("host_reason", ["not collected", "not provided"])
async def test_uninformative_missing_reason_is_unresolved(ctx, host_reason):
    """A present but uninformative missing-reason says a host exists that we can't
    name, so it fails closed. Reading it as no host passes an un-depleted host
    sample straight through."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, bs_idx, host_reason)

    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)

    assert res.outcome is HostFilterOutcome.UNRESOLVED
    assert host_reason in res.reason


async def test_unresolved_reasons_are_distinct_per_cause(ctx):
    """An unnamed host and a host-without-a-build are both UNRESOLVED but are
    different problems with different fixes, so their reasons must not collapse
    into one indistinguishable string."""
    absent_bs = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, absent_bs, "not provided")
    no_profile_bs = await _make_biosample(ctx)
    await _set_host_term(ctx, no_profile_bs, ctx["human_term_idx"])

    absent = await resolve_host_filter(
        ctx["pool"], biosample_idx=absent_bs, platform=Platform.ILLUMINA
    )
    no_profile = await resolve_host_filter(
        ctx["pool"], biosample_idx=no_profile_bs, platform=Platform.OXFORD_NANOPORE
    )

    assert absent.outcome is no_profile.outcome is HostFilterOutcome.UNRESOLVED
    assert absent.reason != no_profile.reason


# ---------------------------------------------------------------------------
# PASS_THROUGH / CONTROL
# ---------------------------------------------------------------------------


async def test_not_applicable_is_pass_through(ctx):
    """'not applicable' is a decision, not a gap — a water or soil sample that
    deliberately has no host. Nothing to deplete."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, bs_idx, "not applicable")

    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)

    assert res.outcome is HostFilterOutcome.PASS_THROUGH
    assert res.host_term_idx is None
    assert res.rype_reference_idx is None


async def test_control_sample_is_a_marker_not_a_decision(ctx):
    """A blank resolves to CONTROL and stops. The resolver deliberately does NOT
    pick references for it: what a control gets filtered against is the union of
    its POOL's hosts, which is a pool-level fact this single-sample function
    cannot see."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, bs_idx, MISSING_REASON_CONTROL_SAMPLE)

    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)

    assert res.outcome is HostFilterOutcome.CONTROL
    assert res.rype_reference_idx is None
    assert res.minimap2_reference_idx is None


# ---------------------------------------------------------------------------
# Controls identified from biosample metadata, ahead of host_taxon_id
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("term_id", ["control_blank", "control_spike_in"])
async def test_control_qiita_sample_type_with_a_host_taxon_resolves_control(ctx, term_id):
    """A blank carrying the taxon of the biosamples it rode with (human) must not be
    filtered against that host: the control signal beats host_taxon_id."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])
    await _set_sample_type(ctx, bs_idx, term_id)

    res = await _resolve(ctx, bs_idx)

    assert res.outcome is HostFilterOutcome.CONTROL
    assert res.host_term_idx is None
    assert res.rype_reference_idx is None
    assert res.minimap2_reference_idx is None


async def test_control_qiita_sample_type_with_no_host_taxon_row_resolves_control(ctx):
    """The control check must not depend on the host row existing."""
    bs_idx = await _make_biosample(ctx)
    await _set_sample_type(ctx, bs_idx, "control_blank")

    assert (await _resolve(ctx, bs_idx)).outcome is HostFilterOutcome.CONTROL


@pytest.mark.parametrize("host_reason", ["not applicable", "not provided"])
async def test_control_beats_a_missing_host_reason(ctx, host_reason):
    """The control wins over a non-control missing-reason."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, bs_idx, host_reason)
    await _set_sample_type(ctx, bs_idx, "control_sterile_water")

    assert (await _resolve(ctx, bs_idx)).outcome is HostFilterOutcome.CONTROL


async def test_non_control_qiita_sample_type_is_not_a_control(ctx):
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])
    await _set_sample_type(ctx, bs_idx, "feces")

    assert (await _resolve(ctx, bs_idx)).outcome is HostFilterOutcome.FILTER
    assert await is_control_sample(ctx["pool"], biosample_idx=bs_idx) is False


@pytest.fixture
def unlisted_term(monkeypatch):
    """Drop `feces` from the file, as if a term were seeded without being classified."""
    trimmed = {
        term_id: kind for term_id, kind in load_control_types().items() if term_id != "feces"
    }
    monkeypatch.setattr(resolver_module, "load_control_types", lambda: trimmed)


async def test_unlisted_qiita_sample_type_resolves_unresolved_naming_the_term(ctx, unlisted_term):
    """Not read as "not a control": even a biosample with a resolvable host aborts."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])
    await _set_sample_type(ctx, bs_idx, "feces")

    single = await _resolve(ctx, bs_idx)
    batch = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[bs_idx], platform=Platform.ILLUMINA
    )

    assert single.outcome is HostFilterOutcome.UNRESOLVED
    assert "'feces'" in single.reason
    assert "no control classification" in single.reason
    assert batch[bs_idx] == single
    assert await is_control_sample(ctx["pool"], biosample_idx=bs_idx) is False


async def test_control_types_file_matches_the_qiita_sample_type_terms(postgres_pool):
    """A term added to the terminology must be classified before CI passes."""
    async with postgres_pool.acquire() as conn:
        in_db = {
            r["term_id"]
            for r in await conn.fetch(
                "SELECT tt.term_id FROM qiita.terminology_term tt"
                " JOIN qiita.biosample_global_field bgf"
                "   ON bgf.terminology_idx = tt.terminology_idx"
                " WHERE bgf.internal_name = $1",
                BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
            )
        }
    in_file = set(load_control_types())

    assert in_db - in_file == set(), "terms missing from control_types.yml"
    assert in_file - in_db == set(), "control_types.yml lists terms not in the database"


async def test_is_control_sample_true_for_negative_sample_types(ctx):
    negatives = [t for t, kind in load_control_types().items() if kind is ControlKind.NEGATIVE]
    for term_id in negatives:
        bs_idx = await _make_biosample(ctx)
        await _set_sample_type(ctx, bs_idx, term_id)
        assert await is_control_sample(ctx["pool"], biosample_idx=bs_idx) is True, term_id


async def test_positive_controls_are_not_expected_empty_wells(ctx):
    """A positive control should yield reads, so zero reads from one stays a
    failure: CONTROL for host filtering, but not an expected-empty well."""
    bs_idx = await _make_biosample(ctx)
    await _set_sample_type(ctx, bs_idx, "control_spike_in")

    assert (await _resolve(ctx, bs_idx)).outcome is HostFilterOutcome.CONTROL
    assert await is_control_sample(ctx["pool"], biosample_idx=bs_idx) is False


# ---------------------------------------------------------------------------
# is_control_sample — the zero-read read-mask classifier
# ---------------------------------------------------------------------------
# Shares _RECOGNIZED_MISSING_REASON + the metadata read with resolve_host_filter,
# so the "is this a control" answer here can never drift from the CONTROL outcome
# above. These pin that the read-mask reads binder can tell a blank apart from an
# unexpected-empty data well when a sample yields zero stored reads.


async def test_is_control_sample_true_for_control_marker(ctx):
    """The control missing-reason marks an expected-empty control — True."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, bs_idx, MISSING_REASON_CONTROL_SAMPLE)
    assert await is_control_sample(ctx["pool"], biosample_idx=bs_idx) is True


async def test_is_control_sample_does_not_distinguish_positive_from_negative_control(ctx):
    """The legacy marker alone can't tell a positive control from a blank, so it reads as
    expected-empty."""
    positive_control_marked_like_any_control = await _make_biosample(ctx)
    await _set_host_missing_reason(
        ctx, positive_control_marked_like_any_control, MISSING_REASON_CONTROL_SAMPLE
    )
    assert (
        await is_control_sample(ctx["pool"], biosample_idx=positive_control_marked_like_any_control)
        is True
    )


async def test_is_control_sample_false_for_non_control_states(ctx):
    """Everything that is NOT a control reads False: a named host, a deliberate
    'not applicable' (a real hostless sample, not a control), an uninformative
    'not collected', and a biosample that never set host_taxon_id at all. A
    zero-read data well in any of these states is a genuine failure, not a benign
    no_data."""
    host = await _make_biosample(ctx)
    await _set_host_term(ctx, host, ctx["human_term_idx"])
    assert await is_control_sample(ctx["pool"], biosample_idx=host) is False

    not_applicable = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, not_applicable, "not applicable")
    assert await is_control_sample(ctx["pool"], biosample_idx=not_applicable) is False

    not_collected = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, not_collected, "not collected")
    assert await is_control_sample(ctx["pool"], biosample_idx=not_collected) is False

    absent = await _make_biosample(ctx)
    assert await is_control_sample(ctx["pool"], biosample_idx=absent) is False


async def test_prep_sample_expected_empty_control_end_to_end(ctx):
    """The read-mask seam's full prep_sample → biosample → control lookup: a
    prep_sample prepped from a control biosample is an expected-empty control; one
    from a data biosample is not; a non-existent prep_sample is fail-safe False
    (disposed as a data well, never silently benign)."""
    from qiita_control_plane.runner._read_ingest import (
        _prep_sample_is_expected_empty_control,
    )
    from qiita_control_plane.testing.db_seeds import seed_sequenced_prep_sample

    pool = ctx["pool"]
    control_bs = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, control_bs, MISSING_REASON_CONTROL_SAMPLE)
    data_bs = await _make_biosample(ctx)
    await _set_host_term(ctx, data_bs, ctx["human_term_idx"])

    control_ps = await seed_sequenced_prep_sample(
        pool, biosample_idx=control_bs, owner_idx=ctx["principal_idx"]
    )
    data_ps = await seed_sequenced_prep_sample(
        pool, biosample_idx=data_bs, owner_idx=ctx["principal_idx"]
    )
    try:
        assert await _prep_sample_is_expected_empty_control(pool, control_ps) is True
        assert await _prep_sample_is_expected_empty_control(pool, data_ps) is False
        # A prep_sample_idx that doesn't exist → fail-safe False.
        assert await _prep_sample_is_expected_empty_control(pool, 9_999_999_999) is False
    finally:
        # Clear the prep_samples so the fixture's biosample teardown (ON DELETE
        # RESTRICT) isn't blocked.
        await teardown_entity_graph(
            pool, study_idxs=[], biosample_idxs=[], prep_sample_idxs=[control_ps, data_ps]
        )


# ---------------------------------------------------------------------------
# The invariant the resolver's single-row read depends on
# ---------------------------------------------------------------------------


async def test_a_biosample_cannot_carry_two_host_taxon_id_values(ctx):
    """The resolver reads host_taxon_id with fetchrow, i.e. it assumes a biosample
    has AT MOST ONE value for the field. That is not obvious: a biosample can be
    linked to several studies, and each study has its own study_field row, so the
    per-study UNIQUE (biosample_idx, biosample_study_field_idx) does NOT prevent
    two host values landing on one biosample from two different studies.

    What prevents it is the PARTIAL unique index
    biosample_metadata_one_value_per_global_field on (biosample_idx,
    global_field_idx). This test pins that index specifically — it writes the
    second value through a DIFFERENT study's field, so the per-study constraint
    cannot be what rejects it. If the index were ever relaxed, fetchrow would
    start silently returning an arbitrary one of two conflicting hosts, which is
    exactly the silent-wrong-answer this module exists to prevent.
    """
    from qiita_control_plane.repositories._sample_helpers import insert_entity_to_study

    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    # A second study, its own study_field bound to the SAME host_taxon_id global
    # field, and the biosample linked into it.
    other_study_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
        " VALUES ($1, $2, $1) RETURNING idx",
        ctx["principal_idx"],
        f"hfr-second-{secrets.token_hex(4)}",
    )
    ctx["created"]["studies"].append(other_study_idx)

    async with ctx["pool"].acquire() as conn, conn.transaction():
        other_field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=other_study_idx,
            global_field_idx=ctx["host_gf_idx"],
            display_name=BIOSAMPLE_DISPLAY_HOST_TAXON_ID,
            created_by_idx=ctx["principal_idx"],
        )
        await insert_entity_to_study(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=bs_idx,
            study_idx=other_study_idx,
            created_by_idx=ctx["principal_idx"],
        )

    # Same biosample, same global field, DIFFERENT study field — rejected.
    with pytest.raises(asyncpg.UniqueViolationError):
        await ctx["pool"].execute(
            "INSERT INTO qiita.biosample_metadata"
            " (biosample_idx, biosample_study_field_idx, value_terminology_term_idx,"
            "  created_by_idx)"
            " VALUES ($1, $2, $3, $4)",
            bs_idx,
            other_field_idx,
            ctx["human_term_idx"],
            ctx["principal_idx"],
        )

    # And the resolver still gets its single unambiguous answer.
    res = await resolve_host_filter(ctx["pool"], biosample_idx=bs_idx, platform=Platform.ILLUMINA)
    assert res.outcome is HostFilterOutcome.FILTER
    assert res.host_term_idx == ctx["human_term_idx"]


# ---------------------------------------------------------------------------
# The batch path must agree with the single-sample path, exactly
# ---------------------------------------------------------------------------


async def test_batch_agrees_with_single_sample_for_every_outcome(ctx):
    """resolve_host_filter_many is an OPTIMIZATION, not a second implementation:
    the roster resolves a whole pool in two queries while a submit resolves one
    sample at a time, and if the two ever disagree an operator is shown one plan
    and a different one runs.

    They share `_classify`, but they fetch its inputs by different routes (one
    profile lookup vs. a platform-scoped list indexed by host term), so "cannot
    drift" is only true if something checks it. Compare the FULL resolution —
    including `reason`, which is the operator-facing text and the field most
    likely to diverge silently.
    """
    biosamples = {}

    # One biosample per outcome, so the comparison spans every branch.
    biosamples["filter"] = await _make_biosample(ctx)
    await _set_host_term(ctx, biosamples["filter"], ctx["human_term_idx"])

    biosamples["pass_through"] = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, biosamples["pass_through"], "not applicable")

    biosamples["control"] = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, biosamples["control"], MISSING_REASON_CONTROL_SAMPLE)

    biosamples["unrecognized_reason"] = await _make_biosample(ctx)
    await _set_host_missing_reason(ctx, biosamples["unrecognized_reason"], "not collected")

    biosamples["absent"] = await _make_biosample(ctx)

    biosamples["sample_type_control"] = await _make_biosample(ctx)
    await _set_host_term(ctx, biosamples["sample_type_control"], ctx["human_term_idx"])
    await _set_sample_type(ctx, biosamples["sample_type_control"], "control_blank")

    idxs = list(biosamples.values())
    batch = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=idxs, platform=Platform.ILLUMINA
    )
    for idx in idxs:
        single = await resolve_host_filter(
            ctx["pool"], biosample_idx=idx, platform=Platform.ILLUMINA
        )
        assert batch[idx] == single, f"batch/single disagree for biosample {idx}"

    assert batch[biosamples["sample_type_control"]].outcome is HostFilterOutcome.CONTROL

    # And the fan actually covered every branch — otherwise the equality above
    # could pass by comparing identical outcomes.
    assert {batch[i].outcome for i in idxs} == {
        HostFilterOutcome.FILTER,
        HostFilterOutcome.PASS_THROUGH,
        HostFilterOutcome.CONTROL,
        HostFilterOutcome.UNRESOLVED,
    }


async def test_batch_agrees_with_single_sample_when_the_host_has_no_profile(ctx):
    """The no-profile-for-this-platform branch, which is where the two paths'
    inputs are fetched most differently (a lookup that misses, vs. a term absent
    from the platform's profile map) — and where the reason string names the
    platform, so an enum-vs-str slip would show up here first."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    # oxford_nanopore has no profile seeded for this host.
    batch = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[bs_idx], platform=Platform.OXFORD_NANOPORE
    )
    single = await resolve_host_filter(
        ctx["pool"], biosample_idx=bs_idx, platform=Platform.OXFORD_NANOPORE
    )

    assert batch[bs_idx] == single
    assert batch[bs_idx].outcome is HostFilterOutcome.UNRESOLVED
    # The platform renders as its value, not as a StrEnum repr — this reason is
    # shown to an operator.
    assert "on platform oxford_nanopore" in batch[bs_idx].reason


async def test_batch_accepts_a_raw_platform_string(ctx):
    """The roster reads `platform` straight off a sequencing_run row, and asyncpg
    hands a qiita.platform column back as a plain str. Coercing at the boundary is
    what keeps that caller from silently producing different reason text than an
    enum-passing caller would."""
    bs_idx = await _make_biosample(ctx)
    await _set_host_term(ctx, bs_idx, ctx["human_term_idx"])

    from_str = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[bs_idx], platform="illumina"
    )
    from_enum = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[bs_idx], platform=Platform.ILLUMINA
    )
    assert from_str[bs_idx] == from_enum[bs_idx]
    assert from_str[bs_idx].outcome is HostFilterOutcome.FILTER


async def test_batch_edge_cases(ctx):
    """Empty input is an empty dict (not a query); a repeated idx collapses rather
    than duplicating; and an idx with no metadata row comes back PASS_THROUGH rather
    than being silently dropped from the result, which would KeyError the roster."""
    assert (
        await resolve_host_filter_many(ctx["pool"], biosample_idxs=[], platform=Platform.ILLUMINA)
        == {}
    )

    bs_idx = await _make_biosample(ctx)
    repeated = await resolve_host_filter_many(
        ctx["pool"], biosample_idxs=[bs_idx, bs_idx], platform=Platform.ILLUMINA
    )
    assert list(repeated) == [bs_idx]
    assert repeated[bs_idx].outcome is HostFilterOutcome.PASS_THROUGH
