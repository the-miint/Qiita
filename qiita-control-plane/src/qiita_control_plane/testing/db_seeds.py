"""Pytest seed and state-change helpers for DB-row fixtures.

Plain async functions (not pytest fixtures) so callers can pass test-local
arguments, covering what a DB-row fixture needs to insert its rows, move them
between states, and look up the reference data every test DB carries. The study
/ biosample / prep_sample graph is torn down by the ordered sweep in
db_teardown, a caller's own parents by its own teardown, and integration tests
may rely on a session-scoped truncate; the graphs that sweep does not reach —
reference, terminology, action — are torn down by the helpers here, beside the
seeders that build them. Most helpers take a pool and commit their writes; a
helper that also takes a connection joins that connection's transaction, so a
test that rolls back leaves none of its rows behind.
"""

import asyncio
import json
import secrets
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

import asyncpg
from qiita_common.auth_constants import SYSTEM_PRINCIPAL_IDX, SystemRole
from qiita_common.chunking import canonical_sequence_hash_expr
from qiita_common.hashing import canonical_params_hash
from qiita_common.models import (
    BIOSAMPLE_DISPLAY_QIITA_SAMPLE_TYPE,
    BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
    LEGACY_IDX_RESERVED_CEILING,
    FieldDataType,
    GenomeSource,
    ReferenceStatus,
    TerminologyStatus,
    Tier,
)

# Re-exported (redundant-alias form, so the linter keeps what looks unused here).
# The taxonomy constants live in qiita_common.models now — production code must
# not reach into `testing/` for them — but the suite imports them alongside these
# seed helpers, so they stay reachable from here.
from qiita_common.models import NCBI_TAXONOMY_HUMAN_TERM_ID as NCBI_TAXONOMY_HUMAN_TERM_ID
from qiita_common.models import NCBI_TAXONOMY_METAGENOME_TERM_ID as NCBI_TAXONOMY_METAGENOME_TERM_ID
from qiita_common.models import NCBI_TAXONOMY_NAME as NCBI_TAXONOMY_NAME

from qiita_control_plane.miint import connect_with_miint
from qiita_control_plane.repositories.exported_entity import EntityKind, entity_idx_column
from qiita_control_plane.repositories.host_filter_profile import insert_host_filter_profile
from qiita_control_plane.terms import TermsUnavailable, load_terms, packaged_terms_file

from ..repositories._sample_helpers import (
    EntityMetadataSpec,
    SampleEntityKind,
    _get_or_create_globally_linked_study_field,
    _get_or_create_local_study_field,
    write_local_metadata_or_diagnose,
)
from ..repositories.biosample_metadata import BIOSAMPLE_METADATA_SPEC

# Pinned loaded_at for seeded terminology rows, so a seeded row is fully
# determined rather than stamped at insert time. UTC-aware and
# microsecond-stable so it survives a Postgres TIMESTAMPTZ round trip.
SEEDED_TERMINOLOGY_LOADED_AT = datetime(2026, 1, 15, 12, 30, 0, tzinfo=UTC)


async def fetch_ncbi_taxonomy_term(pool: asyncpg.Pool, term_id: str) -> asyncpg.Record | None:
    """Return a seeded NCBI Taxonomy term row (idx, term_id, label,
    terminology_idx) by its term_id, or None when the migration did not seed it.
    """
    return await pool.fetchrow(
        "SELECT tt.idx, tt.term_id, tt.label, tt.terminology_idx"
        " FROM qiita.terminology_term tt"
        " JOIN qiita.terminology t ON t.idx = tt.terminology_idx"
        " WHERE t.name = $1 AND tt.term_id = $2",
        NCBI_TAXONOMY_NAME,
        term_id,
    )


async def fetch_seeded_metagenome_term(pool: asyncpg.Pool) -> asyncpg.Record:
    """Return the seeded NCBI Taxonomy metagenome term row (idx, term_id,
    label, terminology_idx)."""
    return await fetch_ncbi_taxonomy_term(pool, NCBI_TAXONOMY_METAGENOME_TERM_ID)


async def fetch_missing_value_reason_idx(pool: asyncpg.Pool, name: str) -> int | None:
    """Return the idx of a seeded qiita.missing_value_reason by name, or None.

    The names are INSDC vocabulary seeded by the terminology-lifecycle
    migration ('not applicable', 'not collected', 'missing: control sample', …).
    """
    return await pool.fetchval("SELECT idx FROM qiita.missing_value_reason WHERE name = $1", name)


async def fetch_export_entity_id(
    pool: asyncpg.Pool | asyncpg.Connection, *, kind: EntityKind, entity_idx: int
) -> str | None:
    """Return the export_entity_id qiita.exported_entity holds for one study or
    biosample, or None when it holds none."""
    column = entity_idx_column(kind)
    export_entity_id = await pool.fetchval(
        f"SELECT export_entity_id FROM qiita.exported_entity WHERE {column} = $1", entity_idx
    )
    return export_entity_id


async def seed_terminology(
    pool: asyncpg.Pool,
    *,
    name: str,
    version: str = "1.0.0",
    status: TerminologyStatus = TerminologyStatus.LOADING,
    loaded_at: datetime = SEEDED_TERMINOLOGY_LOADED_AT,
) -> int:
    """Insert a qiita.terminology row and return its idx.

    The initial status is settable, so a seed can start from 'active' or
    'failed' rather than only from the column's 'loading' default.
    """
    return await pool.fetchval(
        "INSERT INTO qiita.terminology (name, version, loaded_at, status)"
        " VALUES ($1, $2, $3, $4::qiita.terminology_status) RETURNING idx",
        name,
        version,
        loaded_at,
        str(status),
    )


async def delete_terminology_cascade(pool: asyncpg.Pool, terminology_idx: int) -> None:
    """Delete a terminology along with its closure and term rows.

    NULLs replaced_by before deleting the terms: that self-referential FK is
    ON DELETE RESTRICT, so a term another term points at survives the delete
    while the pointer stands.
    """
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "UPDATE qiita.terminology_term SET replaced_by = NULL WHERE terminology_idx = $1",
            terminology_idx,
        )
        await conn.execute(
            "DELETE FROM qiita.terminology_closure WHERE terminology_idx = $1",
            terminology_idx,
        )
        await conn.execute(
            "DELETE FROM qiita.terminology_term WHERE terminology_idx = $1",
            terminology_idx,
        )
        await conn.execute("DELETE FROM qiita.terminology WHERE idx = $1", terminology_idx)


async def seed_host_reference(
    pool: asyncpg.Pool,
    *,
    name: str,
    created_by_idx: int,
    version: str = "1.0",
) -> int:
    """Insert a host qiita.reference row (is_host=true), return its reference_idx.

    A bare row with no reference_index children — enough to be the target of a
    FK. Tests that need a *built* index register one separately.
    """
    return await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, is_host, created_by_idx)"
        " VALUES ($1, $2, 'sequence_reference', true, $3)"
        " RETURNING reference_idx",
        name,
        version,
        created_by_idx,
    )


async def seed_host_reference_with_members(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    name: str,
    created_by_idx: int,
    accessions: list[str],
    status: ReferenceStatus | None = None,
) -> tuple[int, dict[str, int]]:
    """A host reference whose members are one fresh feature per accession; returns
    `(reference_idx, {accession: feature_idx})`. `status` overrides the column's
    `pending` default. Undo with `delete_derived_reference_graph`."""
    reference_idx = await seed_host_reference(db, name=name, created_by_idx=created_by_idx)
    if status is not None:
        await db.execute(
            "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
            reference_idx,
            str(status),
        )
    features = {}
    for accession in accessions:
        feature_idx = await seed_bare_feature(db)
        await seed_reference_membership(
            db, reference_idx=reference_idx, feature_idx=feature_idx, accession=accession
        )
        features[accession] = feature_idx
    return reference_idx, features


async def seed_ready_host_reference(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    name: str,
    created_by_idx: int,
    index_types: tuple[str, ...] = (),
) -> int:
    """An active host reference with one registered whole-reference index row per
    entry of `index_types`: what the submit-time readiness check accepts for that
    stage. No members. Undo with `delete_derived_reference_graph`."""
    reference_idx, _ = await seed_host_reference_with_members(
        db,
        name=name,
        created_by_idx=created_by_idx,
        accessions=[],
        status=ReferenceStatus.ACTIVE,
    )
    for index_type in index_types:
        await db.execute(
            "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
            " VALUES ($1, $2, $3, '{}'::jsonb)",
            reference_idx,
            index_type,
            f"/derived/references/{reference_idx}/{index_type}",
        )
    return reference_idx


_UNCLAIMED_HOST_TERM_PREFIX = "test-host-"


async def seed_unclaimed_host_term(db: asyncpg.Pool | asyncpg.Connection) -> int:
    """A fresh terminology term to hang a test host-filter profile on, so the profile
    contends with no real host's (host_term_idx, platform) row. Delete the term after
    the profile (`delete_host_filter_profile`)."""
    term_id = f"{_UNCLAIMED_HOST_TERM_PREFIX}{uuid.uuid4()}"
    return await db.fetchval(
        "INSERT INTO qiita.terminology_term (terminology_idx, term_id, label)"
        " SELECT MIN(idx), $1, $1 FROM qiita.terminology RETURNING idx",
        term_id,
    )


async def delete_host_filter_profile(pool: asyncpg.Pool, host_filter_profile_idx: int) -> None:
    """Delete a test profile with its change history, and its host term when
    `seed_unclaimed_host_term` minted it (a real host's term is left)."""
    term_idx = await pool.fetchval(
        "SELECT host_term_idx FROM qiita.host_filter_profile WHERE idx = $1",
        host_filter_profile_idx,
    )
    await pool.execute(
        "DELETE FROM qiita.host_filter_profile_change WHERE host_filter_profile_idx = $1",
        host_filter_profile_idx,
    )
    await pool.execute(
        "DELETE FROM qiita.host_filter_profile WHERE idx = $1", host_filter_profile_idx
    )
    if term_idx is not None:
        await pool.execute(
            "DELETE FROM qiita.terminology_term WHERE idx = $1 AND starts_with(term_id, $2)",
            term_idx,
            _UNCLAIMED_HOST_TERM_PREFIX,
        )


async def respond_during_reference_delete[T](
    pool: asyncpg.Pool, reference_idx: int, send: Callable[[], Awaitable[T]]
) -> T:
    """Run `send` (a request naming `reference_idx`) while another connection deletes
    the reference with the delete route's own gate and teardown, holding the
    transaction open until `send` is blocked on it, then committing. Returns what
    `send` returned once the delete committed. On a failure it rolls back, leaving
    the reference whole for the caller's teardown."""
    from ..actions.reference import assert_reference_deletable, delete_reference_cascade
    from .postgres import cancel_unfinished, until_blocked_by

    task = None
    async with pool.acquire() as deleter:
        held = deleter.transaction()
        await held.start()
        try:
            await assert_reference_deletable(deleter, reference_idx, force=True, hold=True)
            await delete_reference_cascade(deleter, reference_idx)
            task = asyncio.create_task(send())
            await asyncio.wait_for(until_blocked_by(pool, deleter, task), 10)
            if task.done():
                raise AssertionError("the request did not wait for the reference delete")
        except BaseException:
            await cancel_unfinished(task)
            await held.rollback()
            raise
        await held.commit()
    return await task


async def delete_derived_reference_graph(pool: asyncpg.Pool, reference_idxs: list[int]) -> None:
    """Delete references with their derivations, host contig flags and members, through
    the delete route's cascade: each derived reference before the reference it was
    derived from, which the cascade's caller must order. References already gone are
    skipped. Ungated: a test's teardown removes what the route would refuse to."""
    from ..actions.reference import delete_reference_cascade

    remaining = set(reference_idxs)
    async with pool.acquire() as conn, conn.transaction():
        while remaining:
            sources = {
                r["source_reference_idx"]
                for r in await conn.fetch(
                    "SELECT source_reference_idx FROM qiita.reference_derivation"
                    " WHERE reference_idx = ANY($1::bigint[])",
                    list(remaining),
                )
            }
            leaves = remaining - sources
            if not leaves:
                raise AssertionError(f"derivation cycle among references {sorted(remaining)}")
            for reference_idx in sorted(leaves):
                await delete_reference_cascade(conn, reference_idx)
            remaining -= leaves


def canonical_sequence_hashes(sequences: list[str]) -> list[uuid.UUID]:
    """The `qiita.feature.sequence_hash` each sequence mints under.

    Evaluates `qiita_common.chunking.canonical_sequence_hash_expr` on a
    miint-loaded DuckDB connection — the expression that module declares every
    minter must use. Returns UUIDs, deduplicated on the canonical hash the way
    `qiita.feature`'s UNIQUE does, so a strand pair yields one entry.

    **The result is NOT positionally aligned with `sequences`.** It is a
    `SELECT DISTINCT` with no ORDER BY, so both the dedup and DuckDB's hash
    aggregate can reorder it. A caller that needs to know which hash belongs to
    which sequence calls this once per sequence.

    Uses the client connect path (INSTALL-then-LOAD): tests run off the deploy,
    with no staged `MIINT_EXTENSION_DIRECTORY` and a writable `$HOME`.
    """
    if not sequences:
        return []
    with connect_with_miint() as conn:
        conn.execute("CREATE TABLE _seq (sequence VARCHAR)")
        conn.executemany("INSERT INTO _seq VALUES (?)", [(s,) for s in sequences])
        # The hash expression embeds its argument several times, so it reads a
        # column rather than a bare placeholder.
        rows = conn.execute(
            f"SELECT DISTINCT {canonical_sequence_hash_expr('sequence')} FROM _seq"
        ).fetchall()
    return [row[0] for row in rows]


async def seed_reference_with_sequences(
    pool: asyncpg.Pool,
    *,
    name: str,
    created_by_idx: int,
    sequences: list[str],
    kind: str = "artifact_sequence_set",
    version: str = "1.0",
) -> int:
    """Insert a qiita.reference plus one member feature per sequence; return its
    reference_idx.

    Feature hashes come from `qiita_common.chunking.canonical_sequence_hash_expr`
    on a miint connection — the SAME expression every production minter uses, so
    the seeded features dedup across references the way real ones do. That
    expression is strand-canonical (`LEAST` of the md5 of each strand) and calls
    miint's `sequence_dna_reverse_complement`, so a sequence and its reverse
    complement seed ONE feature: pick sequences accordingly when a test needs a
    given member count. Postgres cannot compute this on its own — a plain
    `md5(sequence)` here would key the seed differently from production and split
    a strand pair into two features.

    Enough for anything that reads a reference's sequence SET (the read mask's
    adapter identity). No DuckLake rows, so it is not enough for anything that
    reads the sequence BYTES.
    """
    reference_idx = await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, $2, $3, $4, $5)"
        " RETURNING reference_idx",
        name,
        version,
        kind,
        ReferenceStatus.ACTIVE.value,
        created_by_idx,
    )
    sequence_hashes = canonical_sequence_hashes(sequences)
    # Two statements, not one data-modifying CTE: a CTE's INSERT is invisible to
    # the enclosing query's snapshot, so the membership SELECT would find none of
    # the features the CTE just minted.
    await pool.execute(
        "INSERT INTO qiita.feature (sequence_hash)"
        " SELECT unnest($1::uuid[])"
        " ON CONFLICT (sequence_hash) DO NOTHING",
        sequence_hashes,
    )
    await pool.execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx)"
        " SELECT $1, f.feature_idx FROM qiita.feature f"
        " WHERE f.sequence_hash = ANY($2::uuid[])"
        " ON CONFLICT DO NOTHING",
        reference_idx,
        sequence_hashes,
    )
    return reference_idx


async def delete_reference_with_sequences(pool: asyncpg.Pool, reference_idx: int) -> None:
    """Drop a `seed_reference_with_sequences` reference and its membership.

    The features themselves stay: they are content-addressed and shared across
    references, so deleting them here could strip another reference's members.
    The reference row is what holds the FK to qiita.principal (ON DELETE
    RESTRICT), so removing it is what lets a test's principal cleanup succeed.
    """
    await pool.execute(
        "DELETE FROM qiita.reference_membership WHERE reference_idx = $1", reference_idx
    )
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


async def seed_legacy_mask_definition(
    pool: asyncpg.Pool,
    *,
    params: dict,
    created_by_idx: int,
) -> int:
    """Insert a qiita.mask_definition row as it looked before the adapter-identity
    migration: `adapter_hash_scheme` NULL, whatever `adapter_set_hash` `params`
    carries. Returns its mask_idx.

    Raw INSERT rather than `mint_mask_definition`, which stamps the scheme on any
    adapter-bearing config — the point of this helper is the unstamped row, so
    minting through the current path cannot produce it.
    """
    return await pool.fetchval(
        "INSERT INTO qiita.mask_definition"
        " (params_hash, filter_workflow, filter_version, params, created_by_idx)"
        " VALUES ($1, $2, $3, $4::jsonb, $5)"
        " RETURNING mask_idx",
        canonical_params_hash(params),
        params["filter_workflow"],
        params["filter_version"],
        json.dumps(params),
        created_by_idx,
    )


async def seed_host_filter_profile(
    pool: asyncpg.Pool,
    *,
    host_term_idx: int,
    platform: str,
    rype_reference_idx: int,
    created_by_idx: int,
    minimap2_reference_idx: int | None = None,
) -> int:
    """Insert one qiita.host_filter_profile row; return its idx.

    Unlike its siblings here this seeds through the repository rather than inline
    SQL, because the profile's insert is a single plain INSERT with no composition
    — reproducing it here would be a second copy of the same statement to keep in
    step with the table. Tests of the repository itself call the repository
    directly; seeding those through this helper would be circular.
    """
    async with pool.acquire() as conn:
        profile = await insert_host_filter_profile(
            conn,
            host_term_idx=host_term_idx,
            platform=platform,
            rype_reference_idx=rype_reference_idx,
            minimap2_reference_idx=minimap2_reference_idx,
            principal_idx=created_by_idx,
        )
    return profile.idx


@dataclass(frozen=True)
class UserProfileFields:
    """The fields besides the email that make a user's profile complete."""

    affiliation: str = "UCSD"
    address: str = "X"
    phone: str = "Y"


async def seed_user_principal(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    prefix: str | None = None,
    suffix: str | None = None,
    profile_complete: bool = True,
    system_role: SystemRole = SystemRole.USER,
    accept_terms: bool = True,
    display_name: str | None = None,
    email: str | None = None,
    profile: UserProfileFields | None = None,
) -> int:
    """Insert a principal + qiita.user row; return the principal_idx.

    With accept_terms=True (the default) the user has also accepted the current
    terms of use (`record_terms_acceptance`), so the API's terms gate lets their
    requests through; a test of the gate itself passes False.

    `prefix` and `suffix` form the display_name as f"{prefix}-{suffix}-{token}";
    the token defends against name collisions across re-runs. With
    profile_complete=True the user row carries email + affiliation + address
    + phone, which the schema's profile_complete computed column treats as a
    complete profile. With profile_complete=False only email is populated, so
    the flag stays false. `system_role` defaults to USER; pass an elevated
    role for tests that need a wet_lab_admin / system_admin caller (the
    qiita.user row makes this a user-kind, not service-account, principal
    regardless of role). On a connection inside a transaction, the rows roll
    back with that transaction.

    `display_name`, instead of `prefix` and `suffix`, sets the display_name as
    given, with no token. `email` defaults to `<display_name>@test.local`.
    `profile` is the complete profile's affiliation, address and phone (default
    `UserProfileFields()`); it applies only with profile_complete=True.
    """
    if display_name is None:
        if prefix is None or suffix is None:
            raise ValueError("seed_user_principal needs display_name, or prefix and suffix")
        name = f"{prefix}-{suffix}-{secrets.token_hex(4)}"
    elif prefix is not None or suffix is not None:
        raise ValueError("seed_user_principal takes display_name or prefix and suffix, not both")
    else:
        name = display_name
    fields = (profile or UserProfileFields()) if profile_complete else None
    address = email or f"{name}@test.local"
    if isinstance(pool_or_conn, asyncpg.Pool):
        async with pool_or_conn.acquire() as conn:
            pidx = await _insert_user_principal(conn, name, address, fields, system_role)
    else:
        pidx = await _insert_user_principal(pool_or_conn, name, address, fields, system_role)
    if accept_terms:
        await record_terms_acceptance(pool_or_conn, pidx)
    return pidx


def current_terms_version() -> str:
    """The version of the packaged terms file, which the test app serves. Raises when
    the file is unusable, since every route the terms gate covers would then refuse
    every human."""
    terms = load_terms(packaged_terms_file())
    if isinstance(terms, TermsUnavailable):
        raise RuntimeError(f"packaged terms file unusable ({terms.cause}): {terms.detail}")
    return terms.version


async def record_terms_acceptance(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection, principal_idx: int
) -> None:
    """Record that this user accepted the current terms version; a repeat is a no-op.
    `db_teardown.delete_principal` removes the row."""
    await pool_or_conn.execute(
        "INSERT INTO qiita.terms_acceptance (principal_idx, version) VALUES ($1, $2)"
        " ON CONFLICT (principal_idx, version) DO NOTHING",
        principal_idx,
        current_terms_version(),
    )


async def _insert_user_principal(
    conn: asyncpg.Connection,
    name: str,
    email: str,
    profile: UserProfileFields | None,
    system_role: SystemRole,
) -> int:
    """Insert the principal + qiita.user rows atomically; a savepoint inside an open
    transaction. With `profile` None only the email is written."""
    async with conn.transaction():
        pidx = await conn.fetchval(
            "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
            " VALUES ($1, $2, $3) RETURNING idx",
            name,
            system_role,
            SYSTEM_PRINCIPAL_IDX,
        )
        if profile is not None:
            await conn.execute(
                "INSERT INTO qiita.user"
                "  (principal_idx, email, affiliation, address, phone)"
                " VALUES ($1, $2, $3, $4, $5)",
                pidx,
                email,
                profile.affiliation,
                profile.address,
                profile.phone,
            )
        else:
            await conn.execute(
                "INSERT INTO qiita.user (principal_idx, email) VALUES ($1, $2)",
                pidx,
                email,
            )
    return pidx


async def seed_service_principal(
    pool: asyncpg.Pool,
    *,
    prefix: str,
    suffix: str,
) -> int:
    """Insert a principal + qiita.service_account row; return the principal_idx.

    `prefix` and `suffix` form the display_name as f"{prefix}-{suffix}-{token}";
    the token defends against name collisions across re-runs. The service
    account row uses the principal's display_name verbatim as its `name`.
    """
    name = f"{prefix}-{suffix}-{secrets.token_hex(4)}"
    async with pool.acquire() as conn:
        async with conn.transaction():
            pidx = await conn.fetchval(
                "INSERT INTO qiita.principal (display_name, system_role, created_by_idx)"
                " VALUES ($1, $2, $3) RETURNING idx",
                name,
                SystemRole.USER,
                SYSTEM_PRINCIPAL_IDX,
            )
            await conn.execute(
                "INSERT INTO qiita.service_account (principal_idx, name) VALUES ($1, $2)",
                pidx,
                name,
            )
    return pidx


async def disable_principal(pool: asyncpg.Pool, principal_idx: int) -> None:
    """Mark a principal disabled, populating the audit columns the
    qiita.principal disabled-consistency CHECK requires."""
    await pool.execute(
        "UPDATE qiita.principal SET"
        "  disabled = true, disabled_at = now(), disabled_by_idx = $2"
        " WHERE idx = $1",
        principal_idx,
        SYSTEM_PRINCIPAL_IDX,
    )


async def retire_principal(pool: asyncpg.Pool, principal_idx: int) -> None:
    """Mark a principal retired, populating the audit columns the
    qiita.principal retired-consistency CHECK requires."""
    await pool.execute(
        "UPDATE qiita.principal SET"
        "  retired = true, retired_at = now(), retired_by_idx = $2"
        " WHERE idx = $1",
        principal_idx,
        SYSTEM_PRINCIPAL_IDX,
    )


async def seed_biosample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    owner_idx: int,
    created_by_idx: int,
    biosample_accession: str | None = None,
) -> int:
    """Insert a minimal qiita.biosample row; return its idx.

    Only the two NOT-NULL principal references are populated, and
    `biosample_accession` when given; every other column carries its schema
    default. Sufficient for tests that need a biosample idx without exercising
    metadata checklists or the import composer.
    """
    return await pool_or_conn.fetchval(
        "INSERT INTO qiita.biosample (owner_idx, created_by_idx, biosample_accession)"
        " VALUES ($1, $2, $3) RETURNING idx",
        owner_idx,
        created_by_idx,
        biosample_accession,
    )


async def _insert_returning_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    table: str,
    columns: dict[str, object],
    *,
    optional: dict[str, object | None],
) -> int:
    """INSERT one row of `columns` plus each `optional` column whose value is
    not None, and return its idx. An omitted optional column takes its schema
    default, so a seeder does not restate it. `table` and the column names must
    be literals, never input."""
    values = columns | {name: value for name, value in optional.items() if value is not None}
    placeholders = ", ".join(f"${i}" for i in range(1, len(values) + 1))
    return await pool_or_conn.fetchval(
        f"INSERT INTO {table} ({', '.join(values)}) VALUES ({placeholders}) RETURNING idx",
        *values.values(),
    )


async def seed_study(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    owner_idx: int,
    title: str,
    created_by_idx: int | None = None,
    default_tier: Tier | None = None,
    bioproject_accession: str | None = None,
    alias: str | None = None,
    abstract: str | None = None,
) -> int:
    """Insert a minimal qiita.study row; return its idx.

    `created_by_idx` defaults to `owner_idx`. `default_tier`,
    `bioproject_accession`, `alias` and `abstract` are written only when given;
    otherwise they and every other column carry their schema default.
    """
    author_idx = owner_idx if created_by_idx is None else created_by_idx
    return await _insert_returning_idx(
        pool_or_conn,
        "qiita.study",
        {"owner_idx": owner_idx, "title": title, "created_by_idx": author_idx},
        optional={
            "default_tier": default_tier,
            "bioproject_accession": bioproject_accession,
            "alias": alias,
            "abstract": abstract,
        },
    )


async def set_study_default_tier(pool: asyncpg.Pool, *, study_idx: int, tier: Tier) -> None:
    """Set an already-seeded study's `default_tier`. Raises if no study has
    that idx, since then the caller's test would run against the default it
    meant to change."""
    status = await pool.execute(
        "UPDATE qiita.study SET default_tier = $2::qiita.tier WHERE idx = $1", study_idx, tier
    )
    if status != "UPDATE 1":
        raise AssertionError(f"no study {study_idx} to set default_tier on")


async def seed_study_access(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    study_idx: int,
    principal_idx: int,
    access_tier: Tier,
    granted_by_idx: int | None = None,
) -> None:
    """Grant `principal_idx` `access_tier` on `study_idx`: one qiita.study_access
    row, with `granted_by_idx` NULL unless given. The repository's
    `insert_study_access` takes a connection and requires a grantor; tests seed
    through a pool, often with no grantor."""
    await db.execute(
        "INSERT INTO qiita.study_access (study_idx, principal_idx, access_tier, granted_by_idx)"
        " VALUES ($1, $2, $3::qiita.tier, $4)",
        study_idx,
        principal_idx,
        access_tier,
        granted_by_idx,
    )


async def seed_exported_entity_probe(
    pool: asyncpg.Pool,
    *,
    prefix: str,
    study_count: int,
) -> tuple[int, list[int], int]:
    """Insert one principal owning `study_count` studies and one biosample;
    return (principal_idx, study_idxs, biosample_idx).
    """
    # A user-kind principal: qiita.biosample.owner_idx is guarded by a role-typed
    # FK trigger that rejects a service account.
    principal_idx = await seed_user_principal(pool, prefix=prefix, suffix="probe")
    study_idxs = [
        await seed_study(pool, owner_idx=principal_idx, title=f"{prefix} probe {position}")
        for position in range(study_count)
    ]
    biosample_idx = await seed_biosample(
        pool, owner_idx=principal_idx, created_by_idx=principal_idx
    )
    return principal_idx, study_idxs, biosample_idx


async def seed_sequenced_prep_sample(
    pool: asyncpg.Pool,
    *,
    biosample_idx: int,
    owner_idx: int,
    protocol_name: str = "short_read_metagenomics",
) -> int:
    """Insert a minimal qiita.prep_sample row with processing_kind='sequenced';
    return its idx. The prep_protocol is resolved by name (seeded by
    migration 20260501000010); callers that need a different protocol
    pass `protocol_name`. Sufficient for tests that need a sequenced
    prep_sample idx without exercising the sequencing-run / pool surface.
    """
    protocol_idx = await pool.fetchval(
        "SELECT idx FROM qiita.prep_protocol WHERE name = $1",
        protocol_name,
    )
    if protocol_idx is None:
        raise RuntimeError(f"prep_protocol {protocol_name!r} not seeded")
    return await pool.fetchval(
        "INSERT INTO qiita.prep_sample"
        " (biosample_idx, owner_idx, prep_protocol_idx, processing_kind, created_by_idx)"
        " VALUES ($1, $2, $3, 'sequenced'::qiita.processing_kind, $2)"
        " RETURNING idx",
        biosample_idx,
        owner_idx,
        protocol_idx,
    )


async def seed_biosample_with_sequenced_prep_sample(
    pool: asyncpg.Pool,
    *,
    owner_idx: int,
    protocol_name: str = "short_read_metagenomics",
    biosample_accession: str | None = None,
) -> tuple[int, int]:
    """Seed a biosample (with `biosample_accession`, when given) + sequenced
    prep_sample owned by `owner_idx`; return `(biosample_idx, prep_sample_idx)`.

    Composes `seed_biosample` (owner + created_by both = owner_idx) and
    `seed_sequenced_prep_sample`. Use this from fixtures that need a sequenced
    prep_sample to scope a work_ticket or a sequence_range against; both rows go
    to the sweep as entities. Callers that need a non-default prep_protocol pass
    `protocol_name`; the underlying helper resolves it by lookup against the
    seeded protocols (qiita.prep_protocol, populated by migration
    20260501000010).
    """
    biosample_idx = await seed_biosample(
        pool,
        owner_idx=owner_idx,
        created_by_idx=owner_idx,
        biosample_accession=biosample_accession,
    )
    prep_sample_idx = await seed_sequenced_prep_sample(
        pool,
        biosample_idx=biosample_idx,
        owner_idx=owner_idx,
        protocol_name=protocol_name,
    )
    return biosample_idx, prep_sample_idx


async def seed_sequence_range(
    db: asyncpg.Pool | asyncpg.Connection,
    *,
    prep_sample_idx: int,
    created_by_idx: int,
    minted_by_work_ticket_idx: int | None = None,
) -> None:
    """Give `prep_sample_idx` the qiita.sequence_range row that a load of its reads
    leaves, spanning ten sequence_idx values, minted by `minted_by_work_ticket_idx`
    when given. Ranges must not overlap, so the start is drawn far from anything else
    a worker seeds. The teardown sweep deletes the range with its prep_sample."""
    start = 10**12 + secrets.randbelow(10**9) * 1000
    await db.execute(
        "INSERT INTO qiita.sequence_range"
        " (prep_sample_idx, sequence_idx_start, sequence_idx_stop, created_by_idx,"
        "  minted_by_work_ticket_idx)"
        " VALUES ($1, $2, $3, $4, $5)",
        prep_sample_idx,
        start,
        start + 9,
        created_by_idx,
        minted_by_work_ticket_idx,
    )


async def seed_sequenced_sample_subtype(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: int,
    owner_idx: int,
    sequenced_pool_item_id: str,
    sequencing_run_idx: int | None = None,
    sequenced_pool_idx: int | None = None,
) -> tuple[int, int, int]:
    """Seed the run -> pool -> sequenced_sample subtype chain for an
    existing sequenced prep_sample; return
    `(sequencing_run_idx, sequenced_pool_idx, sequenced_sample_idx)`.

    `prep_sample_idx` must already name a supertype prep_sample row with
    processing_kind='sequenced' (see seed_sequenced_prep_sample). This
    helper attaches the 1:1 sequenced_sample subtype plus the
    sequenced_pool it references, so `sequenced_pool_item_id` is
    populated — the sequenced_sample_pool_pair_consistent CHECK requires
    the pool idx and item id to be set together. Use this from fixtures
    that need a prep_sample carrying a pool item id (e.g. the
    work_ticket fastq-filename-prefix gate). The sweep takes the
    sequenced_sample with its prep_sample; the pool and then the run are the
    caller's own to delete.

    Pass `sequencing_run_idx` + `sequenced_pool_idx` (both, as returned by an
    earlier call) to attach this sample to an EXISTING pool instead of standing
    up a fresh run and pool. Without it a multi-sample pool is unreachable
    through this helper, which is why fixtures that needed one used to seed the
    first sample here and hand-write the raw INSERT for the rest.
    """
    if (sequencing_run_idx is None) != (sequenced_pool_idx is None):
        raise ValueError("pass both sequencing_run_idx and sequenced_pool_idx, or neither")
    run_idx = sequencing_run_idx
    pool_idx = sequenced_pool_idx
    if pool_idx is None:
        run_idx = await pool.fetchval(
            "INSERT INTO qiita.sequencing_run"
            "  (instrument_run_id, platform, created_by_idx)"
            " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
            f"seed-run-{secrets.token_hex(4)}",
            owner_idx,
        )
        pool_idx = await pool.fetchval(
            "INSERT INTO qiita.sequenced_pool (sequencing_run_idx, created_by_idx)"
            " VALUES ($1, $2) RETURNING idx",
            run_idx,
            owner_idx,
        )
    sequenced_sample_idx = await pool.fetchval(
        "INSERT INTO qiita.sequenced_sample"
        "  (prep_sample_idx, sequenced_pool_idx, sequenced_pool_item_id, created_by_idx)"
        " VALUES ($1, $2, $3, $4) RETURNING idx",
        prep_sample_idx,
        pool_idx,
        sequenced_pool_item_id,
        owner_idx,
    )
    return run_idx, pool_idx, sequenced_sample_idx


async def seed_biosample_global_field(
    pool: asyncpg.Pool,
    *,
    internal_name: str,
    display_name: str,
    data_type: FieldDataType,
    created_by_idx: int,
    terminology_idx: int | None = None,
    required: bool = False,
    default_tier: Tier | None = None,
) -> int:
    """Insert a qiita.biosample_global_field row and return its idx.

    Mirrors the column subset the seven-row migration seed populates:
    internal_name, display_name, data_type, plus the principal that
    created the row. required defaults to the schema default, and is
    settable so a read test can tell an inherited value from a defaulted
    one. default_tier is written only when given, so a visibility test can
    pin a field's tier; otherwise the schema default applies. description is
    intentionally omitted -- callers that need a non-null description set
    it via UPDATE so the helper surface stays small. asyncpg coerces the
    StrEnum value to text for the qiita.field_data_type cast.
    terminology_idx must be supplied for data_type=TERMINOLOGY (the CHECK
    enforces the iff coupling) and omitted otherwise.
    """
    return await _insert_global_field(
        pool,
        "qiita.biosample_global_field",
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        created_by_idx=created_by_idx,
        terminology_idx=terminology_idx,
        required=required,
        default_tier=default_tier,
    )


async def seed_biosample_sample_type(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    biosample_idx: int,
    study_idx: int,
    created_by_idx: int,
    term_id: str,
) -> None:
    """Write `qiita_sample_type = term_id` on a biosample, linking the study field if absent.
    On a connection inside a transaction, the rows roll back with that transaction."""
    if isinstance(pool_or_conn, asyncpg.Pool):
        async with pool_or_conn.acquire() as conn:
            await seed_biosample_sample_type(
                conn,
                biosample_idx=biosample_idx,
                study_idx=study_idx,
                created_by_idx=created_by_idx,
                term_id=term_id,
            )
        return
    conn = pool_or_conn
    async with conn.transaction():
        row = await conn.fetchrow(
            "SELECT bgf.idx AS field_idx, tt.idx AS term_idx"
            "  FROM qiita.biosample_global_field bgf"
            "  JOIN qiita.terminology_term tt ON tt.terminology_idx = bgf.terminology_idx"
            " WHERE bgf.internal_name = $1 AND tt.term_id = $2",
            BIOSAMPLE_FIELD_QIITA_SAMPLE_TYPE,
            term_id,
        )
        assert row is not None, f"{term_id!r} should be seeded for qiita_sample_type"
        field_idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            global_field_idx=row["field_idx"],
            display_name=BIOSAMPLE_DISPLAY_QIITA_SAMPLE_TYPE,
            created_by_idx=created_by_idx,
        )
        await conn.execute(
            "INSERT INTO qiita.biosample_metadata"
            " (biosample_idx, biosample_study_field_idx, value_terminology_term_idx,"
            "  created_by_idx)"
            " VALUES ($1, $2, $3, $4)",
            biosample_idx,
            field_idx,
            row["term_idx"],
            created_by_idx,
        )


async def seed_prep_sample_global_field(
    pool: asyncpg.Pool,
    *,
    internal_name: str,
    display_name: str,
    data_type: FieldDataType,
    created_by_idx: int,
    terminology_idx: int | None = None,
    required: bool = False,
    default_tier: Tier | None = None,
) -> int:
    """Insert a qiita.prep_sample_global_field row and return its idx.

    Parallel to seed_biosample_global_field; mirrors the same column
    subset (internal_name, display_name, data_type, required, plus the
    creating principal), and default_tier the same way. description is
    intentionally omitted -- callers that need a non-null
    description set it via UPDATE so the helper surface stays small.
    asyncpg coerces the StrEnum value to text for the
    qiita.field_data_type cast. terminology_idx must be supplied for
    data_type=TERMINOLOGY (the CHECK enforces the iff coupling) and
    omitted otherwise.
    """
    return await _insert_global_field(
        pool,
        "qiita.prep_sample_global_field",
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        created_by_idx=created_by_idx,
        terminology_idx=terminology_idx,
        required=required,
        default_tier=default_tier,
    )


async def _insert_global_field(
    pool: asyncpg.Pool,
    table: str,
    *,
    internal_name: str,
    display_name: str,
    data_type: FieldDataType,
    created_by_idx: int,
    terminology_idx: int | None,
    required: bool,
    default_tier: Tier | None,
) -> int:
    """Insert one global-field row into `table`, a literal; return its idx."""
    return await _insert_returning_idx(
        pool,
        table,
        {
            "internal_name": internal_name,
            "display_name": display_name,
            "data_type": data_type,
            "terminology_idx": terminology_idx,
            "required": required,
            "created_by_idx": created_by_idx,
        },
        optional={"default_tier": default_tier},
    )


async def seed_global_field_for_spec(
    pool: asyncpg.Pool,
    *,
    spec: EntityMetadataSpec,
    internal_name: str,
    display_name: str,
    data_type: FieldDataType,
    created_by_idx: int,
    terminology_idx: int | None = None,
    default_tier: Tier | None = None,
) -> int:
    """`seed_biosample_global_field` or `seed_prep_sample_global_field`, as
    spec's entity kind selects; returns the new idx."""
    seed = (
        seed_biosample_global_field
        if spec.entity_kind is SampleEntityKind.BIOSAMPLE
        else seed_prep_sample_global_field
    )
    return await seed(
        pool,
        internal_name=internal_name,
        display_name=display_name,
        data_type=data_type,
        created_by_idx=created_by_idx,
        terminology_idx=terminology_idx,
        default_tier=default_tier,
    )


async def seed_local_study_field(
    pool: asyncpg.Pool,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    display_name: str,
    created_by_idx: int,
    data_type: FieldDataType = FieldDataType.TEXT,
    required: bool = False,
    tier_override: Tier | None = None,
) -> int:
    """Create a purely-local study field for spec's entity and return its idx.

    Delegates to the repository get-or-create so the study-field INSERT and
    inheritance rules stay single-sourced; the caller supplies display_name. The
    row is keyed on the study, so the sweep takes it. Runs inside an acquired
    transaction because the underlying upsert requires one.
    """
    async with pool.acquire() as conn, conn.transaction():
        idx, _, _ = await _get_or_create_local_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            display_name=display_name,
            created_by_idx=created_by_idx,
            data_type=data_type,
            required=required,
            tier_override=tier_override,
        )
    return idx


async def seed_field_exception(
    executor: asyncpg.Pool | asyncpg.Connection,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    tier_override: Tier,
    created_by_idx: int,
    global_field_idx: int | None = None,
    study_field_idx: int | None = None,
    reason: str | None = None,
) -> int:
    """Insert one per-(entity, field) visibility exception and return its idx.

    Pass exactly one of global_field_idx / study_field_idx; the table's CHECK
    refuses both or neither. The row hangs off its entity, so the sweep
    takes it. On a connection, the insert runs in that connection's open transaction.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await executor.fetchval(
        f"INSERT INTO {spec.field_exception_table} ("
        f"    {spec.entity_key_column}, {spec.study_field_idx_column}, global_field_idx,"
        f"    tier_override, reason, created_by_idx, updated_by_idx"
        f") VALUES ($1, $2, $3, $4::qiita.tier, $5, $6, $6) RETURNING idx",
        entity_idx,
        study_field_idx,
        global_field_idx,
        tier_override,
        reason,
        created_by_idx,
    )


async def seed_local_metadata_value(
    pool: asyncpg.Pool,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_idx: int,
    display_name: str,
    value: str,
    created_by_idx: int,
    data_type: FieldDataType = FieldDataType.TEXT,
) -> tuple[int, int]:
    """Write one purely-local metadata value for spec's entity and return
    (metadata_idx, study_field_idx).

    Delegates to the repository local writer so the study-field get-or-create
    and the value insert stay single-sourced. Both rows are keyed on an entity
    the sweep takes, so neither is the caller's to delete. Runs inside an
    acquired transaction because the underlying writer requires one.
    """
    async with pool.acquire() as conn, conn.transaction():
        result = await write_local_metadata_or_diagnose(
            conn,
            spec=spec,
            entity_idx=entity_idx,
            study_idx=study_idx,
            display_name=display_name,
            data_type=data_type,
            value=value,
            caller_idx=created_by_idx,
        )
    return result.metadata_idx, result.study_field_idx


async def seed_metadata_text_value(
    pool: asyncpg.Pool,
    *,
    spec: EntityMetadataSpec,
    entity_idx: int,
    study_field_idx: int,
    created_by_idx: int,
) -> int:
    """Insert a random text value for spec's entity through an existing study
    field, local or globally linked, and return the metadata row's idx.

    A plain INSERT through a study field the test already has; the triggers
    still derive the row's global_field_idx. The row hangs
    off its entity, so the sweep takes it.
    """
    # f-string interpolation of identifiers is safe: spec fields are frozen
    # module-level constants, never reached by caller input.
    return await pool.fetchval(
        f"INSERT INTO {spec.metadata_table}"
        f" ({spec.entity_key_column}, {spec.study_field_idx_column}, value_text, created_by_idx)"
        f" VALUES ($1, $2, $3, $4) RETURNING idx",
        entity_idx,
        study_field_idx,
        f"v-{secrets.token_hex(3)}",
        created_by_idx,
    )


async def seed_globally_linked_study_field(
    pool: asyncpg.Pool,
    *,
    spec: EntityMetadataSpec,
    study_idx: int,
    global_field_idx: int,
    display_name: str,
    created_by_idx: int,
) -> int:
    """Create a study field linked to global_field_idx for spec's entity and
    return its idx.

    Delegates to the repository get-or-create so the study-field INSERT and
    inheritance rules stay single-sourced; the caller supplies display_name. The
    row is keyed on the study, so the sweep takes it; the global field it links
    to is the caller's own. Runs inside an acquired transaction because the
    underlying upsert requires one.
    """
    async with pool.acquire() as conn, conn.transaction():
        idx, _ = await _get_or_create_globally_linked_study_field(
            conn,
            spec=spec,
            study_idx=study_idx,
            global_field_idx=global_field_idx,
            display_name=display_name,
            created_by_idx=created_by_idx,
        )
    return idx


async def seed_biosample_to_study_link(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    biosample_idx: int,
    study_idx: int,
    created_by_idx: int,
) -> None:
    """Insert a qiita.biosample_to_study link row at the active retirement state.

    The four retirement columns are CHECK-pinned to NULL/false on a
    fresh row, so they have no place in a create call; created_at
    defaults to now().
    """
    await pool_or_conn.execute(
        "INSERT INTO qiita.biosample_to_study"
        "  (biosample_idx, study_idx, created_by_idx)"
        " VALUES ($1, $2, $3)",
        biosample_idx,
        study_idx,
        created_by_idx,
    )


async def retire_biosample_to_study_link(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    biosample_idx: int,
    study_idx: int,
    retired_by_idx: int,
) -> None:
    """UPDATE qiita.biosample_to_study to retire the (biosample, study) link.

    Populates retired, retired_at, and retired_by_idx together so the
    biosample_to_study_retirement_consistent CHECK passes; retire_reason
    is left NULL (the CHECK allows it). Caller supplies retired_by_idx
    explicitly so the helper does not need to know which test fixture
    owns the action. On a connection inside a transaction, the change rolls
    back with that transaction.
    """
    await pool_or_conn.execute(
        "UPDATE qiita.biosample_to_study"
        " SET retired = true, retired_at = now(), retired_by_idx = $3"
        " WHERE biosample_idx = $1 AND study_idx = $2",
        biosample_idx,
        study_idx,
        retired_by_idx,
    )


async def seed_prep_sample_to_study_link(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: int,
    study_idx: int,
    created_by_idx: int,
) -> None:
    """INSERT the (prep_sample, study) link row.

    The missing sibling of `seed_biosample_to_study_link` and
    `retire_prep_sample_to_study_link` — without it every fixture that needs a
    prep_sample in a study hand-writes this INSERT.
    """
    await pool.execute(
        "INSERT INTO qiita.prep_sample_to_study"
        " (prep_sample_idx, study_idx, created_by_idx) VALUES ($1, $2, $3)",
        prep_sample_idx,
        study_idx,
        created_by_idx,
    )


async def retire_prep_sample_to_study_link(
    pool: asyncpg.Pool,
    *,
    prep_sample_idx: int,
    study_idx: int,
    retired_by_idx: int,
) -> None:
    """UPDATE qiita.prep_sample_to_study to retire the (prep_sample, study)
    link.

    Parallel to retire_biosample_to_study_link: populates retired,
    retired_at, and retired_by_idx together so the
    prep_sample_to_study_retirement_consistent CHECK passes; retire_reason
    is left NULL (the CHECK allows it). Caller supplies retired_by_idx
    explicitly so the helper does not need to know which test fixture
    owns the action.
    """
    await pool.execute(
        "UPDATE qiita.prep_sample_to_study"
        " SET retired = true, retired_at = now(), retired_by_idx = $3"
        " WHERE prep_sample_idx = $1 AND study_idx = $2",
        prep_sample_idx,
        study_idx,
        retired_by_idx,
    )


async def retire_biosample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    *,
    biosample_idx: int,
    retired_by_idx: int,
) -> None:
    """UPDATE qiita.biosample to retire the biosample entity-wide.

    Populates retired, retired_at, and retired_by_idx together so the
    biosample_retirement_consistent CHECK passes; retire_reason is left
    NULL (the CHECK allows it). Distinct from retiring a single
    biosample_to_study link — this withdraws the sample everywhere. On a
    connection inside a transaction, the change rolls back with that
    transaction.
    """
    await pool_or_conn.execute(
        "UPDATE qiita.biosample"
        " SET retired = true, retired_at = now(), retired_by_idx = $2"
        " WHERE idx = $1",
        biosample_idx,
        retired_by_idx,
    )


async def seed_action_if_absent(
    pool: asyncpg.Pool | asyncpg.Connection,
    *,
    action_id: str,
    version: str,
    target_kind: str = "block",
    description: str | None = None,
    human_roles: Iterable[str] = (SystemRole.SYSTEM_ADMIN,),
) -> bool:
    """Ensure a `qiita.action` row exists; return True iff we made it.

    For the REAL action ids (`qiita_common.actions.BLOCK_MASK_ACTION_ID` /
    `ALIGN_ACTION_ID` / `READ_MASK_ACTION_ID`), which several DB-tier fixtures need
    because a ticket's kind is its action_id and the dispatch pump, the read-mask
    finalize gate, and the mask roster all key on it. A throwaway id would make
    those queries match nothing.

    Unlike a per-test random id, `(action_id, version)` is a FIXED PK several test
    modules share, so a fixture must neither collide with a row another test owns nor
    delete one it did not create. Not a concurrency problem — each xdist worker gets
    its own database and runs its tests serially — but an ORDERING one, across test
    files in a session and across sessions (a crashed prior run, or a persistent
    `QIITA_USE_HOST_POSTGRES=1` host DB, leaves the row behind). Hence
    insert-if-absent plus a did-I-create-it answer: pass the return value to
    `delete_action_if_created` in teardown and the row's lifetime matches its
    creator's.

    `description` is the action's description (NULL unless given); `human_roles`
    are the roles of the action's audience.
    """
    created = await pool.fetchval(
        "INSERT INTO qiita.action"
        " (action_id, version, target_kind, description, scopes, audience, context_schema,"
        "  steps, cpu_ceiling, mem_ceiling_gb, walltime_ceiling, success_status,"
        "  failure_status)"
        " VALUES ($1, $2, $3::qiita.scope_target_kind, $5, '{}'::text[], $4::jsonb,"
        "         '{}'::jsonb, '[]'::jsonb, 1, 1, '1 minute', 'active', 'failed')"
        " ON CONFLICT (action_id, version) DO NOTHING"
        " RETURNING action_id",
        action_id,
        version,
        target_kind,
        json.dumps({"service": False, "human_roles": [str(role) for role in human_roles]}),
        description,
    )
    return created is not None


async def delete_action_if_created(
    pool: asyncpg.Pool, *, action_id: str, version: str, created: bool
) -> None:
    """Teardown twin of `seed_action_if_absent`: drop the row only if that
    call created it. A no-op when the row pre-existed, so a fixture never deletes
    another test's action out from under it."""
    if not created:
        return
    await pool.execute(
        "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2", action_id, version
    )


async def seed_bare_reference(pool: asyncpg.Pool, *, label: str, created_by_idx: int = 1) -> int:
    """Insert a minimal `sequence_reference` with no members; return its idx.

    The no-sequences counterpart of `seed_reference_with_sequences` above, for
    tests that build their own membership rows because they care about the
    feature/genome graph rather than about sequence hashing. `label` is
    suffixed with a uuid so parallel tests never collide on `(name, version)`.
    """
    return await pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $2) RETURNING reference_idx",
        f"{label}-{uuid.uuid4()}",
        created_by_idx,
    )


async def seed_bare_feature(pool: asyncpg.Pool) -> int:
    """Insert a `qiita.feature` on a random hash; return its feature_idx.

    Random rather than content-derived, so a caller that wants two distinct
    features gets them without minding what sequence would produce that. Use
    `seed_reference_with_sequences` when the hash itself is under test.
    """
    return await pool.fetchval(
        "INSERT INTO qiita.feature (sequence_hash) VALUES (gen_random_uuid()) RETURNING feature_idx"
    )


async def seed_genome(
    pool: asyncpg.Pool,
    *,
    source: GenomeSource = GenomeSource.REFSEQ,
    prep_sample_idx: int | None = None,
) -> tuple[int, str]:
    """Insert a `qiita.genome`; return `(genome_idx, source_id)`.

    The source_id is returned because `qiita.genome`'s uniqueness is the
    composite `(source, source_id)` — a caller asserting on provenance needs the
    generated accession, and generating it here is what keeps it unique.

    `prep_sample_idx` is required for `GenomeSource.QIITA` and refused for any
    other source: `genome_qiita_origin_check` is a biconditional. A test that wants
    a source outside the vocabulary — `genome_source_check` rejecting it — writes
    the INSERT itself; this helper only produces rows the CHECKs accept.
    """
    source_id = f"GCF_{uuid.uuid4().hex[:12]}"
    genome_idx = await pool.fetchval(
        "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
        " VALUES ($1, $2, $3) RETURNING genome_idx",
        str(source),
        source_id,
        prep_sample_idx,
    )
    return genome_idx, source_id


async def seed_reference_membership(
    pool: asyncpg.Pool, *, reference_idx: int, feature_idx: int, accession: str | None = None
) -> None:
    """Put one feature in one reference. `accession` is the reference's own
    FASTA-header accession for it, nullable (a non-FASTA ingest path has none)."""
    await pool.execute(
        "INSERT INTO qiita.reference_membership (reference_idx, feature_idx, accession)"
        " VALUES ($1, $2, $3)",
        reference_idx,
        feature_idx,
        accession,
    )


async def seed_reference_with_genomes(
    pool: asyncpg.Pool,
    *,
    label: str,
    created_by_idx: int,
    genomes: dict[str | None, list[str]],
    status: ReferenceStatus = ReferenceStatus.ACTIVE,
) -> tuple[int, dict[str, int], dict[str, tuple[int, str]]]:
    """A `sequence_reference` whose members are one fresh feature per accession, linked
    to the genomes that list it: `genomes` maps a genome's label to its accessions, and
    an accession under two labels is one feature linked to both (a shared plasmid); the
    accessions under `None` have no genome. Returns `(reference_idx, {accession:
    feature_idx}, {label: (genome_idx, source_id)})`, the genomes `genbank`. Undo with
    `delete_derived_reference_graph`."""
    reference_idx = await seed_bare_reference(pool, label=label, created_by_idx=created_by_idx)
    await pool.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        str(status),
    )
    features: dict[str, int] = {}
    for accessions in genomes.values():
        for accession in accessions:
            if accession not in features:
                features[accession] = await seed_bare_feature(pool)
                await seed_reference_membership(
                    pool,
                    reference_idx=reference_idx,
                    feature_idx=features[accession],
                    accession=accession,
                )
    seeded: dict[str, tuple[int, str]] = {}
    for genome, accessions in genomes.items():
        if genome is None:
            continue
        seeded[genome] = await seed_genome(pool, source=GenomeSource.GENBANK)
        for accession in accessions:
            await seed_feature_genome(
                pool, feature_idx=features[accession], genome_idx=seeded[genome][0]
            )
    return reference_idx, features, seeded


async def seed_feature_genome(pool: asyncpg.Pool, *, feature_idx: int, genome_idx: int) -> None:
    """Associate a feature with a genome. Many-to-many since the standalone
    UNIQUE(feature_idx) was dropped, so call it twice to seed a shared plasmid."""
    await pool.execute(
        "INSERT INTO qiita.feature_genome (feature_idx, genome_idx) VALUES ($1, $2)",
        feature_idx,
        genome_idx,
    )


async def seed_data_type_metric(pool: asyncpg.Pool, *, qc_check_idx: int) -> None:
    """Insert a valid `prep_sample_data_type_metric` row for a `data_type` QC check."""
    await pool.execute(
        "INSERT INTO qiita.prep_sample_data_type_metric ("
        "  qc_check_idx, n_sampled, marker_16s_n, marker_18s_n,"
        "  marker_23s_28s_n, marker_5s_5_8s_n, unclassified_n, rfam_release, model_sha256)"
        " VALUES ($1, 2000, 1000, 500, 0, 0, 500, '15.1', $2)",
        qc_check_idx,
        "0" * 64,
    )


async def cleanup_reference_graph(
    pool: asyncpg.Pool, *, reference_idx: int, feature_idxs=(), genome_idxs=()
) -> None:
    """Delete a reference and the features and genomes built on it.

    None of these hang off a study, biosample or prep_sample, so the entity
    sweep does not reach them. Deletes in the order the references require:
    feature_genome and membership, then feature, then genome, then the
    reference.
    """
    if feature_idxs:
        await pool.execute(
            "DELETE FROM qiita.feature_genome WHERE feature_idx = ANY($1::bigint[])",
            list(feature_idxs),
        )
        await pool.execute(
            "DELETE FROM qiita.reference_membership WHERE feature_idx = ANY($1::bigint[])",
            list(feature_idxs),
        )
        await pool.execute(
            "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", list(feature_idxs)
        )
    if genome_idxs:
        await pool.execute(
            "DELETE FROM qiita.genome WHERE genome_idx = ANY($1::bigint[])", list(genome_idxs)
        )
    await pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


async def flag_contigs_committed(pool: asyncpg.Pool, **kwargs) -> list[asyncpg.Record]:
    """`repositories.host_contig_flag.flag_contigs` in a transaction of its own, for a
    test that seeds flags rather than tests a route."""
    from ..repositories.host_contig_flag import flag_contigs

    async with pool.acquire() as conn, conn.transaction():
        return await flag_contigs(conn, **kwargs)


async def free_reserved_pool_idx(pool: asyncpg.Pool) -> int:
    """An idx in the legacy reserved band that no sequenced_pool holds. Picked at random
    rather than lowest-free so tests running at once do not reach for the same one."""
    idx = await pool.fetchval(
        "SELECT i FROM generate_series(1, $1::int - 1) AS i"
        " WHERE NOT EXISTS (SELECT 1 FROM qiita.sequenced_pool WHERE idx = i)"
        " ORDER BY random() LIMIT 1",
        LEGACY_IDX_RESERVED_CEILING,
    )
    assert idx is not None, "every sequenced_pool_idx in the reserved band is taken"
    return idx
