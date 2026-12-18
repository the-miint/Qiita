"""Single-table reads and writes for the qiita.prep_sample supertype.

Covers the supertype row insert plus the prep_sample reads. The per-study
link table
(qiita.prep_sample_to_study) is written through the shared
insert_entity_to_study / link_entity_to_studies helpers in
_sample_helpers, driven by PREP_SAMPLE_METADATA_SPEC. The
sequencing-pathway subtype rows and the per-sample composer that ties
the supertype, subtype, study links, and metadata together live in the
sibling sequenced_sample module.

Write functions take an asyncpg.Connection as their first positional
argument, never acquire their own connection, and never open their own
top-level transaction; the caller controls transaction scope so multiple
calls compose atomically on one connection.
"""

from collections.abc import Iterable, Sequence
from typing import NamedTuple

import asyncpg

from ._sample_helpers import fetch_study_idxs_by_entity_idx
from .prep_sample_metadata import PREP_SAMPLE_METADATA_SPEC


async def fetch_active_study_idxs_for_prep_sample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    prep_sample_idx: int,
) -> list[int]:
    """Return non-retired qiita.prep_sample_to_study study_idxs for this
    prep_sample. Empty list when every link is retired or the prep_sample is
    orphaned. The bare membership set is uncapped because the per-study
    admin-access gate must see every linked study to be correct.

    Delegates to the batched form rather than spelling the predicate again: one
    query either way, and "which links are active" then has one definition. The
    two disagreeing would put the write gate (which authorizes off this one) and
    the read gates (which authorize off the batch) on different answers.
    """
    return (await fetch_active_study_idxs_by_prep_sample_idx(pool_or_conn, [prep_sample_idx])).get(
        prep_sample_idx, []
    )


async def fetch_active_study_idxs_for_sequenced_pool(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    sequenced_pool_idx: int,
) -> list[int]:
    """The studies, ascending, that the pool's non-retired prep_samples have a
    non-retired link to. Empty when the pool has no such prep_sample, or none of
    them is linked. Uncapped, as the per-study admin gate must see every study."""
    rows = await pool_or_conn.fetch(
        "SELECT ss.prep_sample_idx FROM qiita.sequenced_sample ss"
        " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
        " WHERE ss.sequenced_pool_idx = $1 AND NOT ps.retired",
        sequenced_pool_idx,
    )
    links = await fetch_active_study_idxs_by_prep_sample_idx(
        pool_or_conn, [row["prep_sample_idx"] for row in rows]
    )
    study_idxs = sorted({study_idx for studies in links.values() for study_idx in studies})
    return study_idxs


async def fetch_active_study_idxs_by_prep_sample_idx(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    prep_sample_idxs: Sequence[int],
) -> dict[int, list[int]]:
    """Batched `fetch_active_study_idxs_for_prep_sample`: one query for a whole
    cohort, keyed by prep_sample_idx.

    A sample with no active link is **absent from the mapping**, not present
    with an empty list — the caller must decide what an unlinked sample means,
    and the two gates that ask differ. The work-ticket submit gate lets it pass;
    the alignment read gate denies it, because failing open on a data-integrity
    anomaly is the wrong default when the question is "may this person read
    this".

    Exists so a per-study access check over a large cohort costs one query plus
    one lookup per DISTINCT study, rather than one round trip per sample — a
    pool's cohort can run to thousands. Uncapped for the same reason the
    single-sample version is: the gate must see every linked study to be
    correct. Empty input short-circuits, mirroring
    `list_incomplete_alignment_samples`.
    """
    links = await fetch_study_idxs_by_entity_idx(
        pool_or_conn,
        spec=PREP_SAMPLE_METADATA_SPEC,
        entity_idxs=prep_sample_idxs,
        include_retired=False,
    )
    return links


class StudyLinkCandidate(NamedTuple):
    """A prep_sample a link into one study would act on."""

    prep_sample_idx: int
    retired: bool
    biosample_linked: bool  # its biosample has an active link to the study


async def fetch_prep_samples_for_study_link(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    prep_sample_idxs: Sequence[int] | None = None,
    sequenced_pool_idx: int | None = None,
) -> list[StudyLinkCandidate]:
    """The prep_samples a link into study_idx would act on, ascending by idx.

    Exactly one selector. `prep_sample_idxs` returns the named prep_samples that
    exist, retired ones included, so the caller can say why each one cannot be
    linked. `sequenced_pool_idx` returns the pool's non-retired prep_samples.

    Both locks are held until the caller's transaction ends:

    - The prep_sample rows are locked `FOR NO KEY UPDATE`, which conflicts with
      itself and with a retirement's UPDATE but not with the `FOR KEY SHARE` a
      foreign-key insert takes. Two links of one prep_sample therefore run one
      after the other, and the second reads the study links the first made: under
      `FOR SHARE` both would check "admin on every linked study" against the links
      as they were before either, and both would pass. A retirement waits for the
      link, rather than landing after this read and before the insert, which the
      insert trigger would not refuse.
    - The active biosample links that `biosample_linked` is read from are
      share-locked: the link's insert trigger requires one, so a retirement landing
      between this read and the insert would turn a linkable prep_sample into a
      trigger error.
    """
    if (prep_sample_idxs is None) == (sequenced_pool_idx is None):
        raise ValueError("give exactly one of prep_sample_idxs and sequenced_pool_idx")
    if prep_sample_idxs is not None:
        rows = await conn.fetch(
            "SELECT ps.idx, ps.biosample_idx, ps.retired FROM qiita.prep_sample ps"
            " WHERE ps.idx = ANY($1::bigint[])"
            " ORDER BY ps.idx FOR NO KEY UPDATE",
            list(prep_sample_idxs),
        )
    else:
        rows = await conn.fetch(
            "SELECT ps.idx, ps.biosample_idx, ps.retired FROM qiita.sequenced_sample ss"
            " JOIN qiita.prep_sample ps ON ps.idx = ss.prep_sample_idx"
            " WHERE ss.sequenced_pool_idx = $1 AND NOT ps.retired"
            " ORDER BY ps.idx FOR NO KEY UPDATE OF ps",
            sequenced_pool_idx,
        )
    linked_biosample_rows = await conn.fetch(
        "SELECT biosample_idx FROM qiita.biosample_to_study"
        " WHERE study_idx = $1 AND biosample_idx = ANY($2::bigint[]) AND NOT retired"
        # Ordered so that concurrent lockers take these rows in one order
        " ORDER BY biosample_idx FOR SHARE",
        study_idx,
        sorted({row["biosample_idx"] for row in rows}),
    )
    linked_biosamples = {row["biosample_idx"] for row in linked_biosample_rows}
    candidates = [
        StudyLinkCandidate(
            prep_sample_idx=row["idx"],
            retired=row["retired"],
            biosample_linked=row["biosample_idx"] in linked_biosamples,
        )
        for row in rows
    ]
    return candidates


async def fetch_biosample_idx_for_prep_sample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    prep_sample_idx: int,
) -> int | None:
    """Return the biosample_idx this prep_sample was prepped from, or None if the
    prep_sample_idx does not exist.

    qiita.prep_sample.biosample_idx is a NOT NULL FK, so a present row always has
    one — None means the prep_sample itself is absent, which the caller treats as
    "not a control" (fail-safe: an un-resolvable sample is disposed as a data
    well, never silently benign)."""
    return await pool_or_conn.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1",
        prep_sample_idx,
    )


async def fetch_live_prep_sample_idxs_by_biosample(
    pool_or_conn: asyncpg.Pool | asyncpg.Connection,
    biosample_idxs: Iterable[int],
) -> dict[int, list[int]]:
    """Return `{biosample_idx: [prep_sample_idx, ...]}` for every live biosample among
    `biosample_idxs`, each with its live prep_samples (possibly none). A retired or
    absent biosample is omitted."""
    rows = await pool_or_conn.fetch(
        "SELECT b.idx AS biosample_idx, ps.idx AS prep_sample_idx FROM qiita.biosample b"
        "  LEFT JOIN qiita.prep_sample ps ON ps.biosample_idx = b.idx AND NOT ps.retired"
        " WHERE b.idx = ANY($1::bigint[]) AND NOT b.retired",
        list(biosample_idxs),
    )
    live: dict[int, list[int]] = {}
    for r in rows:
        prep_samples = live.setdefault(r["biosample_idx"], [])
        if r["prep_sample_idx"] is not None:
            prep_samples.append(r["prep_sample_idx"])
    return live


async def set_prep_sample_retired(
    conn: asyncpg.Connection,
    *,
    prep_sample_idx: int,
    retired: bool,
    retired_by_idx: int,
    reason: str | None,
) -> bool:
    """Set (or clear) the `retired` flag on a prep_sample. Returns True iff a
    row at this idx exists (and was updated to the requested state); False when
    no such prep_sample exists, so the route can 404.

    Reversible operator disposition (the column already exists; the completion
    rollup already excludes retired rows). Both directions are written so the
    `prep_sample_retirement_consistent` CHECK is honored:

      * retire (retired=true): retired_at=now(), retired_by_idx=actor,
        retire_reason=reason (nullable).
      * un-retire (retired=false): retired_at / retired_by_idx / retire_reason
        all cleared to NULL.

    Idempotent: re-issuing the same target state is a no-op UPDATE that still
    returns True (the row exists). Takes a Connection (caller owns the
    transaction), matching the module's write-function contract.
    """
    if retired:
        updated = await conn.fetchval(
            "UPDATE qiita.prep_sample SET"
            "  retired = true, retired_at = now(),"
            "  retired_by_idx = $2, retire_reason = $3"
            " WHERE idx = $1"
            " RETURNING idx",
            prep_sample_idx,
            retired_by_idx,
            reason,
        )
    else:
        updated = await conn.fetchval(
            "UPDATE qiita.prep_sample SET"
            "  retired = false, retired_at = NULL,"
            "  retired_by_idx = NULL, retire_reason = NULL"
            " WHERE idx = $1"
            " RETURNING idx",
            prep_sample_idx,
        )
    return updated is not None


async def insert_prep_sample(
    conn: asyncpg.Connection,
    *,
    biosample_idx: int,
    owner_idx: int,
    prep_protocol_idx: int,
    processing_kind: str,
    created_by_idx: int,
    metadata_checklist_idx: int | None = None,
) -> int:
    """Insert a row into qiita.prep_sample and return the generated idx.

    Exposes every column the caller may legitimately set on a fresh row:
    the three NOT-NULL FKs (biosample, owner, prep_protocol), the
    processing_kind enum, the optional metadata_checklist link, and the
    creator principal. Subtype-only columns (sequencing-pool linkage, ENA
    accessions, submission tracking) live on the subtype tables and have
    no place in a supertype create call. Retirement and metadata-touch
    timestamps are populated by triggers, defaults, or schema CHECKs.

    Raises asyncpg.PostgresError on FK violation or constraint failure.
    """
    # Single INSERT carrying every supertype caller-settable column.
    return await conn.fetchval(
        "INSERT INTO qiita.prep_sample ("
        "    biosample_idx, owner_idx, prep_protocol_idx, metadata_checklist_idx,"
        "    processing_kind, created_by_idx"
        ") VALUES ($1, $2, $3, $4, $5::qiita.processing_kind, $6)"
        " RETURNING idx",
        biosample_idx,
        owner_idx,
        prep_protocol_idx,
        metadata_checklist_idx,
        processing_kind,
        created_by_idx,
    )
