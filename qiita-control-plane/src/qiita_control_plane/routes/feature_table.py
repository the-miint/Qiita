"""A feature table of stored values over REST: `POST /feature-table`.

The body (`FeatureTableRequest`) names a method, its parameters, and a study or a list
of biosamples, each by any of its identifiers; the answer is one Arrow IPC stream
(`qiita_common.feature_table_stream`, which says what it carries and how a reader knows
it is whole), streamed as it is written. Every refusal comes before the first byte: the
response is built only after the reads are staged, checked and relabeled.

What a feature table is, which runs answer it, and why COO, is in
`stored_feature_table`. Arrow IPC keeps the same columnar rows a Flight reader gets.

Access is all-or-nothing over the cohort, at the tier the other cohort reads use,
checked before anything is read from the data plane (`_authorized_cohort`). The
data plane serves exactly the cohort the ticket carries, so that gate is the
authorization boundary.
"""

import contextlib
import logging

import asyncpg
import pyarrow.flight as flight
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from qiita_common.api_paths import PATH_FEATURE_TABLE_PREFIX, PATH_FEATURE_TABLE_ROOT
from qiita_common.auth_constants import Scope
from qiita_common.feature_table_stream import FEATURE_TABLE_MEDIA_TYPE
from qiita_common.flight_stream import StreamRowCountMismatch
from qiita_common.models.feature_table import FeatureTableRequest
from qiita_common.models.reference import CLASSIFYING_REFERENCE_KINDS, ReferenceHandle
from qiita_common.models.step import MAX_DOGET_FEATURE_IDX

from ..auth.guards import (
    COHORT_MIN_TIER,
    check_scope,
    require_caller_has_tier_on_all_studies,
    require_complete_profile,
    require_scope,
)
from ..auth.principal import HumanUser, Principal
from ..deps import get_data_plane_url, get_db_pool, get_flight_signing_key
from ..error_responses import error_responses, raises
from ..miint import run_on_connection
from ..repositories import IncompleteMintError
from ..repositories.reference_membership import fetch_genome_members
from ..stored_feature_table import (
    Cohort,
    CohortError,
    ReadSkewError,
    ReferenceTaxonomyError,
    StagedTable,
    StoredDataError,
    is_genome_keyed,
    mint_feature_labels,
    open_table,
    open_taxonomy,
    resolve_cohort,
    resolve_scope,
    source_of,
)
from ._helpers import authorize_prep_sample_cohort, require_servable_reference

router = APIRouter(prefix=PATH_FEATURE_TABLE_PREFIX, tags=["feature-table"])
_log = logging.getLogger(__name__)


@raises(401, 403, *CohortError.STATUSES)
async def _authorized_cohort(
    pool: asyncpg.Pool, caller: HumanUser, request: FeatureTableRequest
) -> Cohort:
    # Authorize the cohort before resolving its processed samples: resolve_cohort's
    # refusals describe it (which named biosamples no matching run processed, how many
    # prep_samples it spans), so a caller who may not read it is refused first. A study
    # is authorized by its tier, then its resolved prep_samples, because one may also be
    # linked to a study the caller cannot read. Which study or biosamples a value names
    # is answered before any of that, as the study and biosample lookups answer it, so
    # it needs the scope those lookups need: a token without it would otherwise learn
    # here which values exist (404) and which it may not read (403).
    check_scope(caller, Scope.STUDY_READ if request.study is not None else Scope.BIOSAMPLE_READ)
    try:
        source = source_of(request)
        scope = await resolve_scope(pool, request)
        if scope.study_idx is not None:
            await require_caller_has_tier_on_all_studies(
                pool, caller=caller, study_idxs=[scope.study_idx], min_tier=COHORT_MIN_TIER
            )
        else:
            await authorize_prep_sample_cohort(
                pool,
                caller=caller,
                prep_sample_idx=scope.prep_sample_idxs,
                min_tier=COHORT_MIN_TIER,
            )
        cohort = await resolve_cohort(pool, source, request, scope)
    except CohortError as exc:
        raise HTTPException(status_code=exc.status, detail=exc.detail) from exc
    if scope.study_idx is not None:
        await authorize_prep_sample_cohort(
            pool, caller=caller, prep_sample_idx=cohort.prep_sample_idxs, min_tier=COHORT_MIN_TIER
        )
    return cohort


def _stage(staged: StagedTable, data_plane_url: str, signing_key: bytes) -> list[int]:
    """Read the cohort's values, and their sequences when the features have them, into
    `staged`; return the features that the mint must name."""
    cohort = staged.cohort
    sequences_table = cohort.source.sequences_table

    def opened(table: str):
        return open_table(
            data_plane_url=data_plane_url, signing_key=signing_key, cohort=cohort, table=table
        )

    with (
        opened(cohort.source.values_table) as values,
        opened(sequences_table) if sequences_table else contextlib.nullcontext() as sequences,
    ):
        return staged.read(values, sequences)


def _stage_taxonomy(
    staged: StagedTable,
    reference_idx: int,
    feature_idx: list[int],
    data_plane_url: str,
    signing_key: bytes,
) -> None:
    """Read the named reference's lineage for `feature_idx` into `staged`, one read per
    chunk of them, each within the cap every feature-scoped ticket takes."""
    staged.read_taxonomy(
        open_taxonomy(
            data_plane_url=data_plane_url,
            signing_key=signing_key,
            reference_idx=reference_idx,
            feature_idxs=feature_idx[i : i + MAX_DOGET_FEATURE_IDX],
        )
        for i in range(0, len(feature_idx), MAX_DOGET_FEATURE_IDX)
    )


async def _classifying_reference(pool: asyncpg.Pool, handle: ReferenceHandle) -> int:
    """The `reference_idx` of the reference that `handle` names, refused unless its data
    is servable (`require_servable_reference`) and it carries a taxonomy: its kind is in
    `CLASSIFYING_REFERENCE_KINDS`, and it is not a host reference, which is used to remove
    host reads and has no taxonomy."""
    row = await pool.fetchrow(
        "SELECT reference_idx, status, kind, is_host FROM qiita.reference"
        " WHERE name = $1 AND version = $2",
        handle.name,
        handle.version,
    )
    if row is None:
        raise HTTPException(
            status_code=404, detail=f"no reference named ({handle.name!r}, {handle.version!r})"
        )
    require_servable_reference(row["status"])
    if row["kind"] not in CLASSIFYING_REFERENCE_KINDS or row["is_host"]:
        what = "a host reference" if row["is_host"] else f"a {row['kind']!r} reference"
        raise HTTPException(
            status_code=409,
            detail=f"reference ({handle.name!r}, {handle.version!r}) is {what}, which"
            " classifies nothing",
        )
    return row["reference_idx"]


@router.post(
    PATH_FEATURE_TABLE_ROOT,
    response_class=StreamingResponse,
    responses={200: {"content": {FEATURE_TABLE_MEDIA_TYPE: {}}}}
    | error_responses(404, 409, 413, 502),
)
async def feature_table(
    request: FeatureTableRequest,
    pool: asyncpg.Pool = Depends(get_db_pool),
    signing_key: bytes = Depends(get_flight_signing_key),
    data_plane_url: str = Depends(get_data_plane_url),
    caller: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.PREP_SAMPLE_READ)),
) -> StreamingResponse:
    """The cohort's feature table: its columns, values and features, and each feature's
    lineage when the request names a reference, as one stream."""
    cohort = await _authorized_cohort(pool, caller, request)
    reference_idx = None
    if request.taxonomy is not None:
        # Before any read: an unknown, unservable or unclassifying reference refuses the
        # whole request.
        reference_idx = await _classifying_reference(pool, request.taxonomy)
    staged = StagedTable(cohort)
    try:
        try:
            feature_idx = await run_on_connection(
                staged.con, _stage, staged, data_plane_url, signing_key
            )
            if reference_idx is not None:
                # A genome's lineage is its member features' in the reference, so those
                # are what the taxonomy is read for.
                classified = feature_idx
                if is_genome_keyed(cohort.source):
                    members = await fetch_genome_members(
                        pool, reference_idx=reference_idx, genome_idx=feature_idx
                    )
                    classified = await run_on_connection(staged.con, staged.stage_members, members)
                await run_on_connection(
                    staged.con,
                    _stage_taxonomy,
                    staged,
                    reference_idx,
                    classified,
                    data_plane_url,
                    signing_key,
                )
        except (flight.FlightError, StreamRowCountMismatch) as exc:
            raise HTTPException(
                status_code=502,
                detail=f"data plane read of the {cohort.source.method} runs failed: {exc}",
            ) from exc
        except ReadSkewError as exc:
            raise HTTPException(
                status_code=502,
                detail=f"the values and their sequences were read at different times ({exc});"
                " retry the request, and report it if it persists.",
            ) from exc
        try:
            labels = await mint_feature_labels(
                pool,
                source=cohort.source,
                created_by_idx=caller.principal_idx,
                feature_idx=feature_idx,
            )
        except IncompleteMintError as exc:
            # A stored value names a feature (or genome) with no registry row: the lake
            # and the registry disagree, a server fault. The idxs go to the log, not the
            # caller.
            key = cohort.source.axis.feature_key
            unnamed = exc.missing[key]
            _log.error("feature table: no registry row for %s %s", key, unnamed)
            noun = cohort.source.axis.feature_noun
            raise HTTPException(
                status_code=500,
                detail=f"{len(unnamed)} of the table's {noun}s have no {noun}"
                " record to name them, so the table cannot be published; the server log"
                " names them.",
            ) from exc
        await run_on_connection(staged.con, staged.relabel, labels)
    except ReferenceTaxonomyError as exc:
        staged.close()
        handle = request.taxonomy
        raise HTTPException(
            status_code=500,
            detail=f"reference ({handle.name!r}, {handle.version!r}) cannot classify the"
            f" table: {exc}",
        ) from exc
    except StoredDataError as exc:
        staged.close()
        raise HTTPException(
            status_code=500,
            detail=f"the stored {cohort.source.method} rows cannot make a table: {exc}",
        ) from exc
    except BaseException:
        staged.close()
        raise
    return StreamingResponse(staged.chunks(), media_type=FEATURE_TABLE_MEDIA_TYPE)
