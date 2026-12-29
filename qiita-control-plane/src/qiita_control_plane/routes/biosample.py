"""Biosample routes.

Writes apply their mutation inside one connection-scoped transaction,
delegating multi-table work to the biosample composer.
"""

import base64
import contextlib
import hashlib
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from pydantic import Field
from qiita_common.api_paths import (
    PATH_BIOSAMPLE_BULK_BY_STUDY,
    PATH_BIOSAMPLE_BULK_LINK_BY_STUDY,
    PATH_BIOSAMPLE_BY_IDX,
    PATH_BIOSAMPLE_BY_STUDY,
    PATH_BIOSAMPLE_BY_STUDY_AND_IDX,
    PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD,
    PATH_BIOSAMPLE_FIELD_EXCEPTION,
    PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX,
    PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT,
    PATH_BIOSAMPLE_GLOBAL_FIELD_TERM,
    PATH_BIOSAMPLE_LIST_BY_STUDY,
    PATH_BIOSAMPLE_LOOKUP,
    PATH_BIOSAMPLE_LOOKUP_BY_STUDY,
    PATH_BIOSAMPLE_METADATA_BY_STUDY,
    PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD,
    PATH_BIOSAMPLE_PREFIX,
    PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
    PATH_BIOSAMPLE_RESOLVE_ROSTER,
    PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX,
    PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY,
    PATH_BIOSAMPLE_STUDY_LINK,
    PATH_BIOSAMPLE_STUDY_LIST,
    PATH_STUDY_PREFIX,
)
from qiita_common.auth_constants import Scope, SystemRole
from qiita_common.hashing import canonical_json
from qiita_common.http_headers import ETAG_HEADER, IF_MATCH_HEADER
from qiita_common.models import (
    UNIQUE_FIELD_KEY,
    BiosampleBulkImportBlankCells,
    BiosampleBulkImportGlobalFieldColumn,
    BiosampleBulkImportNewStudyFieldColumn,
    BiosampleBulkImportPreview,
    BiosampleBulkImportReport,
    BiosampleBulkImportRequest,
    BiosampleBulkImportResponse,
    BiosampleBulkImportStudyFieldColumn,
    BiosampleBulkLinkRequest,
    BiosampleBulkLinkResponse,
    BiosampleGlobalFieldResponse,
    BiosampleImportRequest,
    BiosampleImportResponse,
    BiosampleLookupRequest,
    BiosampleMetadataWriteByUniqueFieldResponse,
    BiosamplePatchRequest,
    BiosampleResponse,
    BiosampleStudyFieldCreateRequest,
    BiosampleStudyFieldResponse,
    BiosampleStudyLinkResponse,
    BiosampleStudyLookupKey,
    BiosampleStudyLookupRequest,
    FieldDataType,
    IdxsListResponse,
    MetadataChecklistRef,
    MetadataEntry,
    NaturalKeyLookupResponse,
    PreflightPresubmitRequest,
    PreflightPresubmitResponse,
    RequestItemProblem,
    RosterResolveRequest,
    RosterResolveResponse,
    SampleFieldExceptionPutRequest,
    SampleFieldExceptionResponse,
    SampleMetadataWriteByUniqueFieldRequest,
    SampleMetadataWriteRequest,
    SampleMetadataWriteResponse,
    SampleStudyFieldPatchRequest,
    SampleUniqueFieldRef,
    StudyListResponse,
    StudyRecordView,
    StudyScopedBiosampleResponse,
    TerminologyTermResponse,
    Tier,
)
from qiita_common.models.biosample import (
    BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH,
    BIOSAMPLE_BULK_IMPORT_STALE_CODE,
)

from ..auth.guards import (
    METADATA_BYPASS_ROLE,
    OwnedResourceRefusal,
    caller_bypasses_ownership,
    caller_metadata_tiers,
    classify_owned_resource_refusal,
    filter_biosamples_caller_can_read,
    no_read_path_detail,
    raise_for_owned_resource_refusal,
    require_caller_has_admin_on_all_studies,
    require_complete_profile,
    require_eligible_owner,
    require_human,
    require_role_at_least,
    require_scope,
    require_study_access,
    require_study_exists,
    resource_not_found_detail,
    resource_retired_detail,
    study_record_view,
)
from ..auth.principal import HumanUser, Principal, get_current_principal
from ..deps import TxConnFactory, get_db_pool, get_snapshot_conn_factory, get_tx_conn_factory
from ..error_responses import error_responses, unprocessable_or
from ..natural_key_resolution import classify_roster, fetch_roster_facts
from ..preflight_presubmit import (
    LegacySampleNameFieldError,
    MalformedPreflightError,
    presubmit_preflight,
)
from ..repositories._sample_helpers import (
    FieldRow,
    LocalWriteOnGloballyLinkedFieldError,
    ResolvedFieldValue,
    SampleEntityKind,
    StudyFieldDataTypeNotTextError,
    StudyFieldNotUniqueInStudyError,
    UniqueInStudyViolation,
    classify_metadata_columns,
    classify_unique_in_study_violation,
    fetch_active_studies_for_entity,
    fetch_entity_to_study_links_by_entity_idxs,
    fetch_global_fields,
    fetch_global_fields_by_keys,
    fetch_global_metadata,
    fetch_near_matches,
    fetch_study_fields_by_display_names,
    fetch_study_fields_for_study,
    fetch_visible_metadata_last_change,
    global_field_key_column,
    insert_entity_to_study,
    insert_new_entities_metadata_batch,
    resolve_unique_field_values,
    write_resolved_metadata_entries,
)
from ..repositories.biosample import (
    fetch_biosample,
    fetch_biosample_idxs_by_identifier,
    fetch_biosample_idxs_by_natural_key,
    fetch_biosample_idxs_for_study,
    fetch_biosamples_by_idxs,
    fetch_retired_holders_of_values,
    import_biosample_from_owner_biosample_id,
    require_owner_biosample_id_field_fit,
    update_biosample,
)
from ..repositories.biosample_metadata import (
    BIOSAMPLE_METADATA_SPEC,
    BiosampleOwnerIdFieldCollisionError,
    BiosampleOwnerIdMissingValueError,
)
from ..repositories.exported_entity import (
    EntityKind,
    fetch_exported_entities,
    require_export_entity_id,
)
from ..repositories.study import hold_study
from ..repositories.study_access import CallerMetadataTiers, fetch_caller_study_access_batch
from ._field_exception import (
    delete_field_exception_or_raise,
    put_and_map_field_exception,
    read_and_map_field_exception,
)
from ._helpers import (
    GENERIC_CHECK_VIOLATION,
    GENERIC_FK_VIOLATION,
    GLOBAL_FIELD_TERMS_RESPONSES,
    SAMPLE_METADATA_WRITE_ERRORS,
    SAMPLE_STUDIES_HARD_CAP,
    UNIQUE_FIELD_LOOKUP_ERRORS,
    build_idxs_list_response,
    build_study_list_response,
    create_and_map_study_field,
    detail_for_retired_link,
    detail_for_retired_unique_field_entity,
    detail_for_unique_field_miss,
    etag_for_updated_at,
    map_global_field_row,
    map_study_field_row,
    metadata_entries_from_rows,
    patch_and_map_study_field,
    raise_all_or_nothing_failure,
    raise_for_unique_violation,
    raise_http_for_sample_metadata_write_error,
    raise_http_for_unique_field_lookup_error,
    raise_transient_retry,
    read_and_map_study_field,
    read_global_field_terms,
    read_study_scoped_entity,
    representation_etag,
    require_etag_match,
    require_if_match,
    resolve_and_write_study_scoped_metadata,
    resolve_metadata_checklist_idx,
    resolve_natural_keys,
    resolve_study_entity_by_unique_field,
)

router = APIRouter(prefix=PATH_STUDY_PREFIX, tags=["biosample"])
biosample_router = APIRouter(prefix=PATH_BIOSAMPLE_PREFIX, tags=["biosample"])
global_field_router = APIRouter(prefix=PATH_BIOSAMPLE_GLOBAL_FIELD_PREFIX, tags=["biosample"])


_MSG_OWNER_NOT_ELIGIBLE = "owner is not eligible to own biosamples"
# The role that both the study gate and the ownership check of a biosample-study
# link let through, so the wet lab can link a plate's controls into every study
# that shared the plate.
_BIOSAMPLE_LINK_BYPASS_ROLE = SystemRole.WET_LAB_ADMIN
# Each refusal of one value of a bulk link, worded around the phrase that names its
# biosample by that value.
_BULK_LINK_REFUSAL_MESSAGES: dict[OwnedResourceRefusal, str] = {
    OwnedResourceRefusal.NOT_FOUND: "there is no {biosample}",
    OwnedResourceRefusal.NOT_OWNED: "caller does not own the {biosample}",
    OwnedResourceRefusal.RETIRED: "the {biosample} is retired",
}

# Map of biosample-level constraint names import_biosample_from_owner_biosample_id
# can trip. The owner-biosample-id field's own uniqueness index is the same
# exception class and is answered by an earlier arm; everything else is pre-flight-checked,
# swallowed by ON CONFLICT, or surfaces as a different exception class. Unknown
# names fall back to the generic strings on the matching exception path.
_UNIQUE_VIOLATION_MESSAGES: dict[str, str] = {
    "biosample_accession_unique": "biosample_accession already in use",
    "biosample_ena_sample_accession_unique": "ena_sample_accession already in use",
    "biosample_matrix_tube_id_unique": "matrix_tube_id already in use",
}
_FK_VIOLATION_MESSAGES: dict[str, str] = {
    "biosample_metadata_checklist_idx_fkey": (
        "metadata_checklist_idx does not reference an existing checklist"
    ),
}
# CHECK-constraint-name → caller-facing detail for 422 responses. The
# Pydantic models for matrix_tube_id should preempt this in practice, but
# the DB CHECK is the last line of defense and a violation here surfaces
# the same field-specific message a bypassed validator would have.
_CHECK_VIOLATION_MESSAGES: dict[str, str] = {
    "biosample_matrix_tube_id_format": ("matrix_tube_id must be exactly 10 digits"),
}
_GENERIC_UNIQUE_VIOLATION = "conflicts with an existing biosample"
# A lock wait past the pool's command timeout surfaces as either of these.
_LOCK_WAIT_ERRORS = (TimeoutError, asyncpg.QueryCanceledError)
_AUTO_CREATED_FIELD_DATA_TYPE = FieldDataType.TEXT
_MSG_BULK_IMPORT_INTERRUPTED = (
    "a concurrent change interrupted the batch; nothing was stored — resubmit the identical request"  # noqa: E501
)
_MSG_IMPORT_LOCK_WAIT = "a concurrent change held a lock that this import needed for too long; nothing was stored — resubmit the identical request"  # noqa: E501
_MSG_BULK_IMPORT_NEW_COLUMN_NAMES_GLOBAL = "column {column!r} would become a new study-local field with the same name as a global field; rename it to the global field's internal_name {internal_name!r}, or link it to that global field with create-field"  # noqa: E501
_MSG_BULK_IMPORT_OWNER_FIELD_NAMES_GLOBAL = "owner_biosample_id_field_name {name!r} would become a new study-local field with the same name as a global field; choose a different name"  # noqa: E501
_MSG_OWNER_ID_HELD_BY_RETIRED = "owner_biosample_id_value {value!r} through {field!r} belongs to retired biosample {export_id}; ask a system_admin to un-retire it, or change owner_biosample_id_value"  # noqa: E501
_MSG_BULK_IMPORT_NEEDS_APPROVAL = "nothing was created: this file needs approval."
_MSG_BULK_IMPORT_APPROVAL_STALE = f"nothing was created. {BIOSAMPLE_BULK_IMPORT_STALE_CODE}"
_MSG_BULK_IMPORT_APPROVAL_STEPS = "If every column in {report} is used as you intend, approve by resending with approval_code {code}. If not, change the file and send it again for a new report."  # noqa: E501


@dataclass(frozen=True)
class _OwnerFieldWording:
    """How an import's refusals about its owner-biosample-id field word it. When
    `duplicate_value_detail` is None, the 409 for a repeated owner biosample id is
    built from the request body."""

    field_label: str
    collides_with: str
    not_unique_remedy: str
    not_text_remedy: str
    duplicate_value_detail: str | None


_REQUEST_OWNER_FIELD_WORDING = _OwnerFieldWording(
    field_label="owner_biosample_id_field_name",
    collides_with="owner_biosample_id_field_name",
    not_unique_remedy="; make it unique or name a different field",
    not_text_remedy="; name a different field",
    duplicate_value_detail=None,
)
# For presubmit, which chooses the field and derives each owner biosample id from
# the uploaded file, so a repeated id was created by another presubmit of the file
_PRESUBMIT_OWNER_FIELD_WORDING = _OwnerFieldWording(
    field_label="owner biosample id field name",
    collides_with="the owner biosample id field name",
    not_unique_remedy="",
    not_text_remedy="",
    duplicate_value_detail=(
        "another presubmit of this file created one of its controls first;"
        " nothing was written, so send the file again"
    ),
)


@router.post(PATH_BIOSAMPLE_BY_STUDY, status_code=201, responses=error_responses(409, 503))
async def import_biosample(
    study_idx: Annotated[int, Field(gt=0)],
    body: BiosampleImportRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> BiosampleImportResponse:
    """Create a biosample on a study, atomically with its owner-provided id and metadata.

    The caller must be a HumanUser with profile_complete=True, must hold
    the biosample:write scope, and must have `Tier.ADMIN` access (or
    higher) to the path's study — equivalently, must own the study OR
    carry a `study_access` row at the ADMIN tier OR be wet_lab_admin /
    system_admin (role bypass). `require_study_exists` composes alongside
    `require_study_access` so role-bypass callers still get 404 on a
    non-existent study_idx rather than slipping through to an FK violation.
    An owner biosample id held by a retired biosample in the study is a 409
    naming that biosample's handle.
    """
    async with tx() as conn:
        await _require_eligible_import_owner(conn, body.owner_idx)
        owner_fields = await fetch_study_fields_by_display_names(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_names=[body.owner_biosample_id_field_name],
        )
        await _refuse_owner_ids_held_by_retired(
            conn,
            field=owner_fields.get(body.owner_biosample_id_field_name),
            values=[body.owner_biosample_id_value],
        )
        response, _ = await _import_one_biosample(
            conn,
            study_idx=study_idx,
            body=body,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
            metadata_checklist_idx=await resolve_metadata_checklist_idx(
                conn, body.metadata_checklist_name
            ),
        )
        return response


async def _refuse_owner_ids_held_by_retired(
    conn: asyncpg.Connection, *, field: FieldRow | None, values: list[str]
) -> None:
    """409 naming the retired biosample that holds a value of `values` through the
    study field `field` (None when the study has no such field yet), checked in
    the order given. A retired biosample keeps its owner id, so the import would
    otherwise fail on the field's unique index without saying why."""
    if field is None:
        return
    holders = await fetch_retired_holders_of_values(conn, study_field_idx=field.idx, values=values)
    held = next((v for v in values if v in holders), None)
    if held is not None:
        detail = _MSG_OWNER_ID_HELD_BY_RETIRED.format(
            value=held, field=field.display_name, export_id=holders[held]
        )
        raise HTTPException(status_code=409, detail=detail)


async def _require_eligible_import_owner(conn: asyncpg.Connection, owner_idx: int) -> None:
    """Owner eligibility pre-flight for an import; collapses every
    ineligibility case to one 422. Once per request: a bulk batch has one
    owner (BiosampleBulkImportRequest enforces it)."""
    await require_eligible_owner(conn, candidate_idx=owner_idx, detail=_MSG_OWNER_NOT_ELIGIBLE)


async def _import_one_biosample(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    body: BiosampleImportRequest,
    caller_idx: int,
    tiers: CallerMetadataTiers,
    metadata_checklist_idx: int | None,
    defer_metadata_write: bool = False,
) -> tuple[BiosampleImportResponse, Sequence[ResolvedFieldValue] | None]:
    """Import ONE biosample within an EXISTING transaction, mapping composer and DB
    errors to HTTPException.

    Shared by the single POST (`import_biosample`) and the bulk POST
    (`import_biosamples_bulk`) so both surface identical errors. The CALLER owns the
    transaction: a raised HTTPException propagates out of the caller's `async with
    tx()` and rolls its whole unit back — which is what makes the bulk route
    all-or-nothing. The bulk route catches and re-raises with the failing row's index.

    Returns the response and, with `defer_metadata_write`, the row's validated
    metadata for the caller to write in a batch (`import_biosamples_bulk`).

    The caller has already checked the owner's eligibility
    (`_require_eligible_import_owner`) and resolved the checklist name, so a bulk
    batch does each once rather than once per row.
    """
    result = await _with_import_error_mapping(
        conn,
        body,
        tiers,
        lambda: import_biosample_from_owner_biosample_id(
            conn,
            primary_study_idx=study_idx,
            owner_idx=body.owner_idx,
            owner_biosample_id_field_name=body.owner_biosample_id_field_name,
            owner_biosample_id_value=body.owner_biosample_id_value,
            caller_idx=caller_idx,
            metadata=body.metadata,
            tiers=tiers,
            metadata_checklist_idx=metadata_checklist_idx,
            biosample_accession=body.biosample_accession,
            ena_sample_accession=body.ena_sample_accession,
            matrix_tube_id=body.matrix_tube_id,
            global_internal_names=body.global_internal_names,
            defer_metadata_write=defer_metadata_write,
        ),
    )
    exported_rows = await fetch_exported_entities(
        conn, study_idx=[], biosample_idx=[result.biosample_idx]
    )
    response = BiosampleImportResponse(
        biosample_idx=result.biosample_idx,
        export_entity_id=exported_rows[0]["export_entity_id"],
        owner_id_biosample_study_field_idx=result.owner_id_biosample_study_field_idx,
        owner_id_biosample_study_field_created=result.owner_id_biosample_study_field_created,
    )
    return response, result.deferred_metadata


async def _with_import_error_mapping[T](
    conn: asyncpg.Connection,
    body: BiosampleImportRequest | None,
    tiers: CallerMetadataTiers,
    operation: Callable[[], Awaitable[T]],
    *,
    owner_field_wording: _OwnerFieldWording = _REQUEST_OWNER_FIELD_WORDING,
) -> T:
    """Run one import step, mapping composer and DB errors to HTTPException.

    The single place a biosample import's failures are translated, so every
    route that imports biosamples maps the same errors to the same statuses.
    `owner_field_wording` sets how refusals about the owner-biosample-id field
    name it and what they say to change. `body`, when given, supplies the owner
    biosample id and field name for a 409 whose wording is built from the
    request. Known composer-side validation errors and DB-level violations become
    422 / 409 responses; composer-specific exceptions are caught first so their
    detail wins over the generic asyncpg fallbacks.
    """
    owner_field_label = owner_field_wording.field_label
    try:
        return await operation()
    except BiosampleOwnerIdFieldCollisionError as exc:
        raise HTTPException(
            status_code=422,
            detail=(
                f"metadata key {exc.display_name!r} collides with"
                f" {owner_field_wording.collides_with}"
            ),
        )
    except BiosampleOwnerIdMissingValueError as exc:
        # owner_biosample_id_value matches a missing_value_reason name.
        # The owner-biosample-id row carries an identifier; a missing-value
        # marker is incompatible with that contract.
        raise HTTPException(
            status_code=422,
            detail=(
                f"owner_biosample_id_value {exc.owner_biosample_id_value!r}"
                " cannot be a missing-value marker"
            ),
        )
    except SAMPLE_METADATA_WRITE_ERRORS as exc:
        await raise_http_for_sample_metadata_write_error(conn, exc, spec=BIOSAMPLE_METADATA_SPEC)
    except LocalWriteOnGloballyLinkedFieldError as exc:
        # The owner-biosample-id field name resolves to a field already
        # globally linked on this study. The owner-biosample-id row is a
        # purely-local identifier and must not be written through a
        # cross-study global slot. Its own exception family, independent of
        # the asyncpg.UniqueViolationError catch below.
        raise HTTPException(
            status_code=409,
            detail=(
                f"{owner_field_label} {exc.display_name!r} is"
                " already bound to a global field on this study"
            ),
        )
    except StudyFieldNotUniqueInStudyError as exc:
        # The named field exists on this study but does not declare that
        # its values are unique within it, so it cannot serve as the
        # owner's identifier.
        raise HTTPException(
            status_code=409,
            detail=(
                f"{owner_field_label} {exc.display_name!r} does not declare its values"
                f" unique within this study{owner_field_wording.not_unique_remedy}"
            ),
        )
    except StudyFieldDataTypeNotTextError as exc:
        # The named field exists on this study but stores something other
        # than text, so it cannot hold the identifier as submitted.
        raise HTTPException(
            status_code=409,
            detail=(
                f"{owner_field_label} {exc.display_name!r} does not store"
                f" text (data_type is {exc.data_type!r}){owner_field_wording.not_text_remedy}"
            ),
        )
    except asyncpg.UniqueViolationError as exc:
        # A repeated owner biosample id through one field trips that field's own
        # uniqueness index rather than any of the biosample-level
        # constraints, and the generic message would not say so. The scope
        # is the field, not the study: a study may record owner biosample ids through
        # more than one local field, and the same value through a different
        # one is not a repeat.
        duplicate_value = (
            classify_unique_in_study_violation(exc, spec=BIOSAMPLE_METADATA_SPEC)
            is UniqueInStudyViolation.DUPLICATE_VALUE
        )
        duplicate_value_detail = owner_field_wording.duplicate_value_detail
        if duplicate_value and duplicate_value_detail is None and body is not None:
            duplicate_value_detail = (
                f"owner_biosample_id_value {body.owner_biosample_id_value!r} is"
                " already used by another biosample through"
                f" {body.owner_biosample_id_field_name!r}"
            )
        if duplicate_value and duplicate_value_detail is not None:
            raise HTTPException(status_code=409, detail=duplicate_value_detail)
        raise_for_unique_violation(
            exc,
            constraint_messages=_UNIQUE_VIOLATION_MESSAGES,
            generic=_GENERIC_UNIQUE_VIOLATION,
        )
    except asyncpg.ForeignKeyViolationError as exc:
        detail = _FK_VIOLATION_MESSAGES.get(exc.constraint_name, GENERIC_FK_VIOLATION)
        raise HTTPException(status_code=422, detail=detail)
    except asyncpg.CheckViolationError as exc:
        detail = _CHECK_VIOLATION_MESSAGES.get(
            exc.constraint_name, f"{GENERIC_CHECK_VIOLATION} biosample"
        )
        raise HTTPException(status_code=422, detail=detail)
    except asyncpg.DeadlockDetectedError:
        raise_transient_retry(
            "a concurrent edit of one of this study's fields interrupted the"
            " import; nothing was stored — resubmit the identical request"
        )
    except _LOCK_WAIT_ERRORS:
        # A lock wait past the pool's command timeout lands here. Each biosample
        # INSERT takes the owner lock shared (`tg_principal_must_be_user`), so it
        # waits while a delete of that user holds the lock exclusive.
        # Nothing was written, and it clears once the other transaction ends.
        raise_transient_retry(_MSG_IMPORT_LOCK_WAIT)


@contextlib.asynccontextmanager
async def _bulk_transient_errors():
    """Answer a transient failure inside a bulk import with the batch's own
    retryable 503: a 503 that the import's error mapping raised, or a deadlock or
    lock wait that reaches here unmapped."""
    try:
        yield
    except HTTPException as exc:
        if exc.status_code != 503:
            raise
        raise_transient_retry(_MSG_BULK_IMPORT_INTERRUPTED)
    except (asyncpg.DeadlockDetectedError, *_LOCK_WAIT_ERRORS):
        raise_transient_retry(_MSG_BULK_IMPORT_INTERRUPTED)


@contextlib.asynccontextmanager
async def _named_row_errors(i: int, row: BiosampleImportRequest, study_idx: int):
    """Name the bulk row a failure came from. A transient failure is the batch's,
    not the row's, and gets `_bulk_transient_errors`' 503. Any other
    HTTPException gets the row prefix; an unmapped exception stays a 500 with its
    traceback and a note naming the row."""
    try:
        async with _bulk_transient_errors():
            yield
    except HTTPException as exc:
        if exc.status_code == 503:
            raise
        raise HTTPException(
            status_code=exc.status_code,
            detail=(
                f"row {i} (counting from 0; owner_biosample_id_value="
                f"{row.owner_biosample_id_value!r}): {exc.detail}"
            ),
            headers=exc.headers,
        ) from exc
    except Exception as exc:
        exc.add_note(
            f"bulk biosample import, study {study_idx}: failed at row {i}"
            f" (counting from 0; owner_biosample_id_value={row.owner_biosample_id_value!r})"
        )
        raise


async def _bulk_import_report(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    body: BiosampleBulkImportRequest,
    tiers: CallerMetadataTiers,
) -> BiosampleBulkImportReport:
    """Report how a bulk import would use each of `body.columns` on study_idx; a
    column that the classification refuses is answered with that refusal's HTTP
    error, and nothing is reported. A 422 also answers a file that would create a
    study-local field named like a global field's display_name: a new column under
    global_internal_names, or a new owner_biosample_id field under either setting."""
    row_count = len(body.rows)
    filled_counts = Counter(key for row in body.rows for key in row.metadata)
    attribute_columns = body.attribute_columns
    metadata_columns = [c for c in body.columns if c not in attribute_columns]

    # Count each column's blank cells from the cells that the rows fill.
    for attribute in attribute_columns:
        filled_counts[attribute] = sum(getattr(row, attribute) is not None for row in body.rows)
    blank_counts = {c: row_count - filled_counts[c] for c in body.columns}
    empty_columns = [c for c in metadata_columns if blank_counts[c] == row_count]

    # Partly blank metadata columns, and attribute columns with any blank cell.
    blank_cells = [
        BiosampleBulkImportBlankCells(column=c, blank_count=n, row_count=row_count)
        for c, n in blank_counts.items()
        if n and c not in empty_columns
    ]

    # Classify the metadata columns that some row fills.
    global_internal_names = body.rows[0].global_internal_names
    filled_columns = [c for c in metadata_columns if c not in empty_columns]
    classification = await _with_import_error_mapping(
        conn,
        body.rows[0],
        tiers,
        lambda: classify_metadata_columns(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            columns=filled_columns,
            tiers=tiers,
            global_internal_names=global_internal_names,
        ),
    )

    # A global field's values go to a study field named for its display_name, so
    # a new local field of that name would block the global on this study. Only
    # internal-name keying can leave such a column unmatched.
    if global_internal_names:
        globals_named_like = await fetch_global_fields_by_keys(
            conn, spec=BIOSAMPLE_METADATA_SPEC, keys=classification.new_columns
        )
        for column, global_row in globals_named_like.items():
            detail = _MSG_BULK_IMPORT_NEW_COLUMN_NAMES_GLOBAL.format(
                column=column, internal_name=global_row.internal_name
            )
            raise HTTPException(status_code=422, detail=detail)

    # The owner_biosample_id field is created on first use, so the report names it
    # when it is new, and refuses a name that would block a global, as above. An
    # existing one must be able to hold owner names, or the approved run fails.
    owner_field_name = body.rows[0].owner_biosample_id_field_name
    existing_owner_fields = await fetch_study_fields_by_display_names(
        conn, spec=BIOSAMPLE_METADATA_SPEC, study_idx=study_idx, display_names=[owner_field_name]
    )
    await _refuse_owner_ids_held_by_retired(
        conn,
        field=existing_owner_fields.get(owner_field_name),
        values=[row.owner_biosample_id_value for row in body.rows],
    )
    new_owner_field = None
    if owner_field_name in existing_owner_fields:

        async def _check_existing_owner_field() -> None:
            require_owner_biosample_id_field_fit(
                study_idx=study_idx, field=existing_owner_fields[owner_field_name]
            )

        await _with_import_error_mapping(conn, body.rows[0], tiers, _check_existing_owner_field)
    else:
        globals_named_like_owner = await fetch_global_fields_by_keys(
            conn, spec=BIOSAMPLE_METADATA_SPEC, keys=[owner_field_name]
        )
        if globals_named_like_owner:
            detail = _MSG_BULK_IMPORT_OWNER_FIELD_NAMES_GLOBAL.format(name=owner_field_name)
            raise HTTPException(status_code=422, detail=detail)
        owner_near_matches = await fetch_near_matches(
            conn, spec=BIOSAMPLE_METADATA_SPEC, study_idx=study_idx, columns=[owner_field_name]
        )
        new_owner_field = BiosampleBulkImportNewStudyFieldColumn(
            column=owner_field_name, near_matches=owner_near_matches[owner_field_name]
        )

    # A direct global match has no study field yet; any other match is a study field.
    matched_on = global_field_key_column(global_internal_names)
    global_field_columns: list[BiosampleBulkImportGlobalFieldColumn] = []
    study_field_columns: list[BiosampleBulkImportStudyFieldColumn] = []
    for column, field in classification.resolved.items():
        if field.study_field_idx is None:
            global_column = BiosampleBulkImportGlobalFieldColumn(
                column=column,
                matched_on=matched_on,
                internal_name=field.internal_name,
                display_name=field.canonical_display,
                data_type=field.data_type,
            )
            global_field_columns.append(global_column)
        else:
            study_column = BiosampleBulkImportStudyFieldColumn(
                column=column,
                data_type=field.data_type,
                linked_global_internal_name=field.internal_name,
            )
            study_field_columns.append(study_column)

    report = BiosampleBulkImportReport(
        global_field_columns=global_field_columns,
        study_field_columns=study_field_columns,
        new_study_local_field_columns=[
            BiosampleBulkImportNewStudyFieldColumn(column=c, near_matches=near_matches)
            for c, near_matches in classification.new_columns.items()
        ],
        blank_cells=[b for b in blank_cells if b.column not in attribute_columns],
        blank_attribute_cells=[b for b in blank_cells if b.column in attribute_columns],
        empty_columns=empty_columns,
        new_owner_biosample_id_field=new_owner_field,
    )
    return report


def _bulk_import_approval_code(
    report: BiosampleBulkImportReport, *, study_idx: int, global_internal_names: bool
) -> str:
    """Return the approval code of `report` for study_idx under the given global
    namespace: a prefix of the hex SHA-256 of their canonical JSON."""
    coded = {
        "report": report.model_dump(mode="json"),
        "study_idx": study_idx,
        "global_internal_names": global_internal_names,
    }
    digest = hashlib.sha256(canonical_json(coded)).hexdigest()
    return digest[:BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH]


async def _approved_bulk_import_report(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    body: BiosampleBulkImportRequest,
    tiers: CallerMetadataTiers,
) -> BiosampleBulkImportReport:
    """Return the bulk import's report when it is empty or `body.approval_code`
    approves it; otherwise raise a 409 whose detail is a
    `BiosampleBulkImportPreview`. A code sent for an empty report is ignored."""
    report = await _bulk_import_report(conn, study_idx=study_idx, body=body, tiers=tiers)
    report_lists = report.model_dump().values()
    if not any(report_lists):
        return report
    code = _bulk_import_approval_code(
        report, study_idx=study_idx, global_internal_names=body.rows[0].global_internal_names
    )
    if body.approval_code == code:
        return report

    # Word the answer by whether a code was sent at all.
    if body.approval_code is None:
        opening, report_noun = _MSG_BULK_IMPORT_NEEDS_APPROVAL, "the report"
    else:
        opening = _MSG_BULK_IMPORT_APPROVAL_STALE.format(old_code=body.approval_code)
        report_noun = "the current report"
    steps = _MSG_BULK_IMPORT_APPROVAL_STEPS.format(report=report_noun, code=code)
    preview = BiosampleBulkImportPreview(
        message=f"{opening} {steps}", approval_code=code, report=report
    )
    raise HTTPException(status_code=409, detail=preview.model_dump(mode="json"))


async def _create_new_column_fields(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    report: BiosampleBulkImportReport,
    caller_idx: int,
    tiers: CallerMetadataTiers,
) -> None:
    """Create a study-local field on study_idx for each column that `report`
    lists as new, named for the column, with the auto-created field's data type
    and every other attribute at its default."""
    for new_column in report.new_study_local_field_columns:
        create_request = BiosampleStudyFieldCreateRequest(
            display_name=new_column.column, data_type=_AUTO_CREATED_FIELD_DATA_TYPE
        )
        await create_and_map_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            body=create_request,
            caller_idx=caller_idx,
            tiers=tiers,
            response_model=BiosampleStudyFieldResponse,
        )


@router.post(PATH_BIOSAMPLE_BULK_BY_STUDY, status_code=201, responses=error_responses(409, 503))
async def import_biosamples_bulk(
    study_idx: Annotated[int, Field(gt=0)],
    body: BiosampleBulkImportRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> BiosampleBulkImportResponse:
    """Create many biosamples on a study in ONE transaction — the wetlab front door.

    A sheet's biosamples in a single call instead of N. Same per-row contract,
    guards (Tier.ADMIN on the study, or wet_lab_admin+), and error mapping as the
    single import — each row runs through the shared `_import_one_biosample`. The
    batch is ALL-OR-NOTHING: a failing row rolls back every row, and the error
    names the failing row (counting from 0) and its owner_biosample_id_value so
    the caller can fix the sheet and resubmit. The request model enforces one
    owner and one id field per batch, and the size caps.

    Before any row is imported, the batch's columns are classified and reported.
    Unless that report is empty or `approval_code` matches the code it issues,
    the answer is a 409 whose detail is a `BiosampleBulkImportPreview`, and
    nothing is created. An approved run first creates a study-local text field
    for each column that the report lists as new, in the same transaction.

    A row whose owner biosample id is held by a retired biosample in the study is a
    409 naming that biosample's handle, before anything is reported or created.
    """
    # Two rows naming the same owner biosample id would collide on the id field's unique
    # index mid-write, and the error would blame "another biosample" that is in
    # fact this request. Refuse before writing, naming both rows.
    first_row_for: dict[str, int] = {}
    for i, row in enumerate(body.rows):
        j = first_row_for.setdefault(row.owner_biosample_id_value, i)
        if j != i:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"rows {j} and {i} (counting from 0) both give owner_biosample_id_value"
                    f" {row.owner_biosample_id_value!r}; each biosample needs its own"
                ),
            )

    async with tx() as conn:
        await _require_eligible_import_owner(conn, body.rows[0].owner_idx)
        tiers = await caller_metadata_tiers(conn, user)
        report = await _approved_bulk_import_report(
            conn, study_idx=study_idx, body=body, tiers=tiers
        )
        # A transient failure while creating the new fields is the batch's 503.
        async with _bulk_transient_errors():
            await _create_new_column_fields(
                conn, study_idx=study_idx, report=report, caller_idx=user.principal_idx, tiers=tiers
            )
        checklist_idx_for: dict[str | None, int | None] = {}
        results: list[BiosampleImportResponse] = []
        deferred: list[tuple[int, Sequence[ResolvedFieldValue]]] = []
        # Phase 1, per row: create, link, write the owner biosample id, and validate the
        # metadata -- but defer writing it, so the batch can write all of it at once.
        for i, row in enumerate(body.rows):
            async with _named_row_errors(i, row, study_idx):
                name = row.metadata_checklist_name
                if name not in checklist_idx_for:
                    checklist_idx_for[name] = await resolve_metadata_checklist_idx(conn, name)
                response, resolved = await _import_one_biosample(
                    conn,
                    study_idx=study_idx,
                    body=row,
                    caller_idx=user.principal_idx,
                    tiers=tiers,
                    metadata_checklist_idx=checklist_idx_for[name],
                    defer_metadata_write=True,
                )
                results.append(response)
                deferred.append((response.biosample_idx, resolved or ()))

        # Phase 2: every row's metadata in a few statements. A rejected batch
        # rolls back to before it. The rows before the first one that fails are
        # then found by halving and written in batches, and that row is written
        # through the per-value path, which raises the same diagnosed error, for
        # the same row, as an import that never batched.
        # `insert_new_entities_metadata_batch`'s docstring lists what it raises
        # rather than returning False; `_with_import_error_mapping` and
        # `_bulk_transient_errors` answer the transient ones with the bulk import's
        # retryable 503, as in phase 1 (a serialization failure is not mapped). A
        # non-transient failure returns False and falls through to the halving. The
        # batch is not one row, so it maps against the first -- only the transient
        # arms, which read no row fields, can fire here (every mappable
        # non-transient returns False instead of raising).
        async def write_batch(start: int, stop: int) -> bool:
            async with _bulk_transient_errors():
                batch_written = await _with_import_error_mapping(
                    conn,
                    body.rows[0],
                    tiers,
                    lambda: insert_new_entities_metadata_batch(
                        conn,
                        spec=BIOSAMPLE_METADATA_SPEC,
                        study_idx=study_idx,
                        caller_idx=user.principal_idx,
                        entries=deferred[start:stop],
                    ),
                )
            return batch_written

        start = 0
        while not await write_batch(start, len(deferred)):
            # The rows [start, stop) fail as one batch after the rows before start
            # are written: write the first half if it passes, else narrow to it,
            # until one row is left. A failed batch writes nothing.
            stop = len(deferred)
            while stop - start > 1:
                middle = (start + stop) // 2
                if await write_batch(start, middle):
                    start = middle
                else:
                    stop = middle
            row = body.rows[start]
            biosample_idx, resolved = deferred[start]
            async with _named_row_errors(start, row, study_idx):
                await _with_import_error_mapping(
                    conn,
                    row,
                    tiers,
                    lambda: write_resolved_metadata_entries(
                        conn,
                        spec=BIOSAMPLE_METADATA_SPEC,
                        entity_idx=biosample_idx,
                        study_idx=study_idx,
                        caller_idx=user.principal_idx,
                        resolved_metadata=resolved,
                        tiers=tiers,
                    ),
                )
            # The row that the batch refused was written value by value without
            # an error, so the batch and the per-value path disagree on it; the
            # rows after it go back to the batch.
            start += 1
    return BiosampleBulkImportResponse(results=results)


@router.post(
    PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY, status_code=201, responses=error_responses(409, 503)
)
async def create_biosample_field(
    study_idx: Annotated[int, Field(gt=0)],
    body: BiosampleStudyFieldCreateRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> BiosampleStudyFieldResponse:
    """Create a study-local biosample field definition (no metadata value).

    The caller must be a HumanUser with profile_complete=True, hold the
    biosample:write scope, and have `Tier.MEMBER` access (or higher) to the
    path's study — study owner, a MEMBER or ADMIN study_access row, or
    wet_lab_admin / system_admin (role bypass). `require_study_exists` composes
    alongside `require_study_access` so role-bypass callers still get 404 on a
    non-existent study_idx. A field of that name already on the study is a 409;
    the response body is the created field. Setting tier_override, or creating
    a field whose tier is above the caller's, is a 403
    (create_and_map_study_field).

    biosample_global_field_idx discriminates two mutually-exclusive modes.
    Purely-local (omitted): data_type is required, plus optional required /
    terminology_idx / tier_override / unique_in_study. Globally-linked (set):
    only display_name (+ optional description), every other attribute omitted;
    data_type / required / terminology_idx come back on the response resolved
    to the global field's values.

    unique_in_study makes the study's values through this field distinct and
    forbids a missing-value marker among them; the shapes that may carry it,
    and why, are stated by unique_in_study_rejection_reason. Anything it
    refuses is a 422.

    The response carries an `ETag` header derived from the new row's
    `updated_at`, so a caller that mints a field holds the value an edit's
    `If-Match` needs without a second round trip.
    """
    async with tx() as conn:
        created = await create_and_map_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            body=body,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
            response_model=BiosampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(created.updated_at)
    return created


# same-pattern-ok: cross-entity twin of list_prep_sample_fields_in_study.
# The decorator, path constant, scope, tier, spec, and response model are
# the whole per-entity declaration, over a mapper that's already generic.
@router.get(PATH_BIOSAMPLE_STUDY_FIELD_BY_STUDY)
async def list_biosample_fields_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> list[BiosampleStudyFieldResponse]:
    """List the biosample field definitions on the path's study, by display_name.

    Caller must be a HumanUser holding Scope.BIOSAMPLE_READ whom the study
    admits at viewer (wet_lab_admin and system_admin bypass tier).
    require_study_exists composes alongside require_study_access so an
    admin-bypass caller still gets 404 on a non-existent study rather than an
    empty list. Viewer tier suffices because this returns field definitions
    and no metadata values. Returns both globally-linked and purely-local fields;
    a linked field's data_type, required, and terminology_idx arrive resolved
    from its global field.
    """
    rows = await fetch_study_fields_for_study(
        pool, spec=BIOSAMPLE_METADATA_SPEC, study_idx=study_idx
    )
    fields = [
        map_study_field_row(
            row, spec=BIOSAMPLE_METADATA_SPEC, response_model=BiosampleStudyFieldResponse
        )
        for row in rows
    ]
    return fields


# same-pattern-ok: cross-entity twin of get_prep_sample_field. The decorator,
# path constant, scope, tier, spec, and response model are the whole per-entity
# declaration, over a shared reader that carries the contract.
@router.get(PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX)
async def get_biosample_field(
    study_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    response: Response,
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> BiosampleStudyFieldResponse:
    """Return one study-local biosample field definition.

    Same access bar as the list route on this study: viewer tier suffices
    because this returns a field definition and no metadata value. A field
    absent, or belonging to another study, is a 404 either way.

    The response carries an `ETag` header derived from the row's `updated_at`,
    which is the value an edit's `If-Match` must carry; it is a quoted ISO 8601
    timestamp and is opaque by contract.
    """
    async with pool.acquire() as conn:
        field, updated_at = await read_and_map_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            study_field_idx=study_field_idx,
            response_model=BiosampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(updated_at)
    return field


# same-pattern-ok: cross-entity twin of list_prep_sample_global_fields, and the
# study-free sibling of list_biosample_fields_in_study; same reason as that one —
# the gate and the spec/model pair are the declaration, over an already-generic read.
@global_field_router.get(PATH_BIOSAMPLE_GLOBAL_FIELD_ROOT)
async def list_biosample_global_fields(
    pool: asyncpg.Pool = Depends(get_db_pool),
    _user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
) -> list[BiosampleGlobalFieldResponse]:
    """List the global biosample field registry, by internal_name.

    Caller must be a HumanUser holding Scope.BIOSAMPLE_READ. The registry is
    global: a caller with no study grants at all still gets the full list, and
    only read scope is needed because a global field is a definition,
    carrying no metadata value and no study's data.
    """
    rows = await fetch_global_fields(pool, spec=BIOSAMPLE_METADATA_SPEC)
    fields = [
        map_global_field_row(row, response_model=BiosampleGlobalFieldResponse) for row in rows
    ]
    return fields


# same-pattern-ok: cross-entity twin of list_prep_sample_global_field_terms; the
# spec is the declaration, over the shared read_global_field_terms.
@global_field_router.get(PATH_BIOSAMPLE_GLOBAL_FIELD_TERM, responses=GLOBAL_FIELD_TERMS_RESPONSES)
async def list_biosample_global_field_terms(
    internal_name: str,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    _principal: Principal = Depends(get_current_principal),
) -> list[TerminologyTermResponse]:
    """List the terms a global biosample field accepts.

    Anonymous-OK: terms are vocabulary, not study data.
    """
    return await read_global_field_terms(
        snapshot, spec=BIOSAMPLE_METADATA_SPEC, internal_name=internal_name
    )


# Hard cap on the bulk-id read. Sized to comfortably cover any single
# study's biosample roster while bounding per-response payload size.
# The sequencing-run roster cap happens to share this numeric value, but
# the two bound conceptually distinct rosters and are sized independently;
# they are intentionally not factored into a shared constant.
_BIOSAMPLE_IDXS_HARD_CAP = 500_000


@router.get(PATH_BIOSAMPLE_LIST_BY_STUDY)
async def list_biosample_idxs_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.STUDY_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=SystemRole.WET_LAB_ADMIN)
    ),
) -> IdxsListResponse:
    """List biosample idxs linked to the path's study, newest-linked first.

    Caller must be a HumanUser with Scope.STUDY_READ whom the path's study
    admits at viewer (wet_lab_admin and system_admin bypass tier).
    require_study_exists composes alongside require_study_access so
    admin-bypass callers still get 404 on a non-existent study_idx rather
    than a silent empty list. Excludes
    retired biosample_to_study links and retired biosamples
    unconditionally. The `truncated` flag indicates the underlying set
    exceeded the hard cap; callers hitting it should narrow their
    scope.
    """
    # Fetch cap+1 rows so a count strictly greater than the cap signals
    # truncation; build_idxs_list_response slices back to the cap.
    rows = await fetch_biosample_idxs_for_study(
        pool, study_idx=study_idx, limit=_BIOSAMPLE_IDXS_HARD_CAP + 1
    )
    return build_idxs_list_response(
        rows, cap=_BIOSAMPLE_IDXS_HARD_CAP, caller_system_role=user.system_role
    )


async def _read_study_scoped_biosample(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    biosample_idx: int,
    response: Response,
    caller_system_role: SystemRole,
    tiers: CallerMetadataTiers,
    not_found_detail: str | None = None,
) -> StudyScopedBiosampleResponse:
    """Read one study's view of a biosample and stamp the response's ETag.

    Gates on the study link and retirement, reads both metadata scopes, and
    shapes the result. The caller supplies an open connection so the whole read
    lands in one snapshot, and must already have resolved biosample_idx by
    whatever means its own surface offers. A surface that resolved it from
    something other than an idx passes not_found_detail to word the gate's 404
    in those same terms.
    """
    row, global_metadata, local_metadata = await read_study_scoped_entity(
        conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        fetch_row=fetch_biosample,
        entity_idx=biosample_idx,
        metadata_idx_column="idx",
        study_idx=study_idx,
        noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
        tiers=tiers,
        not_found_detail=not_found_detail,
    )
    metadata_last_change = await fetch_visible_metadata_last_change(
        conn,
        spec=BIOSAMPLE_METADATA_SPEC,
        entity_idx=biosample_idx,
        tiers=tiers,
        study_idx=study_idx,
    )

    # The ETag is opaque by contract.
    response.headers[ETAG_HEADER] = representation_etag(row["updated_at"], metadata_last_change)

    return _study_scoped_response_from_row(
        row,
        global_metadata=global_metadata,
        local_metadata=local_metadata,
        caller_system_role=caller_system_role,
        metadata_last_change=metadata_last_change,
    )


@router.post(PATH_BIOSAMPLE_BY_STUDY_UNIQUE_FIELD, responses=error_responses(422))
async def lookup_biosample_in_study_by_unique_field(
    study_idx: Annotated[int, Field(gt=0)],
    body: SampleUniqueFieldRef,
    response: Response,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> StudyScopedBiosampleResponse:
    """Return one study's view of the biosample the study's own name identifies.

    The same response as the by-idx read, for a caller holding a
    unique-in-study field's display_name and the value it carries rather than a
    biosample_idx. POST rather than GET because that value can be the owner's
    own name for the sample, which is restricted and sometimes carries PII; the
    body keeps it out of URLs and access logs.

    The named field must exist on the study and must declare unique_in_study
    (otherwise 422, since its values could name several samples). A well-formed
    pair naming no sample is 404, with the same detail as one whose value the
    caller may not read.

    Access, the metadata the response carries, the ETag, and the remaining
    refusals are those of the by-idx read, a retired biosample or retired link
    answering 404.
    """
    # One REPEATABLE READ snapshot spanning resolution and the read, so the
    # value that resolved the idx and the row read back cannot straddle a
    # concurrent writer's commit.
    async with snapshot() as conn:
        tiers = await caller_metadata_tiers(conn, user)
        biosample_idx = await resolve_study_entity_by_unique_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=body.unique_field_display_name,
            value=body.unique_field_value,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            tiers=tiers,
        )
        return await _read_study_scoped_biosample(
            conn,
            study_idx=study_idx,
            biosample_idx=biosample_idx,
            response=response,
            caller_system_role=user.system_role,
            tiers=tiers,
            not_found_detail=detail_for_unique_field_miss(
                noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
                study_idx=study_idx,
                display_name=body.unique_field_display_name,
                value=body.unique_field_value,
            ),
        )


async def resolve_biosample_idxs_by_kind(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    key: BiosampleStudyLookupKey,
    values: list[str],
    unique_field_display_name: str | None,
    tiers: CallerMetadataTiers,
) -> dict[str, int]:
    """Resolve values of the identifier kind named by `key` to biosample idxs,
    keyed by each value as sent.

    Neither retirement nor a link to study_idx is checked; the caller decides
    which matches count. Under `unique_field`, the values are those of the
    study's field named by unique_field_display_name; every other kind resolves
    as `fetch_biosample_idxs_by_identifier` resolves it.
    """
    if key == UNIQUE_FIELD_KEY:
        if unique_field_display_name is None:
            raise ValueError("key unique_field needs unique_field_display_name")
        try:
            resolved = await resolve_unique_field_values(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                display_name=unique_field_display_name,
                values=values,
                tiers=tiers,
            )
        except UNIQUE_FIELD_LOOKUP_ERRORS as exc:
            raise_http_for_unique_field_lookup_error(
                exc, noun=BIOSAMPLE_METADATA_SPEC.entity_kind, study_idx=study_idx
            )
    else:
        resolved = await fetch_biosample_idxs_by_identifier(
            conn, key=key, values=values, include_retired=True
        )
    return resolved


async def _fetch_linked_biosample_idxs_by_kind(
    conn: asyncpg.Connection,
    *,
    study_idx: int,
    key: BiosampleStudyLookupKey,
    unique_field_display_name: str | None,
    tiers: CallerMetadataTiers,
    values: list[str],
) -> dict[str, int]:
    """Resolve values of the identifier kind named by `key` to the idxs of live
    biosamples with a live link to study_idx, keyed by each value as sent.

    A value that names no such biosample is absent.
    """
    # Resolve every value to an idx, whatever its retirement or study membership
    idx_by_value = await resolve_biosample_idxs_by_kind(
        conn,
        study_idx=study_idx,
        key=key,
        values=values,
        unique_field_display_name=unique_field_display_name,
        tiers=tiers,
    )

    # Keep only the idxs that are live and have a live link to the study
    candidate_idxs = list(set(idx_by_value.values()))
    linked_idxs = await fetch_biosample_idxs_for_study(
        conn, study_idx=study_idx, limit=len(candidate_idxs), among_idxs=candidate_idxs
    )
    linked = set(linked_idxs)
    linked_idx_by_value = {value: idx for value, idx in idx_by_value.items() if idx in linked}
    return linked_idx_by_value


@router.post(PATH_BIOSAMPLE_LOOKUP_BY_STUDY)
async def lookup_biosample_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    body: BiosampleStudyLookupRequest,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> NaturalKeyLookupResponse:
    """Resolve a list of values of the identifier kind named by `body.key` to
    the identifier named by `body.return_key` of each biosample in the study.

    Access is that of the study-scoped biosample reads. A value is `missing`
    when it names no biosample, a biosample not linked to the study, a retired
    biosample, a retired link, or a unique-field value above the caller's tier;
    the response does not say which.
    """
    # One snapshot, so the resolution, the live-link filter and the export ids agree
    async with snapshot() as conn:
        tiers = await caller_metadata_tiers(conn, user)
        fetcher = partial(
            _fetch_linked_biosample_idxs_by_kind,
            conn,
            study_idx=study_idx,
            key=body.key,
            unique_field_display_name=body.unique_field_display_name,
            tiers=tiers,
        )
        lookup_response = await resolve_natural_keys(
            values=body.values,
            fetcher=fetcher,
            return_key=body.return_key,
            export_ids_from=(conn, EntityKind.BIOSAMPLE),
        )
    return lookup_response


@router.get(PATH_BIOSAMPLE_BY_STUDY_AND_IDX)
async def get_biosample_in_study(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    response: Response,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.VIEWER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> StudyScopedBiosampleResponse:
    """Return one study's view of a biosample: the core row, its globally-linked
    metadata, and this study's purely-local metadata.

    Requires Tier.VIEWER on the study, or a wet_lab_admin+ role. 401 on
    Anonymous, 403 on missing scope or on a caller that the study does not admit
    at viewer, 404 on a study that does not exist.
    require_study_exists composes alongside require_study_access so a bypass
    caller still gets 404 on a non-existent study.

    Which values the metadata maps carry is defined in
    docs/architecture/data-model.md, "Metadata visibility tiers".

    The biosample must be linked to this study: a nonexistent biosample_idx and
    one with no non-retired biosample_to_study link to study_idx share the same
    404 so a caller never learns the state of a biosample outside their study;
    retirement is evaluated only after the link passes, and a retired biosample
    is likewise 404 (mirroring the biosample-level read's retired carve-out).

    The owner-biosample-id row is a study-local value, read under the same
    rule.

    last_metadata_change_at and the `ETag` header (`representation_etag`) come
    from the values this response carries, local ones included, so this is not
    the ETag to send as If-Match to PATCH /biosample/{biosample_idx}. The ETag is
    a quoted ISO 8601 timestamp and is opaque by contract.
    """
    # One REPEATABLE READ snapshot so the row read, the link check, and both
    # metadata reads cannot disagree about a concurrent writer's commit.
    async with snapshot() as conn:
        return await _read_study_scoped_biosample(
            conn,
            study_idx=study_idx,
            biosample_idx=biosample_idx,
            response=response,
            caller_system_role=user.system_role,
            tiers=await caller_metadata_tiers(conn, user),
        )


async def _hold_study_to_link(
    conn: asyncpg.Connection, study_idx: int, *, caller: HumanUser
) -> None:
    """Hold the study for a biosample link and check the caller's access to it again:
    the route dependencies read both before the transaction, and a transfer or a delete
    of the study may have committed since. 404 when the study is gone, 403 when the
    caller no longer has access."""
    if not await hold_study(conn, study_idx):
        raise HTTPException(status_code=404, detail=resource_not_found_detail("study", study_idx))
    await require_caller_has_admin_on_all_studies(
        conn,
        caller=caller,
        study_idxs=[study_idx],
        bypass_role=_BIOSAMPLE_LINK_BYPASS_ROLE,
    )


@router.post(PATH_BIOSAMPLE_STUDY_LINK, status_code=201, responses=error_responses(409))
async def create_biosample_study_link(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=_BIOSAMPLE_LINK_BYPASS_ROLE)
    ),
) -> BiosampleStudyLinkResponse:
    """Link an existing biosample into the path's study.

    The caller needs Tier.ADMIN on the study (study owner included) and must own
    the biosample; a wet_lab_admin+ needs neither. 201 with the new link; 200
    with the existing link when the pair is already actively linked. 403 below
    the tier or on a live biosample the caller does not own; 404 on a missing
    study or biosample, and on a retired one the caller does not own; 409 on a
    retired biosample, or on a retired link for the pair.
    """
    async with tx() as conn:
        await _hold_study_to_link(conn, study_idx, caller=user)
        # The share lock holds from the ownership check through commit, so an
        # owner change or retirement cannot land between the check and the
        # insert; it leaves other inserts that reference the biosample unblocked.
        row = await fetch_biosample(conn, biosample_idx, lock="share")

        # Refuse a missing, unowned or retired biosample
        refusal = classify_owned_resource_refusal(
            None if row is None else row["owner_idx"],
            retired=row is not None and row["retired"],
            caller_idx=user.principal_idx,
            bypasses_ownership=caller_bypasses_ownership(user, _BIOSAMPLE_LINK_BYPASS_ROLE),
        )
        raise_for_owned_resource_refusal(
            refusal,
            resource_label=BIOSAMPLE_METADATA_SPEC.entity_kind,
            resource_idx=biosample_idx,
        )

        # Insert the link; when the pair already has one, the insert does nothing
        # and returns None
        created_by_idx = user.principal_idx
        created_at = await insert_entity_to_study(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=biosample_idx,
            study_idx=study_idx,
            created_by_idx=created_by_idx,
            on_conflict="ignore",
        )

        # An existing link is returned as it is when active, and refused when retired
        if created_at is None:
            links = await fetch_entity_to_study_links_by_entity_idxs(
                conn,
                spec=BIOSAMPLE_METADATA_SPEC,
                study_idx=study_idx,
                entity_idxs=[biosample_idx],
            )
            existing = links[biosample_idx]
            if existing["retired"]:
                raise HTTPException(
                    status_code=409,
                    detail=detail_for_retired_link(
                        subject=f"{BIOSAMPLE_METADATA_SPEC.entity_kind} {biosample_idx}",
                        study_idx=study_idx,
                    ),
                )
            created_at = existing["created_at"]
            created_by_idx = existing["created_by_idx"]
            response.status_code = 200

    link_response = BiosampleStudyLinkResponse(
        biosample_idx=biosample_idx,
        study_idx=study_idx,
        created_by_idx=created_by_idx,
        created_at=created_at,
    )
    return link_response


def _biosample_named_by(key: str, value: str) -> str:
    """The phrase naming a biosample by a value of the identifier kind `key` that
    the caller sent, shared by every answer about it so that the answers differ
    only in what they say about the biosample, never in how they name it."""
    return f"biosample with {key} {value!r}"


@router.post(
    PATH_BIOSAMPLE_BULK_LINK_BY_STUDY,
    status_code=201,
    responses=error_responses(503)
    | {422: unprocessable_or("values could not be linked; detail is an AllOrNothingFailure")},
)
async def link_biosamples_bulk(
    study_idx: Annotated[int, Field(gt=0)],
    body: BiosampleBulkLinkRequest,
    response: Response,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=_BIOSAMPLE_LINK_BYPASS_ROLE)
    ),
) -> BiosampleBulkLinkResponse:
    """Link existing biosamples into the path's study, all or nothing.

    Each value names one biosample by the identifier kind that `body.key` names.
    Access is that of the single link, applied to every biosample. 201 when any
    link was created; 200 when every biosample was already actively linked. A
    value that names no biosample, one that the caller does not own, a retired
    biosample, or one whose link to the study is retired refuses the whole
    request with a 422 listing every such value in request order, and nothing is
    linked. A retryable 503 when a named biosample's identifier changed while the
    request ran.
    """
    async with tx() as conn:
        await _hold_study_to_link(conn, study_idx, caller=user)

        # Resolve every value to the idx of the biosample it names, if any
        tiers = await caller_metadata_tiers(conn, user)
        idx_by_value = await resolve_biosample_idxs_by_kind(
            conn,
            study_idx=study_idx,
            key=body.key,
            values=body.values,
            unique_field_display_name=None,
            tiers=tiers,
        )

        # Share-lock the named biosamples, as the single link does
        rows = await fetch_biosamples_by_idxs(conn, list(set(idx_by_value.values())), lock="share")

        # The lookup took no lock, so refuse the whole request when a locked row no
        # longer carries the value that resolved it; the retry resolves the values again
        if any(
            biosample_idx in rows and str(rows[biosample_idx][body.key]) != value
            for value, biosample_idx in idx_by_value.items()
        ):
            raise_transient_retry(
                f"a biosample's {body.key} changed while this request ran; nothing was linked — resubmit the identical request"  # noqa: E501
            )

        # Refuse each value whose biosample is missing, not the caller's, or retired
        bypasses_ownership = caller_bypasses_ownership(user, _BIOSAMPLE_LINK_BYPASS_ROLE)
        problem_by_value: dict[str, str] = {}
        linkable_idx_by_value: dict[str, int] = {}
        for value in body.values:
            biosample_idx = idx_by_value.get(value)
            row = None if biosample_idx is None else rows.get(biosample_idx)
            refusal = classify_owned_resource_refusal(
                None if row is None else row["owner_idx"],
                retired=row is not None and row["retired"],
                caller_idx=user.principal_idx,
                bypasses_ownership=bypasses_ownership,
            )
            if refusal is None:
                linkable_idx_by_value[value] = row["idx"]
            else:
                problem_by_value[value] = _BULK_LINK_REFUSAL_MESSAGES[refusal].format(
                    biosample=_biosample_named_by(body.key, value)
                )

        # Insert each link in idx order, unless the request is already refused, so a
        # request known to be refused attempts no insert; a pair already linked is skipped
        linked_values: set[str] = set()
        if not problem_by_value:
            for value, biosample_idx in sorted(linkable_idx_by_value.items(), key=lambda kv: kv[1]):
                created_at = await insert_entity_to_study(
                    conn,
                    spec=BIOSAMPLE_METADATA_SPEC,
                    entity_idx=biosample_idx,
                    study_idx=study_idx,
                    created_by_idx=user.principal_idx,
                    on_conflict="ignore",
                )
                if created_at is not None:
                    linked_values.add(value)

        # Of the values not linked just now, one whose existing link is active is
        # already linked, and one whose link is retired is refused
        unlinked_values = [value for value in linkable_idx_by_value if value not in linked_values]
        existing_links = await fetch_entity_to_study_links_by_entity_idxs(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            entity_idxs=[linkable_idx_by_value[value] for value in unlinked_values],
        )
        for value in unlinked_values:
            existing_link = existing_links.get(linkable_idx_by_value[value])
            if existing_link is not None and existing_link["retired"]:
                problem_by_value[value] = detail_for_retired_link(
                    subject=f"the {_biosample_named_by(body.key, value)}", study_idx=study_idx
                )

        # Refuse the whole request if any value has a problem
        if problem_by_value:
            problems = [
                RequestItemProblem(item_id=value, message=problem_by_value[value])
                for value in body.values
                if value in problem_by_value
            ]
            raise_all_or_nothing_failure(
                problems, item_count=len(body.values), outcome="values could not be linked"
            )

    # List each value under its outcome, in request order; 200 when nothing was created
    linked = [value for value in body.values if value in linked_values]
    already_linked = [
        value
        for value in body.values
        if value in linkable_idx_by_value and value not in linked_values
    ]
    if not linked:
        response.status_code = 200
    link_response = BiosampleBulkLinkResponse(linked=linked, already_linked=already_linked)
    return link_response


# Keep this ahead of the {biosample_idx} form below: both are PATCH on the same
# path shape, and the literal segment is unreachable once the parameterized one
# is registered first.
@router.patch(PATH_BIOSAMPLE_METADATA_BY_STUDY_UNIQUE_FIELD, responses=error_responses(409, 503))
async def patch_biosample_metadata_by_unique_field(
    study_idx: Annotated[int, Field(gt=0)],
    body: SampleMetadataWriteByUniqueFieldRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> BiosampleMetadataWriteByUniqueFieldResponse:
    """Upsert this study's metadata on the biosample the study's own id names.

    The by-idx metadata write, for a caller holding a unique-in-study field's
    display_name and the value it carries instead of a biosample_idx, so a
    read-modify-write never has to handle one. The response adds the
    biosample_idx the pair resolved to.

    The identifying field must exist on the study and must declare
    unique_in_study -- without it the value could name several samples, so the
    write is refused (422) rather than applied to an arbitrary one. A
    well-formed pair naming no sample is 404.

    The identifying field may appear in the metadata body, but only carrying
    the value it already holds, which changes nothing. Offering a different one
    is a 422: a value stored through a unique_in_study field is what names the
    sample, and the write that would hand that name to another sample is
    refused. The owner-biosample-id field is a 422 either way, being written
    only through its own surface.

    Access and the remaining refusals are the by-idx write's: Tier.MEMBER on
    the study or a wet_lab_admin+ role, a field or value above the caller's
    tier answers 403, a retired biosample answers 409, and a retired study link
    404.

    There is NO If-Match on this route, exactly as on the by-idx write: a
    concurrent same-study, same-field write is last-writer-wins. Within one
    request the pair cannot go stale: resolution and the write share a
    transaction, and no API path moves a stored value from one biosample to
    another. Across requests it can: a field edit may rename a field, so a
    display_name a caller still holds could resolve to a different field, or to
    none.
    """
    async with tx() as conn:
        tiers = await caller_metadata_tiers(conn, user)
        biosample_idx = await resolve_study_entity_by_unique_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            display_name=body.unique_field_display_name,
            value=body.unique_field_value,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            tiers=tiers,
        )
        written = await resolve_and_write_study_scoped_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            fetch_row=fetch_biosample,
            entity_idx=biosample_idx,
            metadata_idx_column="idx",
            study_idx=study_idx,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            metadata=body.metadata,
            caller_idx=user.principal_idx,
            tiers=tiers,
            global_internal_names=body.global_internal_names,
            unlinked_detail=detail_for_unique_field_miss(
                noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
                study_idx=study_idx,
                display_name=body.unique_field_display_name,
                value=body.unique_field_value,
            ),
            retired_detail=detail_for_retired_unique_field_entity(
                noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
                study_idx=study_idx,
                display_name=body.unique_field_display_name,
                value=body.unique_field_value,
            ),
        )
    return BiosampleMetadataWriteByUniqueFieldResponse(
        results=written.results, biosample_idx=biosample_idx
    )


@router.patch(PATH_BIOSAMPLE_METADATA_BY_STUDY, responses=error_responses(409, 503))
async def patch_biosample_metadata(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    body: SampleMetadataWriteRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleMetadataWriteResponse:
    """Upsert this study's metadata values on a biosample.

    This route requires Tier.MEMBER on the study, or a wet_lab_admin+ role. 401
    on Anonymous, 403 on missing scope, an incomplete profile, a sub-MEMBER
    tier, or a field or value above the caller's tier, 404 on a study that does
    not exist. require_study_exists composes alongside require_study_access so
    an admin-bypass caller still gets 404 on a non-existent study.

    The biosample must be linked to this study: a nonexistent biosample_idx and
    one with no non-retired biosample_to_study link to study_idx share the same
    404 so a caller never learns the state of a biosample outside their study; a
    retired biosample is a 409 (its metadata cannot be written), checked only
    after the link passes. A link retired between that check and the write is
    refused by the database and answers the same 404, so the status does not
    depend on which of the two noticed.

    The body maps field display_name -> text value -- or global internal_name ->
    text value when it sets global_internal_names, which leaves study-local
    fields display-name-keyed. Each key resolves against the study's existing
    global or study-local fields and is upserted (unknown fields -> 422, an empty
    body -> 422 at the wire boundary, the owner-biosample-id field -> 422 since
    it is changed only through its own surface, a cross-study global slot
    collision -> 409, or 403 when the caller cannot read the value already there).
    The response reports per field, in input order, whether it
    resolved global or local, the write outcome (inserted / updated /
    unchanged), the value now in the slot, and the internal_name a globally
    linked value reads back under.

    There is NO If-Match on this route: a concurrent same-study, same-field
    write is last-writer-wins (a silent lost update). The per-slot upsert is
    race-safe against cross-study collisions (409) but does not serialize
    same-study rewrites; callers needing lost-update protection coordinate out
    of band.
    """
    async with tx() as conn:
        written = await resolve_and_write_study_scoped_metadata(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            fetch_row=fetch_biosample,
            entity_idx=biosample_idx,
            metadata_idx_column="idx",
            study_idx=study_idx,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            metadata=body.metadata,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
            global_internal_names=body.global_internal_names,
        )
    return written


# same-pattern-ok: cross-entity twins of the sequenced_sample field-exception routes.
# The decorators, path, scopes, spec and entity binding are the whole per-entity
# declaration; the contract lives in the shared helpers they call.
@router.get(PATH_BIOSAMPLE_FIELD_EXCEPTION)
async def get_biosample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    response: Response,
    pool: asyncpg.Pool = Depends(get_db_pool),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleFieldExceptionResponse:
    """Read the field exception on this biosample's value of one of
    the study's fields.

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role;
    read_and_map_field_exception carries the rest of the contract. The response
    carries the `ETag` that a replace or clear sends as If-Match.
    """
    async with pool.acquire() as conn:
        exception, etag = await read_and_map_field_exception(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            fetch_row=fetch_biosample,
            entity_idx=biosample_idx,
            metadata_idx_column="idx",
            study_idx=study_idx,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            study_field_idx=study_field_idx,
            tiers=await caller_metadata_tiers(conn, user),
        )
    response.headers[ETAG_HEADER] = etag
    return exception


@router.put(PATH_BIOSAMPLE_FIELD_EXCEPTION, responses=error_responses(409, 412, 428))
async def put_biosample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    body: SampleFieldExceptionPutRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> SampleFieldExceptionResponse:
    """Set the field exception on this biosample's value of one of
    the study's fields.

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role. 201 when it
    creates the exception, 200 when it replaces one; put_and_map_field_exception
    carries the rest of the contract, including when If-Match is needed. The
    response carries the new `ETag`.
    """
    async with tx() as conn:
        exception, etag, created = await put_and_map_field_exception(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            fetch_row=fetch_biosample,
            entity_idx=biosample_idx,
            metadata_idx_column="idx",
            study_idx=study_idx,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            study_field_idx=study_field_idx,
            body=body,
            if_match=if_match,
            caller_idx=user.principal_idx,
            tiers=await caller_metadata_tiers(conn, user),
        )
    response.status_code = 201 if created else 200
    response.headers[ETAG_HEADER] = etag
    return exception


@router.delete(
    PATH_BIOSAMPLE_FIELD_EXCEPTION, status_code=204, responses=error_responses(409, 412, 428)
)
async def delete_biosample_field_exception(
    study_idx: Annotated[int, Field(gt=0)],
    biosample_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.ADMIN, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> None:
    """Clear the field exception on this biosample's value of one of
    the study's fields.

    Requires Tier.ADMIN on the study, or a wet_lab_admin+ role, and If-Match;
    delete_field_exception_or_raise carries the rest of the contract.
    """
    async with tx() as conn:
        await delete_field_exception_or_raise(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            fetch_row=fetch_biosample,
            entity_idx=biosample_idx,
            metadata_idx_column="idx",
            study_idx=study_idx,
            noun=BIOSAMPLE_METADATA_SPEC.entity_kind,
            study_field_idx=study_field_idx,
            if_match=if_match,
            tiers=await caller_metadata_tiers(conn, user),
        )


def _biosample_core_row_dict(
    row: asyncpg.Record, *, metadata_last_change: datetime | None
) -> dict[str, object]:
    """A qiita.biosample row as BiosampleResponse's core fields.

    The row's columns pass through under their own names, with four adjustments:
    idx is renamed biosample_idx; export_entity_id goes through
    `require_export_entity_id`, so a NULL raises rather than validating as missing;
    metadata_checklist is built from its two columns; and last_metadata_change_at is
    `metadata_last_change`, when the response's own metadata values last changed
    (`fetch_visible_metadata_last_change`). Columns the response does not declare are
    dropped when the model validates. Excludes the metadata dicts and
    caller_system_role. Runs no DB queries.
    """
    return {
        **dict(row),
        "biosample_idx": row["idx"],
        "export_entity_id": require_export_entity_id(row, kind=EntityKind.BIOSAMPLE),
        "metadata_checklist": MetadataChecklistRef.from_row(
            row["metadata_checklist_idx"], row["metadata_checklist_name"]
        ),
        "last_metadata_change_at": metadata_last_change,
    }


def _biosample_response_from_row(
    row: asyncpg.Record,
    *,
    global_metadata: dict[str, MetadataEntry],
    caller_system_role: SystemRole,
    metadata_last_change: datetime | None,
) -> BiosampleResponse:
    """Shape a qiita.biosample row + decoded global metadata into BiosampleResponse.

    Reuses the shared core-column mapping; the global_metadata dict is supplied
    by the caller -- this helper runs no DB queries.
    """
    payload = _biosample_core_row_dict(row, metadata_last_change=metadata_last_change) | {
        "global_metadata": global_metadata,
        "caller_system_role": caller_system_role,
    }
    return BiosampleResponse.model_validate(payload)


def _study_scoped_response_from_row(
    row: asyncpg.Record,
    *,
    global_metadata: dict[str, MetadataEntry],
    local_metadata: dict[str, MetadataEntry],
    caller_system_role: SystemRole,
    metadata_last_change: datetime | None,
) -> StudyScopedBiosampleResponse:
    """Shape a biosample row + its global and study-local metadata into
    StudyScopedBiosampleResponse.

    Reuses the shared core-column mapping and adds this study's purely-local
    metadata (keyed by display_name) alongside the global map. Both metadata
    dicts are supplied by the caller -- this helper runs no DB queries.
    """
    payload = _biosample_core_row_dict(row, metadata_last_change=metadata_last_change) | {
        "global_metadata": global_metadata,
        "local_metadata": local_metadata,
        "caller_system_role": caller_system_role,
    }
    return StudyScopedBiosampleResponse.model_validate(payload)


@biosample_router.get(PATH_BIOSAMPLE_STUDY_LIST, responses=error_responses(404))
async def list_studies_for_biosample(
    biosample_idx: Annotated[int, Field(gt=0)],
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
) -> StudyListResponse:
    """List the studies that this biosample is actively linked to and the caller
    may read, ascending by study_idx, each with its export_entity_id, title,
    BioProject and ENA study accessions, and record_view.

    Admits the callers that GET /biosample/{biosample_idx} admits
    (`_admit_biosample_reader`), with its 401, 403 and 404s. METADATA_BYPASS_ROLE
    and above see every linked study; anyone else sees only the linked studies
    they may read (docs/architecture/data-model.md, "Who reads a study's data"),
    so the biosample's owner, admitted by ownership, can get an empty list.
    A study that the caller can read only through its public default is
    listed without its study_idx (`StudyListPublicItem`). Retired biosample_to_study links are
    excluded. The `truncated` flag indicates the underlying set exceeded the
    hard cap.
    """
    # One snapshot, so the biosample row, the read filter and the study rows agree.
    record_views: dict[int, StudyRecordView] | None = None
    async with snapshot() as conn:
        _, readable = await _admit_biosample_reader(conn, user, biosample_idx)
        if readable is not None:
            access = await fetch_caller_study_access_batch(
                conn, principal_idx=user.principal_idx, study_idxs=list(readable)
            )
            record_views = {
                idx: study_record_view(row, caller=user, bypass_role=METADATA_BYPASS_ROLE)
                for idx, row in access.items()
            }
        # Over-fetch by one so the cap can tell a full page from a cut one.
        rows = await fetch_active_studies_for_entity(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            entity_idx=biosample_idx,
            limit=SAMPLE_STUDIES_HARD_CAP + 1,
            among_study_idxs=None if readable is None else list(readable),
        )
    return build_study_list_response(
        rows, caller_system_role=user.system_role, record_views=record_views
    )


async def _admit_biosample_reader(
    conn: asyncpg.Connection, user: HumanUser, biosample_idx: int
) -> tuple[asyncpg.Record, set[int] | None]:
    """Admit `user` to read biosample_idx, and return its row with the linked
    studies they may read: None for METADATA_BYPASS_ROLE and above, who read
    every one.

    The read rule is `filter_biosamples_caller_can_read`'s. 404 on a
    missing biosample, and on a retired one for every role, admins included. 403 when
    no read path admits the caller; the 404 comes first, so a missing row is
    not answered as "no access".
    """
    row = await fetch_biosample(conn, biosample_idx)
    if row is None or row["retired"]:
        raise HTTPException(
            status_code=404,
            detail=resource_not_found_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx),
        )
    access = await filter_biosamples_caller_can_read(
        conn, caller=user, owner_by_biosample_idx={biosample_idx: row["owner_idx"]}
    )
    if biosample_idx not in access.readable:
        raise HTTPException(
            status_code=403,
            detail=no_read_path_detail(BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx),
        )
    if access.studies_by_biosample is None:
        return row, None
    return row, access.studies_by_biosample[biosample_idx]


@biosample_router.get(PATH_BIOSAMPLE_BY_IDX, responses=error_responses(404))
async def get_biosample(
    biosample_idx: Annotated[int, Field(gt=0)],
    response: Response,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
) -> BiosampleResponse:
    """Return the qiita.biosample row plus its globally-linked metadata.

    Admits the callers that `_admit_biosample_reader` admits, with its 403 and
    404s; 401 on Anonymous, 403 on a missing scope.

    Which values global_metadata carries is defined in
    docs/architecture/data-model.md, "Metadata visibility tiers"; owning the
    biosample admits a caller here but confers no tier.

    last_metadata_change_at and the `ETag` header (`representation_etag`) come
    from the values this response carries; PATCH /biosample/{biosample_idx}
    checks If-Match against this ETag. The ETag is a quoted ISO 8601 timestamp;
    clients must treat it as opaque.
    """
    # All reads share one REPEATABLE READ snapshot so the supertype row,
    # the access predicate, and the metadata read cannot disagree about a
    # concurrent writer's commit.
    async with snapshot() as conn:
        row, _ = await _admit_biosample_reader(conn, user, biosample_idx)

        # Pull the globally-linked metadata once access has been resolved, at
        # the caller's tier on each value's study.
        tiers = await caller_metadata_tiers(conn, user)
        metadata_rows = await fetch_global_metadata(
            conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=tiers
        )
        metadata_last_change = await fetch_visible_metadata_last_change(
            conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=tiers
        )

    global_metadata = metadata_entries_from_rows(metadata_rows)

    # Set the ETag header so callers can use it as the If-Match value on a
    # subsequent PATCH; the value is opaque-by-contract.
    response.headers[ETAG_HEADER] = representation_etag(row["updated_at"], metadata_last_change)

    return _biosample_response_from_row(
        row,
        global_metadata=global_metadata,
        caller_system_role=user.system_role,
        metadata_last_change=metadata_last_change,
    )


@biosample_router.post(PATH_BIOSAMPLE_LOOKUP)
async def lookup_biosample(
    body: BiosampleLookupRequest,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
) -> NaturalKeyLookupResponse:
    """Resolve a list of values of the natural key named by `body.key` to each
    biosample's identifier named by `body.return_key`.

    Auth: HumanUser with Scope.BIOSAMPLE_READ. No per-row access predicate
    runs — the response carries only the mapping from value to identifier,
    with no biosample columns, so a caller still cannot read the row without
    satisfying GET /biosample/{idx}'s tier+access checks.

    Retired biosamples are excluded from `resolved` (and therefore listed
    in `missing`).
    """
    # `user` is resolved only to require a human caller; no per-caller filter
    # runs here (see auth docstring).
    _ = user
    # One read-only snapshot, so the export ids read the same rows that the lookup read
    async with snapshot() as conn:
        lookup_response = await resolve_natural_keys(  # same-pattern-ok: per-entity
            # handler twin of lookup_study; differs only in fetcher and kind
            values=body.values,
            fetcher=partial(fetch_biosample_idxs_by_natural_key, conn, key=body.key),
            export_ids_from=(conn, EntityKind.BIOSAMPLE),
            return_key=body.return_key,
        )
    return lookup_response


@biosample_router.post(
    PATH_BIOSAMPLE_RESOLVE_ROSTER,
    responses={422: unprocessable_or("rows did not resolve; detail is an AllOrNothingFailure")},
)
async def resolve_biosample_roster(
    body: RosterResolveRequest,
    snapshot: TxConnFactory = Depends(get_snapshot_conn_factory),
    user: HumanUser = Depends(require_human),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_READ)),
    _study_scope: Principal = Depends(require_scope(Scope.STUDY_READ)),
) -> RosterResolveResponse:
    """Resolve a pool roster to biosample_idx + study links, by any external
    identifier of each entity, in one round trip.

    The rules live in `natural_key_resolution`; this route gathers the facts and
    maps the outcome. Any unresolved row refuses the whole roster with a 422
    whose `detail` is an `AllOrNothingFailure` naming every problem, so a
    submitter fixes the sheet once rather than one miss per attempt.

    Auth: `biosample:read` and `study:read`, since the answer names both. No
    per-row access predicate runs, as in lookup_biosample: the
    response carries only idxs, and creating a prep_sample on a resolved study
    still passes that route's own study-access check. The facts are read in one
    read-only snapshot, so a concurrent retire cannot mix two states.
    """
    _ = user
    async with snapshot() as conn:
        facts = await fetch_roster_facts(conn, body.rows)
    resolved, problems = classify_roster(body.rows, facts)
    if problems:
        raise_all_or_nothing_failure(
            problems, item_count=len(body.rows), outcome="roster rows did not resolve"
        )
    return RosterResolveResponse(rows=resolved)


@biosample_router.post(
    PATH_BIOSAMPLE_PRESUBMIT_PREFLIGHT,
    responses=error_responses(409, 503)
    | {
        422: unprocessable_or(
            "the preflight cannot be presubmitted; detail is an AllOrNothingFailure or a message"
        )
    },
)
async def presubmit_preflight_route(
    body: PreflightPresubmitRequest,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _biosample_scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _study_read_scope: Principal = Depends(require_scope(Scope.STUDY_READ)),
    _study_write_scope: Principal = Depends(require_scope(Scope.STUDY_WRITE)),
    _role: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
) -> PreflightPresubmitResponse:
    """Presubmit a preflight, skipping every input sample flagged do-not-use.

    Controls are the only input samples for which biosamples are created. A
    control whose identifiers name an existing biosample has that biosample
    linked to each study of the control's projects that it has no link row with;
    where the biosample is retired, or its link to a study is retired, a warning
    names that study instead. A control named by nothing, for which an earlier
    presubmit of the same file created a biosample, gets that biosample, treated
    the same way. Any other control named by nothing, or only by a tube id that
    no biosample has, gets a new biosample built from its sample_type's template
    and linked to those studies. Standard input samples are only checked: each
    must name an existing biosample, or, with `check_legacy_sample_name`, be
    found by its sample_name in its primary project's study. The response
    carries presubmit's warnings and the preflight, with an export id written
    into each input sample that names no biosample: each control's new or
    earlier-created biosample, and each legacy sample_name match.

    Auth: a human with a complete profile, at wet_lab_admin or above, with
    `biosample:write`, `study:read` and `study:write`. A wet_lab_admin reads
    metadata at the admin tier on every study, which creating a control
    biosample requires.
    The caller becomes the owner of each control biosample created.

    All writes run in one transaction. When presubmit finds problems, nothing
    is written and the route answers 422 with an `AllOrNothingFailure` naming
    every problem. It also answers 422, with a message and nothing written,
    when the uploaded file is not a readable preflight, or when the legacy
    sample_name lookup cannot run on a study. When creating a control biosample
    fails, nothing is written: a uniqueness conflict, such as a tube id that
    another biosample took meanwhile, or a control that another presubmit of the
    same file created meanwhile, answers 409, and a deadlock or a lock
    wait that timed out answers 503.
    """
    async with tx() as conn:
        tiers = await caller_metadata_tiers(conn, user)
        try:
            result = await _with_import_error_mapping(
                conn,
                None,
                tiers,
                partial(
                    presubmit_preflight,
                    conn,
                    body.preflight,
                    caller_idx=user.principal_idx,
                    tiers=tiers,
                    check_legacy_sample_name=body.check_legacy_sample_name,
                ),
                owner_field_wording=_PRESUBMIT_OWNER_FIELD_WORDING,
            )
        except MalformedPreflightError as exc:
            raise HTTPException(
                status_code=422, detail=f"the uploaded file is not a readable preflight: {exc}"
            ) from exc
        except LegacySampleNameFieldError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    if result.problems:
        raise_all_or_nothing_failure(
            result.problems, item_count=result.item_count, outcome="items have problems"
        )

    # Base64Bytes decodes on construction, so the response is built from the encoded bytes
    encoded_preflight = base64.b64encode(result.presubmitted_preflight)
    response = PreflightPresubmitResponse(
        presubmitted_preflight=encoded_preflight, warnings=result.warnings
    )
    return response


# Substring of the asyncpg.RaiseError message thrown by the role-typed FK
# trigger on biosample.owner_idx. The trigger fires before the underlying
# FK constraint, so a non-user owner_idx surfaces as RaiseError; the route
# maps it to the same eligibility-422 the preflight emits. The marker text
# is pinned to the RAISE EXCEPTION format string in
# db/migrations/20260501000013_role_typed_fk_triggers.sql -- if either
# side changes, update both in lockstep.
_OWNER_TRIGGER_RAISE_MARKER = "user-kind principal"


@biosample_router.patch(PATH_BIOSAMPLE_BY_IDX, responses=error_responses(404, 409, 412, 422, 428))
async def patch_biosample(
    biosample_idx: Annotated[int, Field(gt=0)],
    body: BiosamplePatchRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    caller: Principal = Depends(require_role_at_least(SystemRole.WET_LAB_ADMIN)),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
) -> BiosampleResponse:
    """Edit a biosample's core record.

    Auth bar: caller holds Scope.BIOSAMPLE_WRITE and is a Principal at
    system_role >= wet_lab_admin. The route's intended audience includes
    the NCBI / ENA submission subsystem (a service account writing back
    accessions), but require_role_at_least currently rejects every
    ServiceAccount because the auth model treats service-account authz
    as scope-only and ServiceAccount carries no system_role field. A
    wider auth-model change (so ServiceAccount carries a role) is
    required before that path opens; until then the runtime caller set
    is humans-only despite the Principal type.

    If-Match is required: missing -> 428, mismatch -> 412. The body's
    editable fields are validated by BiosamplePatchRequest (extra=forbid
    rejects immutable / retirement columns with 422; an empty body is
    also 422). Inside one connection-scoped transaction the route runs
    a `SELECT ... FOR UPDATE` preflight on the row (existence -> 404,
    retirement -> 409, ETag -> 412); validates the candidate owner via
    require_eligible_owner when owner_idx is in the body (422 on
    ineligibility); applies the UPDATE; re-reads global metadata for
    the response. The FOR UPDATE lock is held from preflight through
    commit, so concurrent PATCHes on the same row serialize at the
    preflight: the second caller blocks until the first commits, then
    sees the post-commit `updated_at` and 412s on its now-stale
    If-Match header. This closes the lost-update window between the
    ETag check and the UPDATE that an unlocked preflight would leave
    open. Uniqueness violations on biosample_accession /
    ena_sample_accession map to 409, FK violations on
    metadata_checklist_idx to 422, and the role-typed FK trigger on
    owner_idx (a backstop the preflight should preempt in practice) to
    the same eligibility-422.

    If-Match must equal the ETag of GET /biosample/{idx}
    (`representation_etag`), and the response's `ETag` is what that GET now
    returns; it is opaque to clients.
    """
    assert isinstance(caller, HumanUser), (
        "caller must be HumanUser pre-commit; shaper reads .system_role and "
        "would 500 after SELECT FOR UPDATE + UPDATE commits (see docstring)"
    )

    if_match = require_if_match(if_match)

    # Build the column-keyed write set from the model's set fields so the
    # repository sees only what the caller explicitly included; explicit
    # null vs. absent is distinguished by model_fields_set.
    fields = {name: getattr(body, name) for name in body.model_fields_set}

    async with tx() as conn:
        try:
            # Preflight: existence -> 404, retirement -> 409, ETag -> 412.
            # The update lock holds for the rest of the transaction so a
            # concurrent PATCH on the same row serializes here instead of
            # racing through the ETag check and silently overwriting the
            # first writer's update.
            row = await fetch_biosample(conn, biosample_idx, lock="update")
            # Retirement is biosample-specific; absent / stale-ETag is
            # the shared post-FOR-UPDATE preflight every PATCH runs.
            if row is not None and row["retired"]:
                raise HTTPException(
                    status_code=409,
                    detail=resource_retired_detail(
                        BIOSAMPLE_METADATA_SPEC.entity_kind, biosample_idx
                    ),
                )
            # If-Match carries the ETag of GET /biosample/{idx}, which also
            # covers that GET's global metadata.
            tiers = await caller_metadata_tiers(conn, caller)
            require_etag_match(
                row,
                if_match=if_match,
                label=BIOSAMPLE_METADATA_SPEC.entity_kind,
                row_idx=biosample_idx,
                metadata_last_change=await fetch_visible_metadata_last_change(
                    conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=tiers
                ),
            )

            # Eligibility preflight runs only when ownership is being
            # transferred; collapses every ineligibility case to 422.
            if "owner_idx" in fields:
                await require_eligible_owner(
                    conn,
                    candidate_idx=fields["owner_idx"],
                    detail=_MSG_OWNER_NOT_ELIGIBLE,
                )

            # Translate the caller-facing checklist name into the idx
            # column update_biosample writes; an explicit null clears the
            # checklist, an unknown name -> 422 below.
            if "metadata_checklist_name" in fields:
                fields["metadata_checklist_idx"] = await resolve_metadata_checklist_idx(
                    conn, fields.pop("metadata_checklist_name")
                )

            # Apply the UPDATE; the repo function returns the post-UPDATE
            # row in the same shape fetch_biosample selects, so no follow-up
            # SELECT is needed. The FOR UPDATE preflight holds a row lock
            # for the rest of this transaction, so update_biosample cannot
            # return None here — the row is guaranteed to exist under our
            # lock. The defensive None check is kept as a backstop and
            # surfaces as the same 404 the preflight emits, so an invariant
            # violation (someone removing the lock without rethinking) fails
            # loudly rather than indexing into None.
            updated_row = await update_biosample(conn, biosample_idx, fields=fields)
            if updated_row is None:
                raise HTTPException(
                    status_code=404,
                    detail=resource_not_found_detail(SampleEntityKind.BIOSAMPLE, biosample_idx),
                )

            # Re-read global metadata under the row lock; a metadata write
            # waits on it (qiita.biosample_metadata_touch_biosample), so none
            # lands between the UPDATE and these two reads.
            metadata_rows = await fetch_global_metadata(
                conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=tiers
            )
            metadata_last_change = await fetch_visible_metadata_last_change(
                conn, spec=BIOSAMPLE_METADATA_SPEC, entity_idx=biosample_idx, tiers=tiers
            )
        except asyncpg.UniqueViolationError as exc:
            raise_for_unique_violation(
                exc,
                constraint_messages=_UNIQUE_VIOLATION_MESSAGES,
                generic=_GENERIC_UNIQUE_VIOLATION,
            )
        except asyncpg.ForeignKeyViolationError as exc:
            detail = _FK_VIOLATION_MESSAGES.get(exc.constraint_name, GENERIC_FK_VIOLATION)
            raise HTTPException(status_code=422, detail=detail)
        except asyncpg.CheckViolationError as exc:
            detail = _CHECK_VIOLATION_MESSAGES.get(
                exc.constraint_name, f"{GENERIC_CHECK_VIOLATION} biosample"
            )
            raise HTTPException(status_code=422, detail=detail)
        except asyncpg.RaiseError as exc:
            # Role-typed FK trigger on biosample.owner_idx: candidate is
            # non-user. The preflight should have caught this; the trigger
            # is the schema-level backstop and the caller-facing surface is
            # the same 422 the preflight emits.
            if _OWNER_TRIGGER_RAISE_MARKER in str(exc):
                raise HTTPException(status_code=422, detail=_MSG_OWNER_NOT_ELIGIBLE)
            raise

    # The new ETag, over the updated row and the metadata just re-read.
    response.headers[ETAG_HEADER] = representation_etag(
        updated_row["updated_at"], metadata_last_change
    )

    # Reuse the GET route's row -> response shaper so the PATCH and GET
    # surfaces share one source of truth for the response shape.
    global_metadata = metadata_entries_from_rows(metadata_rows)
    return _biosample_response_from_row(
        updated_row,
        global_metadata=global_metadata,
        caller_system_role=caller.system_role,
        metadata_last_change=metadata_last_change,
    )


# same-pattern-ok: cross-entity twin of patch_prep_sample_field. The decorator, path
# constant, scope, spec, and response model are the whole per-entity
# declaration, over a shared helper that carries the contract.
@router.patch(PATH_BIOSAMPLE_STUDY_FIELD_BY_IDX, responses=error_responses(409, 412, 428, 503))
async def patch_biosample_field(
    study_idx: Annotated[int, Field(gt=0)],
    study_field_idx: Annotated[int, Field(gt=0)],
    body: SampleStudyFieldPatchRequest,
    response: Response,
    if_match: Annotated[str | None, Header(alias=IF_MATCH_HEADER)] = None,
    tx: TxConnFactory = Depends(get_tx_conn_factory),
    user: HumanUser = Depends(require_complete_profile),
    _scope: Principal = Depends(require_scope(Scope.BIOSAMPLE_WRITE)),
    _exists: None = Depends(require_study_exists),
    _access: None = Depends(
        require_study_access(min_tier=Tier.MEMBER, bypass_role=METADATA_BYPASS_ROLE)
    ),
) -> BiosampleStudyFieldResponse:
    """Edit a study-local biosample field definition.

    Same access bar as the create route on this study. If-Match is required;
    patch_and_map_study_field carries the rest of the contract, including which
    attributes only an admin on the study may change, which attributes a
    globally-linked field refuses, and what happens when a field's existing
    values cannot satisfy a uniqueness policy being switched on.

    The response carries an `ETag` header derived from the new row's
    `updated_at`, matching the create and read endpoints' contract.
    """
    async with tx() as conn:
        updated = await patch_and_map_study_field(
            conn,
            spec=BIOSAMPLE_METADATA_SPEC,
            study_idx=study_idx,
            study_field_idx=study_field_idx,
            body=body,
            if_match=if_match,
            tiers=await caller_metadata_tiers(conn, user),
            response_model=BiosampleStudyFieldResponse,
        )

    response.headers[ETAG_HEADER] = etag_for_updated_at(updated.updated_at)
    return updated
