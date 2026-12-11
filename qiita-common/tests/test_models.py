"""Tests for shared Pydantic models."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import get_args
from uuid import UUID

import pytest
from pydantic import ValidationError

import qiita_common.models as models_module
from qiita_common.auth_constants import MAX_ACCESSION_LENGTH
from qiita_common.models import (
    BIOSAMPLE_FIELD_HOST_TAXON_ID,
    EXPORT_ENTITY_ID,
    IDX_KEY,
    MATRIX_TUBE_ID_PATTERN,
    UNIQUE_FIELD_KEY,
    BiosampleBulkImportRequest,
    BiosampleImportRequest,
    BiosampleLookupByAccessionRequest,
    BiosampleLookupByMatrixTubeIdRequest,
    BiosampleLookupRequest,
    FieldDataType,
    SequencingRunLookupByInstrumentRunIdRequest,
    StudyLookupByAccessionRequest,
    StudyLookupRequest,
    TerminologyManifestFile,
)
from qiita_common.models._base import (
    MAX_NATURAL_KEY_LOOKUP_VALUES,
    LookupReturnKey,
    NaturalKeyLookupResponse,
    check_no_repeats,
)
from qiita_common.models.biosample import (
    BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH,
    BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS,
    BIOSAMPLE_BULK_LINK_MAX_VALUES,
    LOOKUP_IDX_PATTERN,
    BiosampleBulkLinkRequest,
    BiosampleIdentifierKey,
    BiosampleLookupKey,
    BiosampleStudyLookupKey,
    BiosampleStudyLookupRequest,
)
from qiita_common.testing.containers import REFERENCE_HASH_CONTAINER
from qiita_common.testing.native_steps import FASTQ_TO_PARQUET_MODULE

# Each natural-key lookup request model, as (model, its fixed body fields, its
# list field, and a builder for the i-th distinct valid value).
_LOOKUP_REQUEST_CAP_CASES = [
    (
        StudyLookupRequest,
        {"key": "bioproject_accession", "return_key": EXPORT_ENTITY_ID},
        "values",
        lambda i: f"PRJ{i}",
    ),
    (
        BiosampleLookupRequest,
        {"key": "matrix_tube_id", "return_key": EXPORT_ENTITY_ID},
        "values",
        lambda i: f"{i:010d}",
    ),
    (
        BiosampleStudyLookupRequest,
        {"key": IDX_KEY, "return_key": EXPORT_ENTITY_ID, "unique_field_display_name": None},
        "values",
        lambda i: f"{i + 1}",
    ),
    (
        StudyLookupByAccessionRequest,
        {"accession_field": "bioproject_accession"},
        "accessions",
        lambda i: f"PRJ{i}",
    ),
    (
        BiosampleLookupByAccessionRequest,
        {"accession_field": "biosample_accession"},
        "accessions",
        lambda i: f"SAMN{i}",
    ),
    (BiosampleLookupByMatrixTubeIdRequest, {}, "matrix_tube_ids", lambda i: f"{i:010d}"),
    (SequencingRunLookupByInstrumentRunIdRequest, {}, "instrument_run_ids", lambda i: f"RUN{i}"),
]


def test_reference_status_enum():
    """ReferenceStatus must have the expected values."""
    from qiita_common.models import ReferenceStatus

    assert ReferenceStatus.PENDING == "pending"
    assert ReferenceStatus.HASHING == "hashing"
    assert ReferenceStatus.MINTING == "minting"
    assert ReferenceStatus.LOADING == "loading"
    assert ReferenceStatus.INDEXING == "indexing"
    assert ReferenceStatus.ACTIVE == "active"
    assert ReferenceStatus.FAILED == "failed"


def test_reference_status_indexing_transitions():
    """`indexing` sits between `loading` and `active`; `loading` keeps its
    direct `→ active` edge so the existing (non-host) reference-add flow is
    unchanged, and `indexing` is only reachable from `loading`."""
    from qiita_common.models import VALID_STATUS_TRANSITIONS, ReferenceStatus

    assert VALID_STATUS_TRANSITIONS[ReferenceStatus.LOADING] == {
        ReferenceStatus.INDEXING,
        ReferenceStatus.ACTIVE,
        ReferenceStatus.FAILED,
    }
    assert VALID_STATUS_TRANSITIONS[ReferenceStatus.INDEXING] == {
        ReferenceStatus.ACTIVE,
        ReferenceStatus.FAILED,
    }


def test_reference_status_pending_may_go_straight_to_loading():
    """A derived reference (host-reference-derive) copies membership from an
    already-minted source, so it skips hashing and minting: `pending → loading`."""
    from qiita_common.models import VALID_STATUS_TRANSITIONS, ReferenceStatus

    assert VALID_STATUS_TRANSITIONS[ReferenceStatus.PENDING] == {
        ReferenceStatus.HASHING,
        ReferenceStatus.LOADING,
        ReferenceStatus.FAILED,
    }


def test_reference_create_request_valid():
    """ReferenceCreateRequest must accept valid input."""
    from qiita_common.models import ReferenceCreateRequest

    req = ReferenceCreateRequest(
        name="greengenes2",
        version="2024.09",
        kind="sequence_reference",
    )
    assert req.name == "greengenes2"
    assert req.version == "2024.09"
    assert req.kind == "sequence_reference"


def test_reference_create_request_is_host_defaults_false():
    """is_host is an orthogonal flag; absent means a regular reference."""
    from qiita_common.models import ReferenceCreateRequest

    req = ReferenceCreateRequest(name="greengenes2", version="2024.09", kind="sequence_reference")
    assert req.is_host is False

    host = ReferenceCreateRequest(
        name="human", version="t2t-chm13v2.0", kind="sequence_reference", is_host=True
    )
    assert host.is_host is True


def test_reference_create_request_accepts_artifact_sequence_set_kind():
    """The indexless adapter/artifact kind is a valid ReferenceKind (mirrors the
    reference.kind CHECK gaining 'artifact_sequence_set')."""
    from qiita_common.models import ReferenceCreateRequest

    req = ReferenceCreateRequest(
        name="illumina-adapters", version="1", kind="artifact_sequence_set"
    )
    assert req.kind == "artifact_sequence_set"


def test_reference_create_request_rejects_unknown_kind():
    """A kind outside the Literal is rejected at the model boundary."""
    import pytest
    from pydantic import ValidationError

    from qiita_common.models import ReferenceCreateRequest

    with pytest.raises(ValidationError):
        ReferenceCreateRequest(name="x", version="1", kind="not_a_kind")


def test_reference_response_carries_is_host():
    """ReferenceResponse surfaces the is_host flag from the DB row."""
    from qiita_common.models import ReferenceResponse

    resp = ReferenceResponse(
        reference_idx=1,
        name="human",
        version="t2t-chm13v2.0",
        kind="sequence_reference",
        status="active",
        is_host=True,
        created_by_idx=42,
        created_at=datetime.now(UTC),
    )
    assert resp.is_host is True
    assert resp.model_dump()["is_host"] is True


def test_reference_index_model_round_trips():
    """ReferenceIndex describes a built index: where it is + how it was made."""
    from qiita_common.models import ReferenceIndex

    now = datetime.now(UTC)
    idx = ReferenceIndex(
        reference_index_idx=5,
        reference_idx=1,
        index_type="rype",
        fs_path="/srv/qiita/references/1/rype/index.ryxdi",
        params={"k": 64, "w": 25, "bucket_name": "reference_1"},
        created_at=now,
    )
    d = idx.model_dump()
    assert d["reference_idx"] == 1
    assert d["index_type"] == "rype"
    assert d["params"]["k"] == 64
    assert d["created_at"] == now


def test_reference_index_rejects_zero_idx():
    """reference_idx must be positive."""
    from qiita_common.models import ReferenceIndex

    with pytest.raises(ValidationError):
        ReferenceIndex(
            reference_index_idx=1,
            reference_idx=0,
            index_type="rype",
            fs_path="/x",
            params={},
            created_at=datetime.now(UTC),
        )


def test_reference_create_request_rejects_invalid_kind():
    """ReferenceCreateRequest must reject invalid kind values."""
    from qiita_common.models import ReferenceCreateRequest

    with pytest.raises(ValidationError):
        ReferenceCreateRequest(
            name="test",
            version="1.0",
            kind="bogus",
        )


def test_reference_create_request_rejects_empty_name():
    """ReferenceCreateRequest must reject empty name."""
    from qiita_common.models import ReferenceCreateRequest

    with pytest.raises(ValidationError):
        ReferenceCreateRequest(
            name="",
            version="1.0",
            kind="sequence_reference",
        )


def test_reference_create_request_rejects_empty_version():
    """ReferenceCreateRequest must reject empty version."""
    from qiita_common.models import ReferenceCreateRequest

    with pytest.raises(ValidationError):
        ReferenceCreateRequest(
            name="test",
            version="",
            kind="sequence_reference",
        )


def test_reference_response_round_trips():
    """ReferenceResponse must round-trip through model_dump."""
    from qiita_common.models import ReferenceResponse

    now = datetime.now(UTC)
    resp = ReferenceResponse(
        reference_idx=1,
        name="greengenes2",
        version="2024.09",
        kind="sequence_reference",
        status="pending",
        is_host=False,
        created_by_idx=42,
        created_at=now,
    )
    d = resp.model_dump()
    assert d["reference_idx"] == 1
    assert d["status"] == "pending"
    assert d["is_host"] is False
    assert d["created_at"] == now


def test_reference_response_rejects_invalid_status():
    """ReferenceResponse must reject invalid status values."""
    from qiita_common.models import ReferenceResponse

    with pytest.raises(ValidationError):
        ReferenceResponse(
            reference_idx=1,
            name="test",
            version="1.0",
            kind="sequence_reference",
            status="bogus",
            created_by_idx=42,
            created_at=datetime.now(UTC),
        )


def test_reference_response_rejects_naive_datetime():
    """ReferenceResponse must reject naive (non-timezone-aware) datetimes."""
    from qiita_common.models import ReferenceResponse

    with pytest.raises(ValidationError):
        ReferenceResponse(
            reference_idx=1,
            name="test",
            version="1.0",
            kind="sequence_reference",
            status="pending",
            created_by_idx=42,
            created_at=datetime.now(),  # naive — no timezone
        )


def test_reference_response_rejects_zero_idx():
    """ReferenceResponse must reject reference_idx <= 0."""
    from qiita_common.models import ReferenceResponse

    with pytest.raises(ValidationError):
        ReferenceResponse(
            reference_idx=0,
            name="test",
            version="1.0",
            kind="sequence_reference",
            status="pending",
            created_by_idx=42,
            created_at=datetime.now(UTC),
        )


def test_feature_hash_entry_rejects_source_without_id():
    """genome_source set without genome_source_id must fail validation."""
    from qiita_common.models import FeatureHashEntry

    with pytest.raises(ValidationError):
        FeatureHashEntry(
            sequence_hash=UUID("a0000000-0000-0000-0000-000000000001"),
            genome_source="genbank",
        )


def test_feature_hash_entry_rejects_id_without_source():
    """genome_source_id set without genome_source must fail validation."""
    from qiita_common.models import FeatureHashEntry

    with pytest.raises(ValidationError):
        FeatureHashEntry(
            sequence_hash=UUID("a0000000-0000-0000-0000-000000000001"),
            genome_source_id="GCF_123",
        )


def test_feature_hash_entry_rejects_unknown_genome_source():
    """genome_source is a GenomeSource controlled vocabulary — an arbitrary
    string is rejected at the model boundary, not silently accepted."""
    from qiita_common.models import FeatureHashEntry

    with pytest.raises(ValidationError):
        FeatureHashEntry(
            sequence_hash=UUID("a0000000-0000-0000-0000-000000000001"),
            genome_source="not-a-real-source",
            genome_source_id="GCF_123",
        )


def test_feature_hash_entry_accepts_vocabulary_genome_source():
    """A valid vocabulary value coerces to the GenomeSource enum."""
    from qiita_common.models import FeatureHashEntry, GenomeSource

    entry = FeatureHashEntry(
        sequence_hash=UUID("a0000000-0000-0000-0000-000000000001"),
        genome_source="genbank",
        genome_source_id="GCF_123",
    )
    assert entry.genome_source is GenomeSource.GENBANK


# --- StepSubmitRequest runtime-selection validator ---------------------------
# Mirrors WorkflowStep's exactly-one(container, module) rule at the wire
# boundary. Pydantic raises a 422 at FastAPI deserialization, before any
# backend code runs — single enforcement point, no per-backend drift risk.


def _minimal_step_submit_kwargs() -> dict:
    """Smallest valid kwargs for StepSubmitRequest — container form."""
    return dict(
        step_name="hash",
        inputs={"fasta_path": "/data/in.fa"},
        workspace="/workspace",
        scope_target={"kind": "reference", "reference_idx": 1},
        work_ticket_idx=1,
        container=REFERENCE_HASH_CONTAINER,
        entrypoint="/opt/qiita/hash.sh",
    )


def test_step_submit_request_container_form_validates():
    from qiita_common.models import StepSubmitRequest

    req = StepSubmitRequest(**_minimal_step_submit_kwargs())
    assert req.container == REFERENCE_HASH_CONTAINER
    assert req.module is None


def test_step_submit_request_module_form_validates():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    del kwargs["container"]
    del kwargs["entrypoint"]  # entrypoint requires container; native form has neither
    kwargs["module"] = FASTQ_TO_PARQUET_MODULE
    req = StepSubmitRequest(**kwargs)
    assert req.module == FASTQ_TO_PARQUET_MODULE
    assert req.container is None


def test_step_submit_request_rejects_both_container_and_module():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["module"] = "qiita_compute_orchestrator.jobs.x"
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert "exactly one" in str(exc_info.value)


def test_step_submit_request_rejects_neither_container_nor_module():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    del kwargs["container"]
    del kwargs["entrypoint"]
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert "exactly one" in str(exc_info.value)


def test_step_submit_request_rejects_container_without_entrypoint():
    """The shared runtime validator enforces container-requires-entrypoint at the
    wire boundary too (not just the YAML `WorkflowStep`): `apptainer exec <image>`
    with no command is rejected by apptainer, so a container step must carry an
    entrypoint. Mirrors test_actions.py::test_workflow_step_container_requires_entrypoint."""
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    del kwargs["entrypoint"]
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert "'container' without 'entrypoint'" in str(exc_info.value)


def test_step_submit_request_defaults_attempt_and_validates_runtime():
    from qiita_common.models import StepSubmitRequest

    req = StepSubmitRequest(**_minimal_step_submit_kwargs())
    assert req.attempt == 0
    assert req.container == REFERENCE_HASH_CONTAINER
    assert req.module is None


def test_step_submit_request_carries_attempt():
    from qiita_common.models import StepSubmitRequest

    req = StepSubmitRequest(attempt=3, **_minimal_step_submit_kwargs())
    assert req.attempt == 3


def test_step_submit_request_rejects_negative_attempt():
    from qiita_common.models import StepSubmitRequest

    with pytest.raises(ValidationError):
        StepSubmitRequest(attempt=-1, **_minimal_step_submit_kwargs())


def test_step_submit_request_rejects_both_runtimes():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["module"] = "qiita_compute_orchestrator.jobs.x"
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert "exactly one" in str(exc_info.value)


def test_step_handle_wire_roundtrips():
    from qiita_common.models import ComputeTarget, StepHandleWire

    wire = StepHandleWire(
        compute_target=ComputeTarget.SLURM,
        step_name="hash",
        slurm_job_id=7,
        job_name="qiita-wt9-hash-a0",
        output_path="/ws/output",
        logs_path="/ws/logs",
    )
    again = StepHandleWire.model_validate(wire.model_dump())
    assert again == wire
    # A local handle carries outputs and no job id.
    local = StepHandleWire(
        compute_target=ComputeTarget.LOCAL,
        step_name="fastq",
        terminal_outputs={"result": "/ws/result.parquet"},
    )
    assert local.slurm_job_id is None
    assert StepHandleWire.model_validate(local.model_dump()) == local


def test_step_status_wire_roundtrips():
    from qiita_common.models import StepStatus, StepStatusWire

    wire = StepStatusWire(status=StepStatus.RUNNING, raw_state="RUNNING")
    again = StepStatusWire.model_validate(wire.model_dump())
    assert again.status == StepStatus.RUNNING
    assert again.exit_code is None


def test_step_submit_request_rejects_entrypoint_without_container():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    del kwargs["container"]
    kwargs["module"] = "qiita_compute_orchestrator.jobs.x"
    kwargs["entrypoint"] = "/bin/sh"
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert "entrypoint" in str(exc_info.value).lower()


def test_step_submit_request_entrypoint_with_container_ok():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["entrypoint"] = "/usr/local/bin/qiita-hash"
    req = StepSubmitRequest(**kwargs)
    assert req.entrypoint == "/usr/local/bin/qiita-hash"


# --- StepSubmitRequest scope_target discriminated-union validator -----------
# `_validate_scope_target` delegates to the ScopeTarget union; these tests
# ensure each kind validates with its required scalars, that the dispatch
# discriminator is enforced, and that per-kind required idx fields can't
# be omitted (the cases the existing tests above don't cover — they all
# pin scope_target = {"kind": "reference", "reference_idx": 1}).


def test_step_submit_request_scope_target_prep_sample_validates():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["scope_target"] = {"kind": "prep_sample", "prep_sample_idx": 42}
    # Native form pairs naturally with the prep_sample target shape
    # (fastq_to_parquet is the canonical native+prep_sample step).
    del kwargs["container"]
    del kwargs["entrypoint"]  # entrypoint requires container
    kwargs["module"] = FASTQ_TO_PARQUET_MODULE
    req = StepSubmitRequest(**kwargs)
    assert req.scope_target == {"kind": "prep_sample", "prep_sample_idx": 42}


def test_step_submit_request_scope_target_study_prep_validates():
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["scope_target"] = {"kind": "study_prep", "study_idx": 7, "prep_idx": 11}
    req = StepSubmitRequest(**kwargs)
    assert req.scope_target == {"kind": "study_prep", "study_idx": 7, "prep_idx": 11}


@pytest.mark.parametrize(
    ("bad_scope_target", "expected_in_error"),
    [
        # Unknown discriminator value.
        ({"kind": "bogus", "reference_idx": 1}, "kind"),
        # Missing discriminator entirely.
        ({"reference_idx": 1}, "kind"),
        # prep_sample missing its required scalar.
        ({"kind": "prep_sample"}, "prep_sample_idx"),
        # study_prep missing one of its required scalars.
        ({"kind": "study_prep", "study_idx": 1}, "prep_idx"),
        ({"kind": "study_prep", "prep_idx": 2}, "study_idx"),
        # Wrong-kind scalar (reference_idx on a prep_sample shape).
        # Pydantic's discriminated union flags the missing prep_sample_idx;
        # extra wrong-kind fields are silently ignored by default. We
        # assert the missing-field message — that's the load-bearing signal.
        ({"kind": "prep_sample", "reference_idx": 1}, "prep_sample_idx"),
        # gt=0 enforcement on each kind's idx scalar.
        ({"kind": "reference", "reference_idx": 0}, "greater than"),
        ({"kind": "prep_sample", "prep_sample_idx": 0}, "greater than"),
        ({"kind": "study_prep", "study_idx": 0, "prep_idx": 1}, "greater than"),
        # Empty dict — no kind, no fields.
        ({}, "kind"),
    ],
)
def test_step_submit_request_scope_target_rejects_invalid_shapes(
    bad_scope_target, expected_in_error
):
    from qiita_common.models import StepSubmitRequest

    kwargs = _minimal_step_submit_kwargs()
    kwargs["scope_target"] = bad_scope_target
    with pytest.raises(ValidationError) as exc_info:
        StepSubmitRequest(**kwargs)
    assert expected_in_error in str(exc_info.value)


# ---------------------------------------------------------------------------
# SequenceRangeMintRequest / SequenceRange
# ---------------------------------------------------------------------------


def test_sequence_range_mint_request_accepts_valid_input():
    from qiita_common.models import SequenceRangeMintRequest

    req = SequenceRangeMintRequest(prep_sample_idx=7, count=100, work_ticket_idx=42)
    assert req.prep_sample_idx == 7
    assert req.count == 100
    # The minting ticket is REQUIRED: it is what lets a reads job prove an orphaned
    # range is its own before reusing it (vs. a different ticket whose reads are
    # already loaded, where reuse would silently duplicate them).
    assert req.work_ticket_idx == 42


@pytest.mark.parametrize("bad_count", [0, -1, -1000])
def test_sequence_range_mint_request_rejects_nonpositive_count(bad_count):
    from qiita_common.models import SequenceRangeMintRequest

    with pytest.raises(ValidationError):
        SequenceRangeMintRequest(prep_sample_idx=1, count=bad_count, work_ticket_idx=1)


@pytest.mark.parametrize("bad_idx", [0, -1])
def test_sequence_range_mint_request_rejects_nonpositive_prep_sample_idx(bad_idx):
    from qiita_common.models import SequenceRangeMintRequest

    with pytest.raises(ValidationError):
        SequenceRangeMintRequest(prep_sample_idx=bad_idx, count=10, work_ticket_idx=1)


def test_sequence_range_mint_request_rejects_extra_fields():
    """ConfigDict(extra='forbid') so an unknown key at the API boundary
    fails fast rather than being silently dropped."""
    from qiita_common.models import SequenceRangeMintRequest

    with pytest.raises(ValidationError):
        SequenceRangeMintRequest.model_validate(
            {"prep_sample_idx": 1, "count": 10, "extra": "smuggled"}
        )


def test_sequence_range_round_trips_through_json():
    from qiita_common.models import SequenceRange

    payload = {
        "prep_sample_idx": 7,
        "sequence_idx_start": 1,
        "sequence_idx_stop": 100,
        "created_at": "2026-05-14T12:00:00+00:00",
    }
    model = SequenceRange.model_validate(payload)
    assert model.sequence_idx_start == 1
    assert model.sequence_idx_stop == 100
    assert model.prep_sample_idx == 7
    # Aware datetime (qiita_common convention).
    assert model.created_at.tzinfo is not None


def test_dedupe_secondary_study_idxs():
    """Duplicate entries in secondary_study_idxs are collapsed
    (order-preserving) at the wire boundary; this is benign normalization,
    distinct from primary appearing in secondary, which stays a hard
    rejection."""
    from qiita_common.models import SequencedSampleCreateRequest

    req = SequencedSampleCreateRequest(
        biosample_idx=1,
        prep_protocol_idx=1,
        owner_idx=1,
        sequenced_pool_item_id="X",
        primary_study_idx=1,
        secondary_study_idxs=[5, 5, 3],
    )
    assert req.secondary_study_idxs == [5, 3]


def test_sequenced_sample_create_rejects_host_references():
    """Host references are not a sample-creation property — they parameterize the
    read mask and are supplied at human-filter submission. The model forbids them
    (extra='forbid'), so a stray host-ref key is rejected at the wire boundary."""
    from qiita_common.models import SequencedSampleCreateRequest

    with pytest.raises(ValidationError):
        SequencedSampleCreateRequest(
            biosample_idx=1,
            prep_protocol_idx=1,
            owner_idx=1,
            sequenced_pool_item_id="X",
            primary_study_idx=1,
            host_rype_reference_idx=7,
        )


def test_missing_reason_ref_rejects_empty_name():
    """Tests the case where MissingReasonRef is constructed with an
    empty name: validation fails so the empty marker never reaches the
    wire boundary.
    """
    from qiita_common.models import MissingReasonRef

    with pytest.raises(ValidationError):
        MissingReasonRef(idx=1, name="")


def test_metadata_checklist_ref_from_row_populated():
    """Tests the case where from_row gets a non-null idx + name: it builds
    the ref carrying both."""
    from qiita_common.models import MetadataChecklistRef

    assert MetadataChecklistRef.from_row(3, "ERC000015") == MetadataChecklistRef(
        idx=3, name="ERC000015"
    )


def test_metadata_checklist_ref_from_row_none_idx():
    """Tests the case where the row has no checklist (null idx): from_row
    yields None rather than a ref."""
    from qiita_common.models import MetadataChecklistRef

    assert MetadataChecklistRef.from_row(None, None) is None


def test_metadata_checklist_ref_rejects_zero_idx():
    """Tests the case where idx is non-positive: construction fails."""
    from qiita_common.models import MetadataChecklistRef

    with pytest.raises(ValidationError):
        MetadataChecklistRef(idx=0, name="ERC000015")


def test_metadata_checklist_ref_rejects_empty_name():
    """Tests the case where MetadataChecklistRef is constructed with an
    empty name: validation fails so the empty ref never reaches the wire
    boundary."""
    from qiita_common.models import MetadataChecklistRef

    with pytest.raises(ValidationError):
        MetadataChecklistRef(idx=1, name="")


@pytest.mark.parametrize(
    "raw,quality_filtered,expected",
    [
        (1000, 850, 0.85),  # normal: end-to-end survival fraction
        (1000, 1000, 1.0),  # nothing dropped
        (0, 0, None),  # legal all-zeros row (empty sample) — no division
        (None, 850, None),  # raw not yet written
        (1000, None, None),  # quality_filtered not yet written
        (None, None, None),  # unprocessed sample
    ],
)
def test_sequenced_sample_fraction_passing_quality_filter(raw, quality_filtered, expected):
    """fraction_passing_quality_filter is computed-on-read: quality_filtered
    / raw, or None when either bound is absent or raw is 0. model_construct sets
    only the two fields the computed property reads."""
    from qiita_common.models import SequencedSampleResponse

    resp = SequencedSampleResponse.model_construct(
        raw_read_count_r1r2=raw,
        quality_filtered_read_count_r1r2=quality_filtered,
    )
    if expected is None:
        assert resp.fraction_passing_quality_filter is None
    else:
        assert resp.fraction_passing_quality_filter == pytest.approx(expected)


def test_pool_read_metrics_fraction_recomputed_from_sums():
    """PoolReadMetrics.fraction_passing_quality_filter uses the shared helper on
    the SUMMED counts — here 100/1000 = 0.1, never a mean of per-sample
    fractions. sample_count / samples_with_metrics ride through verbatim."""
    from qiita_common.models import PoolReadMetrics

    rm = PoolReadMetrics(
        raw_read_count_r1r2=1000,
        biological_read_count_r1r2=200,
        quality_filtered_read_count_r1r2=100,
        spikein_read_count_r1r2=50,
        sample_count=2,
        samples_with_metrics=2,
        samples_unprocessed=0,
        samples_zero_reads=0,
        samples_with_reads=2,
        samples_with_biosample_accession=2,
        samples_with_ena_sample_accession=2,
        samples_with_ena_experiment_accession=2,
        samples_with_ena_run_accession=2,
        samples_fully_submitted_to_ena=2,
    )
    assert rm.fraction_passing_quality_filter == pytest.approx(0.1)
    # An unprocessed pool: NULL sums -> None fraction, but counts still present.
    empty = PoolReadMetrics(
        raw_read_count_r1r2=None,
        biological_read_count_r1r2=None,
        quality_filtered_read_count_r1r2=None,
        spikein_read_count_r1r2=None,
        sample_count=3,
        samples_with_metrics=0,
        samples_unprocessed=3,
        samples_zero_reads=0,
        samples_with_reads=0,
        samples_with_biosample_accession=0,
        samples_with_ena_sample_accession=0,
        samples_with_ena_experiment_accession=0,
        samples_with_ena_run_accession=0,
        samples_fully_submitted_to_ena=0,
    )
    assert empty.fraction_passing_quality_filter is None
    assert empty.sample_count == 3


def test_pool_completion_status_complete_flag():
    """PoolCompletionStatus.complete is True only when the pool has samples and
    every one is in a terminal-accounted state (COMPLETED or NO_DATA); a partial
    pool and a zero-sample pool both read False (the latter is not vacuously
    complete)."""
    from qiita_common.models import PoolCompletionStatus

    done = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=3,
        samples_completed=3,
        samples_invalidated=0,
        samples_in_flight=0,
        samples_no_data=0,
        samples_cancelled=0,
        samples_failed=0,
        samples_not_submitted=0,
    )
    assert done.complete is True

    # A plate of real data with empty wells: completed + no_data == sample_count
    # still reaches complete (the whole point of the no_data outcome).
    done_with_empty_wells = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=3,
        samples_completed=2,
        samples_invalidated=0,
        samples_in_flight=0,
        samples_no_data=1,
        samples_cancelled=0,
        samples_failed=0,
        samples_not_submitted=0,
    )
    assert done_with_empty_wells.complete is True

    # A pool with a genuine failure is NOT complete (failed is not accounted).
    with_failure = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=3,
        samples_completed=2,
        samples_invalidated=0,
        samples_in_flight=0,
        samples_no_data=0,
        samples_cancelled=0,
        samples_failed=1,
        samples_not_submitted=0,
    )
    assert with_failure.complete is False

    # A withdrawn run is neither usable nor still coming, so it holds `complete`
    # False.
    with_withdrawn = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=3,
        samples_completed=2,
        samples_invalidated=1,
        samples_in_flight=0,
        samples_no_data=0,
        samples_cancelled=0,
        samples_failed=0,
        samples_not_submitted=0,
    )
    assert with_withdrawn.complete is False
    assert with_withdrawn.fully_processed is False

    partial = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=3,
        samples_completed=2,
        samples_invalidated=0,
        samples_in_flight=1,
        samples_no_data=0,
        samples_cancelled=0,
        samples_failed=0,
        samples_not_submitted=0,
    )
    assert partial.complete is False

    empty = PoolCompletionStatus(
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        demux_state="completed",
        sample_count=0,
        samples_completed=0,
        samples_invalidated=0,
        samples_in_flight=0,
        samples_no_data=0,
        samples_cancelled=0,
        samples_failed=0,
        samples_not_submitted=0,
    )
    assert empty.complete is False


def test_pool_completion_status_fully_processed_flag():
    """fully_processed is the end-to-end flag: demux COMPLETED AND host-masking
    `complete`. A failed/incomplete demux keeps it False even when every sample
    is masked, and an incomplete mask keeps it False even when demux completed."""
    from qiita_common.models import PoolCompletionStatus

    def _status(*, demux_state, samples_completed, sample_count=3):
        return PoolCompletionStatus(
            sequenced_pool_idx=1,
            sequencing_run_idx=1,
            demux_state=demux_state,
            sample_count=sample_count,
            samples_completed=samples_completed,
            samples_invalidated=0,
            samples_in_flight=sample_count - samples_completed,
            samples_no_data=0,
            samples_cancelled=0,
            samples_failed=0,
            samples_not_submitted=0,
        )

    # Demux done + all samples masked → fully processed.
    both_done = _status(demux_state="completed", samples_completed=3)
    assert both_done.complete is True
    assert both_done.fully_processed is True

    # Masking complete but demux failed → not fully processed.
    demux_failed = _status(demux_state="failed", samples_completed=3)
    assert demux_failed.complete is True
    assert demux_failed.fully_processed is False

    # Demux done but masking incomplete → not fully processed.
    mask_partial = _status(demux_state="completed", samples_completed=2)
    assert mask_partial.complete is False
    assert mask_partial.fully_processed is False


# --- read-mask count buckets --------------------------------------------------


def test_read_mask_buckets_classify_every_reason():
    """The bucket map is a WHITELIST. The predicate it replaced
    (`reason NOT LIKE 'qc_%'`) was fail-OPEN, so every reason added since would
    have been silently counted as biological — which is exactly how
    `spikein_syndna` and `twist_no_adaptor` would have inflated it.

    A new ReadMaskReason must be placed in a bucket ON PURPOSE. This test is what
    forces that."""
    from qiita_common.models import READ_MASK_BUCKET, ReadMaskReason

    unclassified = set(ReadMaskReason) - set(READ_MASK_BUCKET)
    assert not unclassified, (
        f"unclassified ReadMaskReason(s): {sorted(r.value for r in unclassified)} — "
        "add each to READ_MASK_BUCKET (biological / spikein / raw_only)"
    )


def test_read_mask_bucket_membership():
    """Pin the semantics, not just the coverage: a host read is still biological
    (we deplete it, but it came from the sample); a spike-in was added in the lab;
    a read with no Twist adaptor is artifactual, so it counts toward raw only."""
    from qiita_common.models import READ_MASK_BUCKET, ReadMaskBucket, ReadMaskReason

    def in_bucket(bucket):
        return {r.value for r, b in READ_MASK_BUCKET.items() if b is bucket}

    assert in_bucket(ReadMaskBucket.BIOLOGICAL) == {"pass", "host_rype", "host_minimap2"}
    assert in_bucket(ReadMaskBucket.SPIKEIN) == {"spikein_syndna"}
    assert in_bucket(ReadMaskBucket.RAW_ONLY) == {
        "qc_too_short",
        "qc_too_long",
        "qc_low_quality",
        "qc_too_many_n",
        "twist_no_adaptor",
    }
    # biological and spikein are disjoint — the sequenced_sample monotonic CHECK
    # (`biological + spikein <= raw`) depends on it.
    assert not in_bucket(ReadMaskBucket.BIOLOGICAL) & in_bucket(ReadMaskBucket.SPIKEIN)
    # quality_filtered is the `pass` SUBSET of biological, not a bucket.
    assert ReadMaskReason.PASS.value in in_bucket(ReadMaskBucket.BIOLOGICAL)


def test_read_mask_reason_sql_list_is_sorted_and_quoted():
    from qiita_common.models import ReadMaskBucket, read_mask_reason_sql_list

    assert read_mask_reason_sql_list(ReadMaskBucket.BIOLOGICAL) == (
        "'host_minimap2', 'host_rype', 'pass'"
    )
    assert read_mask_reason_sql_list(ReadMaskBucket.SPIKEIN) == "'spikein_syndna'"


def test_sample_metadata_write_request_rejects_empty_metadata():
    """Tests the case where the metadata dict is empty: an empty write is
    rejected at the wire boundary (min_length=1), matching the core PATCH's
    at-least-one-field rule.
    """
    from qiita_common.models import SampleMetadataWriteRequest

    with pytest.raises(ValidationError):
        SampleMetadataWriteRequest(metadata={})


_BIOSAMPLE_IMPORT_KWARGS = {
    "owner_idx": 1,
    "owner_biosample_id_field_name": "owner sample id",
    "owner_biosample_id_value": "S1",
}

_SEQUENCED_SAMPLE_CREATE_KWARGS = {
    "biosample_idx": 1,
    "prep_protocol_idx": 1,
    "owner_idx": 1,
    "sequenced_pool_item_id": "P1",
    "primary_study_idx": 1,
}

# Every request model carrying a wire-side metadata dict, with the other
# required fields it needs to reach validation of that dict.
_METADATA_REQUEST_MODEL_KWARGS = [
    ("SampleMetadataWriteRequest", {}),
    ("BiosampleImportRequest", _BIOSAMPLE_IMPORT_KWARGS),
    ("SequencedSampleCreateRequest", _SEQUENCED_SAMPLE_CREATE_KWARGS),
]


# Every wire field carrying an externally-assigned accession, whose backing
# column is VARCHAR(50) and UNIQUE.
_ACCESSION_FIELDS = [
    ("BiosampleImportRequest", "biosample_accession", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosampleImportRequest", "ena_sample_accession", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosamplePatchRequest", "biosample_accession", {}),
    ("BiosamplePatchRequest", "ena_sample_accession", {}),
    (
        "SequencedSampleCreateRequest",
        "ena_experiment_accession",
        _SEQUENCED_SAMPLE_CREATE_KWARGS,
    ),
    ("SequencedSampleCreateRequest", "ena_run_accession", _SEQUENCED_SAMPLE_CREATE_KWARGS),
    ("SequencedSamplePatchRequest", "ena_experiment_accession", {}),
    ("SequencedSamplePatchRequest", "ena_run_accession", {}),
]


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _ACCESSION_FIELDS)
def test_accession_fields_reject_over_length(model_name: str, field_name: str, other_kwargs: dict):
    """Tests the case where an accession exceeds the width of its column: the
    wire boundary rejects it, rather than passing it to the database to fail
    there.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(**{**other_kwargs, field_name: "E" * (MAX_ACCESSION_LENGTH + 1)})

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert (field_name,) in error_locs


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _ACCESSION_FIELDS)
def test_accession_fields_accept_widest_storable(
    model_name: str, field_name: str, other_kwargs: dict
):
    """Tests the case where an accession is exactly as wide as its column: it is
    accepted rather than turned away with the values one character longer.
    """
    model_cls = getattr(models_module, model_name)
    # A run accession must also have a run accession's form: a prefix, then digits.
    widest = (
        "ERR".ljust(MAX_ACCESSION_LENGTH, "1")
        if field_name == "ena_run_accession"
        else "E" * MAX_ACCESSION_LENGTH
    )

    built = model_cls(**{**other_kwargs, field_name: widest})

    assert getattr(built, field_name) == widest


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _ACCESSION_FIELDS)
@pytest.mark.parametrize("blank_value", ["", " ", "   ", "\t"])
def test_accession_fields_reject_blank(
    model_name: str, field_name: str, other_kwargs: dict, blank_value: str
):
    """Tests the case where an accession carries no content: it is rejected so
    the column holds NULL instead. The column is UNIQUE, which admits many NULLs
    but only one empty string, so empty text would let the first caller block
    every later one.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(**{**other_kwargs, field_name: blank_value})

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert (field_name,) in error_locs


# Every non-metadata wire field that must carry content, with the other
# required fields its model needs to reach validation of that field. The value
# under test is supplied by the test, overriding any placeholder here.
_NON_BLANK_TEXT_FIELDS = [
    ("BiosampleImportRequest", "owner_biosample_id_field_name", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosampleImportRequest", "owner_biosample_id_value", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosampleImportRequest", "metadata_checklist_name", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosampleImportRequest", "biosample_accession", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosampleImportRequest", "ena_sample_accession", _BIOSAMPLE_IMPORT_KWARGS),
    ("BiosamplePatchRequest", "metadata_checklist_name", {}),
    ("BiosamplePatchRequest", "biosample_accession", {}),
    ("BiosamplePatchRequest", "ena_sample_accession", {}),
    ("BiosampleStudyFieldCreateRequest", "display_name", {"data_type": FieldDataType.NUMERIC}),
    (
        "BiosampleStudyFieldCreateRequest",
        "description",
        {"display_name": "pH", "data_type": FieldDataType.NUMERIC},
    ),
    ("SampleUniqueFieldRef", "unique_field_display_name", {"unique_field_value": "Sample 1"}),
    ("SampleUniqueFieldRef", "unique_field_value", {"unique_field_display_name": "Sample Id"}),
]


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _NON_BLANK_TEXT_FIELDS)
@pytest.mark.parametrize("blank_value", ["", " ", "   ", "\t", " \t\n "])
def test_non_blank_text_fields_reject_blank(
    model_name: str, field_name: str, other_kwargs: dict, blank_value: str
):
    """Tests the case where a text field that must carry content is given none:
    the wire boundary rejects it rather than storing whitespace, which would
    occupy the column while saying nothing.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(**{**other_kwargs, field_name: blank_value})

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert (field_name,) in error_locs


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _NON_BLANK_TEXT_FIELDS)
def test_non_blank_text_fields_strip_padding(model_name: str, field_name: str, other_kwargs: dict):
    """Tests the case where a text field carries content with surrounding
    whitespace: it strips at the wire, so one identifier written with stray
    padding resolves to the same row as its unpadded spelling.
    """
    model_cls = getattr(models_module, model_name)

    built = model_cls(**{**other_kwargs, field_name: "  padded  "})

    assert getattr(built, field_name) == "padded"


@pytest.mark.parametrize("model_name, field_name, other_kwargs", _NON_BLANK_TEXT_FIELDS)
def test_non_blank_text_fields_reject_nul(model_name: str, field_name: str, other_kwargs: dict):
    """Tests the case where a text field carries a NUL: the wire boundary
    rejects it, no Postgres text column being able to store one, so the
    alternative is a request that validates and then fails at the driver.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(**{**other_kwargs, field_name: "a\x00b"})

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert (field_name,) in error_locs


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
def test_metadata_request_models_reject_nul_value(model_name: str, other_kwargs: dict):
    """Tests the case where a metadata value carries a NUL: it is refused at
    the wire, naming the offending field, rather than reaching the driver.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(metadata={"ph": "a\x00b"}, **other_kwargs)

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert ("metadata", "ph") in error_locs


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
def test_metadata_request_models_reject_nul_key(model_name: str, other_kwargs: dict):
    """Tests the case where a metadata key carries a NUL: the key is refused at
    the wire, the same as a value carrying one.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError):
        model_cls(metadata={"a\x00b": "7.2"}, **other_kwargs)


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
@pytest.mark.parametrize("blank_value", ["", " ", "   ", "\t", "\n", " \t\n "])
def test_metadata_request_models_reject_blank_value(
    model_name: str, other_kwargs: dict, blank_value: str
):
    """Tests the case where a metadata value carries no content: every request
    model with a metadata dict rejects it at the wire boundary, naming the
    offending field in the error location. A blank value would otherwise occupy
    the field's slot carrying no information, where declining to answer is
    expressed with a missing-value marker.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(metadata={"ph": blank_value}, **other_kwargs)

    error_locs = [err["loc"] for err in exc_info.value.errors()]
    assert ("metadata", "ph") in error_locs


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
def test_metadata_request_models_strip_padded_value(model_name: str, other_kwargs: dict):
    """Tests the case where a metadata value has content but surrounding
    whitespace: the blank-value rejection does not fire, and the value strips
    at the wire so storage never sees the padding.
    """
    model_cls = getattr(models_module, model_name)

    built = model_cls(metadata={"ph": " 7.2 "}, **other_kwargs)

    assert built.metadata == {"ph": "7.2"}


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
def test_metadata_request_models_strip_padded_key(model_name: str, other_kwargs: dict):
    """Tests the case where a metadata key has surrounding whitespace: the key
    strips at the wire, so it resolves to the same field as its unpadded
    spelling rather than to a separate one.
    """
    model_cls = getattr(models_module, model_name)

    built = model_cls(metadata={" ph ": "7.2"}, **other_kwargs)

    assert built.metadata == {"ph": "7.2"}


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
@pytest.mark.parametrize("blank_key", ["", " ", "   ", "\t", " \t\n "])
def test_metadata_request_models_reject_blank_key(
    model_name: str, other_kwargs: dict, blank_key: str
):
    """Tests the case where a metadata key carries no content: the key is
    refused rather than resolved against a field whose name is whitespace.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError):
        model_cls(metadata={blank_key: "7.2"}, **other_kwargs)


@pytest.mark.parametrize("model_name, other_kwargs", _METADATA_REQUEST_MODEL_KWARGS)
def test_metadata_request_models_reject_keys_colliding_on_strip(
    model_name: str, other_kwargs: dict
):
    """Tests the case where two metadata keys differ only in surrounding
    whitespace: both name one field after stripping, so the write is refused
    rather than letting one value silently overwrite the other.
    """
    model_cls = getattr(models_module, model_name)

    with pytest.raises(ValidationError) as exc_info:
        model_cls(metadata={"ph": "7.2", " ph ": "6.8"}, **other_kwargs)

    assert "differing only in surrounding whitespace" in str(exc_info.value)


def test_sample_metadata_write_request_rejects_extra_field():
    """Tests the case where an unknown top-level key is supplied: extra="forbid"
    rejects it rather than silently ignoring it.
    """
    from qiita_common.models import SampleMetadataWriteRequest

    with pytest.raises(ValidationError):
        SampleMetadataWriteRequest(metadata={"ph": "7.2"}, typo="x")


def test_sample_metadata_write_request_defaults_to_display_names():
    """Tests the case where the body omits global_internal_names: global fields
    resolve on display_name, matching every caller written before the flag
    existed.
    """
    from qiita_common.models import SampleMetadataWriteRequest

    built = SampleMetadataWriteRequest(metadata={"collection date": "2026-03-01"})

    assert built.global_internal_names is False


def test_sample_metadata_write_request_accepts_global_internal_names():
    """Tests the case where the body opts into internal-name keying: the flag is
    carried through so the route can resolve global fields on internal_name.
    """
    from qiita_common.models import SampleMetadataWriteRequest

    built = SampleMetadataWriteRequest(
        metadata={"collection_date": "2026-03-01"}, global_internal_names=True
    )

    assert built.global_internal_names is True


def test_metadata_field_write_result_derives_global_scope():
    """Tests the case where a write resolved to a globally-linked field: the
    result carries the internal_name the value reads back under and reports
    scope "global" without that scope being supplied.
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    result = MetadataFieldWriteResult(
        internal_name="collection_date",
        outcome=FieldWriteOutcome.INSERTED,
        value="2026-03-01",
    )

    assert result.model_dump() == {
        "internal_name": "collection_date",
        "outcome": FieldWriteOutcome.INSERTED,
        "value": "2026-03-01",
        "scope": "global",
    }


def test_metadata_field_write_result_derives_local_scope():
    """Tests the case where a write resolved to a purely-local field: there is
    no internal_name, so the value reads back under the key the caller sent and
    scope is reported "local".
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    result = MetadataFieldWriteResult(
        internal_name=None,
        outcome=FieldWriteOutcome.UPDATED,
        value="batch 7",
    )

    assert result.model_dump() == {
        "internal_name": None,
        "outcome": FieldWriteOutcome.UPDATED,
        "value": "batch 7",
        "scope": "local",
    }


def test_metadata_field_write_result_round_trips_own_serialization():
    """Tests the case where a serialized result is validated back into the
    model: the derived scope present in the payload is accepted, so the shared
    model can parse a response it produced.
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    original = MetadataFieldWriteResult(
        internal_name=BIOSAMPLE_FIELD_HOST_TAXON_ID,
        outcome=FieldWriteOutcome.UNCHANGED,
        value="9606",
    )

    reparsed = MetadataFieldWriteResult.model_validate(original.model_dump())

    assert reparsed.model_dump() == original.model_dump()


def test_metadata_field_write_result_rejects_contradicting_scope():
    """Tests the case where a supplied scope disagrees with internal_name:
    validation fails rather than one of the two silently winning.
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    with pytest.raises(ValidationError):
        MetadataFieldWriteResult.model_validate(
            {
                "internal_name": None,
                "outcome": FieldWriteOutcome.INSERTED,
                "value": "x",
                "scope": "global",
            }
        )


def test_metadata_field_write_result_missing_internal_name_reports_missing():
    """Tests the case where a scope is supplied but internal_name is absent
    altogether: the reported error is the missing required field, not a
    contradiction against a value that was never sent.
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    with pytest.raises(ValidationError) as exc_info:
        MetadataFieldWriteResult.model_validate(
            {
                "outcome": FieldWriteOutcome.INSERTED,
                "value": "x",
                "scope": "global",
            }
        )

    reported = [(err["loc"], err["type"]) for err in exc_info.value.errors()]
    assert reported == [(("internal_name",), "missing")]


def test_metadata_field_write_result_rejects_unknown_key():
    """Tests the case where a misspelled key is supplied: extra="forbid" rejects
    it, so stripping the derived scope does not open the model to typos.
    """
    from qiita_common.models import FieldWriteOutcome, MetadataFieldWriteResult

    with pytest.raises(ValidationError):
        MetadataFieldWriteResult.model_validate(
            {
                "internal_name": None,
                "outcome": FieldWriteOutcome.INSERTED,
                "value": "x",
                "scoep": "local",
            }
        )


def test_metadata_entry_round_trips_ref_values():
    """Tests the case where a MetadataEntry carries the discriminated-union Ref
    variants: both a MissingReasonRef and a TerminologyTermRef validate and
    round-trip through the shared SampleMetadataValue alias.
    """
    from qiita_common.models import (
        FieldDataType,
        MetadataEntry,
        MissingReasonRef,
        TerminologyTermRef,
    )

    missing = MetadataEntry(
        display_name="pH",
        description=None,
        data_type=FieldDataType.NUMERIC,
        value=MissingReasonRef(idx=3, name="not collected"),
    )
    term = MetadataEntry(
        display_name="Env Material",
        description=None,
        data_type=FieldDataType.TERMINOLOGY,
        value=TerminologyTermRef(idx=5, term_id="ENVO:00002007", label="soil"),
    )

    assert MetadataEntry.model_validate(missing.model_dump()) == missing
    assert MetadataEntry.model_validate(term.model_dump()) == term


def test_metadata_entry_boolean_value_stays_bool():
    """Tests the case where a BOOLEAN-typed entry carries a Python bool: the
    value union keeps it a bool on the wire (JSON true/false, not "True"), and
    an int still resolves to Decimal so a numeric value cannot be captured by
    the bool arm.
    """
    from qiita_common.models import FieldDataType, MetadataEntry

    is_control = MetadataEntry(
        display_name="Is Control",
        description=None,
        data_type=FieldDataType.BOOLEAN,
        value=False,
    )
    numeric = MetadataEntry(
        display_name="pH",
        description=None,
        data_type=FieldDataType.NUMERIC,
        value=1,
    )

    assert is_control.value is False
    assert '"value":false' in is_control.model_dump_json()
    assert numeric.value == Decimal("1")
    assert isinstance(numeric.value, Decimal)


def test_field_wire_name_returns_the_declared_alias():
    """Tests the case where the model aliases the field: the alias is the wire
    name, so a payload built for that model is keyed the way it validates.
    """
    from qiita_common.models import (
        STUDY_FIELD_IDX_ATTR,
        PrepSampleStudyFieldResponse,
        field_wire_name,
    )

    resolved = field_wire_name(PrepSampleStudyFieldResponse, STUDY_FIELD_IDX_ATTR)

    assert resolved == "prep_sample_study_field_idx"


def test_field_wire_name_falls_back_to_the_attribute_name():
    """Tests the case where the model declares no alias for the field: the
    attribute name is the wire name, rather than the None the model carries.
    """
    from qiita_common.models import (
        GLOBAL_FIELD_IDX_ATTR,
        SampleStudyFieldResponse,
        field_wire_name,
    )

    resolved = field_wire_name(SampleStudyFieldResponse, GLOBAL_FIELD_IDX_ATTR)

    assert resolved == "global_field_idx"


def test_biosample_study_field_create_request_local_valid():
    """Tests the case where a purely-local field supplies data_type (and an
    optional required flag) with no global link — the local mode accepts it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    req = BiosampleStudyFieldCreateRequest(display_name="pH", data_type=FieldDataType.NUMERIC)

    assert req.data_type is FieldDataType.NUMERIC
    assert req.global_field_idx is None
    assert req.required is None


def test_biosample_study_field_create_request_local_requires_data_type():
    """Tests the case where a purely-local field omits data_type — the local
    mode rejects it, since the type lives on this row.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(display_name="pH")


def test_biosample_study_field_create_request_linked_valid():
    """Tests the case where a globally-linked field supplies only the global
    idx and display_name — the linked mode accepts it and leaves the inherited
    attributes unset.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest

    req = BiosampleStudyFieldCreateRequest(
        display_name="Sample pH", biosample_global_field_idx=7, description="acidity"
    )

    assert req.global_field_idx == 7
    assert req.data_type is None
    assert req.required is None
    assert req.terminology_idx is None
    assert req.tier_override is None


def test_unique_in_study_rejection_reason_accepts_eligible_shapes():
    """Tests the case where a purely-local text field is asked about: the
    predicate reports no reason to refuse, text being the one eligible type.
    """
    from qiita_common.models.sample_field import unique_in_study_rejection_reason

    assert unique_in_study_rejection_reason(data_type="text", is_globally_linked=False) is None


def test_unique_in_study_rejection_reason_refuses_globally_linked():
    """Tests the case where the field is globally linked: the link is refused
    ahead of the type, since no single study owns the grouping either way.
    """
    from qiita_common.models.sample_field import unique_in_study_rejection_reason

    reason = unique_in_study_rejection_reason(data_type="text", is_globally_linked=True)

    assert reason == "unique_in_study is unavailable on a globally-linked field"


@pytest.mark.parametrize("data_type", ["boolean", "terminology", "numeric", "date", None])
def test_unique_in_study_rejection_reason_refuses_ineligible_types(data_type):
    """Tests the case where the field carries a type that is not the one eligible type
    for a unique_in_study field.
    """
    from qiita_common.models.sample_field import unique_in_study_rejection_reason

    reason = unique_in_study_rejection_reason(data_type=data_type, is_globally_linked=False)

    assert reason == "unique_in_study requires data_type to be one of: text"


def test_sample_study_field_patch_request_rejects_empty_body():
    """Tests the case where a patch body names no field: the shared base
    refuses it rather than issuing an UPDATE with nothing to set.
    """
    from qiita_common.models.sample_field import SampleStudyFieldPatchRequest

    with pytest.raises(ValidationError):
        SampleStudyFieldPatchRequest()


@pytest.mark.parametrize("field_name", ["display_name", "required", "unique_in_study", "data_type"])
def test_sample_study_field_patch_request_rejects_explicit_null_on_not_null(field_name):
    """Tests the case where a patch body sends an explicit null for a column
    the database declares NOT NULL: the wire refuses it.
    """
    from qiita_common.models.sample_field import SampleStudyFieldPatchRequest

    with pytest.raises(ValidationError):
        SampleStudyFieldPatchRequest(**{field_name: None})


def test_sample_study_field_patch_request_distinguishes_absent_from_sent():
    """Tests the case where only some columns are named: model_fields_set
    carries exactly what the caller sent, which is what the route writes.
    """
    from qiita_common.models.sample_field import SampleStudyFieldPatchRequest

    body = SampleStudyFieldPatchRequest(description=None, unique_in_study=True)

    assert body.model_fields_set == {"description", "unique_in_study"}


def test_biosample_study_field_create_request_local_accepts_unique_in_study():
    """Tests the case where a purely-local field of an eligible type asks for
    study-local uniqueness — the local mode accepts it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    req = BiosampleStudyFieldCreateRequest(
        display_name="sample name", data_type=FieldDataType.TEXT, unique_in_study=True
    )

    assert req.unique_in_study is True


def test_biosample_study_field_create_request_unique_in_study_defaults_unset():
    """Tests the case where a purely-local field omits unique_in_study — it
    stays unset, which the repository layer stores as false.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    req = BiosampleStudyFieldCreateRequest(display_name="pH", data_type=FieldDataType.NUMERIC)

    assert req.unique_in_study is None


@pytest.mark.parametrize("data_type", ["boolean", "terminology"])
def test_biosample_study_field_create_request_rejects_unique_on_closed_value_set(data_type):
    """Tests the case where a field over a closed value set asks for study-local
    uniqueness: such a field would cap the study at as many samples as the set
    has values, so the local mode rejects it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest

    # terminology_idx is coupled to the terminology data_type by a separate
    # rule, so it travels with that case to isolate the rejection under test.
    terminology_idx = 7 if data_type == "terminology" else None

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="flagged",
            data_type=data_type,
            terminology_idx=terminology_idx,
            unique_in_study=True,
        )


def test_biosample_study_field_create_request_linked_rejects_unique_in_study():
    """Tests the case where a globally-linked field asks for study-local
    uniqueness: one metadata row through a global field is shared across every
    study linked to it, so no single study owns the grouping.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="Sample pH", biosample_global_field_idx=7, unique_in_study=True
        )


def test_biosample_study_field_create_request_rejects_unaliased_global_fk():
    """Tests the case where the caller sends the entity-agnostic attribute name
    instead of the entity-qualified wire name: only the alias is accepted, so
    the unaliased spelling is rejected as an unknown field.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="pH", data_type=FieldDataType.NUMERIC, global_field_idx=7
        )


def test_biosample_study_field_create_request_linked_rejects_inherited():
    """Tests the case where a globally-linked field also supplies an inherited
    attribute (data_type) — the linked mode rejects it, since inherited columns
    live on the global-field row.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="Sample pH",
            biosample_global_field_idx=7,
            data_type=FieldDataType.NUMERIC,
        )


def test_biosample_study_field_create_request_terminology_requires_idx():
    """Tests the case where a local terminology field omits terminology_idx —
    the coupling validator rejects it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="Env Material", data_type=FieldDataType.TERMINOLOGY
        )


def test_biosample_study_field_create_request_terminology_idx_requires_terminology_type():
    """Tests the case where a local non-terminology field supplies a
    terminology_idx — the coupling validator rejects it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    with pytest.raises(ValidationError):
        BiosampleStudyFieldCreateRequest(
            display_name="pH", data_type=FieldDataType.TEXT, terminology_idx=3
        )


def test_biosample_study_field_create_request_terminology_valid():
    """Tests the case where a local terminology field supplies both
    data_type=terminology and terminology_idx — the coupling validator accepts
    it.
    """
    from qiita_common.models import BiosampleStudyFieldCreateRequest, FieldDataType

    req = BiosampleStudyFieldCreateRequest(
        display_name="Env Material",
        data_type=FieldDataType.TERMINOLOGY,
        terminology_idx=3,
    )

    assert req.data_type is FieldDataType.TERMINOLOGY
    assert req.terminology_idx == 3


def test_terminology_manifest_file_bare_filename():
    """Tests the case where the declared path names a file in the staging
    directory itself, which is the shape a prepared release writes."""
    declared = TerminologyManifestFile(path="terms.tsv", sha256="a" * 64)

    assert declared.model_dump() == {"path": "terms.tsv", "sha256": "a" * 64}


@pytest.mark.parametrize(
    "declared_path",
    ["nested/terms.tsv", "../terms.tsv", "/etc/passwd", "..", "."],
    ids=["carries_a_directory", "climbs_out", "is_absolute", "is_the_parent", "is_the_directory"],
)
def test_terminology_manifest_file_non_bare_path(declared_path):
    """Tests the case where the declared path would resolve outside the staging
    directory holding the manifest: every such shape is refused, naming the
    value that was declared."""
    with pytest.raises(ValidationError, match="not a bare filename"):
        TerminologyManifestFile(path=declared_path, sha256="a" * 64)


# ---------------------------------------------------------------------------
# BiosampleBulkImportRequest — size caps and one-sheet rules
# ---------------------------------------------------------------------------


def _bulk_row(value: str, *, owner_idx: int = 7, field: str = "id", keys: int = 0, **extra) -> dict:
    return {
        "owner_idx": owner_idx,
        "owner_biosample_id_field_name": field,
        "owner_biosample_id_value": value,
        "metadata": {f"k{k}": "x" for k in range(keys)},
        **extra,
    }


def test_bulk_import_request_accepts_exactly_the_caps():
    from qiita_common.models.biosample import (
        BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES,
        BIOSAMPLE_BULK_IMPORT_MAX_ROWS,
    )

    rows = [_bulk_row(f"v{i}") for i in range(BIOSAMPLE_BULK_IMPORT_MAX_ROWS)]
    accepted = BiosampleBulkImportRequest(rows=rows, columns=[])
    assert len(accepted.rows) == BIOSAMPLE_BULK_IMPORT_MAX_ROWS
    keys = 100
    rows = [
        _bulk_row(f"v{i}", keys=keys)
        for i in range(BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES // keys)
    ]
    BiosampleBulkImportRequest(rows=rows, columns=[f"k{k}" for k in range(keys)])


@pytest.mark.parametrize("over", ["rows", "values"])
def test_bulk_import_request_refuses_one_over_a_cap(over):
    from qiita_common.models.biosample import (
        BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES,
        BIOSAMPLE_BULK_IMPORT_MAX_ROWS,
    )

    # Each case stays within the column cap, so only the cap under test is exceeded.
    if over == "rows":
        rows = [_bulk_row(f"v{i}") for i in range(BIOSAMPLE_BULK_IMPORT_MAX_ROWS + 1)]
        columns = []
    else:
        keys = 100
        rows = [
            _bulk_row(f"v{i}", keys=keys)
            for i in range(BIOSAMPLE_BULK_IMPORT_MAX_METADATA_VALUES // keys)
        ]
        rows.append(_bulk_row("one-more", keys=1))
        columns = [f"k{k}" for k in range(keys)]
    with pytest.raises(ValidationError, match="send the file in several requests"):
        BiosampleBulkImportRequest(rows=rows, columns=columns)


@pytest.mark.parametrize(
    ("second", "message"),
    [
        ({"owner_idx": 8}, "same owner_idx"),
        ({"field": "other"}, "same owner_biosample_id_field_name"),
        ({"global_internal_names": True}, "same global_internal_names"),
    ],
)
def test_bulk_import_request_rows_share_batch_settings(second, message):
    with pytest.raises(ValidationError, match=message):
        BiosampleBulkImportRequest(rows=[_bulk_row("a"), _bulk_row("b", **second)], columns=[])


@pytest.mark.parametrize(
    ("columns", "second_row_extra", "message"),
    [
        pytest.param(["k0", "k0"], {}, r"columns must not repeat: \['k0'\]", id="repeated"),
        pytest.param(
            ["k0", "id"],
            {},
            "columns must not list the owner_biosample_id field 'id'",
            id="owner-field-listed",
        ),
        pytest.param(
            [],
            {},
            r"row 0 \(rows count from 0\) has column\(s\) not in columns: \['k0'\]",
            id="metadata-key-not-listed",
        ),
        pytest.param(
            ["k0"],
            {"matrix_tube_id": "0012345678"},
            r"row 1 \(rows count from 0\) has column\(s\) not in columns: \['matrix_tube_id'\]",
            id="attribute-not-listed",
        ),
    ],
)
def test_bulk_import_request_refuses_rows_that_disagree_with_columns(
    columns, second_row_extra, message
):
    """Tests the case where `columns` repeats a name or lists the
    owner_biosample_id field, or a row carries a column that `columns` does not
    list: the request is refused, naming the fault."""
    rows = [_bulk_row("a", keys=1), {**_bulk_row("b"), **second_row_extra}]

    with pytest.raises(ValidationError, match=message):
        BiosampleBulkImportRequest(rows=rows, columns=columns)


def test_bulk_import_request_caps_columns():
    """Tests the case where `columns` lists exactly the cap, then one more: the
    first is accepted and the second refused."""
    row = _bulk_row("a")
    at_cap = [f"c{c}" for c in range(BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS)]
    accepted = BiosampleBulkImportRequest(rows=[row], columns=at_cap)

    with pytest.raises(ValidationError, match=f"at most {BIOSAMPLE_BULK_IMPORT_MAX_COLUMNS} items"):
        BiosampleBulkImportRequest(rows=[row], columns=[*at_cap, "one-more"])
    expected = {
        "rows": [BiosampleImportRequest.model_validate(row).model_dump()],
        "columns": at_cap,
        "approval_code": None,
    }
    assert accepted.model_dump() == expected


def test_bulk_import_request_accepts_attribute_named_metadata_column():
    """Tests the case where every row that fills a column named like a biosample
    attribute carries it as a metadata key: the request is accepted as sent."""
    rows = [{**_bulk_row("a"), "metadata": {"matrix_tube_id": "rack 3"}}, _bulk_row("b")]

    accepted = BiosampleBulkImportRequest(rows=rows, columns=["matrix_tube_id"])

    expected = {
        "rows": [BiosampleImportRequest.model_validate(row).model_dump() for row in rows],
        "columns": ["matrix_tube_id"],
        "approval_code": None,
    }
    assert accepted.model_dump() == expected


@pytest.mark.parametrize("metadata_row", [0, 1], ids=["same-row", "other-row"])
def test_bulk_import_request_refuses_column_used_both_ways(metadata_row):
    """Tests the case where rows use one column both as a biosample attribute and
    as a metadata key: the request is refused, naming the column and both rows."""
    rows = [{**_bulk_row("a"), "matrix_tube_id": "0012345678"}, _bulk_row("b")]
    rows[metadata_row]["metadata"] = {"matrix_tube_id": "rack 3"}

    refusal = (
        f"column 'matrix_tube_id' is set as a biosample attribute in row 0 and"
        f" carried as a metadata key in row {metadata_row}"
    )
    with pytest.raises(ValidationError, match=refusal):
        BiosampleBulkImportRequest(rows=rows, columns=["matrix_tube_id"])


def test_bulk_import_request_accepts_column_blank_in_every_row():
    """Tests the case where `columns` lists a metadata column that no row fills
    and an attribute column that only one row sets: the request is accepted as
    sent, with no approval code."""
    rows = [
        {**_bulk_row("a", keys=1), "matrix_tube_id": "0012345678"},
        _bulk_row("b", keys=1),
    ]
    columns = ["k0", "notes", "matrix_tube_id"]

    accepted = BiosampleBulkImportRequest(rows=rows, columns=columns)

    expected = {
        "rows": [BiosampleImportRequest.model_validate(row).model_dump() for row in rows],
        "columns": columns,
        "approval_code": None,
    }
    assert accepted.model_dump() == expected


def test_bulk_import_request_attribute_columns():
    """Tests the case where a file has an attribute column that a row sets, one
    that no row sets, and one named like an attribute that a row carries as a
    metadata key: the first two, in file order, are the attribute columns."""
    rows = [
        {**_bulk_row("a"), "biosample_accession": "SAMN00000001"},
        {**_bulk_row("b"), "metadata": {"matrix_tube_id": "rack 3"}},
    ]
    columns = ["matrix_tube_id", "biosample_accession", "k0", "ena_sample_accession"]

    request = BiosampleBulkImportRequest(rows=rows, columns=columns)

    assert request.attribute_columns == ["biosample_accession", "ena_sample_accession"]


def test_bulk_import_request_accepts_approval_code():
    """Tests the case where `approval_code` is lowercase hex of exactly the code
    length: the request is accepted as sent."""
    row = _bulk_row("a")
    code = "0123456789abcdef"[:BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH]

    accepted = BiosampleBulkImportRequest(rows=[row], columns=[], approval_code=code)

    expected = {
        "rows": [BiosampleImportRequest.model_validate(row).model_dump()],
        "columns": [],
        "approval_code": code,
    }
    assert accepted.model_dump() == expected


@pytest.mark.parametrize(
    "code",
    [
        "a" * (BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH - 1),
        "a" * (BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH + 1),
        "A" * BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH,
        "g" * BIOSAMPLE_BULK_IMPORT_APPROVAL_CODE_LENGTH,
    ],
    ids=["one-short", "one-long", "uppercase", "not-hex"],
)
def test_bulk_import_request_refuses_malformed_approval_code(code):
    """Tests the case where `approval_code` is not lowercase hex of exactly the
    code length: the request is refused."""
    with pytest.raises(ValidationError, match="approval_code"):
        BiosampleBulkImportRequest(rows=[_bulk_row("a")], columns=[], approval_code=code)


@pytest.mark.parametrize(
    ("model", "fixed_fields", "list_field", "make_value"),
    _LOOKUP_REQUEST_CAP_CASES,
    ids=[case[0].__name__ for case in _LOOKUP_REQUEST_CAP_CASES],
)
def test_max_natural_key_lookup_values_bounds_lookup_requests(
    model, fixed_fields, list_field, make_value
):
    """Tests the case where a lookup request carries exactly
    MAX_NATURAL_KEY_LOOKUP_VALUES values (accepted) and one more (refused)."""
    at_cap = [make_value(i) for i in range(MAX_NATURAL_KEY_LOOKUP_VALUES)]
    at_cap_body = {**fixed_fields, list_field: at_cap}
    accepted = model.model_validate(at_cap_body)
    assert accepted.model_dump() == at_cap_body

    over_cap_body = {**fixed_fields, list_field: [*at_cap, make_value(len(at_cap))]}
    with pytest.raises(ValidationError):
        model.model_validate(over_cap_body)


@pytest.mark.parametrize(
    ("model", "key"),
    [(StudyLookupRequest, "bioproject_accession"), (BiosampleLookupRequest, "biosample_accession")],
    ids=["study", "biosample"],
)
def test_natural_key_lookup_request_return_key_defaults_to_export_entity_id(model, key):
    """Tests the case where a lookup request names no return_key: it asks for
    the export_entity_id, and an explicit idx is kept as sent."""
    defaulted = model.model_validate({"key": key, "values": ["X1"]})
    explicit = model.model_validate({"key": key, "values": ["X1"], "return_key": IDX_KEY})

    expected = (
        {"key": key, "values": ["X1"], "return_key": EXPORT_ENTITY_ID},
        {"key": key, "values": ["X1"], "return_key": IDX_KEY},
    )
    assert (defaulted.model_dump(), explicit.model_dump()) == expected


@pytest.mark.parametrize(
    ("model", "key", "return_key"),
    [
        (StudyLookupRequest, "bioproject_accession", "study_idx"),
        (BiosampleLookupRequest, "biosample_accession", "biosample_idx"),
    ],
    ids=["study", "biosample"],
)
def test_natural_key_lookup_request_refuses_entity_named_return_key(model, key, return_key):
    """Tests the case where return_key names the entity's own idx column rather
    than the shared `idx`: the request is refused, since the route already fixes
    the entity."""
    with pytest.raises(ValidationError):
        model.model_validate({"key": key, "values": ["X1"], "return_key": return_key})


@pytest.mark.parametrize("from_json", [False, True], ids=["python", "json"])
def test_natural_key_lookup_response_keeps_each_value_type(from_json):
    """Tests the case where `resolved` carries an idx, an export_entity_id, and an
    export_entity_id made only of digits: each keeps the type it was sent with,
    so a numeric-looking string is not read as an idx."""
    body = {"resolved": {"a": 7, "b": "QB1", "c": "5"}, "missing": []}

    response = (
        NaturalKeyLookupResponse.model_validate_json(json.dumps(body))
        if from_json
        else NaturalKeyLookupResponse.model_validate(body)
    )

    types = {value: type(identifier) for value, identifier in response.resolved.items()}
    assert (response.model_dump(), types) == (body, {"a": int, "b": str, "c": str})


@pytest.mark.parametrize("idx", [0, -1], ids=["zero", "negative"])
def test_natural_key_lookup_response_refuses_non_positive_idx(idx):
    """Tests the case where `resolved` carries an int that is not a valid idx:
    it is refused rather than accepted as some other identifier."""
    with pytest.raises(ValidationError):
        NaturalKeyLookupResponse.model_validate({"resolved": {"a": idx}, "missing": []})


def test_lookup_literals_match_their_name_constants():
    """Tests the case where each lookup Literal type is compared with the name
    constants for its values: the test fails when the two differ."""
    natural_key_count = len(get_args(BiosampleLookupKey))
    added_by_study_lookup = get_args(BiosampleStudyLookupKey)[natural_key_count:]
    added_by_identifier_key = get_args(BiosampleIdentifierKey)[natural_key_count:]
    actual = (get_args(LookupReturnKey), added_by_study_lookup, added_by_identifier_key)
    assert actual == ((EXPORT_ENTITY_ID, IDX_KEY), (IDX_KEY, UNIQUE_FIELD_KEY), (IDX_KEY,))


def test_biosample_study_lookup_request_names_malformed_idxs():
    """Tests the case where values under key idx include ones that are not
    positive whole numbers, have a leading zero, or are too long for an idx: the
    refusal names each such value and only those, so the longest allowed idx is
    not named."""
    longest = "9" * 18
    too_long = "1" + "0" * 18
    with pytest.raises(ValidationError) as exc_info:
        BiosampleStudyLookupRequest.model_validate(
            {"key": IDX_KEY, "values": ["812", longest, "0", "01", "abc", "-1", too_long]}
        )
    messages = [error["msg"] for error in exc_info.value.errors()]
    expected = [
        f"Value error, idx values must match {LOOKUP_IDX_PATTERN}: ['0', '01', 'abc', '-1', '{too_long}']"  # noqa: E501
    ]
    assert messages == expected


def test_biosample_study_lookup_request_checks_tube_ids_too():
    """Tests the case where the study-scoped request keys on matrix_tube_id: the
    tube-id rule applies to it as to the system-wide lookup."""
    with pytest.raises(ValidationError):
        BiosampleStudyLookupRequest.model_validate({"key": "matrix_tube_id", "values": ["abc"]})


@pytest.mark.parametrize(
    ("body", "accepted"),
    [
        ({"key": UNIQUE_FIELD_KEY, "unique_field_display_name": "sample_id"}, True),
        ({"key": UNIQUE_FIELD_KEY}, False),
        ({"key": "biosample_accession", "unique_field_display_name": "sample_id"}, False),
    ],
    ids=["unique-field-named", "unique-field-unnamed", "other-key-named"],
)
def test_biosample_study_lookup_request_unique_field_display_name(body, accepted):
    """Tests the case where unique_field_display_name is given or left out:
    the unique_field kind needs it, and every other kind refuses it."""
    full_body = {**body, "values": ["S-1"]}
    try:
        BiosampleStudyLookupRequest.model_validate(full_body)
        outcome = True
    except ValidationError:
        outcome = False

    assert outcome is accepted


def test_biosample_lookup_request_names_malformed_tube_ids():
    """Tests the case where values under key matrix_tube_id include malformed
    tube ids: the refusal names each malformed value and only those."""
    with pytest.raises(ValidationError) as exc_info:
        BiosampleLookupRequest.model_validate(
            {"key": "matrix_tube_id", "values": ["0123456789", "abc", "12"]}
        )
    messages = [error["msg"] for error in exc_info.value.errors()]
    expected = [
        f"Value error, matrix_tube_id values must match {MATRIX_TUBE_ID_PATTERN}: ['abc', '12']"
    ]
    assert messages == expected


def test_biosample_lookup_request_strips_padded_tube_ids():
    """Tests the case where values under key matrix_tube_id carry stray outer
    whitespace: they are stripped before the tube-id check, so a padded tube id
    is accepted as its unpadded spelling."""
    request = BiosampleLookupRequest.model_validate(
        {"key": "matrix_tube_id", "values": [" 0123456789", "0123456780 "]}
    )
    expected = BiosampleLookupRequest(key="matrix_tube_id", values=["0123456789", "0123456780"])
    assert request == expected


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (EXPORT_ENTITY_ID, "QB1"),
        (IDX_KEY, "812"),
        ("biosample_accession", "SAMN1"),
        ("ena_sample_accession", "ERS1"),
        ("matrix_tube_id", "0123456789"),
    ],
)
def test_biosample_bulk_link_request_accepts_each_key(key, value):
    """Tests the case where a bulk link names each identifier kind it accepts,
    with a well-formed value: the body is accepted as sent."""
    body = {"key": key, "values": [value]}

    request = BiosampleBulkLinkRequest.model_validate(body)

    assert request.model_dump() == body


@pytest.mark.parametrize(
    ("key", "values", "expected_message"),
    [
        (
            IDX_KEY,
            ["812", "0", "abc"],
            f"Value error, idx values must match {LOOKUP_IDX_PATTERN}: ['0', 'abc']",
        ),
        (
            "matrix_tube_id",
            ["0123456789", "12"],
            f"Value error, matrix_tube_id values must match {MATRIX_TUBE_ID_PATTERN}: ['12']",
        ),
    ],
    ids=["idx", "matrix_tube_id"],
)
def test_biosample_bulk_link_request_names_malformed_values(key, values, expected_message):
    """Tests the case where values under a key with a required shape include
    malformed ones: the refusal names each malformed value and only those."""
    with pytest.raises(ValidationError) as exc_info:
        BiosampleBulkLinkRequest.model_validate({"key": key, "values": values})

    messages = [error["msg"] for error in exc_info.value.errors()]
    assert messages == [expected_message]


@pytest.mark.parametrize(
    "body",
    [
        {"key": UNIQUE_FIELD_KEY, "values": ["S-1"]},
        {"key": EXPORT_ENTITY_ID, "values": []},
        {"key": EXPORT_ENTITY_ID, "values": [" "]},
        {"key": EXPORT_ENTITY_ID, "values": ["QB1"], "return_key": IDX_KEY},
    ],
    ids=["unique-field-key", "no-values", "blank-value", "extra-field"],
)
def test_biosample_bulk_link_request_refuses_bad_body(body):
    """Tests the case where the body names a kind that depends on a study, sends
    no values or a blank one, or carries a field the request does not have: it
    is refused."""
    with pytest.raises(ValidationError):
        BiosampleBulkLinkRequest.model_validate(body)


def test_biosample_bulk_link_request_cap():
    """Tests the case where a bulk link carries exactly
    BIOSAMPLE_BULK_LINK_MAX_VALUES values (accepted) and one more (refused)."""
    at_cap = [f"{i + 1}" for i in range(BIOSAMPLE_BULK_LINK_MAX_VALUES)]
    at_cap_body = {"key": IDX_KEY, "values": at_cap}
    accepted = BiosampleBulkLinkRequest.model_validate(at_cap_body)
    assert accepted.model_dump() == at_cap_body

    over_cap_body = {"key": IDX_KEY, "values": [*at_cap, f"{len(at_cap) + 1}"]}
    with pytest.raises(ValidationError):
        BiosampleBulkLinkRequest.model_validate(over_cap_body)


def test_check_no_repeats():
    """Tests the case where a list holds no repeat and where it holds several: the
    first passes, and the second is refused naming each repeated value once, in the
    order of its first appearance."""
    check_no_repeats(["a", "b", "c"], field="things")
    with pytest.raises(ValueError) as exc_info:
        check_no_repeats(["b", "a", "b", "c", "a", "b"], field="things")

    assert str(exc_info.value) == "things must not repeat: ['b', 'a']"


def test_biosample_bulk_link_request_refuses_repeats():
    """Tests the case where a bulk link repeats a value, once exactly and once with
    padding that stripping removes: the refusal names each repeated value."""
    with pytest.raises(ValidationError) as exc_info:
        BiosampleBulkLinkRequest.model_validate(
            {"key": EXPORT_ENTITY_ID, "values": ["QB1", "QB2", "QB1", " QB2 "]}
        )

    messages = [error["msg"] for error in exc_info.value.errors()]
    assert messages == ["Value error, values must not repeat: ['QB1', 'QB2']"]


@pytest.mark.parametrize(
    ("names", "expected"),
    [
        (["a", "b"], []),
        (["a", " a", "b", "b "], ["a", "b"]),
        (["a", "a"], ["a"]),
    ],
    ids=["distinct", "padding", "exact-repeat"],
)
def test_names_colliding_on_strip(names, expected):
    """Tests the case where names are distinct, differ only in padding, or
    repeat exactly: each stripped form claimed more than once is returned,
    sorted."""
    assert models_module.names_colliding_on_strip(names) == expected


def test_biosample_attribute_fields_are_import_request_fields():
    """Tests the case where the model's fields are compared with the constant:
    every field the caller may set directly is in the constant, and nothing
    else is."""
    non_attribute_fields = {
        "owner_idx",
        "owner_biosample_id_field_name",
        "owner_biosample_id_value",
        "metadata",
        "global_internal_names",
    }
    attribute_fields = set(models_module.BiosampleImportRequest.model_fields) - non_attribute_fields
    assert set(models_module.BIOSAMPLE_ATTRIBUTE_FIELDS) == attribute_fields


@pytest.mark.parametrize(
    ("model_name", "other_kwargs"),
    [
        ("SequencedSampleCreateRequest", _SEQUENCED_SAMPLE_CREATE_KWARGS),
        ("SequencedSamplePatchRequest", {}),
    ],
)
@pytest.mark.parametrize("value", ["SRX123", "SAMEA1", "PRJEB11419", "ERP001", "ERR-A", "run1"])
def test_ena_run_accession_refuses_other_kinds(model_name, other_kwargs, value):
    """Tests the case where `ena_run_accession` is given an experiment, sample or
    study accession, or text of no accession form: the request is refused, naming
    the value, rather than stored for a later download to expand."""
    model_cls = getattr(models_module, model_name)
    with pytest.raises(ValidationError, match=f"'{value}' is not a run accession"):
        model_cls(**{**other_kwargs, "ena_run_accession": value})


@pytest.mark.parametrize(
    ("model_name", "other_kwargs"),
    [
        ("SequencedSampleCreateRequest", _SEQUENCED_SAMPLE_CREATE_KWARGS),
        ("SequencedSamplePatchRequest", {}),
    ],
)
@pytest.mark.parametrize("value", ["ERR1234567", "SRR001", "DRR42", " ERR7 "])
def test_ena_run_accession_accepts_run_accessions(model_name, other_kwargs, value):
    model_cls = getattr(models_module, model_name)
    built = model_cls(**{**other_kwargs, "ena_run_accession": value})
    assert built.ena_run_accession == value.strip()
