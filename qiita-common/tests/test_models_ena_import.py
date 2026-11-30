"""Tests for the batch ENA-import wire models (`models.ena_import`).

Pure Pydantic coverage: request validation and the response/status shapes the
`/ena-import-batch` route returns. No DB, no HTTP.
"""

import pytest
from pydantic import ValidationError


def test_batch_import_request_defaults():
    from qiita_common.models.ena_import import BatchImportRequest

    req = BatchImportRequest(accessions=["PRJEB1234"])
    assert req.accessions == ["PRJEB1234"]


def test_batch_import_request_accepts_multiple_accessions():
    from qiita_common.models.ena_import import BatchImportRequest

    req = BatchImportRequest(accessions=["PRJEB1234", "PRJNA5678"])
    assert req.accessions == ["PRJEB1234", "PRJNA5678"]


@pytest.mark.parametrize("unknown_field", ["backend", "source"])
def test_batch_import_request_rejects_unknown_fields(unknown_field):
    """Every *Request model in this repo pins extra="forbid", so a field the
    model does not declare fails loud rather than being silently dropped.
    `backend` and `source` are the two this PR removed, so they are the useful
    cases to pin."""
    from qiita_common.models.ena_import import BatchImportRequest

    with pytest.raises(ValidationError):
        BatchImportRequest(accessions=["PRJEB1234"], **{unknown_field: "whatever"})


def test_batch_import_request_rejects_empty_accessions():
    from qiita_common.models.ena_import import BatchImportRequest

    with pytest.raises(ValidationError):
        BatchImportRequest(accessions=[])


def test_batch_item_state_values():
    from qiita_common.models.ena_import import BatchItemState

    assert {s.value for s in BatchItemState} == {
        "pending",
        "resolving",
        "registered",
        "downloading",
        "done",
        "completed_partial",
        "failed",
    }


def test_batch_import_item_defaults():
    from qiita_common.models.ena_import import BatchImportItem, BatchItemState

    item = BatchImportItem(idx=1, ena_study_accession="PRJEB1234", state=BatchItemState.PENDING)
    assert item.study_idx is None
    assert item.failure_reason is None
    assert item.download_work_ticket_idxs == []


def test_batch_import_response_shape():
    from qiita_common.models.ena_import import (
        BatchImportItem,
        BatchImportResponse,
        BatchItemState,
    )

    resp = BatchImportResponse(
        ena_import_batch_idx=1,
        items=[
            BatchImportItem(idx=1, ena_study_accession="PRJEB1234", state=BatchItemState.PENDING)
        ],
    )
    assert resp.ena_import_batch_idx == 1
    assert resp.items[0].ena_study_accession == "PRJEB1234"


def test_terminal_batch_item_states_matches_enum_order():
    from qiita_common.models.ena_import import TERMINAL_BATCH_ITEM_STATES, BatchItemState

    assert TERMINAL_BATCH_ITEM_STATES == (
        BatchItemState.DONE.value,
        BatchItemState.COMPLETED_PARTIAL.value,
        BatchItemState.FAILED.value,
    )


def test_batch_import_status_shape():
    from qiita_common.models.ena_import import (
        BatchImportItem,
        BatchImportStatus,
        BatchItemState,
    )

    status = BatchImportStatus(
        ena_import_batch_idx=1,
        items=[
            BatchImportItem(
                idx=1,
                ena_study_accession="PRJEB1234",
                state=BatchItemState.DONE,
                study_idx=25000,
                download_work_ticket_idxs=[7, 8],
            )
        ],
    )
    assert status.items[0].state == BatchItemState.DONE
    assert status.items[0].download_work_ticket_idxs == [7, 8]


def test_batch_import_item_ungrouped_run_list_round_trips():
    from qiita_common.models.ena_import import BatchImportItem, BatchItemState

    item = BatchImportItem(
        idx=3,
        ena_study_accession=None,
        requested_run_accessions=["ERR1", "ERR2"],
        state=BatchItemState.PENDING,
    )
    assert BatchImportItem.model_validate_json(item.model_dump_json()) == item


def test_batch_import_item_whole_study_has_no_run_list():
    from qiita_common.models.ena_import import BatchImportItem, BatchItemState

    item = BatchImportItem(idx=1, ena_study_accession="PRJEB1", state=BatchItemState.PENDING)
    assert item.requested_run_accessions is None


def test_failed_run_outcome_carries_its_failure_type():
    from qiita_common.models import FailureType
    from qiita_common.models.ena_import import FailedRunOutcome

    failed = FailedRunOutcome(
        prep_sample_idx=10,
        ena_run_accession="ERR001",
        failure_reason="no sequence data found",
        failure_type=FailureType.PERMANENT,
    )
    assert FailedRunOutcome.model_validate_json(failed.model_dump_json()) == failed


def test_run_outcome_carries_failure_type_when_set():
    from qiita_common.models import FailureType
    from qiita_common.models.ena_import import EnaRunImportOutcome

    outcome = EnaRunImportOutcome(
        run_accession="ERR001",
        status="download_failed",
        failure_reason="no sequence data found",
        failure_type=FailureType.PERMANENT,
    )
    assert outcome.failure_type == FailureType.PERMANENT
    assert EnaRunImportOutcome(run_accession="ERR002", status="registered").failure_type is None


def test_batch_import_list_response_round_trips():
    from qiita_common.models import BatchImportListResponse, BatchItemState
    from qiita_common.models.ena_import import BatchImportSummary

    summary = BatchImportSummary(
        ena_import_batch_idx=3,
        submitted_by_principal_idx=7,
        created_at="2026-11-04T10:00:00Z",
        item_state_counts={state: 0 for state in BatchItemState},
    )
    resp = BatchImportListResponse(batches=[summary], count=1, truncated=False)
    assert BatchImportListResponse.model_validate_json(resp.model_dump_json()) == resp


def test_batch_import_summary_rejects_unknown_state_key():
    from qiita_common.models.ena_import import BatchImportSummary

    with pytest.raises(ValidationError):
        BatchImportSummary(
            ena_import_batch_idx=3,
            submitted_by_principal_idx=7,
            created_at="2026-11-04T10:00:00Z",
            item_state_counts={"bogus": 1},
        )


def test_run_outcomes_parse_a_stored_and_a_failed_run_apart():
    """`run_outcomes` lists both kinds; each entry parses as the kind it is, so the
    persist step records a source for a stored run and a failure for a failed one."""
    from pydantic import TypeAdapter

    from qiita_common.models import FailureType
    from qiita_common.models.ena_import import (
        DownloadSource,
        FailedRunOutcome,
        IntegrityCheck,
        RunOutcome,
        StoredRunOutcome,
    )

    stored = StoredRunOutcome(
        prep_sample_idx=10,
        ena_run_accession="SRR001",
        download_source=DownloadSource.SRA,
        download_integrity_check=IntegrityCheck.PORTAL_COUNTS,
    )
    failed = FailedRunOutcome(
        prep_sample_idx=11,
        ena_run_accession="SRR002",
        failure_reason="no source had it",
        failure_type=FailureType.PERMANENT,
    )
    adapter = TypeAdapter(list[RunOutcome])
    parsed = adapter.validate_json(adapter.dump_json([stored, failed]))
    assert parsed == [stored, failed]
    assert [type(p) for p in parsed] == [StoredRunOutcome, FailedRunOutcome]


@pytest.mark.parametrize(
    "extra",
    [{"failure_reason": "x"}, {"download_source": "sra", "download_integrity_check": "fastq_md5"}],
    ids=["stored-with-a-failure", "failed-with-a-source"],
)
def test_a_run_outcome_cannot_be_both_stored_and_failed(extra):
    """A run is stored or failed, never both: an entry carrying the other kind's
    fields is refused instead of parsing as one and dropping the rest."""
    from pydantic import TypeAdapter

    from qiita_common.models.ena_import import RunOutcome

    base = (
        {"download_source": "sra", "download_integrity_check": "portal_counts"}
        if "failure_reason" in extra
        else {"failure_reason": "boom", "failure_type": "permanent"}
    )
    entry = {"prep_sample_idx": 1, "ena_run_accession": "SRR001", **base, **extra}
    with pytest.raises(ValidationError):
        TypeAdapter(RunOutcome).validate_python(entry)


def test_download_sources_default_to_sra_then_ena():
    from qiita_common.models.ena_import import DEFAULT_DOWNLOAD_SOURCES, DownloadSource

    assert DEFAULT_DOWNLOAD_SOURCES == (DownloadSource.SRA, DownloadSource.ENA)


def test_run_import_outcome_names_its_download_source_when_set():
    from qiita_common.models.ena_import import (
        DownloadSource,
        EnaRunImportOutcome,
        IntegrityCheck,
    )

    outcome = EnaRunImportOutcome(
        run_accession="SRR001",
        status="registered",
        download_source=DownloadSource.SRA,
        download_integrity_check=IntegrityCheck.SRA_CHECKSUMS,
    )
    assert EnaRunImportOutcome.model_validate_json(outcome.model_dump_json()) == outcome
    bare = EnaRunImportOutcome(run_accession="ERR002", status="registered")
    assert (bare.download_source, bare.download_integrity_check) == (None, None)
