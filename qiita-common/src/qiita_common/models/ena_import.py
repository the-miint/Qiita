"""Wire models for the batch multi-study ENA import driver.

`POST /api/v1/ena-import-batch` accepts a list of accessions
(`BatchImportRequest`) and returns a handle immediately (`BatchImportResponse`);
`GET /api/v1/ena-import-batch/{idx}` (`BatchImportStatus`) polls per-item
progress and `GET /api/v1/ena-import-batch` (`BatchImportListResponse`) lists batches.

The persisted `BatchItemState` values mirror the `qiita.ena_import_batch_item.state`
CHECK constraint — TEXT/CHECK, not a Postgres ENUM, same carve-out as `UploadStatus` /
`ReferenceStatus`; see CLAUDE.md "Enum parity". Keep both sides in sync by hand.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from qiita_common.models.work_ticket import FailureType

# Upper bound of `run_concurrency` on `download-ena-study`; its YAML `maximum` must match.
MAX_ENA_DOWNLOAD_RUN_CONCURRENCY = 8


class BatchItemState(StrEnum):
    """Per-item lifecycle within one ena_import_batch.

    pending -> resolving -> registered -> downloading -> done, with `failed`
    reachable from any non-terminal step. `done` and `completed_partial` are
    display states `fetch_batch_status` rolls up; the batch driver never writes them.
    """

    PENDING = "pending"
    RESOLVING = "resolving"
    REGISTERED = "registered"
    DOWNLOADING = "downloading"
    DONE = "done"
    COMPLETED_PARTIAL = "completed_partial"
    FAILED = "failed"


# Stored states of an item whose import may still write into the study it names:
# the startup reconcile re-drives these, and a study delete refuses while one
# names the study. `downloading` is not among them: its writes into the study are
# done, and the download tickets it waits on are work tickets.
RUNNING_BATCH_ITEM_STATES: tuple[str, ...] = (
    BatchItemState.PENDING.value,
    BatchItemState.RESOLVING.value,
    BatchItemState.REGISTERED.value,
)


# Named beside BatchItemState, mirroring TERMINAL_WORK_TICKET_STATES, so a
# watch loop imports a shared tuple instead of a private per-caller copy.
TERMINAL_BATCH_ITEM_STATES: tuple[str, ...] = (
    BatchItemState.DONE.value,
    BatchItemState.COMPLETED_PARTIAL.value,
    BatchItemState.FAILED.value,
)


class BatchImportRequest(BaseModel):
    """Body for `POST /api/v1/ena-import-batch`.

    `accessions`: ENA study or run accessions, mixed. A study imports whole; runs
    are grouped by their study and import only those runs. The transport each spawned
    ticket uses is the download job's to choose.
    """

    model_config = ConfigDict(extra="forbid")

    accessions: list[str] = Field(min_length=1)


class DownloadSource(StrEnum):
    """A source of a run's reads: NCBI's SRA object or ENA's FASTQs. A ticket's
    `download_source` is the order they are tried in; a stored run's `reads_source` is
    the one its reads came from. The values are the CHECK on
    `qiita.sequenced_sample.reads_source` (TEXT/CHECK, not a Postgres ENUM; see
    CLAUDE.md "Enum parity")."""

    SRA = "sra"
    ENA = "ena"


# The order `ingest_ena_reads` tries the sources in when a ticket names none.
DEFAULT_DOWNLOAD_SOURCES: tuple[DownloadSource, ...] = (DownloadSource.SRA, DownloadSource.ENA)

# NCBI's public copy of the SRA on AWS Open Data, which `read_ncbi_sra_sequences` reads
# runs from (miint's `miint_sra_run_url` default), and the host the `sra-from-compute`
# probe asks about.
SRA_BUCKET_URL = "https://sra-pub-run-odp.s3.amazonaws.com"


class IntegrityCheck(StrEnum):
    """The check a stored run's reads passed, or that one was skipped. The values are
    the CHECK on `qiita.sequenced_sample.download_integrity_check`.

    - `fastq_md5`: from ENA, each FASTQ checked against ENA's `fastq_md5` by miint, and
      the run's spot and base counts against the Portal's `read_count` / `base_count`
      when it reports them and the copy is compared (`_is_uncompared_ena_copy` in
      `jobs/ingest_ena_reads.py` says which is not). It
      does not record whether counts were compared. A run stored before
      `fastq_md5_skipped` existed, or under a miint build before duckdb-miint#536 (which
      added the warning that value is read from), has `fastq_md5` even if a FASTQ went unchecked.
    - `fastq_md5_skipped`: from ENA, as `fastq_md5`, except that miint read at least one
      of the run's FASTQs without checking its md5, as `miint_warnings()` reported. Most
      often ENA lists no `fastq_md5` for the file; miint's docs list the other cases
      under `verify_md5` at https://the-miint.github.io/duckdb-miint/insdc_ena/. The
      run's other files may have been checked; the run counts as unchecked. The copy
      that `_is_uncompared_ena_copy` names is never stored with this value.
    - `portal_counts`: from SRA, the run's spot and base counts equal to the ENA
      Portal's `read_count` / `base_count`, on top of the checksums miint's SRA reader
      verifies;
      the spot count alone where the Portal reports no `base_count` (0 or none).
    - `sra_checksums`: from SRA, only the checksums miint's SRA reader verifies, because the
      Portal reports no reads for the run.

    `fastq_md5` and `fastq_md5_skipped` go only with ENA as the source, the other two
    only with SRA; the `sequenced_sample_reads_source_pair` CHECK refuses any other
    pairing.

    miint's SRA reader (`read_ncbi_sra_sequences`) verifies
    every checksum the object stores, but not every column stores one, so some damage
    goes undetected; SRA objects carry no digest that maps to `fastq_md5`
    (https://the-miint.github.io/duckdb-miint/reading/, `read_sra`, "Behavior";
    https://the-miint.github.io/duckdb-miint/internals/sra-reader/).
    """

    FASTQ_MD5 = "fastq_md5"
    FASTQ_MD5_SKIPPED = "fastq_md5_skipped"
    PORTAL_COUNTS = "portal_counts"
    SRA_CHECKSUMS = "sra_checksums"


class EnaRunImportOutcome(BaseModel):
    """One ENA run's registration outcome within a batch item, surfaced on
    `GET /api/v1/ena-import-batch/{idx}`.

    `status` is the `EnaRunRegistrationStatus` value (`registered` /
    `skipped_already_present` / `excluded` / `failed` / `unsupported` /
    `flagged_unavailable` / `download_failed`). `failure_reason` is set on every
    status but the first two; `failure_type` only on `download_failed`.
    `metadata_warnings`: harmonization gaps on the biosample this run created.
    """

    run_accession: str
    status: str
    failure_reason: str | None = None
    failure_type: FailureType | None = None
    metadata_warnings: list[str] = Field(default_factory=list)
    # Where a stored run's reads came from, and the check they passed or skipped; null until
    # the run's reads are stored, and for runs stored before sources were recorded.
    reads_source: DownloadSource | None = None
    download_integrity_check: IntegrityCheck | None = None


class FailedRunOutcome(BaseModel):
    """One run `ingest_ena_reads` could not store, as listed in its `run_outcomes`
    output for `persist-ena-run-outcomes`."""

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: int
    ena_run_accession: str
    failure_reason: str
    failure_type: FailureType


class StoredRunOutcome(BaseModel):
    """One run `ingest_ena_reads` stored, as listed in its `run_outcomes` output: the
    source its reads came from and the check they passed or skipped."""

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: int
    ena_run_accession: str
    reads_source: DownloadSource
    download_integrity_check: IntegrityCheck


# One entry of `run_outcomes`. Both kinds forbid extra fields, so an entry parses as
# exactly one of them.
RunOutcome = StoredRunOutcome | FailedRunOutcome


class BatchImportItem(BaseModel):
    """One item's current state within a batch: a whole study, or a list of runs.

    `ena_study_accession` is null only on a run-list item not grouped by study;
    `requested_run_accessions` is null for a whole-study item.
    """

    idx: int
    ena_study_accession: str | None
    requested_run_accessions: list[str] | None = None
    state: BatchItemState
    study_idx: int | None = None
    failure_reason: str | None = None
    download_work_ticket_idxs: list[int] = Field(default_factory=list)
    # Per-run registration outcomes for this item's study, populated once
    # register_ena_study runs (so an operator sees per-run failures, not just
    # the rolled-up item state). Empty until then.
    ena_runs: list[EnaRunImportOutcome] = Field(default_factory=list)


class BatchImportResponse(BaseModel):
    """Returned by `POST /api/v1/ena-import-batch` with HTTP 202: the batch handle
    plus every item at its just-created `pending` state."""

    ena_import_batch_idx: int
    items: list[BatchImportItem]


class BatchImportStatus(BaseModel):
    """Returned by `GET /api/v1/ena-import-batch/{idx}` — the current,
    rolled-up per-item state."""

    ena_import_batch_idx: int
    items: list[BatchImportItem]


ENA_IMPORT_BATCH_LIST_DEFAULT_LIMIT = 20
ENA_IMPORT_BATCH_LIST_MAX_LIMIT = 100


class BatchImportSummary(BaseModel):
    """One batch in the list view: how many of its items are in each rolled-up state."""

    ena_import_batch_idx: int
    created_at: AwareDatetime
    item_state_counts: dict[BatchItemState, Annotated[int, Field(ge=0)]]


class BatchImportListResponse(BaseModel):
    """Returned by `GET /api/v1/ena-import-batch`, newest first. `truncated` is
    True when more batches matched than `limit`."""

    batches: list[BatchImportSummary]
    count: Annotated[int, Field(ge=0)]
    truncated: bool
