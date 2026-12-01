"""Native download-and-store step of the `download-ena-study` workflow: fetch a
sequenced_pool's reads from NCBI's SRA or from ENA into the DuckLake `read` table,
once. The archive-fetch analog of `ingest_reads`.

Each run is fetched from the first source in `download_source` that has it (default SRA,
then ENA): from SRA, miint's `read_sra` over the run's public `.sra` object
(`sra_run_url`); from ENA, `read_ena_sequences` over its FASTQs. Run metadata stays on
ENA either way. A run SRA cannot supply falls back to the next source: no object, a kind
`read_sra` refuses (cSRA, SRA Lite, consensus databases, unknown encodings), damage, a
transient error that outlasted httpfs's retries (`MIINT_HTTP_RETRY_SETTINGS`), no reads,
or spot and base counts that disagree with the ENA Portal's (`_check_portal_counts`);
`_is_sra_supply_error` says which raised errors those are, and a run the Portal has no
record of is refused before its object is read (`_no_portal_record`). Each stored run is
listed in `run_outcomes` with its source and the check its reads passed
(`IntegrityCheck`), kept beside its durable copy (`compute_read_source_path`) so a
ticket retry that skips the run still reports it. Recorded before the run's read
numbering is minted, it also keeps a retry of the ticket on the source the run's reads
were numbered from (`_ReadSource`). A failed run's reason gives each source's answer.

For every `(prep_sample_idx, ena_run_accession)` in the runner-staged
`ena_run_map.parquet` roster, fetch that run's reads, mint a contiguous
`sequence_idx` range from the control plane, and write them as `read.parquet` —
the same mint-then-sort-and-assign pipeline as `ingest_reads` (`..read_staging`).
Two-write-target and idempotent/re-runnable semantics are identical too.

A run whose fetch fails permanently (a 404, a format error, no sequence data, zero
reads) does not fail the pool when another run was stored: it is listed in the
`run_outcomes` JSON for `persist-ena-run-outcomes` and the rest land. Any
transient failure fails the step so the ticket retries; on its last attempt
(`final_attempt`) the stored runs land and the transient failures are listed too. Any
unrecognized error (OOM, local staging), or no run stored, fails the step.

Gotchas specific to the SRA source:
- `read_sra` reads the object by byte range through httpfs, one request at a time
  per run (docs/duckdb-miint.md, `read_sra`). What its checks cover, and what each
  `IntegrityCheck` adds, is on `IntegrityCheck`.
- The Portal's counts are read before the object, and a failure to read them is the
  Portal's, not SRA's: it fails the run as an ENA failure would, without falling back,
  since ENA's FASTQs are found through the same Portal.
- `MIINT_ENA_PORTAL_URL_BASE` set (`MIINT_ENA_PORTAL_URL_BASE_VAR`) means miint's ENA reads
  go to a stand-in whose local copy is meant to win, so SRA is skipped. The check reads
  the job's own environment, where miint reads it, so it fires exactly where miint's
  ENA reads go to the stand-in.

Gotchas specific to the ENA source:
- md5 verification is miint's, not this job's: `read_ena_sequences`'s
  `verify_md5` defaults to true
  (https://the-miint.github.io/duckdb-miint/insdc_ena/) and a single-run scan
  raises `duckdb.IOException` naming the md5 mismatch, which
  `_classify_ena_fetch_error` classifies retriable (a truncated transfer and a
  bad digest are indistinguishable; `max_retries` bounds it per ticket).
- One DuckDB connection per run, each its own in-memory database, so
  `apply_duckdb_settings` gives every concurrent run its own per-slot memory limit
  and threads, and each run gets its own DuckDB HTTP retry quota (see
  `MIINT_HTTP_RETRY_SETTINGS`): one run's dropped connections do not spend another's.
- A run miint could not read raises. A scan of one run raises on a failed open
  with the server's own error, and on a mid-stream failure as "every run failed"
  (duckdb-miint#312; https://the-miint.github.io/duckdb-miint/insdc_ena/). A scan
  of several runs skips one that fails and returns the rest, so `execute` refuses
  a roster accession that is not a run: `read_ena_sequences` would expand an
  experiment, sample or study accession to every run under it.
  `_classify_ena_fetch_error` classifies the raised `duckdb.Error`, and a 404 is
  permanent there. A clean 0-row result fails the run BAD_INPUT: an ENA run never
  legitimately has zero reads, unlike a demux well.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
from pathlib import Path

import duckdb
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from qiita_common.api_paths import compute_read_source_path, compute_reads_staging_path
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.duckdb_miint import MIINT_ENA_PORTAL_URL_BASE_VAR
from qiita_common.ena_accession import (
    RUN_ACCESSION_FORM,
    InvalidEnaAccessionError,
    validate_run_accession,
)
from qiita_common.http_status import is_transient_error_text, is_transient_http_status
from qiita_common.models import FailureType, WorkTicketFailureStage
from qiita_common.models.ena_import import (
    DEFAULT_DOWNLOAD_SOURCES,
    MAX_ENA_DOWNLOAD_RUN_CONCURRENCY,
    SRA_BUCKET_URL,
    DownloadSource,
    FailedRunOutcome,
    IntegrityCheck,
    StoredRunOutcome,
)
from qiita_common.parquet import validate_parquet_path

from ..cp_client import make_cp_client
from ..miint import (
    PARQUET_OPTS_INTERMEDIATE,
    apply_duckdb_settings,
    duckdb_tmp_dir,
    open_miint_conn,
)
from ..read_staging import hardlink, per_slot_caps, read_roster_parquet, write_sorted_reads
from ..sequence_range_retry import mint_or_reuse_sequence_range, range_minted_by

# Hard-coded (not derived from the YAML) so a rename diverging from the
# `- step: ingest_ena_reads` entry fails loudly at BackendFailure attribution.
YAML_STEP_NAME = "ingest_ena_reads"

RUN_OUTCOMES_FILENAME = "run_outcomes.json"

# The status `read_sra` writes into a fetch error's text (`_is_unavailable`), until it
# keeps `status_code` (duckdb-miint#511).
_HTTP_STATUS_IN_TEXT = re.compile(r"\(HTTP (\d{1,3})\b")

# Default per-run fan-out (network-bound); `Inputs.run_concurrency` overrides it.
# Per-slot DuckDB caps come from `per_slot_caps`; the two _DUCKDB_* values are
# the off-SLURM (test/local) per-slot fallback.
_CONCURRENCY = 4
_DUCKDB_MEMORY_GB = 7
_DUCKDB_THREADS = 2

# Caps on a failure reason, which lands in a DB column and an email; the step row keeps
# only a prefix of it (the control plane's `runner/_dispatch.py` cuts it).
_REASON_FULL_RUNS = 3
_REASON_LISTED_ITEMS = 20

# Prefix of the transient-fetch reason; the live e2e test keys its skip on it.
TRANSIENT_FETCH_ERROR_TEXT = "transient fetch error"

_PERMANENT_ERROR_MARKERS = ("malformed", "invalid fastq", "no sequence data")
# ENA's own words when it answers a search with HTTP 200 but stops writing the
# results; miint quotes them when the answer survives its retries
# (duckdb-miint#310).
_ENA_INCOMPLETE_ANSWER_MARKER = "not all results may have been written"
# miint's error for a scan of one run that failed mid-stream.
_EVERY_RUN_FAILED_MARKER = "every run failed"
# miint's wording for a gzip that ends early, whichever transport read it; it also covers a
# response that isn't gzip at all (duckdb-miint#460).
_GZIP_TRUNCATED_MARKER = "gzip stream truncated before end marker"
# The reason for a run whose data is partial (`_classify_ena_fetch_error`).
_PARTIAL_RUN_TEXT = "its data is partial; refusing to register an incomplete read set"
_MID_STREAM_RERUN_HINT = (
    "a re-run recovers a dropped connection, but damaged data in the file fails the same "
    "way each time (miint's insdc_ena docs)"
)


class Inputs(BaseModel):
    """Typed input contract for ingest_ena_reads.

    `ena_run_map` is the runner-staged Parquet roster `(prep_sample_idx BIGINT,
    ena_run_accession VARCHAR)` from a live Postgres query. `reads_staging_root`
    is the scratch root durable per-prep_sample `read.parquet` copies hang under (via
    `compute_reads_staging_path`). `download_method` defaults to 'http', the only
    transport this environment supports, for ENA. `download_source` is the order the
    sources are tried in; the runner passes it as a comma-joined string (`sra,ena`).
    `sequenced_pool_idx` / `sequencing_run_idx` / `work_ticket_idx` are
    framework-injected scope scalars. `final_attempt` is True only on the ticket's last
    attempt."""

    ena_run_map: Path
    reads_staging_root: Path
    download_method: str = "http"
    download_source: tuple[DownloadSource, ...] = Field(DEFAULT_DOWNLOAD_SOURCES, min_length=1)
    run_concurrency: int = Field(_CONCURRENCY, ge=1, le=MAX_ENA_DOWNLOAD_RUN_CONCURRENCY)
    sequenced_pool_idx: int
    sequencing_run_idx: int
    work_ticket_idx: int
    final_attempt: bool = False

    @field_validator("download_source", mode="before")
    @classmethod
    def _split_and_refuse_repeats(cls, value: object) -> object:
        """Split the runner's comma-joined string; refuse a source named twice."""
        if isinstance(value, str):
            value = value.split(",") if value else []
        if isinstance(value, list | tuple) and len(set(value)) != len(value):
            raise ValueError(f"download_source names a source twice: {value}")
        return value


class _ReadSource(BaseModel):
    """What `compute_read_source_path` holds for a run: its outcome, and the ticket
    that recorded it.

    Written before the run's read numbering is minted, so that once it is, a retry of
    the same ticket asks only `outcome.reads_source` (`_pinned_source`): the numbering
    covers that source's count, and another source's copy of the run can hold a
    different number of reads (docs/runbooks/ena-import.md, "Which reads a run
    stores"), which `mint_or_reuse_sequence_range` refuses. A record another ticket
    wrote does not limit which sources this ticket asks: whether this ticket may number
    the run is the control plane's call. Written whole (`_write_read_source`), like the
    durable copy."""

    model_config = ConfigDict(extra="forbid")

    work_ticket_idx: int
    outcome: StoredRunOutcome


def _read_read_source(source_file: Path, prep_sample_idx: int) -> _ReadSource:
    """Parse the run's record. Raises ValueError naming the file when it is not one
    this step wrote: it is written whole, so something else changed it."""
    try:
        return _ReadSource.model_validate_json(source_file.read_bytes())
    except ValidationError as exc:
        raise ValueError(
            f"prep_sample {prep_sample_idx}: {source_file} is not a record of where its "
            f"reads came from ({exc.error_count()} error(s)); this step writes it whole, so "
            "something else changed it"
        ) from exc


def _write_read_source(source_file: Path, record: _ReadSource) -> None:
    """Write the record through a temporary file and a rename, so a kill mid-write
    leaves no partial record for a retry to read."""
    partial = source_file.with_name(source_file.name + ".partial")
    try:
        partial.write_text(record.model_dump_json())
        os.replace(partial, source_file)
    finally:
        partial.unlink(missing_ok=True)


async def _pinned_source(
    http: object, source_file: Path, prep_sample_idx: int, work_ticket_idx: int
) -> DownloadSource | None:
    """The source an earlier attempt of this ticket numbered the run from: its record,
    when this ticket also minted the run's range. A record with no such range (the
    attempt died before or at the mint) pins nothing."""
    if not source_file.exists():
        return None
    recorded = _read_read_source(source_file, prep_sample_idx)
    if recorded.work_ticket_idx != work_ticket_idx:
        return None
    if not await range_minted_by(http, prep_sample_idx, work_ticket_idx, step_name=YAML_STEP_NAME):
        return None
    return recorded.outcome.reads_source


def _pinned_failure(failure: BackendFailure, pinned: DownloadSource) -> BackendFailure:
    """`failure`, its reason saying why no other source was asked."""
    return BackendFailure(
        kind=failure.kind,
        stage=failure.stage,
        step_name=failure.step_name,
        reason=(
            f"{failure.reason} (only {pinned.name} was asked: an earlier attempt of this "
            "ticket numbered the run's reads from its copy)"
        ),
    )


class _RunFetchFailure(Exception):
    """A run's fetch failure; `failure` is its classification."""

    def __init__(self, failure: BackendFailure) -> None:
        super().__init__(failure.reason)
        self.failure = failure


class _SourceRefused(Exception):
    """A source answered, but with reads this step will not store from it (counts that
    disagree with the Portal); the message says why."""


def sra_run_url(run_accession: str) -> str:
    """The public `.sra` object of `run_accession` in NCBI's bucket (`SRA_BUCKET_URL`):
    `read_sra` takes a path, not a run accession (duckdb-miint#510)."""
    return f"{SRA_BUCKET_URL}/sra/{run_accession}/{run_accession}"


def _check_portal_counts(
    run_accession: str,
    portal: tuple[int | None, int | None],
    spots: int,
    paired: int,
    bases: int,
) -> IntegrityCheck:
    """Compare a run read from SRA against the Portal's `(read_count, base_count)`.

    No counts to compare when the Portal reports no reads for the run (an NCBI run ENA
    lacks, such as SRR32306058): `SRA_CHECKSUMS`. Otherwise the bases must be equal and
    `read_count` must be the spot count, or, for a run with pairs, the read count: ENA
    counts reads for some paired runs submitted to it (ERR13302205: `read_count`
    216,058, NCBI's 108,029 spots, equal bases). Then `PORTAL_COUNTS`. Raises
    `_SourceRefused` on a disagreement."""
    read_count, base_count = portal
    if not read_count:
        return IntegrityCheck.SRA_CHECKSUMS
    if base_count == bases and read_count in {spots, spots + paired}:
        return IntegrityCheck.PORTAL_COUNTS
    raise _SourceRefused(
        f"SRA run {run_accession}: {spots} spots ({paired} paired) and {bases} bases, but "
        f"the ENA Portal reports read_count {read_count} and base_count {base_count}"
    )


def _no_portal_record(run_accession: str) -> _SourceRefused:
    """SRA's refusal of a run the Portal has no record of: the run was registered from
    the Portal, so its SRA copy cannot be checked and is not read."""
    return _SourceRefused(
        f"SRA run {run_accession}: the ENA Portal has no record of it, so its SRA copy was not read"
    )


def _portal_counts(run_accession: str) -> tuple[int | None, int | None] | None:
    """The ENA Portal's `(read_count, base_count)` for the run, or None when it has no
    record of it, on a connection of its own. Raises `duckdb.Error` when the Portal
    cannot be read."""
    with open_miint_conn() as conn:
        return conn.execute(
            "SELECT read_count, base_count "
            "FROM read_ena(?, fields => 'run_accession,read_count,base_count')",
            [run_accession],
        ).fetchone()


def _stage_run_reads_sra(
    run_accession: str,
    intermediate_path: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
) -> tuple[int, int, int]:
    """Read one run's `.sra` object via `read_sra` into the intermediate Parquet, the
    same six columns as `_stage_run_reads`, on a connection of its own. Returns the
    spot (row) count, how many of them are pairs, and their bases, for
    `_check_portal_counts`. Raises `duckdb.Error` (see `_is_sra_supply_error`)."""
    intermediate = validate_parquet_path(intermediate_path)
    with open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
        conn.execute(
            "COPY ( SELECT sequence_index, read_id, sequence1, qual1, sequence2, qual2 "
            "FROM read_sra(?) ) "
            f"TO '{intermediate}' ({PARQUET_OPTS_INTERMEDIATE})",
            [sra_run_url(run_accession)],
        )
        spots, paired, bases = conn.execute(
            "SELECT count(*), count(sequence2), "
            "coalesce(sum(length(sequence1) + coalesce(length(sequence2), 0)), 0) "
            f"FROM read_parquet('{intermediate}')"
        ).fetchone()
    return int(spots), int(paired), int(bases)


def _stage_run_reads(
    run_accession: str,
    download_method: str,
    intermediate_path: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
) -> int:
    """Fetch one ENA run's reads via `read_ena_sequences` into a transient
    intermediate Parquet at `intermediate_path`, on a connection of its own (see
    module docstring). Returns the row count.

    The explicit 6-column projection drops the `comment`/`*_accession` columns
    the caller already knows from the roster/scope.

    Raises `duckdb.Error` on a transport/format failure (caller classifies via
    `_classify_ena_fetch_error`)."""
    intermediate = validate_parquet_path(intermediate_path)
    with open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
        (count,) = conn.execute(
            "COPY ( SELECT sequence_index, read_id, sequence1, qual1, sequence2, qual2 "
            "FROM read_ena_sequences(?, download_method => ?) ) "
            f"TO '{intermediate}' ({PARQUET_OPTS_INTERMEDIATE})",
            [run_accession, download_method],
        ).fetchone()
    return int(count)


def _is_unavailable(exc: BaseException) -> bool:
    """True for a network-shaped error, or a transient or zero HTTP status; status 0
    means no usable HTTP status, so it retries. httpfs and miint's ENA client raise
    duckdb.HTTPException with the status in `status_code`; `read_sra` keeps it only in
    its error text (duckdb-miint#511; docs/duckdb-miint.md, `read_sra`), so the text
    is read when the attribute is absent."""
    status = getattr(exc, "status_code", None)
    if status is None and (match := _HTTP_STATUS_IN_TEXT.search(str(exc))):
        status = int(match.group(1))
    return is_transient_error_text(str(exc)) or (
        status is not None and (status == 0 or is_transient_http_status(status))
    )


def _ena_failure_or_raise(run_accession: str, exc: duckdb.Error) -> BackendFailure:
    """`_classify_ena_fetch_error`'s failure for a recognized ENA failure (retriable, or
    a recognized bad run); re-raises anything else as the job's own failure."""
    failure = _classify_ena_fetch_error(run_accession, exc, step_name=YAML_STEP_NAME)
    if not (failure.transient or _is_permanent_fetch_error(exc)):
        raise exc
    return failure


def _classify_ena_fetch_error(
    run_accession: str, exc: duckdb.Error, *, step_name: str
) -> BackendFailure:
    """Classify a raised `duckdb.Error` from ENA: `_stage_run_reads`, or the Portal
    read `_portal_counts` makes. Retriable: a
    network-shaped error, a transient or zero HTTP status, ENA's incomplete answer,
    a mid-stream failure, an md5 mismatch, a truncated gzip. Anything else is BAD_INPUT, which
    `_is_permanent_fetch_error` then narrows to the recognized bad runs."""
    text = str(exc).lower()
    # A run that broke mid-download: its data is partial, which is not the same
    # as ENA being unreachable, so the reason does not carry
    # TRANSIENT_FETCH_ERROR_TEXT. Checked first, because miint's message ends
    # with the transfer's own error, which may carry a network word.
    if _EVERY_RUN_FAILED_MARKER in text:
        return BackendFailure(
            kind=FailureKind.EXTERNAL_FETCH_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=(
                f"ENA run {run_accession} broke mid-download -- {_PARTIAL_RUN_TEXT}; "
                f"{_MID_STREAM_RERUN_HINT} ({type(exc).__name__}): {exc}"
            ),
        )
    if _is_unavailable(exc) or _ENA_INCOMPLETE_ANSWER_MARKER in text:
        return BackendFailure(
            kind=FailureKind.EXTERNAL_FETCH_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=(
                f"ENA run {run_accession}: {TRANSIENT_FETCH_ERROR_TEXT} "
                f"({type(exc).__name__}): {exc}"
            ),
        )
    # miint raises the same error for a truncated transfer and for bytes that
    # genuinely disagree with ENA's digest
    # (https://the-miint.github.io/duckdb-miint/insdc_ena/): retry, bounded per ticket.
    if "md5" in text:
        return BackendFailure(
            kind=FailureKind.EXTERNAL_FETCH_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=(
                f"ENA run {run_accession}: downloaded bytes don't match ENA's "
                f"declared fastq_md5; miint cannot tell a truncated transfer from a "
                f"bad digest. If it keeps failing, "
                f"compare the run's fastq_md5 in the ENA Portal API against the "
                f"value reported here ({type(exc).__name__}): {exc}"
            ),
        )
    if _GZIP_TRUNCATED_MARKER in text:
        return BackendFailure(
            kind=FailureKind.EXTERNAL_FETCH_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=(
                f"ENA run {run_accession}: gzip ended before its end marker (download "
                f"incomplete, or ENA serves no file at that URL). If it keeps failing, "
                f"check the run's file on ENA ({type(exc).__name__}): {exc}"
            ),
        )
    return BackendFailure(
        kind=FailureKind.BAD_INPUT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=step_name,
        reason=f"ENA run {run_accession}: fetch failed ({type(exc).__name__}): {exc}",
    )


def _is_sra_supply_error(run_accession: str, exc: Exception) -> bool:
    """True when `exc` says SRA could not supply the run, so the next source is asked:
    counts that disagree (`_SourceRefused`), or a refusal or fetch failure `read_sra`
    raised for the run, whose text starts `read_sra: <run>` (docs/duckdb-miint.md,
    `read_sra`). Anything else, a local disk error or out of memory among them, is the
    job's own failure."""
    if isinstance(exc, _SourceRefused):
        return True
    return isinstance(exc, duckdb.IOException | duckdb.InvalidInputException) and (
        f"read_sra: {run_accession}" in str(exc)
    )


def _classify_sra_fetch_error(
    run_accession: str, exc: duckdb.Error | _SourceRefused, *, step_name: str
) -> BackendFailure:
    """Classify why SRA could not supply a run. Retriable: `_is_unavailable`, which a
    later attempt may outlast. Anything else (no object, a refused kind, damage, counts
    that disagree) is BAD_INPUT."""
    text = str(exc)
    if _is_unavailable(exc):
        return BackendFailure(
            kind=FailureKind.EXTERNAL_FETCH_TRANSIENT,
            stage=WorkTicketFailureStage.STEP_RUN,
            step_name=step_name,
            reason=(
                f"SRA run {run_accession}: {TRANSIENT_FETCH_ERROR_TEXT} "
                f"({type(exc).__name__}): {exc}"
            ),
        )
    detail = text if isinstance(exc, _SourceRefused) else f"({type(exc).__name__}): {exc}"
    return BackendFailure(
        kind=FailureKind.BAD_INPUT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=step_name,
        reason=detail if detail.startswith("SRA run") else f"SRA run {run_accession}: {detail}",
    )


def _zero_reads_failure(source: DownloadSource, run_accession: str, prep_sample_idx: int):
    """A run that came back with no reads: anomalous for an archived run (unlike a
    legitimately empty demux well), so it is that source's failure, never stored."""
    return BackendFailure(
        kind=FailureKind.BAD_INPUT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=YAML_STEP_NAME,
        reason=(
            f"{source.name} run {run_accession} (prep_sample {prep_sample_idx}) "
            "produced zero reads -- refusing to silently register an empty read set"
        ),
    )


def _combine_sources(
    run_accession: str, failed: list[tuple[DownloadSource, BackendFailure]]
) -> BackendFailure:
    """One failure for a run every source failed: retriable when any source's failure
    was (that source may serve it on a later attempt), and a reason giving each
    source's answer in the order they were asked."""
    if len(failed) == 1:
        return failed[0][1]
    lead = next((f for _, f in failed if f.transient), failed[-1][1])
    reason = f"run {run_accession}: no source supplied it -- " + "; ".join(
        f.reason for _, f in failed
    )
    return BackendFailure(kind=lead.kind, stage=lead.stage, step_name=lead.step_name, reason=reason)


def _sources_to_try(requested: tuple[DownloadSource, ...]) -> tuple[DownloadSource, ...]:
    """`requested`, less SRA under `MIINT_ENA_PORTAL_URL_BASE_VAR`. Raises when that leaves
    no source."""
    if not os.environ.get(MIINT_ENA_PORTAL_URL_BASE_VAR):
        return requested
    sources = tuple(s for s in requested if s is not DownloadSource.SRA)
    if not sources:
        raise ValueError(
            f"{MIINT_ENA_PORTAL_URL_BASE_VAR} is set, so SRA is skipped for ENA's stand-in, and "
            f"download_source names no other source: {','.join(requested)}"
        )
    return sources


def _is_scannable_run(accession: str) -> bool:
    """True when the roster's `accession` is one run accession exactly as stored: the
    scan takes the stored value, so a padded one is not scannable."""
    try:
        return validate_run_accession(accession) == accession
    except InvalidEnaAccessionError:
        return False


def _is_permanent_fetch_error(exc: duckdb.Error) -> bool:
    """True for a raised error naming a bad run: a 404, a format error, no data."""
    text = str(exc).lower()
    return getattr(exc, "status_code", None) == 404 or any(
        marker in text for marker in _PERMANENT_ERROR_MARKERS
    )


def _capped_join(items: list[str]) -> str:
    """The first `_REASON_LISTED_ITEMS` of `items`, comma-joined, ending ", …" when
    there are more."""
    more = ", …" if len(items) > _REASON_LISTED_ITEMS else ""
    return ", ".join(items[:_REASON_LISTED_ITEMS]) + more


def _combine_failures(failed: list[tuple[str, BackendFailure]]) -> BackendFailure:
    """One failure for the step from `(run_accession, failure)` pairs: a transient
    outcome wins so the ticket retries before landing. The reason gives the first
    few runs in full (transient ones first) and only lists the rest."""
    if len(failed) == 1:
        return failed[0][1]
    ordered = sorted(failed, key=lambda pair: not pair[1].transient)
    lead = ordered[0][1]
    reason = f"{len(failed)} runs failed: " + " | ".join(
        f.reason for _, f in ordered[:_REASON_FULL_RUNS]
    )
    rest = [acc for acc, _ in ordered[_REASON_FULL_RUNS:]]
    if rest:
        reason += f" | and {len(rest)} more failed runs: {_capped_join(rest)}"
    return BackendFailure(kind=lead.kind, stage=lead.stage, step_name=lead.step_name, reason=reason)


async def execute(inputs: Inputs, workspace: Path) -> dict[str, Path]:
    """Download every pool run's reads, up to `inputs.run_concurrency` at once. See the
    module docstring for the per-run pipeline and fail-loud checks."""
    roster = read_roster_parquet(
        inputs.ena_run_map, value_column="ena_run_accession", roster_name="ena_run_map"
    )
    refused = sorted((psi, acc) for psi, acc in roster if not _is_scannable_run(acc))
    if refused:
        raise ValueError(
            f"{len(refused)} sequenced_sample(s) of this pool carry an ena_run_accession "
            f"that is not exactly one run accession ({RUN_ACCESSION_FORM}, with no "
            "surrounding whitespace); a scan of an experiment, sample or study accession "
            "would cover every run under it. Refused: "
            + _capped_join([f"prep_sample {psi}: {acc!r}" for psi, acc in refused])
        )

    sources = _sources_to_try(inputs.download_source)

    workspace.mkdir(parents=True, exist_ok=True)
    # register-files maps the `read/` subdir's part files -> the `read` table.
    register_dir = workspace / "read"
    register_dir.mkdir(parents=True, exist_ok=True)

    memory_gb, threads = per_slot_caps(
        inputs.run_concurrency, threads=_DUCKDB_THREADS, fallback_memory_gb=_DUCKDB_MEMORY_GB
    )
    print(
        f"{YAML_STEP_NAME}: {len(roster)} runs, run_concurrency={inputs.run_concurrency} "
        f"({memory_gb} GB, {threads} threads per slot), sources {','.join(sources)}",
        file=sys.stderr,
    )
    sem = asyncio.Semaphore(inputs.run_concurrency)

    async def _fetch(
        prep_sample_idx: int,
        run_accession: str,
        intermediate: Path,
        run_tmp: Path,
        run_sources: tuple[DownloadSource, ...],
    ) -> tuple[int, DownloadSource, IntegrityCheck]:
        """Stage the run's reads from the first of `run_sources` that supplies them.
        Raises `_RunFetchFailure` when none does, and an unrecognized error as is."""
        failed: list[tuple[DownloadSource, BackendFailure]] = []
        for source in run_sources:
            if source is DownloadSource.SRA:
                try:
                    portal = await asyncio.to_thread(_portal_counts, run_accession)
                except duckdb.Error as exc:
                    failure = _ena_failure_or_raise(run_accession, exc)
                    # The Portal's failure, not SRA's: no fallback (module docstring).
                    raise _RunFetchFailure(
                        _combine_sources(run_accession, [*failed, (source, failure)])
                    ) from exc
                if portal is None:
                    failed.append(
                        (
                            source,
                            _classify_sra_fetch_error(
                                run_accession,
                                _no_portal_record(run_accession),
                                step_name=YAML_STEP_NAME,
                            ),
                        )
                    )
                    continue
            try:
                if source is DownloadSource.SRA:
                    count, paired, bases = await asyncio.to_thread(
                        _stage_run_reads_sra,
                        run_accession,
                        intermediate,
                        run_tmp,
                        memory_gb,
                        threads,
                    )
                    check = (
                        _check_portal_counts(run_accession, portal, count, paired, bases)
                        if count
                        else IntegrityCheck.SRA_CHECKSUMS
                    )
                else:
                    count = await asyncio.to_thread(
                        _stage_run_reads,
                        run_accession,
                        inputs.download_method,
                        intermediate,
                        run_tmp,
                        memory_gb,
                        threads,
                    )
                    check = IntegrityCheck.FASTQ_MD5
            except (duckdb.Error, _SourceRefused) as exc:
                if source is DownloadSource.SRA:
                    if not _is_sra_supply_error(run_accession, exc):
                        raise
                    failure = _classify_sra_fetch_error(
                        run_accession, exc, step_name=YAML_STEP_NAME
                    )
                else:
                    failure = _ena_failure_or_raise(run_accession, exc)
                failed.append((source, failure))
                continue
            if count == 0:
                failed.append((source, _zero_reads_failure(source, run_accession, prep_sample_idx)))
                continue
            return count, source, check
        raise _RunFetchFailure(_combine_sources(run_accession, failed))

    async def _process_run(
        http: object, prep_sample_idx: int, run_accession: str
    ) -> StoredRunOutcome | None:
        """Store one run's reads. Returns its source and check, or None for a run an
        earlier attempt stored without recording them; raises on any failure — unlike
        `ingest_reads`, an archived run has no legitimate "empty" outcome."""
        async with sem:
            durable = compute_reads_staging_path(inputs.reads_staging_root, prep_sample_idx)
            part = register_dir / f"{prep_sample_idx}.parquet"
            source_file = compute_read_source_path(inputs.reads_staging_root, prep_sample_idx)

            # Idempotent fast path: reads already stored on a prior attempt.
            # Re-create the register hardlink (the prior workspace is gone).
            if durable.exists():
                hardlink(durable, part)
                if not source_file.exists():
                    return None
                return _read_read_source(source_file, prep_sample_idx).outcome

            durable.parent.mkdir(parents=True, exist_ok=True)
            intermediate = durable.parent / "_intermediate_reads.parquet"
            # Per-run temp dir so concurrent slots never collide on spill.
            run_tmp = duckdb_tmp / str(prep_sample_idx)
            run_tmp.mkdir(parents=True, exist_ok=True)
            pinned = await _pinned_source(
                http, source_file, prep_sample_idx, inputs.work_ticket_idx
            )
            try:
                try:
                    count, source, check = await _fetch(
                        prep_sample_idx,
                        run_accession,
                        intermediate,
                        run_tmp,
                        (pinned,) if pinned else sources,
                    )
                except _RunFetchFailure as exc:
                    if pinned is None:
                        raise
                    raise _RunFetchFailure(_pinned_failure(exc.failure, pinned)) from exc
                stored = StoredRunOutcome(
                    prep_sample_idx=prep_sample_idx,
                    ena_run_accession=run_accession,
                    reads_source=source,
                    download_integrity_check=check,
                )
                # Before the mint (`_ReadSource`), so also before the durable copy is
                # published: a published copy always has it.
                _write_read_source(
                    source_file, _ReadSource(work_ticket_idx=inputs.work_ticket_idx, outcome=stored)
                )

                sequence_idx_start = await mint_or_reuse_sequence_range(
                    http,
                    prep_sample_idx,
                    count,
                    work_ticket_idx=inputs.work_ticket_idx,
                    step_name=YAML_STEP_NAME,
                )
                print(
                    f"{YAML_STEP_NAME}: sorting {run_accession} (prep_sample {prep_sample_idx}): "
                    f"{count} reads from {source.name} ({memory_gb} GB, {threads} threads)",
                    file=sys.stderr,
                )
                await asyncio.to_thread(
                    write_sorted_reads,
                    intermediate,
                    prep_sample_idx,
                    sequence_idx_start,
                    durable,
                    run_tmp,
                    memory_gb,
                    threads,
                )
            finally:
                intermediate.unlink(missing_ok=True)
            hardlink(durable, part)
            return stored

    with duckdb_tmp_dir(workspace) as duckdb_tmp:
        async with make_cp_client() as http:
            outcomes = await asyncio.gather(
                *(_process_run(http, psi, acc) for psi, acc in roster),
                return_exceptions=True,
            )

    fetch_failures = [
        (psi, acc, o.failure)
        for (psi, acc), o in zip(roster, outcomes, strict=True)
        if isinstance(o, _RunFetchFailure)
    ]
    combined = (
        _combine_failures([(acc, f) for _, acc, f in fetch_failures]) if fetch_failures else None
    )
    # Runs that already completed only wrote their own durable copy, which is harmless.
    if combined is not None and combined.transient and not inputs.final_attempt:
        raise combined
    for outcome in outcomes:
        if isinstance(outcome, BaseException) and not isinstance(outcome, _RunFetchFailure):
            raise outcome
    if combined is not None and len(fetch_failures) == len(roster):
        raise combined

    run_outcomes = workspace / RUN_OUTCOMES_FILENAME
    stored = [o for o in outcomes if isinstance(o, StoredRunOutcome)]
    failed = [
        FailedRunOutcome(
            prep_sample_idx=psi,
            ena_run_accession=acc,
            failure_reason=f.reason,
            failure_type=(FailureType.RETRIABLE if f.transient else FailureType.PERMANENT),
        )
        for psi, acc, f in fetch_failures
    ]
    run_outcomes.write_text(json.dumps([o.model_dump(mode="json") for o in [*stored, *failed]]))
    # register-files loads the workspace's `read/` parts into the `read` table.
    return {"read_staging_dir": workspace, "run_outcomes": run_outcomes}
