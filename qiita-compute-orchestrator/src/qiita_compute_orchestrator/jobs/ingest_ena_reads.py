"""Native download-and-store step of the `download-ena-study` workflow: fetch a
sequenced_pool's reads from NCBI's SRA or from ENA into the DuckLake `read` table,
once. The archive-fetch analog of `ingest_reads`.

Each run is fetched from the first source in `download_source` that has it (default SRA,
then ENA): from SRA, miint's `read_ncbi_sra_sequences` by run accession; from ENA,
`read_ena_sequences` over its FASTQs. A run is stored all paired or all single-end,
from either source (`_stores_pairs_only`), and the staged reads are checked against the
ENA Portal's counts (`_check_portal_counts`). Run metadata stays on ENA. A run SRA
cannot supply falls back to the next source: no object, a kind
`read_ncbi_sra_sequences` refuses (cSRA, SRA Lite, consensus databases, unknown
encodings), damage, a transient error that outlasted httpfs's retries
(`MIINT_HTTP_RETRY_SETTINGS`), no reads, or spot and base counts that disagree with the
ENA Portal's (`_check_portal_counts`); `_is_sra_supply_error` says which raised errors
those are, and a run the Portal has no record of, answers for with rows that
disagree, or gives a layout other than PAIRED or SINGLE, is refused by both sources
before either is read (`_no_portal_record`, `_portal_rows_disagree`,
`_checked_layout`). Each stored run is listed in `run_outcomes` with its source and
the check that its reads passed or skipped (`IntegrityCheck`), kept beside its durable
copy (`compute_read_source_path`) so a ticket retry that skips the run still reports
it. Recorded before the run's read numbering is minted, it also keeps a retry of the
ticket on the source the run's reads were numbered from (`_ReadSource`).
A failed run's reason gives each source's answer.

For every `(prep_sample_idx, ena_run_accession)` in the runner-staged
`ena_run_map.parquet` roster, fetch that run's reads, mint a contiguous
`sequence_idx` range from the control plane, and write them as sorted parts —
the same mint-then-sort-and-assign pipeline as `ingest_reads` (`..read_staging`).
Two-write-target and idempotent/re-runnable semantics are identical too.

A run whose fetch fails permanently (a 404, a format error, a FASTQ URL that does not
serve gzip, no sequence data, zero reads, zero read pairs) does not fail the pool when
another run was stored: it is listed in the `run_outcomes` JSON for
`persist-ena-run-outcomes` and the rest land. Any
transient failure fails the step so the ticket retries; on its last attempt
(`final_attempt`) the stored runs land and the transient failures are listed too. Any
unrecognized error (OOM, local staging), or no run stored, fails the step.

Gotchas specific to the SRA source:
- What `read_ncbi_sra_sequences`'s checks cover, and what each `IntegrityCheck` adds,
  is on `IntegrityCheck`.
- `MIINT_ENA_PORTAL_URL_BASE` set (`MIINT_ENA_PORTAL_URL_BASE_VAR`) means miint's ENA reads
  go to a stand-in whose local copy is meant to win, so SRA is skipped. The check reads
  the job's own environment, where miint reads it, so it fires exactly where miint's
  ENA reads go to the stand-in.

The Portal's record of each run is read once per attempt, in one read for every run still
to fetch, before any run is fetched (`_portal_runs`). A failure to read it fails each run
still to fetch as an ENA failure would, without falling back: ENA's FASTQs are found through the
same Portal.

Gotchas specific to the ENA source:
- md5 verification is miint's: `read_ena_sequences`'s `verify_md5` defaults to true
  (https://the-miint.github.io/duckdb-miint/insdc_ena/) and a single-run scan
  raises `duckdb.IOException` naming the md5 mismatch, which
  `_classify_ena_fetch_error` classifies retriable (a truncated transfer and a
  bad digest are indistinguishable; `max_retries` bounds it per ticket). A file miint
  reads without the check is stored, and the run recorded `fastq_md5_skipped`
  (`_md5_skipped`), except in the copy that `_is_uncompared_ena_copy` names.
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
import sys
from pathlib import Path
from typing import NamedTuple

import duckdb
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from qiita_common.api_paths import compute_read_source_path, compute_reads_staging_path
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.duckdb_miint import MIINT_ENA_PORTAL_URL_BASE_VAR
from qiita_common.http_status import is_transient_error_text, is_transient_http_status
from qiita_common.insdc_accession import (
    RUN_ACCESSION_FORM,
    InvalidInsdcAccessionError,
    validate_run_accession,
)
from qiita_common.models import FailureType, WorkTicketFailureStage
from qiita_common.models.ena_import import (
    DEFAULT_DOWNLOAD_SOURCES,
    MAX_ENA_DOWNLOAD_RUN_CONCURRENCY,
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
    open_conn,
    open_miint_conn,
)
from ..publish import published
from ..read_staging import (
    Mates,
    link_read_parts,
    per_slot_caps,
    read_roster_parquet,
    write_read_parts,
)
from ..sequence_range_retry import (
    mint_or_reuse_sequence_range,
    range_refusal,
    read_sequence_range,
)

# Hard-coded (not derived from the YAML) so a rename diverging from the
# `- step: ingest_ena_reads` entry fails loudly at BackendFailure attribution.
YAML_STEP_NAME = "ingest_ena_reads"

RUN_OUTCOMES_FILENAME = "run_outcomes.json"

# Default per-run fan-out (network-bound); `Inputs.run_concurrency` overrides it.
# Per-slot DuckDB caps come from `per_slot_caps`; the two _DUCKDB_* values are
# the off-SLURM (test/local) per-slot fallback.
_CONCURRENCY = 4
_DUCKDB_MEMORY_GB = 7
_DUCKDB_THREADS = 2
# DuckDB threads for the SRA read alone; the ENA read and the sort keep _DUCKDB_THREADS.
# At 1 and 2 threads miint's SRA reader fetches the same 2 MiB blocks of a large run again
# and again; at 4 and 8 it fetches about one per block (duckdb-miint#567, which suspects
# its block cache, sized from `threads`). Measured on DRR658782 (2.13 GB .sra) from a
# compute node, in this job's query shape (COPY to Parquet,
# preserve_insertion_order=false): at 2 threads, stopped after 180 s, 2648 range GETs
# over 223 distinct ranges, one range fetched 331 times; at 4, the whole run in 73 s with
# 1067 GETs. Slots reading SRA at once can then run more threads than the step's `cpu:`
# (16 on 8 at the defaults); the read's CPU use at 4 threads is not measured, and the
# sort, which is CPU-bound, stays within it. Each slot's
# memory is sized with headroom for these threads (`per_slot_caps`), so it is smaller
# than at 2 by their per-thread headroom. Removal once a miint with the fix is staged:
# see docs/duckdb-miint.md, "Open upstream gaps".
_SRA_DUCKDB_THREADS = 4

# Caps on a failure reason, which lands in a DB column and an email; the step row keeps
# only a prefix of it (the control plane's `runner/_dispatch.py` cuts it).
_REASON_FULL_RUNS = 3
_REASON_LISTED_ITEMS = 20

# Prefix of the transient-fetch reason; the live e2e test keys its skip on it.
TRANSIENT_FETCH_ERROR_TEXT = "transient fetch error"

# "is not gzip data": miint's stable marker for a FASTQ URL answered with a page or an
# empty body, which needs ENA's side to change
# (https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences).
_PERMANENT_ERROR_MARKERS = ("malformed", "invalid fastq", "no sequence data", "is not gzip data")
# ENA's own words when it answers a search with HTTP 200 but stops writing the
# results; miint quotes them when the answer survives its retries
# (duckdb-miint#310).
_ENA_INCOMPLETE_ANSWER_MARKER = "not all results may have been written"
# miint's words when the answer to a batched Portal search (two runs or more,
# duckdb-miint#509) holds a row whose run_accession was not searched for. Nothing in
# that answer is used, and the row cannot be pinned on any run that was searched, so no
# run is refused for it: like an incomplete answer, it is retriable for every run
# searched. miint does not check the answer to a one-run search; a stray row there is
# never read, since counts are looked up by the run that was searched.
_ENA_UNREQUESTED_RUN_MARKER = "matches no requested run"
# miint's error for a scan of one run that failed mid-stream.
_EVERY_RUN_FAILED_MARKER = "every run failed"
# miint's wording for a gzip that ends early, whichever transport read it.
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
    different number of reads (docs/runbooks/ena-import.md, "A retry keeps the source
    a run's reads were numbered from"), which `mint_or_reuse_sequence_range` refuses. A
    record another ticket wrote does not limit which sources this ticket asks: whether
    this ticket may number the run is the control plane's call. Written whole
    (`_write_read_source`), like the durable copy."""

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
    with published(source_file) as (partial,):
        partial.write_text(record.model_dump_json())


async def _pinned_source(
    http: object, source_file: Path, prep_sample_idx: int, work_ticket_idx: int
) -> DownloadSource | None:
    """The source an earlier attempt of this ticket numbered the run from, if one did.
    Raises the `BackendFailure` that `range_refusal` returns when this attempt may not reuse
    the run's numbering: another ticket minted it, or this ticket is no longer running.

    Asked before the run is fetched or its `read_source.json` written, so an attempt
    the mint would refuse neither downloads the run nor overwrites the record that the
    numbering ticket's re-drive is pinned by.

    With a range this ticket minted, a record of this ticket's names the source. No
    record at all means ENA: every attempt that can mint without writing a record first
    reads ENA only (one started before records were written). A record of another
    ticket's beside this ticket's range pins nothing: the one-in-flight-per-pool index
    keeps two tickets from running the run at once, so only an orphaned attempt leaves
    it, and the numbering guard then refuses a copy with another count. With no range
    minted for the run, nothing is pinned."""
    recorded = _read_read_source(source_file, prep_sample_idx) if source_file.exists() else None
    existing = await read_sequence_range(http, prep_sample_idx, step_name=YAML_STEP_NAME)
    if existing is None:
        return None
    refusal = range_refusal(existing, prep_sample_idx, work_ticket_idx, step_name=YAML_STEP_NAME)
    if refusal is not None:
        raise refusal
    if recorded is None:
        return DownloadSource.ENA
    if recorded.work_ticket_idx == work_ticket_idx:
        return recorded.outcome.reads_source
    return None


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
    """A source answered, but with reads this step will not store from it: counts that
    disagree with the Portal, or a Portal with no record of the run or with rows
    for it that disagree. The message names the run and says why."""


def _portal_read_counts(spots: int, paired: int) -> set[int]:
    """The Portal `read_count` values that agree with a run of `spots` spots, of which
    `paired` have a mate: the spot count or, for a run with pairs, the read count, since
    ENA counts reads for some paired runs submitted to it (ERR13302205: `read_count`
    216,058, NCBI's 108,029 spots, equal bases)."""
    return {spots, spots + paired}


def _check_portal_counts(
    source: DownloadSource,
    run_accession: str,
    portal: tuple[int | None, int | None],
    spots: int,
    paired: int,
    bases: int,
) -> bool:
    """Compare a run's staged reads, from either source, against the Portal's
    `(read_count, base_count)`. False when there is nothing to compare: the Portal
    reports no reads for the run (an NCBI run ENA lacks, such as SRR32306058).
    Otherwise True when both comparisons agree, and `_SourceRefused` when either does
    not. `read_count` must be one of `_portal_read_counts`. `base_count` must equal
    the bases, unless the Portal reports none (0 or missing, as for SRR18371024, whose
    `read_count` is 907,765); then only the read count is compared. A Portal with no
    record of the run refuses both sources before either is read (`_no_portal_record`)."""
    read_count, base_count = portal
    if not read_count:
        return False
    if (not base_count or base_count == bases) and read_count in _portal_read_counts(spots, paired):
        return True
    raise _SourceRefused(
        f"{source.name} run {run_accession}: {spots} spots ({paired} paired) and {bases} "
        f"bases, but the ENA Portal reports read_count {read_count} and base_count "
        f"{base_count}"
    )


def _intermediate_counts(intermediate_path: Path) -> tuple[int, int, int]:
    """The staged intermediate's spot (row) count, how many of them are pairs, and their
    bases, for `_check_portal_counts`."""
    intermediate = validate_parquet_path(intermediate_path)
    with open_conn() as conn:
        spots, paired, bases = conn.execute(
            "SELECT count(*), count(sequence2), "
            "coalesce(sum(length(sequence1) + coalesce(length(sequence2), 0)), 0) "
            f"FROM read_parquet('{intermediate}')"
        ).fetchone()
    return int(spots), int(paired), int(bases)


def _no_portal_record(source: DownloadSource, run_accession: str) -> _SourceRefused:
    """A source's refusal of a run the Portal has no record of: the run was registered
    from the Portal, and neither copy can be checked without it (SRA's counts are
    compared with it, ENA's files are found through it), so neither is read."""
    return _SourceRefused(
        f"{source.name} run {run_accession}: the ENA Portal has no record of it, so its "
        f"{source.name} copy was not read"
    )


class _PortalRun(NamedTuple):
    """The ENA Portal's record of a run: its counts, its `library_layout`, how many
    FASTQs its `fastq_ftp` lists, and for how many of the files miint reads it gives
    no digest to check (`_unchecked_fastqs`)."""

    read_count: int | None
    base_count: int | None
    library_layout: str | None
    fastq_files: int
    unchecked_fastqs: int


_PAIRED = "PAIRED"
_LAYOUTS = (_PAIRED, "SINGLE")


def _checked_layout(source: DownloadSource, run_accession: str, layout: str | None) -> str:
    """The run's Portal `library_layout`, one of `_LAYOUTS` exactly. Raises
    `_SourceRefused` for any other value, a different case included: the layout decides
    which reads are stored (`_stores_pairs_only`) and which files miint reads
    (https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences), so a value
    other than the two that the Portal gives is named rather than guessed at. miint
    compares the layout case-sensitively (probed 2026-12-18: a run whose layout is
    `paired` had only the first of its three files read), which its docs gain in
    duckdb-miint#595."""
    if layout in _LAYOUTS:
        return layout
    raise _SourceRefused(
        f"{source.name} run {run_accession}: the ENA Portal gives library_layout "
        f"{layout!r}, neither {' nor '.join(_LAYOUTS)}, so its {source.name} copy was not read"
    )


def _is_uncompared_ena_copy(source: DownloadSource, layout: str, portal: _PortalRun) -> bool:
    """Whether `source`'s copy of the run is stored without comparing it with the
    Portal's counts: ENA's copy of a PAIRED run whose Portal record lists more than two
    FASTQs. Such a copy is never compared.

    ENA's third file, `<run>.fastq.gz`, holds the run's unpaired spots. The Portal's
    `read_count` and `base_count` include them, but a PAIRED run stores only its pairs
    (`_stores_pairs_only`), and `read_ena_sequences` does not read that file (which
    files it reads: https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences).
    Reading it would download spots the run never keeps only to count them, so ENA's
    pairs have no count to be compared with. SRA's copy, which holds every spot, is
    compared, and is tried first by default. Such a copy whose md5s go unchecked is
    refused (`_unchecked_uncompared_copy`)."""
    return source is DownloadSource.ENA and layout == _PAIRED and portal.fastq_files > 2


def _unchecked_uncompared_copy(
    run_accession: str, portal: _PortalRun, unchecked: str, *, suggest_sra: bool
) -> _SourceRefused:
    """ENA's refusal of the copy that `_is_uncompared_ena_copy` names when its md5s go
    unchecked; `unchecked` says how. That copy's only check is miint's md5 of each
    file, which shows the files are the ones ENA published, not that they hold every
    pair: read without it, the copy would have no check at all. `execute` refuses the
    copy before any file is fetched when the Portal's record leaves a file miint reads
    without a digest to check (`_unchecked_fastqs`), and after the read when miint
    reports any other skip (`_md5_skipped`). `suggest_sra` adds the next step of naming
    SRA in the ticket."""
    next_step = (
        f" Adding {DownloadSource.SRA} to the ticket's download_source lets SRA's copy be "
        "tried; SRA's copy is compared with the Portal's counts."
        if suggest_sra
        else ""
    )
    return _SourceRefused(
        f"ENA run {run_accession}: the ENA Portal lists {portal.fastq_files} FASTQs for "
        f"this run. ENA's copy of the run's pairs "
        f"cannot be compared with the Portal's read and base counts, and {unchecked}. "
        f"ENA's copy was not stored.{next_step}"
    )


def _portal_rows_disagree(
    source: DownloadSource, run_accession: str, answers: list[_PortalRun]
) -> _SourceRefused:
    """A source's refusal of a run for which the Portal answers with differing rows: either
    could be the one its reads are checked against, and taking one would let the
    answer's row order decide, so neither is."""
    stated = "; ".join(
        f"read_count {a.read_count} and base_count {a.base_count}, "
        f"library_layout {a.library_layout}, {a.fastq_files} FASTQs, "
        f"no fastq_md5 digest for {a.unchecked_fastqs} of the files miint reads"
        for a in answers
    )
    return _SourceRefused(
        f"{source.name} run {run_accession}: the ENA Portal answers with rows that "
        f"disagree ({stated}), so its {source.name} copy was not read"
    )


def _portal_runs(run_accessions: list[str]) -> dict[str, list[_PortalRun]]:
    """The ENA Portal's distinct records of each of `run_accessions` it has a record of,
    by run accession, in one `read_ena` call, which miint searches in batches of runs
    (https://the-miint.github.io/duckdb-miint/insdc_ena/), on a connection of its own.
    Identical rows for a run are one answer; more than one answer is
    `_portal_rows_disagree`. Raises `duckdb.Error` when the Portal cannot be read."""
    with open_miint_conn() as conn:
        rows = conn.execute(
            "SELECT run_accession, read_count, base_count, library_layout, fastq_ftp, "
            "fastq_md5 FROM read_ena(?, "
            "fields => 'run_accession,read_count,base_count,library_layout,fastq_ftp,fastq_md5')",
            [run_accessions],
        ).fetchall()
    answers: dict[str, list[_PortalRun]] = {}
    for run, read_count, base_count, layout, fastq_ftp, fastq_md5 in rows:
        # miint drops an empty `fastq_ftp` entry, without dropping its digest.
        urls = [u for u in fastq_ftp or [] if u]
        answer = _PortalRun(
            read_count,
            base_count,
            layout,
            len(urls),
            _unchecked_fastqs(layout, urls, fastq_md5 or []),
        )
        run_answers = answers.setdefault(run, [])
        if answer not in run_answers:
            run_answers.append(answer)
    return answers


def _unchecked_fastqs(layout: str | None, urls: list[str], fastq_md5: list[str]) -> int:
    """For how many of the FASTQs `read_ena_sequences` reads of a run, of the `urls` the
    Portal's `fastq_ftp` lists, the run's `fastq_md5`, aligned with it by position, gives
    no digest to check. miint reads the first file, or the first two of a PAIRED run,
    after picking the `_1.fast`/`_2.fast` files of a PAIRED run listing more than two
    when exactly two match (https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences).
    It keeps the digests at their positions, checks none when they are not one per
    file kept, and otherwise skips each file whose digest is empty (stated in its docs
    by duckdb-miint#595). So an empty digest on the third FASTQ of a PAIRED run leaves
    both files it reads checked."""
    digests = list(fastq_md5)
    if layout == _PAIRED and len(urls) > 2:
        mates = [i for i, u in enumerate(urls) if "_1.fast" in u or "_2.fast" in u]
        if len(mates) == 2:
            urls = [urls[i] for i in mates]
            digests = [digests[i] for i in mates if i < len(digests)]
    read = urls[: 2 if layout == _PAIRED else 1]
    if len(digests) != len(urls):
        return len(read)
    return sum(1 for d in digests[: len(read)] if not d)


def _stores_pairs_only(library_layout: str, spots: int, paired: int) -> bool:
    """Whether a run stores only its pairs, of the `spots` its source returned, `paired`
    of them with a mate. Otherwise it stores every spot single-end, mates dropped.

    The rest of the system assumes a prep_sample is all single-end or all paired (a
    sharded alignment refuses a mixed batch), and SRA's `split_3` returns a run's
    unpaired spots beside its pairs, with `sequence2` NULL. A run the Portal calls
    PAIRED stores its pairs. A SINGLE run, the only other layout read
    (`_checked_layout`), stores them only when they outnumber its unpaired spots: the
    Portal calls some runs SINGLE whose FASTQs hold mostly pairs (SRR30783722; 85 of
    20,000 Illumina SINGLE runs made public since 2025-06-01 list three FASTQs, probed
    2026-12-16), and others SINGLE whose few pairs would leave most spots behind.
    Storing such a run single-end keeps every spot and the source's numbering."""
    if library_layout == _PAIRED:
        return True
    return paired > spots - paired


def _stage_run_reads_sra(
    run_accession: str,
    intermediate_path: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
) -> tuple[int, int, int]:
    """Read one run from SRA via `read_ncbi_sra_sequences` into the intermediate Parquet, the
    same six columns as `_stage_run_reads`, on a connection of its own. Returns the
    spot (row) count, how many of them are pairs, and their bases, for
    `_check_portal_counts`. Raises `duckdb.Error` (see `_is_sra_supply_error`)."""
    intermediate = validate_parquet_path(intermediate_path)
    with open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
        conn.execute(
            "COPY ( SELECT sequence_index, read_id, sequence1, qual1, sequence2, qual2 "
            "FROM read_ncbi_sra_sequences(?) ) "
            f"TO '{intermediate}' ({PARQUET_OPTS_INTERMEDIATE})",
            [run_accession],
        )
    return _intermediate_counts(intermediate_path)


def _stage_run_reads(
    run_accession: str,
    download_method: str,
    intermediate_path: Path,
    duckdb_tmp: Path,
    memory_gb: int,
    threads: int,
) -> bool:
    """Fetch one ENA run's reads into a transient intermediate Parquet at
    `intermediate_path`, on a connection of its own (see module docstring). Returns
    whether miint skipped the md5 check of any file it read (`_md5_skipped`). The
    explicit 6-column projection drops the `comment`/`*_accession` columns the caller
    already knows from the roster/scope. Raises `duckdb.Error` on a transport/format
    failure (caller classifies via `_classify_ena_fetch_error`)."""
    intermediate = validate_parquet_path(intermediate_path)
    with open_miint_conn() as conn:
        apply_duckdb_settings(conn, duckdb_tmp, memory_gb=memory_gb, threads=threads)
        conn.execute(
            "COPY ( SELECT sequence_index, read_id, sequence1, qual1, sequence2, qual2 "
            "FROM read_ena_sequences(?, download_method => ?) ) "
            f"TO '{intermediate}' ({PARQUET_OPTS_INTERMEDIATE})",
            [run_accession, download_method],
        )
        return _md5_skipped(conn, run_accession)


# The text miint writes to `miint_warnings()` for each file of a run that
# `read_ena_sequences` read without checking its md5, whatever the reason
# (https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences,
# `verify_md5`). The DuckDB settings that keep the row out of `miint_warnings()` are
# listed at https://the-miint.github.io/duckdb-miint/utilities/#miint_warnings; the
# job sets neither.
_MD5_SKIPPED_WARNING = "read_ena_sequences: WARNING: md5 verification skipped for run '{run}'"


def _md5_skipped(conn: duckdb.DuckDBPyConnection, run_accession: str) -> bool:
    """Whether `read_ena_sequences` read a file of `run_accession` on `conn` without
    checking its md5."""
    (found,) = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM miint_warnings() WHERE starts_with(message, ?))",
        [_MD5_SKIPPED_WARNING.format(run=run_accession)],
    ).fetchone()
    return bool(found)


def _is_unavailable(exc: BaseException) -> bool:
    """True for a network-shaped error, or a transient or zero HTTP status; status 0
    means no usable HTTP status, so it retries. httpfs, miint's ENA client and
    `read_ncbi_sra_sequences` raise duckdb.HTTPException with the status in `status_code`."""
    status = getattr(exc, "status_code", None)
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
    read `_portal_runs` makes. Retriable: a network-shaped error, a transient or
    zero HTTP status, ENA's incomplete answer, a Portal answer naming a run not searched
    for, a mid-stream failure, an md5 mismatch, a truncated gzip. Anything else is
    BAD_INPUT, which `_is_permanent_fetch_error` then narrows to the recognized bad
    runs."""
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
    if (
        _is_unavailable(exc)
        or _ENA_INCOMPLETE_ANSWER_MARKER in text
        or _ENA_UNREQUESTED_RUN_MARKER in text
    ):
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
                f"ENA run {run_accession}: gzip ended before its end marker "
                f"({type(exc).__name__}): {exc}"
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
    counts that disagree (`_SourceRefused`), or a refusal, fetch failure or damage
    `read_ncbi_sra_sequences` raised for the run, whose text names it
    `read_ncbi_sra_sequences: <run>: `
    (https://the-miint.github.io/duckdb-miint/insdc_ncbi/#read-sra-runs). Anything
    else, a local disk error or out of memory among them, is the job's own failure."""
    if isinstance(exc, _SourceRefused):
        return True
    return isinstance(exc, duckdb.IOException | duckdb.InvalidInputException) and (
        f"read_ncbi_sra_sequences: {run_accession}: " in str(exc)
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


def _refusal_failure(exc: _SourceRefused) -> BackendFailure:
    """A source's copy refused (`_SourceRefused`, whose message names the run and the
    source): BAD_INPUT."""
    return BackendFailure(
        kind=FailureKind.BAD_INPUT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=YAML_STEP_NAME,
        reason=str(exc),
    )


def _zero_reads_failure(
    source: DownloadSource, run_accession: str, prep_sample_idx: int, pairs_only: bool
):
    """A run that came back with nothing to store: anomalous for an archived run (unlike a
    legitimately empty demux well), so it is that source's failure, never stored."""
    reads = "read pairs" if pairs_only else "reads"
    return BackendFailure(
        kind=FailureKind.BAD_INPUT,
        stage=WorkTicketFailureStage.STEP_RUN,
        step_name=YAML_STEP_NAME,
        reason=(
            f"{source.name} run {run_accession} (prep_sample {prep_sample_idx}) "
            f"produced zero {reads} -- refusing to silently register an empty read set"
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
    except InvalidInsdcAccessionError:
        return False


def _is_permanent_fetch_error(exc: duckdb.Error) -> bool:
    """True for a raised error naming a bad run: a 404, a format error, no data, a
    response that is not gzip."""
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
    # Naming SRA helps only where `_sources_to_try` would keep it.
    suggest_sra = DownloadSource.SRA not in inputs.download_source and (
        DownloadSource.SRA in _sources_to_try((*inputs.download_source, DownloadSource.SRA))
    )

    workspace.mkdir(parents=True, exist_ok=True)
    # register-files maps the `read/` subdir's part files -> the `read` table.
    register_dir = workspace / "read"
    register_dir.mkdir(parents=True, exist_ok=True)

    # Memory is sized for the widest phase, the SRA read.
    memory_gb, sra_threads = per_slot_caps(
        inputs.run_concurrency, threads=_SRA_DUCKDB_THREADS, fallback_memory_gb=_DUCKDB_MEMORY_GB
    )
    threads = _DUCKDB_THREADS
    print(
        f"{YAML_STEP_NAME}: {len(roster)} runs, run_concurrency={inputs.run_concurrency} "
        f"({memory_gb} GB, {threads} threads per slot, {sra_threads} for an SRA read), "
        f"sources {','.join(sources)}",
        file=sys.stderr,
    )
    sem = asyncio.Semaphore(inputs.run_concurrency)

    # Read once for the runs still to fetch, before the fan-out, rather than once per run:
    # each Portal search can fail transiently, and a failed one fails the runs that it
    # named and retries the ticket, so fewer searches mean fewer lost attempts. Searched one
    # run at a time from the compute nodes (December 2026), a search took 0.6 to 220 s. A
    # run that an earlier attempt stored (`_process_run`'s fast path) needs no Portal record,
    # so it is not searched and no Portal error can fail it; with every run stored there is
    # no read. A recognized ENA failure is recorded against each run searched; any other
    # error fails the step here.
    to_fetch = [
        acc
        for psi, acc in roster
        if not compute_reads_staging_path(inputs.reads_staging_root, psi).exists()
    ]
    portal_runs: dict[str, list[_PortalRun]] = {}
    portal_failures: dict[str, BackendFailure] = {}
    if to_fetch:
        try:
            portal_runs = await asyncio.to_thread(_portal_runs, to_fetch)
        except duckdb.Error as exc:
            portal_failures = {acc: _ena_failure_or_raise(acc, exc) for acc in to_fetch}

    async def _fetch(
        prep_sample_idx: int,
        run_accession: str,
        intermediate: Path,
        run_tmp: Path,
        run_sources: tuple[DownloadSource, ...],
    ) -> tuple[int, DownloadSource, IntegrityCheck, Mates]:
        """Stage the run's reads from the first of `run_sources` that supplies them,
        each checked against the Portal's counts (`_check_portal_counts`). Returns the
        count to store, the source, its check, and the mates kept
        (`_stores_pairs_only`). Raises `_RunFetchFailure` when no source supplies the run, and
        an unrecognized error as is."""
        if run_accession in portal_failures:
            # The Portal's failure, not a source's: no fallback (module docstring).
            raise _RunFetchFailure(portal_failures[run_accession])
        answers = portal_runs.get(run_accession, [])
        failed: list[tuple[DownloadSource, BackendFailure]] = []
        for source in run_sources:
            if len(answers) != 1:
                refusal = (
                    _portal_rows_disagree(source, run_accession, answers)
                    if answers
                    else _no_portal_record(source, run_accession)
                )
                failed.append((source, _refusal_failure(refusal)))
                continue
            (portal,) = answers
            try:
                layout = _checked_layout(source, run_accession, portal.library_layout)
                uncompared = _is_uncompared_ena_copy(source, layout, portal)
                if uncompared and portal.unchecked_fastqs:
                    raise _unchecked_uncompared_copy(
                        run_accession,
                        portal,
                        f"the Portal gives no fastq_md5 digest for {portal.unchecked_fastqs} of "
                        "the files miint reads, which it would read without an md5 check",
                        suggest_sra=suggest_sra,
                    )
            except _SourceRefused as refusal:
                failed.append((source, _refusal_failure(refusal)))
                continue
            md5_skipped = False
            try:
                if source is DownloadSource.SRA:
                    spots, paired, bases = await asyncio.to_thread(
                        _stage_run_reads_sra,
                        run_accession,
                        intermediate,
                        run_tmp,
                        memory_gb,
                        sra_threads,
                    )
                else:
                    md5_skipped = await asyncio.to_thread(
                        _stage_run_reads,
                        run_accession,
                        inputs.download_method,
                        intermediate,
                        run_tmp,
                        memory_gb,
                        threads,
                    )
                    spots, paired, bases = await asyncio.to_thread(
                        _intermediate_counts, intermediate
                    )
                # A paired run with no pairs here, such as an ERR run that NCBI holds
                # unpaired (ERR10360961), falls back to the next source.
                pairs_only = _stores_pairs_only(layout, spots, paired)
                count = paired if pairs_only else spots
                if count == 0:
                    failed.append(
                        (
                            source,
                            _zero_reads_failure(source, run_accession, prep_sample_idx, pairs_only),
                        )
                    )
                    continue
                if uncompared and md5_skipped:
                    raise _unchecked_uncompared_copy(
                        run_accession,
                        portal,
                        "miint read at least one of the run's files without an md5 check",
                        suggest_sra=suggest_sra,
                    )
                compared = False
                if not uncompared:
                    compared = _check_portal_counts(
                        source,
                        run_accession,
                        (portal.read_count, portal.base_count),
                        spots,
                        paired,
                        bases,
                    )
            except (duckdb.Error, _SourceRefused) as exc:
                if source is DownloadSource.SRA:
                    if not _is_sra_supply_error(run_accession, exc):
                        raise
                    failure = _classify_sra_fetch_error(
                        run_accession, exc, step_name=YAML_STEP_NAME
                    )
                elif isinstance(exc, _SourceRefused):
                    failure = _refusal_failure(exc)
                else:
                    failure = _ena_failure_or_raise(run_accession, exc)
                failed.append((source, failure))
                continue
            mates = Mates.KEEP
            if pairs_only and spots > paired:
                mates = Mates.PAIRS_ONLY
                print(
                    f"{YAML_STEP_NAME}: {run_accession}: dropping {spots - paired} unpaired "
                    f"spots of {spots}; storing {paired} pairs from {source.name}",
                    file=sys.stderr,
                )
            elif not pairs_only and paired:
                mates = Mates.DROP
                print(
                    f"{YAML_STEP_NAME}: {run_accession}: storing {spots} spots single-end "
                    f"from {source.name}, dropping the mates of its {paired} pairs",
                    file=sys.stderr,
                )
            if source is DownloadSource.ENA:
                # ENA's unpaired spots of a paired run are never read
                # (`_is_uncompared_ena_copy`), so only the Portal shows them: a
                # read_count above the pairs that does not agree with them.
                read_count = portal.read_count or 0
                if (
                    pairs_only
                    and read_count > paired
                    and read_count not in _portal_read_counts(paired, paired)
                ):
                    print(
                        f"{YAML_STEP_NAME}: {run_accession}: dropping ENA's unpaired spots "
                        f"(Portal read_count {read_count}); storing {paired} pairs from ENA",
                        file=sys.stderr,
                    )
                if md5_skipped:
                    return count, source, IntegrityCheck.FASTQ_MD5_SKIPPED, mates
                return count, source, IntegrityCheck.FASTQ_MD5, mates
            check = IntegrityCheck.PORTAL_COUNTS if compared else IntegrityCheck.SRA_CHECKSUMS
            return count, source, check, mates
        raise _RunFetchFailure(_combine_sources(run_accession, failed))

    async def _process_run(
        http: object, prep_sample_idx: int, run_accession: str
    ) -> StoredRunOutcome | None:
        """Store one run's reads. Returns its source and check, or None for a run an
        earlier attempt stored without recording them; raises on any failure — unlike
        `ingest_reads`, an archived run has no legitimate "empty" outcome."""
        async with sem:
            durable = compute_reads_staging_path(inputs.reads_staging_root, prep_sample_idx)
            source_file = compute_read_source_path(inputs.reads_staging_root, prep_sample_idx)

            # Idempotent fast path: reads already stored on a prior attempt.
            # Re-create the register hardlinks (the prior workspace is gone).
            if durable.exists():
                link_read_parts(durable, register_dir, prep_sample_idx)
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
                    count, source, check, mates = await _fetch(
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
                    write_read_parts,
                    intermediate,
                    prep_sample_idx,
                    sequence_idx_start,
                    durable,
                    run_tmp,
                    memory_gb,
                    threads,
                    mates=mates,
                )
            finally:
                intermediate.unlink(missing_ok=True)
            link_read_parts(durable, register_dir, prep_sample_idx)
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
