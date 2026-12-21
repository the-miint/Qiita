"""Sequencing-run / sequenced-pool / sequenced-sample import models.

Bodies and responses for the sequencing-ingestion surface: a sequencing_run
row, one sequenced_pool per lane, and one sequenced_sample (atomically with
its parent prep_sample, prep_sample_to_study links, and prep_sample_metadata
rows) per pool item. Also carries the sequence-range allocator and the mask
definition (read-filtering config identity) models.
"""

from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
    model_validator,
)
from pydantic.types import Base64Bytes

from qiita_common.auth_constants import (
    MAX_NAME_LENGTH,
    MAX_REASON_LENGTH,
    MAX_VERSION_LENGTH,
    SystemRole,
)
from qiita_common.insdc_accession import validate_run_accession
from qiita_common.models._base import (
    MAX_NATURAL_KEY_LOOKUP_VALUES,
    AccessionText,
    MetadataRequestModel,
    NonBlankText,
    PatchRequestModel,
    PrepSampleCohort,
    ReadCounts,
    check_withdrawal_reason,
)
from qiita_common.models.biosample import (
    MetadataChecklistRef,
    MetadataEntry,
    RunPreflightBytes,
)
from qiita_common.models.definition_group import (
    DecisionProvenance,
    DecisionSetToken,
    SampleResolution,
    SampleResolutionReason,
    SampleResolutionState,
)
from qiita_common.models.output_equivalence import DefinitionKind
from qiita_common.models.reference import Platform
from qiita_common.models.step import ProjectionColumns
from qiita_common.models.study import LegacyIdx
from qiita_common.models.work_ticket import WorkTicketState

# A sequenced sample's ENA run accession. ENA import writes ENA's own; one written
# through create or PATCH must be a run accession too, since a download reads whatever
# accession it is given (study, sample, experiment or run:
# https://the-miint.github.io/duckdb-miint/insdc_ena/#read-ena-sequences).
EnaRunAccessionText = Annotated[AccessionText, AfterValidator(validate_run_accession)]


class SequencingRunCreateRequest(BaseModel):
    """Body for POST /api/v1/sequencing-run.

    `instrument_run_id` is the instrument-assigned identifier and must be
    unique across the system; collision surfaces as 409. `extra_metadata`
    is a free-form JSON object (stored as JSONB).
    """

    model_config = ConfigDict(extra="forbid")

    instrument_run_id: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    platform: Platform
    instrument_model: str | None = None
    instrument_serial: str | None = None
    run_performed_at: AwareDatetime | None = None
    extra_metadata: dict[str, Any] | None = None


class SequencingRunCreateResponse(BaseModel):
    """Returned by POST /api/v1/sequencing-run on success."""

    sequencing_run_idx: Annotated[int, Field(gt=0)]


class SequencingRunResponse(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{sequencing_run_idx}.

    The caller-visible view of a `qiita.sequencing_run` row (the column set
    `repositories.sequencing_run.fetch_sequencing_run` selects, with the row's
    `idx` surfaced as `sequencing_run_idx`). `instrument_model` is the field the
    `submit-host-filter-pool` fan-out reads to forward QC's polyG gate per sample;
    it is nullable (non-bcl runs may not record it).

    `read_metrics` is the run-level twin of the pool rollup — the identical
    `PoolReadMetrics` shape summed across every pool in the run (compute-on-read,
    so it never drifts). `sample_count` there is the run's total non-retired
    sequenced_samples, not a pool count.
    """

    sequencing_run_idx: Annotated[int, Field(gt=0)]
    instrument_run_id: str
    platform: Platform
    instrument_model: str | None = None
    instrument_serial: str | None = None
    run_performed_at: AwareDatetime | None = None
    extra_metadata: dict[str, Any] | None = None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    retired: bool
    retired_by_idx: Annotated[int, Field(gt=0)] | None = None
    retired_at: AwareDatetime | None = None
    retire_reason: str | None = None
    # Genuine forward ref: PoolReadMetrics is defined below, so the quotes are
    # load-bearing (removing them NameErrors at class definition). Resolved by the
    # explicit `SequencingRunResponse.model_rebuild()` right after that class.
    read_metrics: "PoolReadMetrics"  # noqa: UP037


class SequencingRunLookupByInstrumentRunIdRequest(BaseModel):
    """Resolves a list of instrument_run_id values to sequencing_run idxs in
    one round trip.
    """

    model_config = ConfigDict(extra="forbid")

    instrument_run_ids: list[Annotated[str, Field(min_length=1)]] = Field(
        min_length=1, max_length=MAX_NATURAL_KEY_LOOKUP_VALUES
    )


class SequencedPoolCreateRequest(BaseModel):
    """Body for POST /api/v1/sequencing-run/{sequencing_run_idx}/sequenced-pool.

    `run_preflight_blob` is the run preflight (typically a SQLite file)
    after post-sequencing info has been doped into it.
    Pydantic's Base64Bytes decodes the JSON string field as
    base64 on receive — a plain `bytes` field would otherwise treat the
    incoming string as UTF-8 and the encoded payload would land in BYTEA
    instead of the decoded blob. `run_preflight_filename` is the
    originating file name on disk.

    The preflight is an optional, co-populated pair: send both
    `run_preflight_blob` and `run_preflight_filename` or neither. A
    half-populated pair is rejected (422). When present, each must be
    non-empty (`min_length=1`), and the blob at most RUN_PREFLIGHT_MAX_BYTES
    (qiita_common.models.biosample) decoded.

    `sequenced_pool_idx` places the pool at an explicit idx in the reserved band
    below LEGACY_IDX_RESERVED_CEILING, for a legacy Qiita prep carried over under
    its original id; who may send it is the route's decision. It requires the
    pre-flight, whose content is what makes a resent body reuse its pool rather
    than collide with it. `sequenced_pool_idx=None` mints one from the identity.
    """

    model_config = ConfigDict(extra="forbid")

    sequenced_pool_idx: LegacyIdx | None = None
    run_preflight_blob: RunPreflightBytes | None = None
    run_preflight_filename: str | None = Field(default=None, min_length=1)
    extra_metadata: dict[str, Any] | None = None

    @model_validator(mode="after")
    def run_preflight_pair_consistent(self):
        if (self.run_preflight_blob is None) != (self.run_preflight_filename is None):
            raise ValueError(
                "run_preflight_blob and run_preflight_filename must both be"
                " provided or both be omitted"
            )
        if self.sequenced_pool_idx is not None and self.run_preflight_blob is None:
            raise ValueError("sequenced_pool_idx requires run_preflight_blob")
        return self


class SequencedPoolCreateResponse(BaseModel):
    """Returned by POST /api/v1/sequencing-run/{idx}/sequenced-pool on success."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]


class PoolReadMetrics(ReadCounts):
    """Compute-on-read read-metric rollup for a sequenced_pool.

    The four `ReadCounts` fields are SUMS over the pool's NON-retired
    sequenced_samples (each NULL until at least one sample in the pool has been
    processed); `fraction_passing_quality_filter` is therefore recomputed from
    the summed counts — NOT a mean of per-sample fractions. `sample_count` is
    the pool's non-retired sequenced_sample total; `samples_with_metrics` is how
    many of those carry read counts, so a partial rollup (some samples still
    unprocessed) is interpretable rather than looking complete.

    The read-outcome breakdown splits `samples_with_metrics`'s implicit
    "processed" set so an operator can tell "no metrics yet" from "processed but
    everything filtered out". The three partition every non-retired sample:
    `samples_unprocessed` + `samples_zero_reads` + `samples_with_reads` ==
    `sample_count` (and `samples_unprocessed` == `sample_count -
    samples_with_metrics`). "Processed" means the sample carries a raw read count;
    among processed samples the split keys on `quality_filtered_read_count_r1r2`
    (the terminal survived-reads count, the same numerator
    `fraction_passing_quality_filter` uses) — a processed sample whose quality-
    filtered count is 0 or NULL is a `zero_reads` sample.

    The accession-coverage counts are how many non-retired samples carry each of
    the four submission accessions (biosample + ENA sample on the biosample, ENA
    experiment + run on the sequenced_sample subtype); `samples_fully_submitted_to_ena`
    requires all four. All are compute-on-read, like the read-count sums."""

    sample_count: int
    samples_with_metrics: int
    # Read-outcome breakdown (partition of sample_count).
    samples_unprocessed: int
    samples_zero_reads: int
    samples_with_reads: int
    # Accession-coverage counts.
    samples_with_biosample_accession: int
    samples_with_ena_sample_accession: int
    samples_with_ena_experiment_accession: int
    samples_with_ena_run_accession: int
    samples_fully_submitted_to_ena: int


# SequencingRunResponse.read_metrics is a forward ref to PoolReadMetrics (defined
# above but after that class); resolve it now that the target exists.
SequencingRunResponse.model_rebuild()


class SequencedPoolSummary(BaseModel):
    """One row of GET /api/v1/sequencing-run/{R}/sequenced-pool (the list view).

    The pool's stored metadata and nothing computed. The BYTEA
    `run_preflight_blob` is omitted here as it is on the single-pool read; only
    `run_preflight_filename` is surfaced. It labels a pool rather than keying it:
    the run's uniqueness indexes on filename and on preflight content are both
    PARTIAL (`WHERE ... IS NOT NULL`), and the pair is co-populated or both NULL
    (`sequenced_pool_run_preflight_pair_consistent`), so a non-NULL filename is
    unique within its run while a run may hold any number of no-preflight pools
    this field cannot tell apart. Those are distinguishable only by idx.

    No `read_metrics`: that rollup aggregates every constituent sequenced_sample
    at request time, and a list would pay it per row. The single-pool read
    carries it for the one pool a caller picked out of this list.
    """

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    run_preflight_filename: str | None
    extra_metadata: dict[str, Any] | None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime


class SequencedPoolResponse(SequencedPoolSummary):
    """Returned by GET /api/v1/sequencing-run/{R}/sequenced-pool/{P}.

    The summary above plus the compute-on-read read-metric rollup. There is no
    stored pool-level metric: `read_metrics` is aggregated from the constituent
    sequenced_samples at request time, so it never drifts when a sample is
    re-processed or deleted."""

    read_metrics: PoolReadMetrics


class SequencedPoolListResponse(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{R}/sequenced-pool.

    The pools of one run, ascending by `sequenced_pool_idx`, capped at the
    route's hard limit; `truncated` is True when the run holds more than the page.
    `sequencing_run_idx` is echoed so a stored response is self-describing.

    This is the read that makes a `sequenced_pool_idx` obtainable: every other
    pool-scoped route takes one as a path segment or a filter, and before this
    nothing returned one.
    """

    sequencing_run_idx: Annotated[int, Field(gt=0)]
    sequenced_pool: list[SequencedPoolSummary]
    count: Annotated[int, Field(ge=0)]
    truncated: bool = False


class StudySequencedPoolSummary(BaseModel):
    """One sequenced_pool a study's samples sit in, as carried in
    StudySequencedPoolListResponse.

    `sample_count` is how many of *this study's* active sequenced_samples fall in
    the pool (not the pool's full size — a pool can hold samples from other
    studies). `instrument_model` comes from the pool's run and is None when unset.
    `run_preflight_filename` is deliberately NOT surfaced here: it is run-level
    operator metadata the run-first pool list gates behind run ownership, so a
    study viewer (who may not own the run, and whose pool can hold other studies'
    samples) does not see it. No read-metric rollup, matching SequencedPoolSummary:
    a per-pool aggregate would make the list cost a scan.
    """

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    instrument_model: str | None
    sample_count: Annotated[int, Field(ge=0)]
    created_at: AwareDatetime


class StudySequencedPoolListResponse(BaseModel):
    """Returned by GET /api/v1/study/{study_idx}/sequenced-pool.

    The distinct sequenced_pools reachable from a study's active sequenced_samples
    (newest run/pool first), capped at the route's hard limit; `truncated` is True
    when the study spans more pools than the page. `study_idx` is echoed so a
    stored response is self-describing.

    The pool routes are otherwise run-first — a `sequenced_pool_idx` is obtainable
    only by already knowing its run. This is the study-first join that makes a
    study's pools (and the pool-scoped processing routes behind them) reachable
    without walking the run.
    """

    study_idx: Annotated[int, Field(gt=0)]
    sequenced_pool: list[StudySequencedPoolSummary]
    count: Annotated[int, Field(ge=0)]
    truncated: bool = False


class SampleQCReport(BaseModel):
    """One pool member's persisted QC reports, as carried in PoolQCReport.samples.

    `raw_qc_report` / `filtered_qc_report` are the verbatim qc_report.json
    documents the native `qc_report` job emitted at each point (the
    `{point, layout, read_pairs, mates: {r1, r2}}` shape), or None when none was
    stored (the mask-model fastq-to-parquet stores no filtered one, and a prep_sample
    processed before its raw report was persisted has neither). `sequenced_pool_item_id`
    is the sample's per-pool item id (lane+barcode); `prep_sample_idx` identifies
    the sample. The blobs are surfaced as-is — the pool report does not re-derive
    them, only merges copies into `merged`."""

    prep_sample_idx: Annotated[int, Field(gt=0)]
    sequenced_pool_item_id: str | None
    raw_qc_report: dict[str, Any] | None
    filtered_qc_report: dict[str, Any] | None


class MateQCAggregate(BaseModel):
    """One mate's (r1 or r2) QC summary pooled across a pool's samples.

    Counts (`reads`, `total_bases`) are plain sums. The means
    (`mean_quality`, `gc_content`, `n_content`, `mean_length`) are
    base- or read-weighted pools of the per-sample means — each per-sample mean
    is multiplied back out by its weight (total_bases for the content/quality
    means, reads for the mean length) to recover the underlying sum, those are
    summed, then divided by the pooled weight. Recovering the sum from a stored
    ratio carries negligible float error, acceptable for a human-facing report.
    A mean is None when no contributing sample carried it. The three histograms
    are per-bucket sums of the per-sample histograms (string bucket keys, the
    same keying the per-sample qc_report uses)."""

    reads: int
    total_bases: int
    mean_quality: float | None
    gc_content: float | None
    n_content: float | None
    min_length: int | None
    max_length: int | None
    mean_length: float | None
    quality_histogram: dict[str, int]
    gc_histogram: dict[str, int]
    length_histogram: dict[str, int]


class PointQCAggregate(BaseModel):
    """One report point (raw or filtered) pooled across a pool's samples.

    `samples` is how many of the pool's samples carried a report at this point;
    `read_pairs` sums their per-sample read_pairs. `mates.r1` is present whenever
    any contributing sample had r1; `mates.r2` is None for an all-single-end
    pool (no sample carried an r2 block)."""

    samples: int
    read_pairs: int
    mates: dict[str, MateQCAggregate | None]


class MergedQCAggregate(BaseModel):
    """Run-level (pool-wide) merge of the per-sample QC reports — the
    multiqc-equivalent summary. `raw` / `filtered` is None when no sample in the
    pool carried a report at that point."""

    raw: PointQCAggregate | None
    filtered: PointQCAggregate | None


def _merge_qc_point(reports: list[dict[str, Any]]) -> PointQCAggregate | None:
    """Pool a list of per-sample qc_report.json documents for ONE point into a
    single PointQCAggregate, or None when the list is empty (no sample carried a
    report at this point).

    Each `report` is one sample's `{point, layout, read_pairs, mates: {r1, r2}}`
    document. The two mates merge independently; an absent mate (None) is
    skipped, so r2 is only present when at least one sample had it."""
    if not reports:
        return None
    mates: dict[str, MateQCAggregate | None] = {}
    for mate in ("r1", "r2"):
        per_sample = [r["mates"][mate] for r in reports if r["mates"].get(mate) is not None]
        mates[mate] = _merge_mate(per_sample) if per_sample else None
    return PointQCAggregate(
        samples=len(reports),
        read_pairs=sum(r["read_pairs"] for r in reports),
        mates=mates,
    )


def _weighted_mean(
    per_sample: list[dict[str, Any]], value_key: str, weight_key: str
) -> float | None:
    """Pool a stored per-sample ratio (`value_key`) weighted by `weight_key`.

    Recovers each sample's underlying sum as ratio * weight, sums those, and
    divides by the pooled weight. None when no sample carries the ratio or the
    pooled weight is 0."""
    num = 0.0
    denom = 0
    for s in per_sample:
        v = s.get(value_key)
        w = s.get(weight_key)
        if v is None or not w:
            continue
        num += v * w
        denom += w
    return num / denom if denom else None


def _merge_histograms(per_sample: list[dict[str, Any]], key: str) -> dict[str, int]:
    """Per-bucket sum of the per-sample `key` histograms (string bucket keys),
    returned ordered by numeric bucket value for a stable response."""
    merged: dict[str, int] = {}
    for s in per_sample:
        for bucket, count in (s.get(key) or {}).items():
            merged[bucket] = merged.get(bucket, 0) + count
    return {k: merged[k] for k in sorted(merged, key=int)}


def _merge_mate(per_sample: list[dict[str, Any]]) -> MateQCAggregate:
    """Pool a list of per-sample mate summaries (each the r1/r2 block of a
    qc_report) into one MateQCAggregate. See MateQCAggregate for the weighting."""
    min_lengths = [s["min_length"] for s in per_sample if s.get("min_length") is not None]
    max_lengths = [s["max_length"] for s in per_sample if s.get("max_length") is not None]
    return MateQCAggregate(
        reads=sum(s["reads"] for s in per_sample),
        total_bases=sum(s["total_bases"] for s in per_sample),
        mean_quality=_weighted_mean(per_sample, "mean_quality", "total_bases"),
        gc_content=_weighted_mean(per_sample, "gc_content", "total_bases"),
        n_content=_weighted_mean(per_sample, "n_content", "total_bases"),
        min_length=min(min_lengths) if min_lengths else None,
        max_length=max(max_lengths) if max_lengths else None,
        mean_length=_weighted_mean(per_sample, "mean_length", "reads"),
        quality_histogram=_merge_histograms(per_sample, "quality_histogram"),
        gc_histogram=_merge_histograms(per_sample, "gc_histogram"),
        length_histogram=_merge_histograms(per_sample, "length_histogram"),
    )


def merge_qc_reports(samples: list[SampleQCReport]) -> MergedQCAggregate:
    """Merge a pool's per-sample QC reports into the run-level MergedQCAggregate.

    Raw and filtered points merge independently over the samples that carry that
    point; a point with no reports yields None. Pure (no DB) so it is unit-tested
    directly from constructed SampleQCReport lists."""
    return MergedQCAggregate(
        raw=_merge_qc_point([s.raw_qc_report for s in samples if s.raw_qc_report is not None]),
        filtered=_merge_qc_point(
            [s.filtered_qc_report for s in samples if s.filtered_qc_report is not None]
        ),
    )


class PoolQCReport(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{R}/sequenced-pool/{P}/qc-report.

    The pool's merged (multiqc-equivalent) QC report: the read-metric rollup
    (reused from the pool metadata endpoint), the run-level `merged` aggregate of
    every per-sample QC report, and the per-sample `samples` detail. Everything
    is compute-on-read — `merged` is aggregated from the constituent
    sequenced_samples' persisted reports at request time, so it never drifts when
    a sample is re-processed or deleted. `samples_with_qc_report` counts how many
    of the pool's non-retired samples carry at least a raw report, so a partial
    pool (some samples still unprocessed) is interpretable."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    sample_count: int
    samples_with_qc_report: int
    read_metrics: PoolReadMetrics
    merged: MergedQCAggregate
    samples: list[SampleQCReport]


class PoolCompletionStatus(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{R}/sequenced-pool/{P}/completion.

    The pool's end-to-end processing rollup. Each non-retired, non-ENA-flagged
    sequenced_sample lands in exactly one bucket of each stage, by the precedence
    the buckets are listed in, so each stage's buckets sum to `sample_count`.

    The INGEST stage (`ingest_*`), from the sequenced_sample's prep_sample's newest
    ingest record (the ingest actions are `qiita_common.actions.INGEST_ACTIONS`):

      in_flight     — that record is still running.
      completed     — its reads are stored (it has a sequence range).
      no_data       — an ingest read it and found it empty.
      cancelled     — that record was cancelled.
      failed        — that record failed, or its ENA run failed to download.
      not_submitted — the residual: no record, or a finished one that neither
                      stored reads nor recorded a failure, which no current
                      writer leaves (a per-sample ingest that stores nothing ends
                      NO_DATA; `persist_ena_run_outcomes` records each run a
                      download does not store).

    `repositories.sequenced_sample.newest_ingest_record_sql` says which tickets are
    a prep_sample's records and when one shows it empty.

    The HOST-MASKING stage (`samples_*` other than `samples_processed`):

      completed     — masked under at least one mask in scope.
      invalidated   — not completed, and a masking run for it was withdrawn.
                      Ranked above in_flight because a re-mask in progress does
                      not make a withdrawn pass-set usable, and the question
                      these buckets answer is "may I use this now".
      in_flight     — neither of the above, and masking is outstanding: a ticket
                      still running, or a gate row awaiting its flip.
      no_data       — an empty/blank well. A terminal outcome that is NOT a
                      failure, and it outranks the two below so a well that was
                      retried-then-superseded still lets the pool reach
                      `complete`.
      cancelled     — an operator stopped it. Above failed because an operator
                      cancels to stop a failing retry loop, so ranking it below
                      would let the stale FAILED hide the deliberate stop — the
                      thing `WorkTicketState` keeps CANCELLED distinct to avoid.
      failed        — a masking ticket failed and nothing above applies.
      not_submitted — the residual: nothing above claimed it. See
                      `fetch_sequenced_pool_completion` for the one edge it also
                      absorbs.

    Which source decides which masking bucket, and how the masking gate and the
    work tickets are resolved against each other, is on
    `repositories.sequencing_run.fetch_sequenced_pool_completion`. Both sources
    span the per-sample and the block masking paths.

    `samples_processed` counts the sequenced_samples whose last expected stage is
    closed (completed or no_data). An amplicon one (its prep_protocol's kind in
    `qiita_common.qc_metrics.DATA_TYPE_THRESHOLD_KINDS`) is done once ingested;
    any other, including one whose protocol that map does not list, once masked.

    `demux_state` is the state of the pool's demux ticket (`POOL_DEMUX_ACTION_IDS`):
    completed / in_flight / no_data / failed, by that precedence when there are
    several; not_submitted when there is none, or only cancelled ones; not_applicable
    when there is none but the pool has another ingest record, as a PacBio, ENA or
    per-sample load does.
    The ingest buckets supersede it as the measure of progress.

    `reference_idx`, when set, scopes the masking buckets and `samples_processed`
    to masks that used that host reference; the ingest stage is pool-wide.
    Everything is compute-on-read, so it never drifts when a sequenced_sample is
    re-processed, re-submitted, withdrawn, or deleted."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    reference_idx: Annotated[int, Field(gt=0)] | None = None
    demux_state: Literal[
        "completed", "in_flight", "no_data", "failed", "not_submitted", "not_applicable"
    ]
    sample_count: Annotated[int, Field(ge=0)]
    ingest_completed: Annotated[int, Field(ge=0)]
    ingest_in_flight: Annotated[int, Field(ge=0)]
    ingest_no_data: Annotated[int, Field(ge=0)]
    ingest_cancelled: Annotated[int, Field(ge=0)]
    ingest_failed: Annotated[int, Field(ge=0)]
    ingest_not_submitted: Annotated[int, Field(ge=0)]
    samples_completed: Annotated[int, Field(ge=0)]
    samples_invalidated: Annotated[int, Field(ge=0)]
    samples_in_flight: Annotated[int, Field(ge=0)]
    samples_no_data: Annotated[int, Field(ge=0)]
    samples_failed: Annotated[int, Field(ge=0)]
    samples_cancelled: Annotated[int, Field(ge=0)]
    samples_not_submitted: Annotated[int, Field(ge=0)]
    samples_processed: Annotated[int, Field(ge=0)]

    @model_validator(mode="after")
    def _buckets_partition_the_samples(self):
        ingest = (
            self.ingest_completed
            + self.ingest_in_flight
            + self.ingest_no_data
            + self.ingest_cancelled
            + self.ingest_failed
            + self.ingest_not_submitted
        )
        masking = (
            self.samples_completed
            + self.samples_invalidated
            + self.samples_in_flight
            + self.samples_no_data
            + self.samples_failed
            + self.samples_cancelled
            + self.samples_not_submitted
        )
        if ingest != self.sample_count or masking != self.sample_count:
            raise ValueError(
                f"ingest buckets sum to {ingest} and masking buckets to {masking},"
                f" not sample_count {self.sample_count}"
            )
        if self.samples_processed > self.sample_count:
            raise ValueError(
                f"samples_processed {self.samples_processed} exceeds"
                f" sample_count {self.sample_count}"
            )
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def ingest_complete(self) -> bool:
        """True when the pool has sequenced_samples and every one's reads are
        stored or were found empty."""
        return (
            self.sample_count > 0
            and (self.ingest_completed + self.ingest_no_data) == self.sample_count
        )

    @computed_field  # type: ignore[prop-decorator]
    @property
    def complete(self) -> bool:
        """True when the pool has sequenced_samples and every one finished
        HOST-MASKING: masked, or a NO_DATA (empty-well) outcome. A withdrawn one is in
        neither bucket and so holds this False."""
        return (
            self.sample_count > 0
            and (self.samples_completed + self.samples_no_data) == self.sample_count
        )

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fully_processed(self) -> bool:
        """The single "this pool is done and clean" signal: every sequenced_sample
        is ingested and has closed its last expected stage (`samples_processed`), and
        at least one has stored reads. A pool where ingest found every one empty can
        mean a wrong or reverse-complemented barcode set, so it is not done."""
        return (
            self.ingest_complete
            and self.ingest_completed > 0
            and self.samples_processed == self.sample_count
        )


# One anomaly a sequenced-sample can carry in the exceptions drill-down. `no_reads`
# is processed-but-zero-survived; `unprocessed` is no-metrics-yet (mutually
# exclusive with no_reads). `failed_ticket` is a FAILED read-mask ticket with no
# COMPLETED one (a genuinely-failed sample, not one that succeeded on retry).
SequencedSampleExceptionFlag = Literal[
    "unprocessed",
    "no_reads",
    "missing_biosample_accession",
    "missing_ena_sample_accession",
    "missing_ena_experiment_accession",
    "missing_ena_run_accession",
    "failed_ticket",
]


class SequencedSampleException(BaseModel):
    """One anomalous sequenced_sample in a pool's exceptions drill-down: its ids,
    its biosample accession (for operator lookup), the quality-filtered read count
    (None when unprocessed), and the non-empty `flags` list naming each anomaly."""

    sequenced_sample_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: Annotated[int, Field(gt=0)]
    biosample_accession: str | None
    quality_filtered_read_count_r1r2: int | None
    flags: list[SequencedSampleExceptionFlag] = Field(min_length=1)


class PoolExceptionsResponse(BaseModel):
    """Returned by GET .../sequenced-pool/{P}/sequenced-sample/exceptions.

    Only the anomalous non-retired sequenced_samples — no usable reads
    (unprocessed or zero survived), missing any of the four submission accessions,
    or a genuinely-failed read-mask ticket — so an operator sees the actionable
    set without scanning the full roster. Compute-on-read; `count` is
    `len(samples)`. A clean pool returns `count=0`, `samples=[]`."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    count: Annotated[int, Field(ge=0)]
    samples: list[SequencedSampleException]


class PoolReadMaskCoverage(BaseModel):
    """Read-mask ticket coverage for a pool: how many non-retired
    sequenced_samples have a read-mask work ticket (any state) vs. none.
    `with + without == sample_count`.

    "Has a ticket" is not "was masked" — a block ticket names no prep_sample
    (`qiita_common.actions`) — so a block-masked sequenced_sample counts as
    `without` here while `PoolCompletionStatus` reports it completed."""

    samples_with_read_mask_ticket: Annotated[int, Field(ge=0)]
    samples_without_read_mask_ticket: Annotated[int, Field(ge=0)]


class PoolWorkTicketSummary(BaseModel):
    """Returned by GET .../sequenced-pool/{P}/work-ticket/summary.

    The pool's read-mask work-ticket rollup with TICKETS (not samples) as the
    denominator — distinct from `PoolCompletionStatus`, whose per-sample buckets
    collapse each sequenced_sample's tickets by precedence. Both halves of this
    response count read-mask TICKETS, so they share a denominator with each other
    but not with the completion rollup, whose buckets are keyed on the masking
    gate.
    `ticket_state_counts` maps each work_ticket_state to the number of the pool's
    read-mask tickets in it (states with zero tickets are present with a 0 value).
    Compute-on-read."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    sample_count: Annotated[int, Field(ge=0)]
    read_mask: PoolReadMaskCoverage
    ticket_state_counts: dict[str, Annotated[int, Field(ge=0)]]


class SequencedPoolPreflightResponse(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{R}/sequenced-pool/{P}/preflight.

    The SA-only read route the bcl-convert prep step calls to materialize
    the sample sheet from the pool's run preflight blob. `Base64Bytes`
    handles the wire-format base64 encoding of the BYTEA column; the
    attribute is raw bytes after deserialization.

    The route 404s if the pool has no preflight (both blob and filename
    NULL on the pool row), so this response model treats both as
    non-nullable.
    """

    model_config = ConfigDict(extra="forbid")

    run_preflight_blob: Base64Bytes
    run_preflight_filename: str = Field(min_length=1)


class SequencedPoolPreflightUpdateLaneRequest(BaseModel):
    """Body for POST /sequencing-run/{R}/sequenced-pool/{P}/preflight/update-lane.

    Bulk-reassigns the `lane` column inside the pool's run-preflight SQLite blob,
    delegating to `run_preflight.update_lane`: every platform-sample row whose
    current lane equals `from_lane` (NULL is a value) is moved to `to_lane`.

    `platform` selects the platform-specific sample table update_lane targets —
    `"illumina"` (illumina_sample) or `"tellseq"` (tellseq_sample). This is the
    run_preflight platform-table key, NOT qiita's `Platform` enum: TellSeq is an
    Illumina library-prep protocol rather than a sequencing platform, so the two
    value sets deliberately differ — do not substitute `Platform` here.

    `from_lane` / `to_lane` are the source and target lane numbers; either may be
    None to match (or clear to) a NULL lane, but they must differ — an identical
    pair is a no-op and is rejected so the SQLite change_log never gains spurious
    entries. A non-null lane must be >= 1, since update_lane reserves -1 as the
    NULL sentinel in its `COALESCE(lane, -1)` comparisons.

    `reason` is the required audit string; update_lane records one change_log row
    per reassigned sample carrying it.
    """

    model_config = ConfigDict(extra="forbid")

    platform: Literal["illumina", "tellseq"]
    from_lane: Annotated[int, Field(ge=1)] | None = None
    to_lane: Annotated[int, Field(ge=1)] | None = None
    reason: str = Field(min_length=1)

    @field_validator("reason")
    @classmethod
    def reason_not_blank(cls, v: str) -> str:
        # min_length=1 alone admits a whitespace-only string, which update_lane
        # would write verbatim into the immutable change_log audit trail — a
        # meaningless record that defeats the point of requiring a reason. Reject
        # blank/whitespace-only (the value is otherwise stored unchanged).
        if not v.strip():
            raise ValueError("reason must not be blank or whitespace-only")
        return v

    @model_validator(mode="after")
    def lanes_must_differ(self):
        if self.from_lane == self.to_lane:
            raise ValueError("from_lane and to_lane are identical; no lane change requested")
        return self


class SequencedPoolPreflightUpdateLaneResponse(BaseModel):
    """Returned by POST .../preflight/update-lane on success.

    `rows_updated` is the number of platform-sample rows whose lane was
    reassigned — 0 when no row currently sits at `from_lane`."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    rows_updated: Annotated[int, Field(ge=0)]


class SequencedPoolDeleteResponse(BaseModel):
    """Summary of a full sequenced_pool purge across Postgres, DuckLake, and disk.

    The `*_deleted` counts (sequenced_sample … work_ticket) are the rows removed
    by the FK-ordered Postgres cascade. `read_rows_deleted` /
    `read_mask_rows_deleted` are the DuckLake rows the data plane purged for the
    pool's prep_samples (the reads its bcl-convert run wrote, plus any masks over
    them); `staged_reads_reaped` is the number of durable on-disk
    `reads/{prep_sample_idx}/read.parquet` copies removed. The three new counts
    default to 0 so a CP-only/dev deploy (no data plane / no shared scratch)
    still constructs.

    The parent `sequencing_run` is intentionally retained (a run may hold other
    pools); biosample rows are also retained — a biosample is a physical sample
    independent of any single prep and is not pool-owned. `prep_sample_deleted`
    therefore never drives biosample GC. See the route docstring (DELETE
    /sequencing-run/{R}/sequenced-pool/{P}) and the delete-cascade action."""

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequenced_sample_deleted: int
    prep_sample_deleted: int
    metadata_deleted: int
    field_exception_deleted: int
    study_link_deleted: int
    work_ticket_deleted: int
    read_rows_deleted: int = 0
    read_mask_rows_deleted: int = 0
    staged_reads_reaped: int = 0


class SequencedSampleCreateRequest(MetadataRequestModel):
    """Body for the sequenced-sample composer POST.

    Atomically creates a prep_sample row (with processing_kind='sequenced'),
    its 1:1 sequenced_sample subtype row, one prep_sample_to_study link
    for `primary_study_idx` plus one per entry in `secondary_study_idxs`,
    and one prep_sample_metadata row per metadata entry (resolved against
    prep_sample_global_field by display_name).

    `primary_study_idx` owns the per-display_name prep_sample_study_field
    rows the composer writes for `metadata`; secondary studies see those
    values through the global field slot but do not own the field row.
    The asymmetry is forced by the schema: a prep_sample has at most one
    prep_sample_study_field per global_field_idx, so exactly one of the
    linked studies must be designated. `secondary_study_idxs` must not
    contain `primary_study_idx`; duplicate entries within it are
    collapsed (order-preserving) rather than rejected.

    `metadata` keys must match seeded prep_sample_global_field display_name
    values — or, when global_internal_names is set, their internal_name
    values; unknown names surface as a single 422 listing every bad key.
    Every key and value strips on the way in and must still carry content,
    so a name written with stray padding matches the same seeded field as
    its unpadded spelling. A blank value is rejected — a field left
    unanswered instead takes a missing-value marker, and a field with
    nothing to say is simply omitted.
    The two ENA accession fields are nullable: a sample may already carry
    ENA accessions when it is created (e.g. ingesting already-submitted
    data), or have them written back later after an ENA submission. Absent
    means null — empty text is refused, because the columns are UNIQUE and
    admit only one empty string between them all.
    """

    model_config = ConfigDict(extra="forbid")

    biosample_idx: Annotated[int, Field(gt=0)]
    prep_protocol_idx: Annotated[int, Field(gt=0)]
    owner_idx: Annotated[int, Field(gt=0)]
    sequenced_pool_item_id: str = Field(min_length=1)
    primary_study_idx: Annotated[int, Field(gt=0)]
    secondary_study_idxs: list[Annotated[int, Field(gt=0)]] = Field(default_factory=list)
    metadata: dict[NonBlankText, NonBlankText] = Field(default_factory=dict)
    global_internal_names: bool = False
    metadata_checklist_name: NonBlankText | None = None
    ena_experiment_accession: AccessionText | None = None
    ena_run_accession: EnaRunAccessionText | None = None

    @model_validator(mode="after")
    def dedupe_secondary_study_idxs(self):
        # Collapse duplicate secondary studies (order-preserving). A study
        # repeated in secondary_study_idxs is a benign caller convenience,
        # not a conflict, so normalize rather than reject; primary appearing
        # in secondary remains the genuine error, caught next.
        self.secondary_study_idxs = list(dict.fromkeys(self.secondary_study_idxs))
        return self

    @model_validator(mode="after")
    def primary_not_in_secondary(self):
        if self.primary_study_idx in self.secondary_study_idxs:
            raise ValueError(
                f"primary_study_idx ({self.primary_study_idx}) must not appear"
                " in secondary_study_idxs"
            )
        return self


class SequencedSampleCreateResponse(BaseModel):
    """Returned by the sequenced-sample composer POST on success."""

    prep_sample_idx: Annotated[int, Field(gt=0)]
    sequenced_sample_idx: Annotated[int, Field(gt=0)]


class SequencedSampleResponse(ReadCounts):
    """Returned by GET /api/v1/sequenced-sample/{sequenced_sample_idx}.

    Carries every caller-visible column from the sequenced_sample subtype
    row plus the controlling supertype prep_sample row, and embeds a dict
    of the prep_sample's globally-linked metadata values that the caller may
    read, by their tier on the study that wrote each (the rest are absent),
    keyed on prep_sample_global_field.internal_name.
    Purely-local metadata is excluded: its
    prep_sample_metadata.global_field_idx is NULL. A prep_sample holds one
    value per global field, shared by every study that reads the field,
    whichever study wrote it; so retiring the link to the study that wrote a
    global value does not remove it from this response.

    `effective_updated_at` = GREATEST(prep_sample.updated_at,
    sequenced_sample.updated_at) — a single timestamp that bumps on a
    write to either record; a metadata write does not move it.
    `last_metadata_change_at` is when the metadata values in this response
    last changed (None when it carries none). The ETag header on the GET, and
    the If-Match contract on the PATCH, use the later of the two.
    `caller_system_role` carries the caller's principal.system_role
    verbatim from the database.
    """

    sequenced_sample_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: Annotated[int, Field(gt=0)]
    biosample_idx: Annotated[int, Field(gt=0)]
    owner_idx: Annotated[int, Field(gt=0)]
    prep_protocol_idx: Annotated[int, Field(gt=0)]
    metadata_checklist: MetadataChecklistRef | None
    sequenced_pool_idx: int | None
    sequenced_pool_item_id: str | None
    ena_experiment_accession: str | None
    ena_run_accession: str | None
    last_submission_at: AwareDatetime | None
    submission_error: str | None
    last_metadata_change_at: AwareDatetime | None
    created_by_idx: Annotated[int, Field(gt=0)]
    created_at: AwareDatetime
    effective_updated_at: AwareDatetime
    retired: bool
    retired_by_idx: int | None
    retired_at: AwareDatetime | None
    retire_reason: str | None
    global_metadata: dict[str, MetadataEntry]
    caller_system_role: SystemRole


class StudyScopedSequencedSampleResponse(SequencedSampleResponse):
    """Returned by GET /api/v1/study/{study_idx}/sequenced-sample/{sequenced_sample_idx}.

    A study-scoped view: every field of the sequenced-sample-level
    SequencedSampleResponse (core columns, caller_system_role, and the
    globally-linked global_metadata keyed by internal_name) plus this study's
    purely-local prep_sample metadata, keyed by display_name. local_metadata is
    returned only on a study-scoped response, where the caller is already
    authorized on the study. Both maps carry only the values the caller's tier
    reaches; the rest are absent.
    """

    local_metadata: dict[str, MetadataEntry]


class SequencedSamplePatchRequest(PatchRequestModel):
    """Body for PATCH /api/v1/sequenced-sample/{sequenced_sample_idx}.

    Carries the four subtype-table columns editable after creation: the
    two ENA accessions (which may also be set at create time) and the
    submission-tracking pair. Supertype prep_sample fields
    (owner_idx, metadata_checklist_idx) and identity-level columns
    (sequenced_pool_idx, sequenced_pool_item_id) are intentionally
    out of scope; the former will land via a future
    PATCH /prep-sample/{idx} endpoint, the latter are not editable.
    Inherits extra="forbid" and the at_least_one_field rule from
    PatchRequestModel. An accession is cleared by sending explicit null;
    empty text is refused rather than taken as a clear.
    """

    ena_experiment_accession: AccessionText | None = None
    ena_run_accession: EnaRunAccessionText | None = None
    last_submission_at: AwareDatetime | None = None
    submission_error: str | None = None


# ---------------------------------------------------------------------------
# Sequence-range allocator
# ---------------------------------------------------------------------------


class SequenceRangeMintRequest(BaseModel):
    """Body for POST /api/v1/sequence-range.

    Allocates `count` contiguous sequence_idx values for `prep_sample_idx`.
    Both idx fields are positive integers; the route layer additionally
    enforces `count <= Settings.max_sequence_mint_count`. Service-account
    callers with `sequence_range:mint` only — humans never mint.

    `work_ticket_idx` records WHICH ticket minted the range, which is what lets a
    reads job tell its own crashed attempt (safe to reuse the orphaned range) from
    a different ticket re-ingesting an already-loaded sample (must not reuse — the
    reads would double). See qiita.sequence_range.minted_by_work_ticket_idx.
    """

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[int, Field(gt=0)]
    count: Annotated[int, Field(gt=0)]
    work_ticket_idx: Annotated[int, Field(gt=0)]


class SequenceRange(BaseModel):
    """Returned by POST /api/v1/sequence-range (201) and
    GET /api/v1/sequence-range/{prep_sample_idx} (200).

    The pair (sequence_idx_start, sequence_idx_stop) is inclusive on
    both ends — `stop - start + 1` is the count of sequence_idx values
    reserved for raw reads belonging to this prep_sample.

    `minted_by_work_ticket_idx` is the ticket that minted the range. A reads job
    reuses an existing range on a mint-409 ONLY when this matches its own ticket
    (a retry of the same step); a different ticket means the reads are already
    registered and reuse would duplicate them. NULL = provenance unknown (minted
    before the column existed, or not unambiguously attributable at backfill), and
    callers treat NULL as not-mine — fail closed.

    `minted_by_work_ticket_state` is that ticket's current state, joined on the
    read-back (NULL on the mint's own response, and NULL when the minter is unknown
    or its row is gone). Ownership alone is not sufficient to reuse a range: if the
    minting ticket already COMPLETED, its reads are registered in the lake, so even
    the same ticket must not re-mint over them. Callers refuse on `completed`.
    """

    prep_sample_idx: Annotated[int, Field(gt=0)]
    sequence_idx_start: Annotated[int, Field(gt=0)]
    sequence_idx_stop: Annotated[int, Field(gt=0)]
    minted_by_work_ticket_idx: int | None = None
    minted_by_work_ticket_state: WorkTicketState | None = None
    created_at: AwareDatetime


# ---------------------------------------------------------------------------
# Mask definition (read-filtering config identity)
# ---------------------------------------------------------------------------


MaskSampleState = Literal["pending", "completed", "invalidated"]
"""A sample's per-`(mask_idx, prep_sample)` masking state.

Mirrors the `qiita.mask_sample.state` TEXT/CHECK column (NOT a Postgres ENUM —
see the `mask_sample` migration for why the gate stays out of the enum-parity
discipline). `'completed'` means the read_mask is whole; `'pending'` means it is
not; `'invalidated'` means it was whole and has since been withdrawn, because the
run that produced it is not trustworthy. The canonical statement of the gate
contract lives on
`qiita_control_plane.repositories.block.fetch_mask_sample_state`.

Consumers of masked reads act only on `'completed'`. Absence of a state is not
`'pass'`: `MaskedReadExportSample.mask_state` is `None` when no gate row exists,
and the DoGet ticket route 409s that case the same as `'pending'`.

`'invalidated'` is per-RUN, and deliberately not the same judgment as
`MaskDefinitionStatus.DEPRECATED`, which is per-CONFIG: a sound config can
produce an untrustworthy run (a job that OOM-escalated into a larger Arrow batch,
say), and voiding the config to flag one such run would void every sound run
beside it.
"""

MaskStateSource = Literal["mask_sample", "work_ticket"]
"""Which source a roster row's `mask_state` was resolved from.

`'mask_sample'` — the gate row. Both masking paths write it, so a
masked-COMPLETE sample always has one.

`'work_ticket'` — the sample's own per-sample masking ticket, read where no gate
row exists. The per-sample path has no PENDING phase (it writes the gate
`'completed'` in one upsert at its terminal step), so a ticket that ran and did
not complete leaves no gate row at all — indistinguishable there from a sample
nobody ever tried to mask. These rows are what the ticket supplies.

A ticket that has not started is not among them: the mask is written onto the
ticket inside the run, so a queued ticket carries no mask to be found by.
"""


class MaskDefinitionStatus(StrEnum):
    """Lifecycle of a read-filtering CONFIG (`qiita.mask_definition.status`).

    Mirrors a TEXT + CHECK column, NOT a Postgres `CREATE TYPE ... AS ENUM` — per
    the enum-parity carve-out in CLAUDE.md it therefore has no `ENUM_PAIRS` entry
    and is out of scope for the parity test. Keep this set and the CHECK list in
    the `mask_lifecycle` migration in sync by hand.

    `DEPRECATED` says the configuration itself is void: `qiita.mint_mask_definition`
    refuses to return the row, so no new data can be masked under it. It says
    nothing about any individual run — a run of a sound config is withdrawn with
    `MaskSampleState` `'invalidated'` instead.

    Deprecation never deletes: the GET routes keep listing deprecated masks so
    "what filter produced this published submission?" stays answerable.
    """

    ACTIVE = "active"
    DEPRECATED = "deprecated"


class MaskDefinitionMintRequest(BaseModel):
    """Body for POST /api/v1/mask-definition.

    Mints (or returns the existing) mask_idx for a read-filtering config.
    `params` is the full config blob — host references, QC settings, etc.;
    its canonical-JSON SHA-256 is the dedup key, so the same config always
    resolves to the same mask_idx fleet-wide (idempotent mint). Service-account
    callers with `read_masked:doget` only; a human mints only a successor
    (`MaskDefinitionSuccessorRequest`).
    """

    model_config = ConfigDict(extra="forbid")

    filter_workflow: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    filter_version: str = Field(min_length=1, max_length=MAX_VERSION_LENGTH)
    # The config blob the mask_idx is deduplicated on. Must be a JSON object so
    # the hash is over a stable, named-key structure (not a bare scalar/array).
    params: dict[str, Any]


class MaskDefinition(BaseModel):
    """Returned by POST /api/v1/mask-definition (200/201) and
    GET /api/v1/mask-definition/{mask_idx}.

    `mask_idx` is the filtering-config discriminator that tags the data plane's
    read_mask / read_masked rows. The same `params` (canonically hashed) always
    yields the same `mask_idx`.

    `params` carries the resolved config the mask was minted from — host/spike-in
    reference idxs and the QC constants — so a non-null `host_rype_reference_idx`
    separates a human-filtered mask from a QC-only one.

    Scope: `params` is the mask's dedup key. It covers the hashed gate thresholds,
    not the scoring expressions that consume them, so two masks with identical
    `params` can have scored differently if those expressions changed between
    their runs.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    filter_workflow: str
    filter_version: str
    params: dict[str, Any]
    created_at: AwareDatetime
    # Lifecycle. A deprecated mask is still returned by every read route — the
    # record of what filtered published data outlives the judgment that the
    # filter was wrong. The three provenance fields are set exactly when
    # `status` is DEPRECATED (a CHECK enforces the biconditional).
    status: MaskDefinitionStatus
    deprecated_at: AwareDatetime | None = None
    deprecated_by_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    deprecation_reason: str | None = None
    superseded_by: Annotated[int | None, Field(default=None, gt=0)] = None


class MaskDefinitionSummary(MaskDefinition):
    """One row of GET /api/v1/mask-definition (the list view).

    A MaskDefinition plus the per-mask sample tally, so a pool carrying several
    masks is separable in one round trip instead of a GET per mask. The tally is
    over the same rows the roster read returns — scoped to the filters the list
    was called with (a `sequenced_pool_idx` filter tallies only that pool's
    samples; an unfiltered list tallies fleet-wide), narrowed to the samples the
    caller may see, and excluding entity-retired prep_samples.

    `samples_completed` are masked and durable — the set a masked-read pull or an
    assembly submission can act on. `samples_pending` are not whole: a covering
    block still in flight on the block path, a ticket not yet completed on the
    per-sample one. `samples_invalidated` finished and were withdrawn.
    """

    samples_completed: Annotated[int, Field(ge=0)]
    samples_pending: Annotated[int, Field(ge=0)]
    # Runs withdrawn after the fact. Counted separately rather than folded into
    # either bucket above: an invalidated run is neither usable nor still coming,
    # and rolling it into `samples_pending` would read as "wait for it".
    samples_invalidated: Annotated[int, Field(ge=0)]


class MaskDefinitionListResponse(BaseModel):
    """Returned by GET /api/v1/mask-definition.

    `masks` is ordered by descending `mask_idx` (newest first), capped at the
    route's hard limit; `truncated` is True when the underlying set exceeded it.
    The optional `sequenced_pool_idx` / `prep_sample_idx` filters the caller
    passed are echoed back so a stored response is self-describing.
    """

    masks: list[MaskDefinitionSummary]
    count: Annotated[int, Field(ge=0)]
    truncated: bool = False
    sequenced_pool_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    prep_sample_idx: Annotated[int | None, Field(default=None, gt=0)] = None


class MaskPrepSample(BaseModel):
    """One sample in a mask's per-sample roster.

    `mask_state` answers "may this sample's read_mask be read?" — `'completed'` if
    so; `'pending'` if it is not whole yet, `'invalidated'` if it was whole and has
    since been withdrawn. `source` names where that came from:

      * `'mask_sample'` — the gate row, which both masking paths write.
        `work_ticket_state` is None; the gate is a rollup, so no single ticket
        describes it.
      * `'work_ticket'` — the sample's own per-sample masking ticket, read where
        no gate row exists, which on that path means the ticket has not completed.
        So these rows are `'pending'`, and `work_ticket_state` is what separates
        "still running" from "failed, resubmit it".

    Retries collapse to one row per sample: a completed ticket if any exists,
    else the newest.
    """

    prep_sample_idx: Annotated[int, Field(gt=0)]
    biosample_accession: str | None = None
    mask_state: MaskSampleState
    source: MaskStateSource
    work_ticket_state: WorkTicketState | None = None


class MaskPrepSampleListResponse(BaseModel):
    """Returned by GET /api/v1/mask-definition/{mask_idx}/prep-sample.

    The roster of samples masked under one mask, ascending by `prep_sample_idx`,
    optionally narrowed to one `sequenced_pool_idx` and always narrowed to the
    samples the caller may see. `truncated` is True when the underlying set
    exceeded the route's hard cap.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    samples: list[MaskPrepSample]
    count: Annotated[int, Field(ge=0)]
    truncated: bool = False
    sequenced_pool_idx: Annotated[int | None, Field(default=None, gt=0)] = None


class SyndnaInsert(BaseModel):
    """One insert of a mask's SynDNA reference. `accession` is the FASTA header the
    reference load recorded, None where the load predates it."""

    feature_idx: Annotated[int, Field(gt=0)]
    accession: str | None = None


class SyndnaReadCountSample(BaseModel):
    """One prep_sample's per-insert read counts, in `SyndnaReadCountResponse.inserts`
    order. `mask_idx` is the member of the named mask's group that the prep_sample
    resolved to, whose counts these are, and `mask_export_processing_id` is that mask's
    public handle (`QP<n>`, `qiita.exported_processing`), which the written table cites.
    `sequenced_pool_idx` is None for a prep_sample that was never pooled."""

    prep_sample_idx: Annotated[int, Field(gt=0)]
    mask_idx: Annotated[int, Field(gt=0)]
    mask_export_processing_id: Annotated[str, Field(min_length=1)]
    biosample_accession: str | None = None
    sequenced_pool_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    read_counts: list[Annotated[int, Field(ge=0)]]


class SyndnaReadCountResponse(BaseModel):
    """Returned by GET /api/v1/mask-definition/{mask_idx}/syndna-read-count.

    `mask_idx` is the mask the caller named; each selected prep_sample is resolved
    across that mask's group (`SampleResolution`). `samples` holds the ones
    `processed`, with their counts under the member that each resolved to; every
    such member shares `reference_idx`. `left_out` holds the selected
    prep_samples that are `incomplete` or `not_processed`, with the reason, ascending
    by prep_sample_idx. The counts are reads with a mapped primary alignment to each
    insert, ungated (see qiita.syndna_read_count).

    `left_out_biosample_accession` maps each `left_out` prep_sample to its biosample
    accession (None when it has none), so a written table can record what it left
    out without our identifiers.

    `deprecated` is true for a read of a deprecated mask under `include_deprecated`:
    each prep_sample was then resolved to that mask alone (`definition_resolver`,
    exact mode), and `deprecation_reason` is the mask's.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    reference_idx: Annotated[int, Field(gt=0)]
    inserts: list[SyndnaInsert]
    samples: list[SyndnaReadCountSample]
    left_out: list[SampleResolution] = []
    left_out_biosample_accession: dict[int, str | None] = {}
    deprecated: bool = False
    deprecation_reason: str | None = None
    # The output-equivalence verdicts the selection was resolved under (`DecisionProvenance`).
    decisions: DecisionProvenance | None = None

    @model_validator(mode="after")
    def _counts_follow_inserts(self) -> SyndnaReadCountResponse:
        width = len(self.inserts)
        for sample in self.samples:
            if len(sample.read_counts) != width:
                raise ValueError(
                    f"prep_sample {sample.prep_sample_idx} carries"
                    f" {len(sample.read_counts)} counts for {width} inserts"
                )
        left_out = {r.prep_sample_idx for r in self.left_out}
        if left_out != set(self.left_out_biosample_accession):
            raise ValueError(
                "left_out_biosample_accession must name exactly the left_out prep_samples"
            )
        return self


class MaskDefinitionStatusUpdate(BaseModel):
    """Body for PATCH /api/v1/mask-definition/{mask_idx}/status.

    Deprecating requires a `reason`: a bare `status` change leaves whoever later
    finds a deprecated mask behind published data with no way to tell whether the
    filter was wrong or the mask was merely superseded. `superseded_by` names the
    replacement when a re-mint under corrected code produced one; it is accepted
    only alongside DEPRECATED, matching the CHECK on the column.
    """

    model_config = ConfigDict(extra="forbid")

    status: MaskDefinitionStatus
    reason: Annotated[
        str | None, Field(default=None, min_length=1, max_length=MAX_REASON_LENGTH)
    ] = None
    superseded_by: Annotated[int | None, Field(default=None, gt=0)] = None

    @model_validator(mode="after")
    def _reason_required_to_deprecate(self) -> MaskDefinitionStatusUpdate:
        deprecating = self.status is MaskDefinitionStatus.DEPRECATED
        check_withdrawal_reason(
            withdrawing=deprecating,
            reason=self.reason,
            field="status",
            value=MaskDefinitionStatus.DEPRECATED.value,
        )
        if not deprecating and self.superseded_by is not None:
            raise ValueError("superseded_by is only accepted when status is 'deprecated'")
        return self


class MaskDefinitionSuccessorRequest(BaseModel):
    """Body for POST /api/v1/mask-definition/{mask_idx}/successor: the builds the
    successor takes in place of the ones the mask names.

    Either `host_filter_profile_idx`, for a mask minted through a profile that was
    since repointed (its current builds), or the two host references themselves, for
    a mask minted with explicit ones (a submission's `--host-*-reference`). The
    explicit form names both, `host_minimap2_reference_idx` null for no second stage,
    so that dropping the second stage is never an omission."""

    model_config = ConfigDict(extra="forbid")

    host_filter_profile_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    host_rype_reference_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    host_minimap2_reference_idx: Annotated[int | None, Field(default=None, gt=0)] = None

    @model_validator(mode="after")
    def _profile_or_both_references(self) -> MaskDefinitionSuccessorRequest:
        explicit = {"host_rype_reference_idx", "host_minimap2_reference_idx"}
        named = explicit & self.model_fields_set
        if self.host_filter_profile_idx is not None:
            if named:
                raise ValueError("name host_filter_profile_idx or the host references, not both")
        elif named != explicit or self.host_rype_reference_idx is None:
            raise ValueError(
                "name host_filter_profile_idx, or host_rype_reference_idx and"
                " host_minimap2_reference_idx (null for no second stage)"
            )
        return self


class MaskSampleStatusUpdate(BaseModel):
    """Body for PATCH /api/v1/mask-definition/{mask_idx}/sample-status.

    Withdraws (or restores) specific runs of one mask. Bulk because that is the
    unit the judgment is made in — "these N samples of this mask ran with a
    defect" — and applying it one call per sample leaves a partially-withdrawn
    mask for someone to reason about.

    `state` accepts only the two settable values. `'pending'` is the masking
    pipeline's to write and is not reachable here: a run that finished cannot
    become unfinished.
    """

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[list[Annotated[int, Field(gt=0)]], Field(min_length=1)]
    state: Literal["completed", "invalidated"]
    reason: Annotated[
        str | None, Field(default=None, min_length=1, max_length=MAX_REASON_LENGTH)
    ] = None

    @model_validator(mode="after")
    def _reason_required_to_invalidate(self) -> MaskSampleStatusUpdate:
        check_withdrawal_reason(
            withdrawing=self.state == "invalidated",
            reason=self.reason,
            field="state",
            value="invalidated",
        )
        if len(set(self.prep_sample_idx)) != len(self.prep_sample_idx):
            raise ValueError("prep_sample_idx must not repeat")
        return self


class MaskSampleStatusUpdateResponse(BaseModel):
    """Returned by PATCH /api/v1/mask-definition/{mask_idx}/sample-status.

    `updated` are the pairs whose state changed. `unchanged` already held the
    requested state (the call is idempotent, so re-running a withdrawal is not an
    error). `not_found` had no gate row under this mask at all — reported rather
    than silently skipped, because a caller naming a sample that was never masked
    under this mask has almost certainly named the wrong mask.

    `skipped_pending` were left `'pending'`: the masking pipeline flips that value
    to `'completed'` when the run lands, so a withdrawal written over it would be
    undone without anyone being told, and there is no pass-set to withdraw yet.
    Re-issue for those samples once they complete.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    state: Literal["completed", "invalidated"]
    updated: list[int]
    unchanged: list[int]
    not_found: list[int]
    skipped_pending: list[int] = []


AlignmentSampleState = Literal["pending", "completed", "invalidated"]
"""A sample's per-`(alignment_idx, prep_sample)` alignment state.

Mirrors the `qiita.alignment_sample.state` TEXT/CHECK column (not a Postgres ENUM,
so out of the enum-parity test). A consumer proceeds on `'completed'` alone;
`'invalidated'` is a finished run withdrawn by PATCH
/alignment-definition/{alignment_idx}/sample-status."""


class AlignmentDefinitionStatus(StrEnum):
    """Lifecycle of an alignment CONFIG (`qiita.alignment_definition.status`).

    Mirrors a TEXT + CHECK column, NOT a Postgres ENUM, so it has no `ENUM_PAIRS`
    entry. Keep this set and the CHECK in the `alignment_lifecycle` migration in sync
    by hand.

    `DEPRECATED` voids the configuration: `qiita.mint_alignment_definition` refuses
    to return the row and every consumer refuses to read it. A block alignment's
    identity carries no workflow version, so the same reference, aligner and mask
    resolve to the same deprecated row: re-aligning needs a different config.
    Deprecation never deletes the alignment rows or the definition.
    """

    ACTIVE = "active"
    DEPRECATED = "deprecated"


class AlignmentDefinition(BaseModel):
    """Returned by PATCH /api/v1/alignment-definition/{alignment_idx}/status.

    The provenance fields are set exactly when `status` is DEPRECATED (a CHECK
    enforces it)."""

    alignment_idx: Annotated[int, Field(gt=0)]
    params: dict[str, Any]
    created_at: AwareDatetime
    status: AlignmentDefinitionStatus
    deprecated_at: AwareDatetime | None = None
    deprecated_by_idx: Annotated[int | None, Field(default=None, gt=0)] = None
    deprecation_reason: str | None = None
    superseded_by: Annotated[int | None, Field(default=None, gt=0)] = None


class AlignmentDefinitionStatusUpdate(BaseModel):
    """Body for PATCH /api/v1/alignment-definition/{alignment_idx}/status.

    Same contract as `MaskDefinitionStatusUpdate`: a reason is required to
    deprecate, and `superseded_by` is accepted only alongside DEPRECATED."""

    model_config = ConfigDict(extra="forbid")

    status: AlignmentDefinitionStatus
    reason: Annotated[
        str | None, Field(default=None, min_length=1, max_length=MAX_REASON_LENGTH)
    ] = None
    superseded_by: Annotated[int | None, Field(default=None, gt=0)] = None

    @model_validator(mode="after")
    def _reason_required_to_deprecate(self) -> AlignmentDefinitionStatusUpdate:
        deprecating = self.status is AlignmentDefinitionStatus.DEPRECATED
        check_withdrawal_reason(
            withdrawing=deprecating,
            reason=self.reason,
            field="status",
            value=AlignmentDefinitionStatus.DEPRECATED.value,
        )
        if not deprecating and self.superseded_by is not None:
            raise ValueError("superseded_by is only accepted when status is 'deprecated'")
        return self


class AlignmentSampleStatusUpdate(BaseModel):
    """Body for PATCH /api/v1/alignment-definition/{alignment_idx}/sample-status.

    Same contract as `MaskSampleStatusUpdate`: bulk, `state` limited to the two
    settable values, a reason required to invalidate."""

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[list[Annotated[int, Field(gt=0)]], Field(min_length=1)]
    state: Literal["completed", "invalidated"]
    reason: Annotated[
        str | None, Field(default=None, min_length=1, max_length=MAX_REASON_LENGTH)
    ] = None

    @model_validator(mode="after")
    def _reason_required_to_invalidate(self) -> AlignmentSampleStatusUpdate:
        check_withdrawal_reason(
            withdrawing=self.state == "invalidated",
            reason=self.reason,
            field="state",
            value="invalidated",
        )
        if len(set(self.prep_sample_idx)) != len(self.prep_sample_idx):
            raise ValueError("prep_sample_idx must not repeat")
        return self


class AlignmentSampleStatusUpdateResponse(BaseModel):
    """Returned by PATCH /api/v1/alignment-definition/{alignment_idx}/sample-status.

    The four lists mean what they mean on `MaskSampleStatusUpdateResponse`. A
    `'pending'` row is left alone: the align pipeline flips it, and a failed plan's
    pending rows are cleared by the abandon-plan route instead."""

    alignment_idx: Annotated[int, Field(gt=0)]
    state: Literal["completed", "invalidated"]
    updated: list[int]
    unchanged: list[int]
    not_found: list[int]
    skipped_pending: list[int] = []


class AlignmentPlanAbandonRequest(BaseModel):
    """Optional body for POST /api/v1/alignment-definition/{alignment_idx}/abandon-plan.

    `allow_rearmed` lets the call abandon a block that rerun-block re-armed and that
    has not completed again; the route refuses one otherwise."""

    model_config = ConfigDict(extra="forbid")

    allow_rearmed: bool = False


class AlignmentPlanAbandonResponse(BaseModel):
    """Returned by POST /api/v1/alignment-definition/{alignment_idx}/abandon-plan.

    `abandoned_block_idx` are the blocks set 'abandoned' by this call;
    `cancelled_work_ticket_idx` the held tickets of those blocks that were never
    released and are now 'cancelled'; `cleared_prep_sample_idx` the prep_samples whose
    pending gate was removed, which `only_missing=true` will now re-plan;
    `rows_deleted` the DuckLake `alignment` rows purged from those prep_samples. All
    empty and 0 when nothing was unfinished."""

    alignment_idx: Annotated[int, Field(gt=0)]
    abandoned_block_idx: list[int]
    cancelled_work_ticket_idx: list[int]
    cleared_prep_sample_idx: list[int]
    rows_deleted: int


class AlignmentRerunBlockRequest(BaseModel):
    """Body for POST /api/v1/alignment-definition/{alignment_idx}/rerun-block.

    One align block ticket per call. `allow_deprecated_mask` lets a ticket whose
    mask has since been deprecated run again; the route refuses it on an active
    mask."""

    model_config = ConfigDict(extra="forbid")

    work_ticket_idx: Annotated[int, Field(gt=0)]
    reason: Annotated[str, Field(min_length=1, max_length=MAX_REASON_LENGTH)]
    allow_deprecated_mask: bool = False


class AlignmentRerunBlockResponse(BaseModel):
    """Returned by POST /api/v1/alignment-definition/{alignment_idx}/rerun-block.

    `rerun_of` is the state the ticket was re-armed from: `'completed'` (its block's
    rows are replaced) or `'failed'` (a failed re-run, retried). `pending_prep_sample_idx`
    are the prep_samples whose gate went from `'completed'` to `'pending'`;
    reconcile sets them back once every block covering them is completed.
    `step_rows_deleted` counts the ticket's `work_ticket_step` rows the call removed."""

    alignment_idx: Annotated[int, Field(gt=0)]
    work_ticket_idx: Annotated[int, Field(gt=0)]
    block_idx: Annotated[int, Field(gt=0)]
    rerun_of: Literal[WorkTicketState.COMPLETED, WorkTicketState.FAILED]
    mask_override: bool
    pending_prep_sample_idx: list[int]
    step_rows_deleted: int


class AlignmentPurgeSampleRowsRequest(BaseModel):
    """Body for POST /api/v1/alignment-definition/{alignment_idx}/purge-sample-rows.

    `prep_sample_idx` may be 0: rows whose prep_sample_idx was zeroed carry it, and
    no prep_sample has it."""

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[int, Field(ge=0)]
    reason: Annotated[str, Field(min_length=1, max_length=MAX_REASON_LENGTH)]


class AlignmentPurgeSampleRowsResponse(BaseModel):
    """Returned by POST /api/v1/alignment-definition/{alignment_idx}/purge-sample-rows.

    `rows_deleted` counts the `alignment` rows deleted. The pair's
    `alignment_origin_spanning` rows are deleted too and not counted (`delete_alignment_sample`
    in the data plane's `lake_edit.rs`)."""

    alignment_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: Annotated[int, Field(ge=0)]
    rows_deleted: int


class PoolAlignmentSummary(BaseModel):
    """One alignment over a pool, as the CALLER sees it.

    **Both counts are scoped to the samples the caller may read**, not to the
    alignment's real membership. That is deliberate and load-bearing: the
    alignment DoGet mint is all-or-nothing, so a caller shown the pool's true
    counts would request a cohort it cannot fully read and get a 403. Discovery
    and the mint have to agree about what "your cohort" means.

    `params` is the alignment's config blob verbatim (reference, aligner, mask,
    shard set) — the same JSON `alignment_definition.params` stores, so an
    alignment_idx is self-describing without a second lookup.

    `params_hash` is the SHA-256 of that blob's canonical JSON, hex-rendered — the
    digest the control plane deduplicates definitions on. It is here so a client can
    recompute it from the `params` beside it (`qiita_common.hashing.
    canonical_params_hash`) and **refuse on mismatch**: everything a client derives
    from `params` is only as trustworthy as the round trip that delivered them, and a
    published manifest cites this digest as the reproducibility key. A client that
    copied a hash it never checked would be publishing a claim it cannot support.

    A deprecated alignment is still listed, with its `status` and the reason: the
    record of what produced published data outlives the judgment that the config
    was wrong. No mint accepts it, and its cohort route refuses it.
    """

    alignment_idx: Annotated[int, Field(gt=0)]
    params: dict[str, Any]
    params_hash: str
    samples_completed: int
    samples_total: int
    status: AlignmentDefinitionStatus
    deprecation_reason: str | None = None
    superseded_by: Annotated[int | None, Field(default=None, gt=0)] = None


class PoolAlignmentList(BaseModel):
    """Returned by GET /api/v1/sequencing-run/{run}/sequenced-pool/{pool}/alignment.

    An alignment the caller can read NO sample of is absent entirely rather than
    present with zero counts — a zero-count row would still disclose that the
    alignment exists over data they have no access to.
    """

    sequencing_run_idx: Annotated[int, Field(gt=0)]
    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    alignments: list[PoolAlignmentSummary]


class PoolAlignmentCohortLeftOut(BaseModel):
    """A readable prep_sample that a listing reading past deprecation leaves out. An
    exact read of a deprecated alignment (`include_deprecated`) leaves out every
    prep_sample it does not resolve `processed`, except one with no run under the
    alignment or (de novo) whose assembly produced no contigs; a read of an active
    alignment past a deprecated upstream (`include_deprecated_upstream`) leaves out a
    prep_sample whose upstream run is withdrawn. Both rules are stated at
    `definition_resolver.NO_RUN_TO_READ`. `biosample_export_entity_id` is the
    biosample's `QB<n>`, which names it when it has no accession. Both handles are
    None when the caller may not read the biosample itself."""

    prep_sample_idx: Annotated[int, Field(gt=0)]
    biosample_accession: str | None = None
    biosample_export_entity_id: str | None = None
    state: SampleResolutionState
    reason: SampleResolutionReason


class PoolAlignmentCohort(BaseModel):
    """Returned by GET .../sequenced-pool/{pool}/alignment/{alignment_idx}/cohort.

    The prep_samples that are BOTH readable by the caller and `'completed'` for
    this alignment — a valid alignment-DoGet mint body by construction. Sorted,
    so the same pool and alignment always produce the same request bytes; the
    cohort is signed into a ticket, and an unstable order would make two
    identical requests sign different payloads.

    Empty is a legitimate answer, not an error: it means "nothing here you may
    mint", which is what a narrowing read should say rather than a 403 that
    would confirm which alignments touch data the caller lacks.
    """

    sequencing_run_idx: Annotated[int, Field(gt=0)]
    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    alignment_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: list[Annotated[int, Field(gt=0)]]
    # Under `include_deprecated` (a deprecated alignment) or `include_deprecated_upstream`
    # (an active alignment past a deprecated upstream) only: the readable prep_samples
    # the read leaves out of the cohort (`PoolAlignmentCohortLeftOut`).
    left_out: list[PoolAlignmentCohortLeftOut] = []


class ReadMaskedDoGetTicketRequest(BaseModel):
    """Body for POST /api/v1/read-masked/ticket/doget.

    Signs a Flight DoGet ticket scoped to a single (prep_sample_idx, mask_idx)
    on the data plane's `read_masked` macro. Both identifiers are mandatory —
    they are the macro's required arguments — and the route refuses to sign a
    ticket missing either, as defense in depth (the mandatory-filter invariant,
    `routes/read_masked.py`).

    ``columns`` optionally narrows the stream to those of the macro's columns,
    in that order; omitted, the ticket streams the macro's full shape. The names
    are validated when the ticket is signed (``auth/tickets.py``).
    """

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[int, Field(gt=0)]
    mask_idx: Annotated[int, Field(gt=0)]
    columns: ProjectionColumns | None = None


class MaskedReadExportSample(BaseModel):
    """One prep_sample in a sequenced_pool's masked-read export manifest.

    `biosample_accession` is None until the biosample is submitted to NCBI. The
    per-prep_sample output filename
    `<biosample_accession>.<sequencing_run_idx>.<sequenced_pool_idx>.<prep_sample_idx>`
    requires it, so the export refuses a prep_sample whose accession is still None —
    the manifest surfaces the None rather than silently dropping the prep_sample, and
    the export route/CLI fails loudly on it. The pool-wide
    `sequencing_run_idx`/`sequenced_pool_idx` live on the manifest, not repeated
    per row.

    `resolution` is the prep_sample's resolution across the manifest's mask group.
    Only a `processed` prep_sample is exported, from `resolution.definition_idx`; the
    others are listed with their reason.

    `mask_state` is the prep_sample's completion gate under the manifest's own `mask_idx`
    (`qiita.mask_sample.state`, see `MaskSampleState`), or `None` when no gate row
    exists there. It says nothing about the other members of the group.
    """

    prep_sample_idx: Annotated[int, Field(gt=0)]
    biosample_accession: str | None
    mask_state: MaskSampleState | None = None
    resolution: SampleResolution

    @model_validator(mode="after")
    def _resolution_is_this_mask_sample(self) -> MaskedReadExportSample:
        if (
            self.resolution.prep_sample_idx != self.prep_sample_idx
            or self.resolution.definition_kind is not DefinitionKind.MASK
        ):
            raise ValueError("resolution must be this prep_sample's, across a mask group")
        return self


class ExportedIdentifierRequest(BaseModel):
    """Body for POST /api/v1/exported-identifier — mint (or recover) the public
    handle for each processed sample in a cohort.

    ``alignment_idx`` names the processing; together with each ``prep_sample_idx``
    it identifies one processed sample, which is what an ``export_id`` stands for.
    The pair is the request's shape rather than the URL's because the cohort has to
    ride a body: it is a pool's or a study's worth of prep_samples, past nginx's 8 KB
    request-line cap in query params, and it routinely SPANS pools.

    ``PrepSampleCohort`` is shared with the alignment ticket mint, cap included:
    the two bound the same thing — a cohort a scientist assembles — for the same
    payload-size and disclosure-width reasons. Non-empty because a cohort with no
    members has no answer to give; a caller that meant "all of them" has to say
    which.
    """

    model_config = ConfigDict(extra="forbid")

    alignment_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: PrepSampleCohort
    # Admits a deprecated alignment (refused without it), as on the cohort DoGet.
    include_deprecated: bool = False
    # Admits an active alignment whose upstream is deprecated, as on the cohort DoGet.
    include_deprecated_upstream: bool = False


class ExportedIdentifier(BaseModel):
    """One processed sample's public handle, and the accessions it does NOT
    replace.

    ``export_id`` (``QM<idx>``) is the identifier a published table carries. It is
    minted by Postgres as a generated column, so nothing in Python composes it and
    no caller can supply one.

    ``prep_sample_idx`` is echoed back because this map's whole job is the
    translation: the caller's alignment rows are keyed by it, so without it there
    is nothing to join ``export_id`` to. It is an identifier the caller already
    sent us, which is why returning it is not a leak — but it belongs in the map
    only, never in the artifact the map is shipped beside.

    The two accessions ride along because they are already public, and because
    neither can do ``export_id``'s job: a biosample sequenced repeatedly has
    several prep_samples, so its accession cannot say which sequencing a row came
    from, and ``ena_run_accession`` is NULL until the data is submitted. Both are
    nullable and purely informational — an unaccessioned sample still gets an
    ``export_id``.
    """

    prep_sample_idx: Annotated[int, Field(gt=0)]
    export_id: str
    biosample_accession: str | None = None
    ena_run_accession: str | None = None


class ExportedIdentifierResponse(BaseModel):
    """Returned by POST /api/v1/exported-identifier: one entry per requested
    prep_sample, ascending by prep_sample_idx.

    Every requested sample is present or the whole request failed, so there is no
    partial answer to signal and no `truncated` — the cohort is already bounded by
    the request body's own cap.
    """

    alignment_idx: Annotated[int, Field(gt=0)]
    identifiers: list[ExportedIdentifier]
    count: Annotated[int, Field(ge=0)]


class ExportedProcessingRequest(BaseModel):
    """Body for POST /api/v1/exported-processing — mint (or recover) the public
    handle for the processing a bundle was built from.

    ``alignment_idx`` is what the handle names. ``prep_sample_idx`` is not part of
    that name at all: it is **how the caller proves they may have it**. Minting is a
    write, and a route that wrote on behalf of data the caller cannot read would let
    anyone walk the `alignment_idx` range and collect a handle for every processing in
    the system. So the cohort rides the body and takes exactly the gate
    ``/exported-identifier`` takes for the same pair — a caller who could not build
    the table has no manifest to write.

    Identical in shape to ``ExportedIdentifierRequest``: two routes over
    one `(processing, cohort)` pair that authorized it differently would be two
    answers to "may I read this data".
    """

    model_config = ConfigDict(extra="forbid")

    alignment_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: PrepSampleCohort
    # Admits a deprecated alignment (refused without it), as on the cohort DoGet.
    include_deprecated: bool = False
    # Admits an active alignment whose upstream is deprecated, as on the cohort DoGet.
    include_deprecated_upstream: bool = False


class ExportedProcessingResponse(BaseModel):
    """Returned by POST /api/v1/exported-processing.

    ``export_processing_id`` (``QP<idx>``) is what a published manifest cites. It is
    minted by Postgres as a generated column, so nothing in Python composes one and
    no caller can supply one.

    ``alignment_idx`` is echoed back so the caller can tell which of several
    processings the handle belongs to. It is an identifier they already sent us,
    which is why returning it is not a leak — but it belongs in this response only,
    never in the manifest the handle goes into.
    """

    alignment_idx: Annotated[int, Field(gt=0)]
    export_processing_id: str


class ExportedMaskProcessingRequest(BaseModel):
    """Body for POST /api/v1/exported-processing/mask — mint (or recover) the public
    handle for a mask, so a masked-read export can cite which mask produced each file
    without carrying ``mask_idx``. system_admin + admin:masked_read_export only.
    """

    model_config = ConfigDict(extra="forbid")

    mask_idx: Annotated[int, Field(gt=0)]
    # Admits a deprecated mask (refused without it), as on the masked-read export.
    include_deprecated: bool = False


class ExportedMaskProcessingResponse(BaseModel):
    """Returned by POST /api/v1/exported-processing/mask.

    ``export_processing_id`` (``QP<idx>``) shares its namespace with the alignment
    kind's handles. ``mask_idx`` is echoed back from the request and goes in this
    response only, never in the exported files.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    export_processing_id: str


class ExportedMaskIdentifierRequest(BaseModel):
    """Body for POST /api/v1/exported-identifier/mask — mint (or recover) the public
    handle for each prep_sample masked under ``mask_idx``. Each
    ``(mask_idx, prep_sample_idx)`` is one processed prep_sample, which is what an
    ``export_id`` stands for. system_admin + admin:masked_read_export only.
    """

    model_config = ConfigDict(extra="forbid")

    mask_idx: Annotated[int, Field(gt=0)]
    prep_sample_idx: PrepSampleCohort
    # Admits a deprecated mask (refused without it), as on the masked-read export.
    include_deprecated: bool = False


class ExportedMaskIdentifierResponse(BaseModel):
    """Returned by POST /api/v1/exported-identifier/mask: one entry per distinct
    requested prep_sample, ascending by prep_sample_idx. Every requested prep_sample is
    present or the request failed.
    """

    mask_idx: Annotated[int, Field(gt=0)]
    identifiers: list[ExportedIdentifier]
    count: Annotated[int, Field(ge=0)]


class MaskedReadExportManifest(BaseModel):
    """Returned by GET /admin/sequenced-pool/{sequenced_pool_idx}/masked-read-export.

    The roster of a sequenced_pool's non-retired prep_samples, each resolved across
    the group of masks that `mask_idx` belongs to (`group`, ascending), with each
    prep_sample's filename parts. The caller then mints a per-prep_sample DoGet ticket
    (POST /admin/masked-read-export/ticket) under each processed prep_sample's
    `resolution.definition_idx` and streams its read_masked rows from the data plane,
    writing parquet/fastq locally. system_admin + admin:masked_read_export only.

    `deprecated` is true for a deprecated mask read under `include_deprecated`:
    `group` is then the mask alone and each prep_sample is resolved to it exactly
    (`definition_resolver`, exact mode); `deprecation_reason` is the mask's.
    """

    sequenced_pool_idx: Annotated[int, Field(gt=0)]
    sequencing_run_idx: Annotated[int, Field(gt=0)]
    mask_idx: Annotated[int, Field(gt=0)]
    group: list[Annotated[int, Field(gt=0)]]
    samples: list[MaskedReadExportSample]
    deprecated: bool = False
    deprecation_reason: str | None = None
    # The output-equivalence verdicts the roster was resolved under.
    decisions: DecisionProvenance | None = None


class MaskedReadExportTicketRequest(BaseModel):
    """Body for POST /admin/masked-read-export/ticket.

    Mints a Flight DoGet ticket scoped to one (prep_sample_idx, mask_idx) on the
    data plane's read_masked macro — the human (system_admin) counterpart to the
    service-account POST /read-masked/ticket/doget. Minted just-in-time per
    sample by the export CLI. Both identifiers mandatory (the data plane's
    empty-filter path would dump every sample's pass reads). system_admin +
    admin:masked_read_export only.
    """

    model_config = ConfigDict(extra="forbid")

    prep_sample_idx: Annotated[int, Field(gt=0)]
    mask_idx: Annotated[int, Field(gt=0)]
    # A deprecated mask is refused unless set; then the prep_sample must resolve to
    # it exactly (`definition_resolver`, exact mode).
    include_deprecated: bool = False
    # Resolve the mask's group under this earlier decision set
    # (`DecisionProvenance.decision_set`); only the output-equivalence verdicts are as of it.
    as_of_event: DecisionSetToken | None = None
