"""A feature table of stored values: a selection over a cohort, answered as sparse COO.

Unlike `feature-table build`, which computes its table from the whole cohort, this one
selects values the lake already stores, one per (processed sample, feature), from the
runs of a method in `SOURCES`. A method's features are either sequences it found (an
amplicon run's ASVs, keyed by `feature_idx`) or reference genomes (a sylph profile's,
keyed by `genome_idx`), its `Source.axis`. Either key is one space across runs, so a
feature two runs found is one row, named by its exported-feature handle; for sequence
features, the sequences sidecar maps that handle to its sequence and md5.

The caller names a method, its parameters and a cohort, never a run: which runs answer
is the server's to choose, and they merge only when their features compare
(`Source.merge_keys`, `Source.reference_keys`). The steps, each testable alone:
  * `source_of` checks the method and its parameters, `resolve_scope` looks up the study
    or biosamples the request names by any of their identifiers, and `resolve_cohort`
    picks the processed samples of the matching runs among them, each a column under
    its QM;
  * `open_table` streams their values, or their features' sequences, under one signed
    scope, into a `StagedTable`;
  * when the request names a reference, `open_taxonomy` streams its lineage for the
    table's features into the same `StagedTable` (for genomes, the lineage of their
    member features in that reference, `StagedTable.stage_members`);
  * `mint_feature_labels` names each feature, and `StagedTable.relabel` relabels the
    reads on the source's axis into public handles only, through `stage_values` /
    `stage_features`, before `StagedTable.chunks` streams the answer.

Nothing is made dense. Internal idxs are join keys and never reach the output.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field

import asyncpg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.flight as flight
from qiita_common import analytic as ft
from qiita_common.actions import SYLPH_PROFILE_ACTION_ID
from qiita_common.amplicon_constants import (
    AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
    AMPLICON_SEQUENCE_TABLE,
    ORIENT_PRIMER_BINDING,
    SORTMERNA_REFERENCE_IDX_BINDING,
    SORTMERNA_REFERENCE_PARAMETER,
    TRIM_BINDING,
)
from qiita_common.duckdb_relation import registered
from qiita_common.feature_table_stream import ipc_chunks, stream_schema
from qiita_common.flight_stream import counted_doget
from qiita_common.models import MAX_COHORT_PREP_SAMPLE_IDX
from qiita_common.models.feature_table import (
    FeatureTableParameter,
    FeatureTableRequest,
    FeatureTableSample,
    FeatureTableSamples,
    FeatureTableSetting,
    FeatureTableValueKind,
)
from qiita_common.models.processing import ProcessingStatus
from qiita_common.models.reference import ReferenceHandle
from qiita_common.sylph_constants import (
    SYLPH_PROFILE_TABLE,
    SYLPH_REFERENCE_IDX_BINDING,
    SYLPH_REFERENCE_PARAMETER,
)
from qiita_common.taxonomy import RANK_COLUMNS, TAXONOMY_SOURCE_TABLE, quote_rank

from .auth.tickets import sign_ticket
from .miint import duckdb_connect
from .repositories.biosample import fetch_biosample_idxs_by_identifier
from .repositories.exported_feature import mint_genome_features, mint_observed_features
from .repositories.prep_sample import fetch_live_prep_sample_idxs_by_biosample
from .repositories.study import fetch_study_idxs_by_natural_key
from .sample_names import BIOSAMPLE_NAME_JOIN, BIOSAMPLE_NAME_SQL


@dataclass(frozen=True)
class Source:
    """Where a method's runs keep their values, and what makes two comparable."""

    method: str
    values_table: str
    # Each kind of value the values table stores, to the column holding it. A request
    # names one when there is more than one (`value_of`).
    value_columns: dict[FeatureTableValueKind, str]
    # The table holding each feature's sequence, keyed by feature_idx; None when the
    # features are reference genomes, which the table carries no sequence for.
    sequences_table: str | None
    # The run params whose difference makes two runs' features incomparable. A request
    # may narrow the runs by each, giving its value as the runs store it.
    merge_keys: tuple[str, ...]
    # Run params that hold a reference_idx and must agree too, each as (the parameter a
    # request names it by, the run param). A request and the answer name the reference
    # by its (name, version), never its idx.
    reference_keys: tuple[tuple[str, str], ...]
    # What a feature is, for refusals ("... so their ASVs are not comparable").
    noun: str
    # What a feature id is, for the bundle manifest.
    feature_id_note: str
    # What a row is keyed by in the values table, and how the relabel names it.
    axis: ft.RelabelAxis
    # The exported-feature mint that names this method's features
    # (`repositories.exported_feature`), taking the keys under `axis.feature_key` and
    # returning `key -> handle`.
    mint: Callable[..., Awaitable[dict[int, str]]]


# The registry of methods `/feature-table` can answer. A method belongs here when its
# values are a persisted per-cell COO — one stored value per (sample, feature); the
# metagenomic OGU table is cohort-pooled compute (served separately by
# `feature-table build`), so it is not one here. Keyed on the `processing.workflow`
# value, so a key is a workflow name.
SOURCES: dict[str, Source] = {
    # The trim length is the ASV's length, and orientation decides which strand it
    # is read on: ASVs from runs differing in these are different features, so
    # merging them would yield disjoint blocks under one table's name. The SortMeRNA
    # reference is a positive filter for one target gene, so runs over two references
    # may hold two genes, and they do not merge either. The workflow version changes
    # which reads survive, not what an ASV is.
    "amplicon": Source(
        method="amplicon",
        values_table=AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
        value_columns={"count": "count"},
        sequences_table=AMPLICON_SEQUENCE_TABLE,
        merge_keys=(TRIM_BINDING, ORIENT_PRIMER_BINDING),
        reference_keys=((SORTMERNA_REFERENCE_PARAMETER, SORTMERNA_REFERENCE_IDX_BINDING),),
        noun="ASVs",
        feature_id_note="exported-feature handle (QF); the sequence companion maps it to md5",
        axis=ft.FEATURE_AXIS,
        mint=mint_observed_features,
    ),
    # A genome is one `genome_idx` whichever reference's database found it, but only
    # runs against the same reference were profiled against the same genomes, so the
    # reference is what makes two runs' rows comparable. The mask, the database build
    # and the profile settings change which genomes are found and their abundances,
    # not what a genome is.
    SYLPH_PROFILE_ACTION_ID: Source(
        method=SYLPH_PROFILE_ACTION_ID,
        values_table=SYLPH_PROFILE_TABLE,
        value_columns={
            "taxonomic_abundance": "taxonomic_abundance",
            "sequence_abundance": "sequence_abundance",
        },
        sequences_table=None,
        merge_keys=(),
        reference_keys=((SYLPH_REFERENCE_PARAMETER, SYLPH_REFERENCE_IDX_BINDING),),
        noun="genomes",
        feature_id_note=(
            "exported-feature handle of the reference genome: its accession where it has"
            " one, else QF<n>"
        ),
        axis=ft.STORED_GENOME_AXIS,
        mint=mint_genome_features,
    ),
}

# Rows per streamed batch.
STREAM_BATCH_ROWS = 65_536


class CohortError(Exception):
    """A request the cohort cannot answer; `status` is the HTTP status it maps to."""

    STATUSES = frozenset({404, 409, 413, 422})

    def __init__(self, status: int, detail: str) -> None:
        if status not in self.STATUSES:
            raise ValueError(f"CohortError status {status} not in {sorted(self.STATUSES)}")
        super().__init__(detail)
        self.status = status
        self.detail = detail


@dataclass(frozen=True)
class ProcessedSample:
    processing_idx: int
    prep_sample_idx: int
    column: FeatureTableSample


def is_genome_keyed(source: Source) -> bool:
    """Whether `source`'s rows are reference genomes, whose lineage is their member
    features' (`StagedTable.stage_members`), rather than features carrying their own."""
    return source.axis.feature_key == ft.STORED_GENOME_AXIS.feature_key


@dataclass(frozen=True)
class Cohort:
    source: Source
    # Which of the source's values the table carries (`value_of`).
    value_kind: FeatureTableValueKind
    runs: list[int]
    # The settings the runs share (`FeatureTableSamples.parameters`).
    parameters: dict[str, FeatureTableSetting | None]
    samples: list[ProcessedSample]
    # The reference to classify the features against, when the request named one.
    taxonomy: ReferenceHandle | None = None

    @property
    def prep_sample_idxs(self) -> list[int]:
        return sorted({s.prep_sample_idx for s in self.samples})


@dataclass(frozen=True)
class CohortScope:
    """The cohort a request names, as internal keys: a study, or the live prep_samples
    of named biosamples."""

    study_idx: int | None = None
    # Each named biosample's value, as the caller sent it, to its biosample_idx.
    biosample_idx: dict[str, int] | None = None
    prep_sample_idxs: list[int] = field(default_factory=list)


async def resolve_scope(pool: asyncpg.Pool, request: FeatureTableRequest) -> CohortScope:
    """The study, or the biosamples and their live prep_samples, that `request` names.

    A value that names no study is a 404. Values that name no live biosample refuse the
    request together, with a 422 listing each, as a bulk biosample link does.
    """
    if request.study is not None:
        key, value = request.study.key, request.study.value
        found = await fetch_study_idxs_by_natural_key(pool, key=key, values=[value])
        if value not in found:
            raise CohortError(404, f"no study has {key} {value!r}")
        return CohortScope(study_idx=found[value])

    named = request.biosample
    biosample_idx = await fetch_biosample_idxs_by_identifier(
        pool, key=named.key, values=named.values
    )
    live = await fetch_live_prep_sample_idxs_by_biosample(pool, biosample_idx.values())
    unnamed = [v for v in named.values if biosample_idx.get(v) not in live]
    if unnamed:
        raise CohortError(422, f"these {named.key} values name no biosample: {unnamed}")
    return CohortScope(
        biosample_idx=biosample_idx,
        prep_sample_idxs=[ps for prep_samples in live.values() for ps in prep_samples],
    )


def _params(row: asyncpg.Record) -> dict:
    params = row["params"]
    return json.loads(params) if isinstance(params, str) else (params or {})


def _shared_settings(
    source: Source, processed: list[asyncpg.Record]
) -> dict[str, FeatureTableParameter | None]:
    """The merge-key settings every run in `processed` shares, or a refusal listing each
    setting found, which the caller can name in `parameters` to choose one."""
    found = {tuple(_params(r).get(k) for k in source.merge_keys) for r in processed}
    if len(found) > 1:
        detail = "; ".join(
            ", ".join(f"{k}={v}" for k, v in zip(source.merge_keys, setting, strict=True))
            for setting in sorted(found, key=repr)
        )
        raise CohortError(
            409,
            f"the cohort's {source.method} runs disagree on {', '.join(source.merge_keys)},"
            f" so their {source.noun} are not comparable ({detail}); name one in parameters",
        )
    return dict(zip(source.merge_keys, found.pop(), strict=True))


def value_of(source: Source, request: FeatureTableRequest) -> FeatureTableValueKind:
    """The kind of value `request` asks `source` for, refusing (422) one the method does
    not store, or none when it stores more than one."""
    kinds = sorted(source.value_columns)
    if request.value is None:
        if len(kinds) > 1:
            raise CohortError(
                422,
                f"{source.method} stores {', '.join(kinds)}; name one in the request's"
                " `value` field",
            )
        return kinds[0]
    if request.value not in source.value_columns:
        raise CohortError(422, f"{source.method} stores {', '.join(kinds)}, not {request.value!r}")
    return request.value


async def _shared_references(
    pool: asyncpg.Pool, source: Source, processed: list[asyncpg.Record]
) -> dict[str, ReferenceHandle | None]:
    """The reference each of `source.reference_keys` names in every run of `processed`,
    by its handle, or a refusal (409) naming each reference found."""
    shared: dict[str, ReferenceHandle | None] = {}
    for parameter, key in source.reference_keys:
        found = {_params(r).get(key) for r in processed}
        rows = await pool.fetch(
            "SELECT reference_idx, name, version FROM qiita.reference"
            " WHERE reference_idx = ANY($1::bigint[])",
            [idx for idx in found if idx is not None],
        )
        handles = {
            r["reference_idx"]: ReferenceHandle(name=r["name"], version=r["version"]) for r in rows
        }
        if len(found) > 1:
            named = sorted(
                "none recorded"
                if idx is None
                else f"{handles[idx].name} {handles[idx].version}"
                if idx in handles
                else "a reference since deleted"
                for idx in found
            )
            raise CohortError(
                409,
                f"the cohort's {source.method} runs disagree on {parameter}"
                f" ({'; '.join(named)}), so their {source.noun} are not comparable;"
                " name one in parameters",
            )
        [idx] = found
        if idx is not None and idx not in handles:
            raise CohortError(
                409,
                f"the cohort's {source.method} runs used a {parameter} since deleted,"
                " so the table cannot name it",
            )
        shared[parameter] = None if idx is None else handles[idx]
    return shared


async def _run_params(
    pool: asyncpg.Pool, source: Source, request: FeatureTableRequest
) -> dict[str, FeatureTableParameter | int]:
    """`request.parameters` as runs store them: a named reference as its reference_idx
    (`reference_by_handle`)."""
    run_key = dict(source.reference_keys)
    run_params: dict[str, FeatureTableParameter | int] = {}
    for parameter, value in request.parameters.items():
        if not isinstance(value, ReferenceHandle):
            run_params[parameter] = value
            continue
        run_params[run_key[parameter]] = (await reference_by_handle(pool, value))["reference_idx"]
    return run_params


async def reference_by_handle(pool: asyncpg.Pool, handle: ReferenceHandle) -> asyncpg.Record:
    """The reference that `handle` names (its idx, status, kind and is_host), refused
    (404) when no reference carries that (name, version)."""
    row = await pool.fetchrow(
        "SELECT reference_idx, status, kind, is_host FROM qiita.reference"
        " WHERE name = $1 AND version = $2",
        handle.name,
        handle.version,
    )
    if row is None:
        raise CohortError(404, f"no reference named ({handle.name!r}, {handle.version!r})")
    return row


def source_of(request: FeatureTableRequest) -> Source:
    """The method `request` names, refusing (422) one not in `SOURCES`, a parameter the
    method does not take, or a value it does not store (`value_of`). Reads only the
    request, so it runs before any lookup."""
    source = SOURCES.get(request.method)
    if source is None:
        raise CohortError(
            422,
            f"a feature table of stored values serves {', '.join(sorted(SOURCES))},"
            f" not {request.method!r}",
        )
    references = {parameter for parameter, _ in source.reference_keys}
    takes = [*source.merge_keys, *sorted(references)]
    unknown = sorted(set(request.parameters) - set(takes))
    if unknown:
        raise CohortError(
            422,
            f"{source.method} takes the parameters {', '.join(takes)}; not {', '.join(unknown)}",
        )
    # A reference is named by its handle only, so an idx is never matched against runs.
    mistyped = sorted(
        p
        for p, v in request.parameters.items()
        if (p in references) != isinstance(v, ReferenceHandle)
    )
    if mistyped:
        raise CohortError(
            422,
            f"{', '.join(sorted(references))} each take a reference's name and version,"
            f" and no other parameter does; not {', '.join(mistyped)}",
        )
    value_of(source, request)
    return source


async def resolve_cohort(
    pool: asyncpg.Pool, source: Source, request: FeatureTableRequest, scope: CohortScope
) -> Cohort:
    """The processed samples of `source`'s method over `scope`, each with its column
    name.

    A processed sample is a live QM (`exported_identifier`) of an active run of the
    method whose params contain `request.parameters` (as JSON compares them, a named
    reference as its reference_idx, `_run_params`), and whose
    prep_sample is in the study (live link) or among the named biosamples' prep_samples,
    with neither it nor its biosample retired, so a study cohort and a biosample cohort
    agree, and whose run ENA still makes available (`ena_status` NULL). Each workflow mints one per
    prep_sample that it reported on, so a prep_sample two matching runs processed, or a
    biosample with two processed prep_samples, is two columns. The runs must agree on the
    method's merge keys (`_shared_settings`) and references (`_shared_references`). A
    named biosample that no matching run processed is refused rather than trimmed.
    """
    run_params = await _run_params(pool, source, request)
    # Ordered so the columns' order is the same on every request.
    processed = await pool.fetch(
        "SELECT ei.processing_idx, ei.prep_sample_idx, ps.biosample_idx, ei.export_id, p.params,"
        f"      {BIOSAMPLE_NAME_SQL} AS biosample, ss.ena_status"
        "  FROM qiita.exported_identifier ei"
        "  JOIN qiita.processing p ON p.processing_idx = ei.processing_idx"
        "  JOIN qiita.prep_sample ps ON ps.idx = ei.prep_sample_idx"
        "  JOIN qiita.biosample b ON b.idx = ps.biosample_idx"
        f" {BIOSAMPLE_NAME_JOIN}"
        "  LEFT JOIN qiita.sequenced_sample ss ON ss.prep_sample_idx = ps.idx"
        " WHERE p.workflow = $1 AND p.status = $5 AND p.params @> $2::jsonb"
        "   AND NOT ei.retired AND NOT ps.retired AND NOT b.retired"
        "   AND ($3::bigint IS NULL OR EXISTS ("
        "     SELECT 1 FROM qiita.prep_sample_to_study pst"
        "      WHERE pst.prep_sample_idx = ps.idx AND pst.study_idx = $3 AND NOT pst.retired))"
        "   AND ($4::bigint[] IS NULL OR ps.idx = ANY($4::bigint[]))"
        " ORDER BY ei.prep_sample_idx, ei.processing_idx",
        source.method,
        json.dumps(run_params),
        scope.study_idx,
        None if scope.biosample_idx is None else scope.prep_sample_idxs,
        ProcessingStatus.ACTIVE,
    )
    # Read with the ENA-withdrawn rows, so a refusal can tell them from unprocessed ones.
    withdrawn = {r["biosample_idx"] for r in processed if r["ena_status"] is not None}
    processed = [r for r in processed if r["ena_status"] is None]
    if scope.biosample_idx is not None:
        processed_biosamples = {r["biosample_idx"] for r in processed}
        missing = {v: b for v, b in scope.biosample_idx.items() if b not in processed_biosamples}
        unprocessed = [v for v, b in missing.items() if b not in withdrawn]
        unavailable = [v for v, b in missing.items() if b in withdrawn]
        if missing:
            reasons = []
            if unprocessed:
                reasons.append(
                    f"{len(unprocessed)} have no prep_sample a matching {source.method} run"
                    f" processed: {unprocessed[:5]}"
                )
            if unavailable:
                reasons.append(
                    f"{len(unavailable)} have processed prep_samples only whose sequencing"
                    f" data ENA no longer makes available: {unavailable[:5]}"
                )
            raise CohortError(
                404, f"{len(missing)} named biosample(s) cannot be served: {'; '.join(reasons)}"
            )
    if not processed:
        raise CohortError(
            404, f"no matching {source.method} run processed any of the cohort's prep_samples"
        )
    if any(r["biosample"] is None for r in processed):
        raise RuntimeError("a processed sample's biosample has no accession and no QB")
    parameters = {
        **_shared_settings(source, processed),
        **await _shared_references(pool, source, processed),
    }
    # No cap on runs: a processing is one distinct parameter set fleet-wide, so a cohort
    # matches a handful, and the cohort cap below already bounds the signed scope.
    runs = sorted({r["processing_idx"] for r in processed})

    samples = [
        ProcessedSample(
            processing_idx=r["processing_idx"],
            prep_sample_idx=r["prep_sample_idx"],
            column=FeatureTableSample(export_id=r["export_id"], biosample=r["biosample"]),
        )
        for r in processed
    ]
    cohort = Cohort(
        source=source,
        value_kind=value_of(source, request),
        runs=runs,
        parameters=parameters,
        samples=samples,
        taxonomy=request.taxonomy,
    )
    # A study cohort has no bound, and a biosample may have several prep_samples, while
    # the route reads the cohort under one signed ticket and stages it whole, so refuse a
    # cohort too large for one ticket rather than stage an unbounded table. Narrowing is
    # the caller's to do, since the table's meaning is the whole cohort.
    if len(cohort.prep_sample_idxs) > MAX_COHORT_PREP_SAMPLE_IDX:
        raise CohortError(
            413,
            f"this cohort spans {len(cohort.prep_sample_idxs)} prep_samples, over the"
            f" {MAX_COHORT_PREP_SAMPLE_IDX} a single request serves; name fewer"
            " biosamples, or a smaller study.",
        )
    return cohort


@contextlib.contextmanager
def open_table(
    *, data_plane_url: str, signing_key: bytes, cohort: Cohort, table: str
) -> Iterator[pa.RecordBatchReader]:
    """Stream `table` over the cohort's runs and prep_samples, the two keys the data
    plane scopes these tables by. The row count is checked when the block exits, so
    read the reader to its end inside it. Blocking (Flight is synchronous); callers
    run it off the event loop."""
    scope = {"processing_idx": cohort.runs, "prep_sample_idx": cohort.prep_sample_idxs}
    ticket = sign_ticket(table=table, filter=scope, secret=signing_key)
    with (
        flight.FlightClient(data_plane_url) as client,
        counted_doget(client, ticket, name=table) as reader,
    ):
        yield reader


@contextlib.contextmanager
def open_taxonomy(
    *, data_plane_url: str, signing_key: bytes, reference_idx: int, feature_idxs: list[int]
) -> Iterator[pa.RecordBatchReader]:
    """Stream the reference's taxonomy rows for `feature_idxs`, under a ticket scoped to
    both, as `open_table` streams a table."""
    ticket = sign_ticket(
        table=TAXONOMY_SOURCE_TABLE,
        filter={"reference_idx": [reference_idx], "feature_idx": feature_idxs},
        secret=signing_key,
    )
    with (
        flight.FlightClient(data_plane_url) as client,
        counted_doget(client, ticket, name=TAXONOMY_SOURCE_TABLE) as reader,
    ):
        yield reader


# The relation `stage_values` creates on the caller's connection (`stage_features`
# creates `ft.FEATURE_SEQUENCE_TABLE`).
VALUE_RELATION = "stored_value"


async def mint_feature_labels(
    pool: asyncpg.Pool, *, source: Source, created_by_idx: int, feature_idx: list[int]
) -> pa.Table:
    """`source`'s mint response as Arrow `(<axis key>, export_feature_id)`, minting any
    handle that is absent; the relabel reads the result as the feature label.
    `feature_idx` holds the keys under `source.axis.feature_key`."""
    key = source.axis.feature_key
    handles = await source.mint(pool, **{key: feature_idx}, created_by_idx=created_by_idx)
    return pa.table(
        {
            key: pa.array(list(handles), pa.int64()),
            "export_feature_id": pa.array(list(handles.values()), pa.string()),
        }
    )


class ReadSkewError(Exception):
    """The values and the sequences were read at different lake states: a value names a
    feature the sequences read did not return. Retrying reads both again."""


class StoredDataError(ValueError):
    """The stored rows break an invariant their writers keep, so a retry fails the same
    way."""


class ReferenceTaxonomyError(ValueError):
    """The named reference's stored taxonomy breaks an invariant its loader keeps, so a
    retry fails the same way."""


def stage_cohort_values(con, *, cohort: Cohort, names: str, values: str) -> list[int]:
    """Stage the cohort's values of its value kind into `ft.FEATURE_OUTPUT_TABLE` and
    return the features they name (keys under `source.axis.feature_key`), the ones the
    mint must name.

    The data plane filters runs and prep_samples as two independent lists, so it can
    return a pair the cohort does not hold (a run's rows for a prep_sample it has no QM
    for); only the cohort's pairs are kept. A repeated `(processed sample, feature)`
    value is refused, not summed: the values table holds one per pair (it is
    replace-keyed on run and prep_sample, and a QM is one such pair), so a repeat is a
    fault upstream, and a sum would double a count silently."""
    source = cohort.source
    key = source.axis.feature_key
    con.execute(
        f"CREATE TABLE {ft.FEATURE_OUTPUT_TABLE} AS "
        f"SELECT v.processing_idx, v.prep_sample_idx, v.{key}, "
        f"v.{source.value_columns[cohort.value_kind]} AS value "
        f"FROM {values} v SEMI JOIN {names} n USING (processing_idx, prep_sample_idx)"
    )
    [(repeated,)] = con.execute(
        f"SELECT count(*) - count(DISTINCT (processing_idx, prep_sample_idx, {key}))"
        f" FROM {ft.FEATURE_OUTPUT_TABLE}"
    ).fetchall()
    if repeated:
        raise StoredDataError(
            f"{repeated} stored value(s) repeat a processed sample and feature already"
            f" valued; {source.values_table} holds one value per pair"
        )
    distinct = con.execute(f"SELECT DISTINCT {key} FROM {ft.FEATURE_OUTPUT_TABLE}").fetchall()
    return [f for (f,) in distinct]


def check_cohort_sequences(con, *, sequences: str) -> None:
    """Refuse the staged values unless each of their features has exactly one sequence
    row, holding a sequence, before anything is minted, through the sequences sidecar's
    own check on internal keys. A missing row means the two reads saw different lake
    states (`ReadSkewError`); a repeated row, or one with no sequence, is a stored-data
    fault (`StoredDataError`)."""
    cur = con.execute(
        ft.sequences_diagnostics_sql(
            ft.FEATURE_OUTPUT_TABLE, "feature_idx", sequences, "feature_idx"
        )
    )
    [row] = cur.fetchall()
    diagnostics = dict(zip((c[0] for c in cur.description), row, strict=True))
    try:
        ft.check_sequences_diagnostics(**diagnostics)
    except ValueError as exc:
        if diagnostics["unsequenced_features"]:
            raise ReadSkewError(str(exc)) from exc
        raise StoredDataError(str(exc)) from exc


def stage_features(con, *, sequences: str) -> None:
    """Create `ft.FEATURE_SEQUENCE_TABLE` (feature_idx, feature, sequence, length, md5): each
    feature the table names, under its minted handle (the feature labels `stage_values`
    staged), with the sequence and its md5 — the companion that maps the published handle
    back to a reproducible, sequence-derived id."""
    con.execute(
        f"CREATE TEMP TABLE {ft.FEATURE_SEQUENCE_TABLE} AS"
        " SELECT s.feature_idx, l.feature_id AS feature, s.sequence,"
        "        s.sequence_length_bp::INTEGER AS length, md5(s.sequence) AS md5"
        f" FROM {sequences} s JOIN {ft.FEATURE_LABEL_TABLE} l USING (feature_idx)"
    )


def _clear_relabel(con, axis: ft.RelabelAxis) -> ft.LabelClearance:
    """The shared relabel diagnostics, returning the clearance `labeled_relation_sql`
    requires — the check that refuses a value whose sample has no QM or feature no handle."""
    cur = con.execute(ft.relabel_diagnostics_sql(axis))
    [row] = cur.fetchall()
    row = dict(zip((column[0] for column in cur.description), row, strict=True))
    return ft.check_relabel_diagnostics(**row, axis=axis)


def stage_values(con, *, axis: ft.RelabelAxis, names: str, labels: str) -> None:
    """Relabel the staged cohort values (`stage_cohort_values`) to public names into
    `VALUE_RELATION` (sample, feature, value) through the shared `analytic/label.py`
    relabel: the feature labels (`labels`, the mint response) and the sample labels
    (`names`, each processed sample's QM) feed `labeled_relation_sql` on the source's
    `axis`, held to the same `check_relabel_diagnostics` invariants as the OGU table."""
    con.execute(ft.feature_label_table_sql(labels, axis))
    con.execute(ft.sample_label_table_sql(names, axis))
    con.execute(ft.labeled_relation_sql(clearance=_clear_relabel(con, axis), axis=axis))
    con.execute(
        f"CREATE TEMP TABLE {VALUE_RELATION} AS"
        " SELECT sample_id AS sample, feature_id AS feature, value::DOUBLE AS value"
        f" FROM {ft.LABELED_RELATION}"
    )


def names_table(cohort: Cohort) -> pa.Table:
    """(processing_idx, prep_sample_idx, export_id): each processed sample's QM, in the
    shape of the exported-identifier mint's response."""
    return pa.table(
        {
            "processing_idx": pa.array([s.processing_idx for s in cohort.samples], pa.int64()),
            "prep_sample_idx": pa.array([s.prep_sample_idx for s in cohort.samples], pa.int64()),
            "export_id": pa.array([s.column.export_id for s in cohort.samples], pa.string()),
        }
    )


# The relations `StagedTable` stages the two reads into.
_STAGED_VALUES = "staged_values"
_STAGED_SEQUENCES = "staged_sequences"
_SAMPLE_CODE = "sample_code"
_FEATURE_CODE = "feature_code"


class StagedTable:
    """One cohort's table, staged in its own DuckDB connection: read and checked, then
    relabeled, then streamed. The caller runs each step off the event loop on `con`
    (`miint.run_on_connection`) and mints between them (`mint_feature_labels`).
    `chunks` closes the connection when the stream ends, and `close` does when a step
    fails first."""

    def __init__(self, cohort: Cohort) -> None:
        self.cohort = cohort
        # Whether the answer carries each feature's sequence, read beside the values.
        self.carries_sequences = cohort.source.sequences_table is not None
        self.con = duckdb_connect()
        self._dictionaries: pa.Table | None = None
        self.rows = 0
        # Whether a lineage was asked for; `read_taxonomy` stages it.
        self.lineage_requested = cohort.taxonomy is not None
        self._taxonomy_staged = False

    def close(self) -> None:
        self.con.close()

    def read(
        self, values: pa.RecordBatchReader, sequences: pa.RecordBatchReader | None
    ) -> list[int]:
        """Stage the values and, when the answer carries them, their sequences, and refuse
        what no relabel can fix, so nothing is minted for a refused request; return the
        features the mint must name."""
        if (sequences is not None) != self.carries_sequences:
            expected = "with" if self.carries_sequences else "without"
            raise RuntimeError(
                f"{self.cohort.source.method} values are read {expected} their features' sequences"
            )
        con = self.con
        reads = [(_STAGED_VALUES, values)]
        if sequences is not None:
            reads.append((_STAGED_SEQUENCES, sequences))
        for name, reader in reads:
            with registered(con, f"{name}_stream", reader):
                con.execute(f"CREATE TABLE {name} AS SELECT * FROM {name}_stream")
        with registered(con, "names", names_table(self.cohort)):
            features = stage_cohort_values(
                con, cohort=self.cohort, names="names", values=_STAGED_VALUES
            )
        con.execute(f"DROP TABLE {_STAGED_VALUES}")
        if self.carries_sequences:
            check_cohort_sequences(con, sequences=_STAGED_SEQUENCES)
        return features

    def stage_members(self, members: Iterable[Mapping[str, int]]) -> list[int]:
        """Stage the table's genomes' member features in the named reference, the
        `(feature_idx, genome_idx)` rows of
        `repositories.reference_membership.fetch_genome_members`, as `ft.MAP_TABLE`
        (whose lineage `ft.taxonomy_sidecar_sql` reduces to each genome's), and return
        the features whose lineage `read_taxonomy` must read.

        The pairs come from Postgres, which the control plane reads directly; a client,
        which cannot, reads the same pair set through the lake's genome-map ticket
        (`feature-table build`). Their lineage is read from the lake either way."""
        if not is_genome_keyed(self.cohort.source):
            raise RuntimeError(f"{self.cohort.source.method} features have no members")
        rows = list(members)
        table = pa.table(
            {
                "contig_id": pa.array([r["feature_idx"] for r in rows], pa.int64()),
                "genome_id": pa.array([r["genome_idx"] for r in rows], pa.int64()),
            }
        )
        con = self.con
        with registered(con, "members", table):
            con.execute(f"CREATE TABLE {ft.MAP_TABLE} AS SELECT contig_id, genome_id FROM members")
        distinct = con.execute(f"SELECT DISTINCT contig_id FROM {ft.MAP_TABLE}").fetchall()
        return [f for (f,) in distinct]

    def read_taxonomy(
        self, reads: Iterable[contextlib.AbstractContextManager[pa.RecordBatchReader]]
    ) -> None:
        """Stage the named reference's lineage for the table's features (for genomes,
        their members' `stage_members` returned), from one read per chunk of them,
        refusing a reference that holds two rows for one feature before anything is
        minted."""
        con = self.con
        i = -1
        for i, read in enumerate(reads):
            with read as taxonomy, registered(con, "taxonomy_stream", taxonomy):
                if i == 0:
                    con.execute(ft.taxonomy_table_sql("taxonomy_stream"))
                else:
                    con.execute(ft.taxonomy_append_sql("taxonomy_stream"))
        if i < 0:
            # No reads: the table names no feature (or no genome with a member in the
            # reference), and a ticket cannot name none, so its rank columns come back
            # empty.
            return
        [(repeated,)] = con.execute(ft.repeated_features_sql()).fetchall()
        try:
            ft.refuse_repeated_features(repeated)
        except ValueError as exc:
            raise ReferenceTaxonomyError(str(exc)) from exc
        self._taxonomy_staged = True

    def relabel(self, labels: pa.Table) -> None:
        """Relabel the staged values and features, and code them for streaming."""
        con, cohort = self.con, self.cohort
        genomes = is_genome_keyed(cohort.source)
        with registered(con, "names", names_table(cohort)), registered(con, "labels", labels):
            stage_values(con, axis=cohort.source.axis, names="names", labels="labels")
            if self.carries_sequences:
                stage_features(con, sequences=_STAGED_SEQUENCES)
            if self._taxonomy_staged:
                con.execute(
                    ft.taxonomy_sidecar_sql() if genomes else ft.feature_taxonomy_sidecar_sql()
                )
        # Only the relabeled relations are streamed; the rest would be held until the
        # client has read the whole answer.
        con.execute(f"DROP VIEW {ft.LABELED_RELATION}")
        con.execute(f"DROP TABLE {ft.FEATURE_OUTPUT_TABLE}")
        if self.carries_sequences:
            con.execute(f"DROP TABLE {_STAGED_SEQUENCES}")
        samples = pa.table(
            {
                "sample": pa.array([s.column.export_id for s in cohort.samples], pa.string()),
                "code": pa.array(range(len(cohort.samples)), pa.int32()),
            }
        )
        with registered(con, "samples", samples):
            con.execute(f"CREATE TEMP TABLE {_SAMPLE_CODE} AS SELECT * FROM samples")
        ranks, lineage = "", ""
        if self._taxonomy_staged:
            # A feature the reference does not classify keeps its row, with NULL ranks. A
            # blocked ASV does not get here: the amplicon values view drops it through the
            # same blocklist that hides its taxonomy. The two are read apart, so a feature
            # blocked between the reads would read as unclassified in this one answer. A
            # genome's lineage is its classified members' (`ft.taxonomy_sidecar_sql`), and
            # a blocked member has no taxonomy row, so it does not speak for the genome.
            ranks = "".join(f", t.{quote_rank(r)}" for r in RANK_COLUMNS)
            lineage = f" LEFT JOIN {ft.TAXONOMY_SIDECAR_RELATION} t ON t.feature_id = f.feature"
        elif self.lineage_requested:
            # A lineage was asked for, but the table names no feature, so `read_taxonomy`
            # read none.
            ranks = "".join(f", NULL::VARCHAR AS {quote_rank(r)}" for r in RANK_COLUMNS)
        # Each feature the table names: from its sequence row when the answer carries
        # one, else from its label.
        if self.carries_sequences:
            columns, features = "f.feature, f.sequence, f.length, f.md5", ft.FEATURE_SEQUENCE_TABLE
        else:
            features = f"(SELECT feature_id AS feature FROM {cohort.source.axis.feature_label})"
            columns = "f.feature"
        con.execute(
            f"CREATE TEMP TABLE {_FEATURE_CODE} AS"
            f" SELECT {columns}{ranks},"
            "        (row_number() OVER () - 1)::INTEGER AS code"
            f" FROM {features} f{lineage}"
        )
        if self._taxonomy_staged:
            con.execute(f"DROP VIEW {ft.TAXONOMY_SIDECAR_RELATION}")
            con.execute(f"DROP TABLE {ft.TAXONOMY_TABLE}")
        if genomes:
            con.execute(f"DROP TABLE IF EXISTS {ft.MAP_TABLE}")
        if self.carries_sequences:
            con.execute(f"DROP TABLE {ft.FEATURE_SEQUENCE_TABLE}")
        # Ordered by code because `batches` reads a feature's dictionary entries by
        # position: entry i must be the feature coded i.
        self._dictionaries = con.sql(
            f"SELECT * EXCLUDE (code) FROM {_FEATURE_CODE} ORDER BY code"
        ).to_arrow_table()
        [(self.rows,)] = con.execute(f"SELECT count(*) FROM {VALUE_RELATION}").fetchall()

    def batches(self) -> Iterator[pa.RecordBatch]:
        """The relabeled values as `stream_schema` batches, each row coded against
        dictionaries fixed for the whole stream, so each is sent once."""
        if self._dictionaries is None:
            raise RuntimeError("relabel the staged table before streaming it")
        features = self._dictionaries
        sample_names = pa.array([s.column.export_id for s in self.cohort.samples], pa.string())
        feature_names = features.column("feature").combine_chunks()
        if self.carries_sequences:
            sequences, lengths, md5s = (
                features.column(c).combine_chunks() for c in ("sequence", "length", "md5")
            )
        reader = self.con.sql(
            "SELECT s.code AS sample, f.code AS feature, v.value"
            f" FROM {VALUE_RELATION} v"
            f" JOIN {_SAMPLE_CODE} s ON s.sample = v.sample"
            f" JOIN {_FEATURE_CODE} f ON f.feature = v.feature"
        ).to_arrow_reader(STREAM_BATCH_ROWS)
        rank_names = [
            features.column(r).combine_chunks() for r in RANK_COLUMNS if self.lineage_requested
        ]
        schema = stream_schema(
            _samples(self.cohort), self.rows, carries_sequences=self.carries_sequences
        )
        for batch in reader:
            samples, codes = batch.column("sample"), batch.column("feature")
            sequence_columns = (
                [
                    pa.DictionaryArray.from_arrays(codes, sequences),
                    lengths.take(codes),
                    pa.DictionaryArray.from_arrays(codes, md5s),
                ]
                if self.carries_sequences
                else []
            )
            yield pa.RecordBatch.from_arrays(
                [
                    pa.DictionaryArray.from_arrays(samples, sample_names),
                    pa.DictionaryArray.from_arrays(codes, feature_names),
                    batch.column("value"),
                    *sequence_columns,
                    *(_coded(codes, names) for names in rank_names),
                ],
                schema=schema,
            )

    def chunks(self) -> Iterator[bytes]:
        """The answer's bytes, for a streamed response; closes the connection."""
        try:
            schema = stream_schema(
                _samples(self.cohort), self.rows, carries_sequences=self.carries_sequences
            )
            yield from ipc_chunks(schema, self.batches())
        finally:
            self.close()


def _coded(codes: pa.Array, names: pa.Array) -> pa.DictionaryArray:
    """`codes` against `names`, NULL where the coded feature's entry in `names` is NULL:
    a rank that the reference does not classify."""
    unclassified = names.is_null().take(codes)
    return pa.DictionaryArray.from_arrays(
        pc.if_else(unclassified, pa.scalar(None, codes.type), codes), names.fill_null("")
    )


def _samples(cohort: Cohort) -> FeatureTableSamples:
    """The table's columns, as the answer's metadata carries them."""
    return FeatureTableSamples(
        method=cohort.source.method,
        value_kind=cohort.value_kind,
        parameters=cohort.parameters,
        taxonomy=cohort.taxonomy,
        samples=[s.column for s in cohort.samples],
    )
