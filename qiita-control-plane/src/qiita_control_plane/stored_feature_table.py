"""A feature table of stored values: a selection over a cohort, answered as sparse COO.

Unlike `feature-table build`, which computes its table from the whole cohort, this one
selects values the lake already stores, one per (processed sample, feature), from the
runs of a method in `SOURCES`. Features share one `feature_idx` space, so a feature
two runs found is one row, named by its exported-feature handle; the sequences
sidecar maps that handle to its sequence and md5.

The caller names a method, its parameters and a cohort, never a run: which runs answer
is the server's to choose, and they merge only when their features compare
(`Source.merge_keys`). Three steps, each testable alone:
  * `source_of` checks the method and its parameters, `resolve_scope` looks up the study
    or biosamples the request names by any of their identifiers, and `resolve_cohort`
    picks the processed samples of the matching runs among them, each a column under
    its QM;
  * `open_table` streams their values, or their features' sequences, under one signed
    scope, into a `StagedTable`;
  * `mint_feature_labels` names each feature, and `StagedTable.relabel` relabels the
    reads on `ft.FEATURE_AXIS` into public handles only, through `stage_values` /
    `stage_features`, before `StagedTable.chunks` streams the answer.

Nothing is made dense. Internal idxs are join keys and never reach the output.
"""

from __future__ import annotations

import contextlib
import io
import json
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

import asyncpg
import duckdb
import pyarrow as pa
import pyarrow.flight as flight
from qiita_common import analytic as ft
from qiita_common.amplicon_constants import (
    AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
    AMPLICON_SEQUENCE_TABLE,
    ORIENT_PRIMER_BINDING,
    TRIM_BINDING,
)
from qiita_common.duckdb_relation import registered
from qiita_common.flight_stream import counted_doget, counted_reader
from qiita_common.models import MAX_COHORT_PREP_SAMPLE_IDX
from qiita_common.models.feature_table import (
    FeatureTableParameter,
    FeatureTableRequest,
    FeatureTableSample,
    FeatureTableSamples,
    FeatureTableValueKind,
)
from qiita_common.models.processing import ProcessingStatus

from .auth.tickets import sign_ticket
from .repositories.biosample import fetch_biosample_idxs_by_identifier
from .repositories.exported_feature import mint_observed_features
from .repositories.prep_sample import fetch_live_prep_sample_idxs_by_biosample
from .repositories.study import fetch_study_idxs_by_natural_key
from .sample_names import BIOSAMPLE_NAME_JOIN, BIOSAMPLE_NAME_SQL


@dataclass(frozen=True)
class Source:
    """Where a method's runs keep their values, and what makes two comparable."""

    method: str
    value_kind: FeatureTableValueKind
    values_table: str
    # The values table's column holding a cell's value.
    value_column: str
    # The table holding each feature's sequence, keyed by feature_idx.
    sequences_table: str
    # The run params whose difference makes two runs' features incomparable: the
    # parameters a request may narrow the runs by.
    merge_keys: tuple[str, ...]
    # What a feature is, for refusals ("... so their ASVs are not comparable").
    noun: str
    # What a feature id is, for the bundle manifest.
    feature_id_note: str
    # The exported-feature mint that names this method's features
    # (`repositories.exported_feature`), returning `feature_idx -> handle`.
    mint: Callable[..., Awaitable[dict[int, str]]]


# The registry of methods `/feature-table` can answer. A method belongs here when its
# values are a persisted per-cell COO — one stored value per (sample, feature); the
# metagenomic OGU table is cohort-pooled compute (served separately by
# `feature-table build`), so it is not one here. Keyed on the `processing.workflow`
# value, so a key is a workflow name.
SOURCES: dict[str, Source] = {
    # The trim length is the ASV's length, and orientation decides which strand it
    # is read on: ASVs from runs differing in these are different features, so
    # merging them would yield disjoint blocks under one table's name. Other params
    # (the SortMeRNA reference, the workflow version) change which reads survive,
    # not what an ASV is.
    "amplicon": Source(
        method="amplicon",
        value_kind="count",
        values_table=AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
        value_column="count",
        sequences_table=AMPLICON_SEQUENCE_TABLE,
        merge_keys=(TRIM_BINDING, ORIENT_PRIMER_BINDING),
        noun="ASVs",
        feature_id_note="exported-feature handle (QF); the sequence companion maps it to md5",
        mint=mint_observed_features,
    ),
}

# One `/feature-table` answer: one Arrow IPC stream, a row per stored value, carrying
# its feature's sequence, length and md5. The table's columns (`FeatureTableSamples`)
# ride as JSON in the schema's metadata under `SAMPLES_METADATA_KEY`, so they arrive
# before the first row and include a processed sample with no values.
FEATURE_TABLE_MEDIA_TYPE = "application/vnd.apache.arrow.stream"
SAMPLES_METADATA_KEY = b"qiita:feature-table"
# The stream's row count, known before the first byte: a stream cut between two batches
# still parses, as a shorter table, so a reader checks its rows against this
# (`counted_reader`), as a Flight reader checks a DoGet against `count_doget`.
ROWS_METADATA_KEY = b"qiita:rows"

# Dictionary-encoded names: each sample and feature id, and each feature's sequence and
# md5, is sent once, and each row carries small integer codes and its value. Plain
# strings would repeat them per observation, making the stream larger than a dense TSV.
_NAME = pa.dictionary(pa.int32(), pa.string())
STREAM_SCHEMA = pa.schema(
    [
        ("sample", _NAME),
        ("feature", _NAME),
        ("value", pa.float64()),
        ("sequence", _NAME),
        ("length", pa.int32()),
        ("md5", _NAME),
    ]
)
# Rows per streamed batch.
STREAM_BATCH_ROWS = 65_536


class CohortError(Exception):
    """A request the cohort cannot answer; `status` is the HTTP status it maps to."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


@dataclass(frozen=True)
class ProcessedSample:
    processing_idx: int
    prep_sample_idx: int
    column: FeatureTableSample


@dataclass(frozen=True)
class Cohort:
    source: Source
    runs: list[int]
    # The settings the runs share (`FeatureTableSamples.parameters`).
    parameters: dict[str, FeatureTableParameter | None]
    samples: list[ProcessedSample]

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


def source_of(request: FeatureTableRequest) -> Source:
    """The method `request` names, refusing (422) one not in `SOURCES` or a parameter the
    method does not take. Reads only the request, so it runs before any lookup."""
    source = SOURCES.get(request.method)
    if source is None:
        raise CohortError(
            422,
            f"a feature table of stored values serves {', '.join(sorted(SOURCES))},"
            f" not {request.method!r}",
        )
    unknown = sorted(set(request.parameters) - set(source.merge_keys))
    if unknown:
        raise CohortError(
            422,
            f"{source.method} takes the parameters {', '.join(source.merge_keys)};"
            f" not {', '.join(unknown)}",
        )
    return source


async def resolve_cohort(
    pool: asyncpg.Pool, source: Source, request: FeatureTableRequest, scope: CohortScope
) -> Cohort:
    """The processed samples of `source`'s method over `scope`, each with its column
    name.

    A processed sample is a live QM (`exported_identifier`) of an active run of the
    method whose params contain `request.parameters` (as JSON compares them), and whose
    prep_sample is in the study (live link) or among the named biosamples' prep_samples,
    with neither it nor its biosample retired, so a study cohort and a biosample cohort
    agree, and whose run ENA still makes available (`ena_status` NULL). Each workflow mints one per
    prep_sample it reported on, so a prep_sample two matching runs processed, or a
    biosample with two processed prep_samples, is two columns. The runs must agree on the
    method's merge keys (`_shared_settings`). A named biosample no matching run processed
    is refused rather than trimmed.
    """
    # Ordered so the answer, and the columns' order in it, is the same on every request.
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
        json.dumps(request.parameters),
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
                    f"{len(unavailable)} have processed prep_samples only from runs ENA no"
                    f" longer makes available: {unavailable[:5]}"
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
    parameters = _shared_settings(source, processed)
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
    cohort = Cohort(source=source, runs=runs, parameters=parameters, samples=samples)
    # A study cohort has no bound, and a biosample may have several prep_samples, while
    # the route reads the whole Flight stream into one response, so refuse a cohort too
    # large to sign as a single ticket rather than buffer an unbounded table. Narrowing
    # is the caller's to do, since the table's meaning is the whole cohort.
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


# The relation `stage_values` creates on the caller's connection (`stage_features`
# creates `ft.FEATURE_SEQUENCE_TABLE`).
VALUE_RELATION = "stored_value"


async def mint_feature_labels(
    pool: asyncpg.Pool, *, source: Source, created_by_idx: int, feature_idx: list[int]
) -> pa.Table:
    """`source`'s mint response as Arrow `(feature_idx, export_feature_id)`, minting any
    handle that is absent; the relabel reads the result as the feature label."""
    handles = await source.mint(pool, feature_idx=feature_idx, created_by_idx=created_by_idx)
    ordered = sorted(handles)
    return pa.table(
        {
            "feature_idx": pa.array(ordered, pa.int64()),
            "export_feature_id": pa.array([handles[f] for f in ordered], pa.string()),
        }
    )


def stage_features(con, *, sequences: str) -> None:
    """Create `ft.FEATURE_SEQUENCE_TABLE` (feature_idx, feature, sequence, length, md5): each
    feature under its minted handle (the feature labels `stage_values` staged), with the
    sequence and its md5 — the companion that maps the published handle back to a
    reproducible, sequence-derived id."""
    con.execute(
        f"CREATE TEMP TABLE {ft.FEATURE_SEQUENCE_TABLE} AS"
        " SELECT s.feature_idx, l.feature_id AS feature, s.sequence,"
        "        s.sequence_length_bp::INTEGER AS length, md5(s.sequence) AS md5"
        f" FROM {sequences} s JOIN {ft.FEATURE_LABEL_TABLE} l USING (feature_idx)"
    )


def _clear_relabel(con) -> ft.LabelClearance:
    """The shared relabel diagnostics, returning the clearance `labelled_relation_sql`
    requires — the check that refuses a value whose sample has no QM or feature no handle."""
    cur = con.execute(ft.relabel_diagnostics_sql(ft.FEATURE_AXIS))
    row = dict(zip((column[0] for column in cur.description), cur.fetchone(), strict=True))
    return ft.check_relabel_diagnostics(**row, axis=ft.FEATURE_AXIS)


def stage_values(con, *, source: Source, names: str, values: str, labels: str) -> None:
    """Relabel `values` to public names into `VALUE_RELATION` (sample, feature, value)
    through the shared `analytic/label.py` relabel.

    The feature labels (`labels`, the mint response), the sample labels (`names`, each
    processed sample's QM) and the values feed `labelled_relation_sql` on
    `ft.FEATURE_AXIS`, held to the same `check_relabel_diagnostics` invariants as the OGU
    table. A repeated `(processed sample, feature)` value is refused, not summed: the
    values table holds one per pair (it is replace-keyed on run and prep_sample, and a QM
    is one such pair), so a repeat is a fault upstream, and a sum would double a count
    silently."""
    con.execute(ft.feature_label_table_sql(labels, ft.FEATURE_AXIS))
    con.execute(ft.sample_label_table_sql(names, ft.FEATURE_AXIS))
    # The data plane filters runs and prep_samples as two independent lists, so it can
    # return a pair the cohort does not hold (a run's rows for a prep_sample it has no QM
    # for). Only the cohort's pairs are relabeled.
    con.execute(
        f"CREATE TABLE {ft.FEATURE_OUTPUT_TABLE} AS "
        f"SELECT v.processing_idx, v.prep_sample_idx, v.feature_idx, "
        f"v.{source.value_column} AS value "
        f"FROM {values} v SEMI JOIN {names} n USING (processing_idx, prep_sample_idx)"
    )
    [(repeated,)] = con.execute(
        "SELECT count(*) - count(DISTINCT (processing_idx, prep_sample_idx, feature_idx))"
        f" FROM {ft.FEATURE_OUTPUT_TABLE}"
    ).fetchall()
    if repeated:
        raise ValueError(
            f"{repeated} stored value(s) repeat a processed sample and feature already"
            f" valued; {source.values_table} holds one value per pair"
        )
    con.execute(ft.labelled_relation_sql(clearance=_clear_relabel(con), axis=ft.FEATURE_AXIS))
    con.execute(
        f"CREATE TEMP TABLE {VALUE_RELATION} AS"
        " SELECT sample_id AS sample, feature_id AS feature, value::DOUBLE AS value"
        f" FROM {ft.LABELLED_RELATION}"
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


class ReadSkewError(Exception):
    """The values and the sequences were read at different lake states: a value names a
    feature the sequences read did not return. Retrying reads both again."""


# The relations `StagedTable` stages the two reads into.
_STAGED_VALUES = "staged_values"
_STAGED_SEQUENCES = "staged_sequences"
_SAMPLE_CODE = "sample_code"
_FEATURE_CODE = "feature_code"


class StagedTable:
    """One cohort's table, staged in its own DuckDB connection: read, then relabeled,
    then streamed. Each step runs off the event loop; the minting between them is the
    caller's (`mint_feature_labels`). `chunks` closes the connection when the stream
    ends, and `close` does when a step fails first."""

    def __init__(self, cohort: Cohort) -> None:
        self.cohort = cohort
        self.con = duckdb.connect()
        self._dictionaries: pa.Table | None = None
        self.rows = 0

    def close(self) -> None:
        self.con.close()

    def read(self, values: pa.RecordBatchReader, sequences: pa.RecordBatchReader) -> list[int]:
        """Stage both reads, and return the features to name: those of the cohort's
        values, and of the sequences read beside them."""
        for name, reader in ((_STAGED_VALUES, values), (_STAGED_SEQUENCES, sequences)):
            with registered(self.con, f"{name}_stream", reader):
                self.con.execute(f"CREATE TABLE {name} AS SELECT * FROM {name}_stream")
        with registered(self.con, "names", names_table(self.cohort)):
            rows = self.con.execute(
                f"SELECT feature_idx FROM {_STAGED_SEQUENCES}"
                f" UNION SELECT v.feature_idx FROM {_STAGED_VALUES} v"
                " SEMI JOIN names USING (processing_idx, prep_sample_idx)"
                " ORDER BY feature_idx"
            ).fetchall()
        return [f for (f,) in rows]

    def relabel(self, labels: pa.Table) -> None:
        """Relabel the staged reads through `stage_values` / `stage_features` and their
        checks, so every refusal happens before the first byte is sent."""
        con, cohort = self.con, self.cohort
        with registered(con, "names", names_table(cohort)), registered(con, "labels", labels):
            stage_values(
                con, source=cohort.source, names="names", values=_STAGED_VALUES, labels="labels"
            )
            stage_features(con, sequences=_STAGED_SEQUENCES)
        cur = con.execute(ft.sequences_diagnostics_sql())
        [row] = cur.fetchall()
        try:
            ft.check_sequences_diagnostics(
                **dict(zip((c[0] for c in cur.description), row, strict=True))
            )
        except ValueError as exc:
            raise ReadSkewError(str(exc)) from exc
        samples = pa.table(
            {
                "sample": pa.array([s.column.export_id for s in cohort.samples], pa.string()),
                "code": pa.array(range(len(cohort.samples)), pa.int32()),
            }
        )
        with registered(con, "samples", samples):
            con.execute(f"CREATE TEMP TABLE {_SAMPLE_CODE} AS SELECT * FROM samples")
        con.execute(
            f"CREATE TEMP TABLE {_FEATURE_CODE} AS"
            " SELECT feature, sequence, length, md5,"
            "        (row_number() OVER (ORDER BY feature) - 1)::INTEGER AS code"
            f" FROM {ft.FEATURE_SEQUENCE_TABLE}"
        )
        self._dictionaries = con.sql(
            f"SELECT feature, sequence, length, md5 FROM {_FEATURE_CODE} ORDER BY code"
        ).to_arrow_table()
        [(self.rows,)] = con.execute(f"SELECT count(*) FROM {VALUE_RELATION}").fetchall()

    def batches(self) -> Iterator[pa.RecordBatch]:
        """The relabeled values as `STREAM_SCHEMA` batches, each row coded against
        dictionaries fixed for the whole stream, so each is sent once."""
        if self._dictionaries is None:
            raise RuntimeError("relabel the staged table before streaming it")
        features = self._dictionaries
        sample_names = pa.array([s.column.export_id for s in self.cohort.samples], pa.string())
        feature_names, sequences, lengths, md5s = (
            features.column(c).combine_chunks() for c in ("feature", "sequence", "length", "md5")
        )
        reader = self.con.sql(
            "SELECT s.code AS sample, f.code AS feature, v.value"
            f" FROM {VALUE_RELATION} v"
            f" JOIN {_SAMPLE_CODE} s ON s.sample = v.sample"
            f" JOIN {_FEATURE_CODE} f ON f.feature = v.feature"
        ).to_arrow_reader(STREAM_BATCH_ROWS)
        for batch in reader:
            samples, codes = batch.column("sample"), batch.column("feature")
            yield pa.RecordBatch.from_arrays(
                [
                    pa.DictionaryArray.from_arrays(samples, sample_names),
                    pa.DictionaryArray.from_arrays(codes, feature_names),
                    batch.column("value"),
                    pa.DictionaryArray.from_arrays(codes, sequences),
                    lengths.take(codes),
                    pa.DictionaryArray.from_arrays(codes, md5s),
                ],
                schema=STREAM_SCHEMA,
            )

    def chunks(self) -> Iterator[bytes]:
        """The answer's bytes, for a streamed response; closes the connection."""
        try:
            yield from ipc_chunks(stream_schema(self.cohort, self.rows), self.batches())
        finally:
            self.close()


def stream_schema(cohort: Cohort, rows: int) -> pa.Schema:
    """`STREAM_SCHEMA`, carrying the cohort's columns and the row count in its metadata."""
    samples = FeatureTableSamples(
        method=cohort.source.method,
        value_kind=cohort.source.value_kind,
        parameters=cohort.parameters,
        samples=[s.column for s in cohort.samples],
    )
    return STREAM_SCHEMA.with_metadata(
        {SAMPLES_METADATA_KEY: samples.model_dump_json(), ROWS_METADATA_KEY: str(rows)}
    )


class _Pending(io.RawIOBase):
    """A write-only sink that hands back what was written since the last `take`."""

    def __init__(self) -> None:
        self._parts: list[bytes] = []

    def writable(self) -> bool:
        return True

    def write(self, b) -> int:
        self._parts.append(bytes(b))
        return len(b)

    def take(self) -> bytes:
        out = b"".join(self._parts)
        self._parts.clear()
        return out


def ipc_chunks(schema: pa.Schema, batches: Iterator[pa.RecordBatch]) -> Iterator[bytes]:
    """`batches` as an Arrow IPC stream, yielded as it is written. A failure part-way
    raises out of here, which aborts the response before its end, and a reader that
    still parses what arrived finds fewer rows than `ROWS_METADATA_KEY` states."""
    sink = _Pending()
    writer = pa.ipc.new_stream(sink, schema)
    yield sink.take()
    for batch in batches:
        writer.write_batch(batch)
        yield sink.take()
    writer.close()
    yield sink.take()


@contextlib.contextmanager
def open_feature_table(body: bytes) -> Iterator[tuple[FeatureTableSamples, pa.RecordBatchReader]]:
    """A `/feature-table` answer's columns, and a reader over its rows whose count is
    checked against the answer's own when the block exits: read it to its end inside."""
    reader = pa.ipc.open_stream(body)
    metadata = reader.schema.metadata or {}
    if SAMPLES_METADATA_KEY not in metadata or ROWS_METADATA_KEY not in metadata:
        raise ValueError("the answer's schema carries no feature-table columns")
    samples = FeatureTableSamples.model_validate_json(metadata[SAMPLES_METADATA_KEY])
    with counted_reader(
        reader,
        expected_rows=int(metadata[ROWS_METADATA_KEY]),
        name="feature table",
        require_drained=True,
    ) as rows:
        yield samples, rows
