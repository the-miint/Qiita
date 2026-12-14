"""qiita user CLI — `qiita feature-table select`, a feature table of stored values.

The control plane's `/feature-table` route answers the cohort's columns, its values as
sparse COO `(sample, feature, value)`, its features' sequences when the method's
features are sequences and, when a reference is named, their lineage, and this writes
them as a bundle with `feature-table build`'s writer. The route is the one
implementation; this writes what it answers, narrowed on this machine by
`--classified-only` to the features that the named reference classifies.

The table is written straight from its COO rows — BIOM and Parquet both take
`(feature_id, sample_id, value)` — so it is never made dense on the way to disk.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, get_args

from qiita_common import analytic as ft
from qiita_common.actions import SYLPH_PROFILE_ACTION_ID
from qiita_common.api_paths import PATH_FEATURE_TABLE_PREFIX, PATH_FEATURE_TABLE_ROOT
from qiita_common.duckdb_relation import registered
from qiita_common.feature_table_stream import FEATURE_TABLE_MEDIA_TYPE, read_feature_table
from qiita_common.models import EXPORT_ENTITY_ID
from qiita_common.models.feature_table import FeatureTableRequest, FeatureTableValueKind
from qiita_common.models.reference import ReferenceHandle
from qiita_common.models.study import StudyLookupKey
from qiita_common.sylph_constants import SYLPH_REFERENCE_IDX_BINDING
from qiita_common.taxonomy import QUOTED_RANK_COLUMNS, rank_columns_sql

from ...stored_feature_table import SOURCES
from .. import _common
from .biosample import _BIOSAMPLE_KEY_BY_CHOICE, _BIOSAMPLE_KEY_CHOICES
from .feature_table import (
    _bundle_targets,
    _companions,
    _tool_versions,
    _write_bundle,
)

MANIFEST_NOTE = (
    "This file records what produced the table beside it: the method, the settings its"
    " runs share, and the processed samples it was built over. A feature table is a selection"
    " over the lake, so the same method over a different cohort yields a different"
    " table — which is why this record is part of the bundle."
)
# Each `--method` choice: the methods whose stored values make a table.
SELECT_METHOD_CHOICES = tuple(sorted(SOURCES))
# Each `--value` choice: every kind of value a method stores.
SELECT_VALUE_CHOICES = get_args(FeatureTableValueKind)
# The values each method that stores more than one takes, for `--value`'s help.
SELECT_VALUE_HELP = "; ".join(
    f"{method}: {' or '.join(sorted(source.value_columns))}"
    for method, source in sorted(SOURCES.items())
    if len(source.value_columns) > 1
)
# Each `--key` choice: a study's identifier kinds, and a biosample's as the biosample
# commands spell them, with export_entity_id (the default) first.
SELECT_KEY_CHOICES = tuple(
    dict.fromkeys((EXPORT_ENTITY_ID, *get_args(StudyLookupKey), *_BIOSAMPLE_KEY_CHOICES))
)

# What each companion that this command writes carries, for its closing summary.
_CARRIES = {"sequences": "sequence", "taxonomy": "taxonomic lineage"}

MAP_NOTE = (
    "This file maps each column of the table beside it, named by its QM (export_id), to"
    " its biosample's public name (biosample), the key to join your sample metadata."
)


def _parameter(text: str) -> tuple[str, Any]:
    """`KEY=VALUE`, with VALUE read as JSON where it parses (150, false) and as a string
    otherwise, since a parameter matches a run's setting by type."""
    key, sep, value = text.partition("=")
    if not sep or not key:
        raise ValueError(f"--parameter takes KEY=VALUE, not {text!r}")
    try:
        return key, json.loads(value)
    except json.JSONDecodeError:
        return key, value


def _request(args: argparse.Namespace) -> FeatureTableRequest:
    named = {} if args.key is None else {"key": _BIOSAMPLE_KEY_BY_CHOICE.get(args.key, args.key)}
    cohort = (
        {"study": {**named, "value": args.study}}
        if args.study is not None
        else {"biosample": {**named, "values": args.biosample}}
    )
    taxonomy = (
        None
        if args.taxonomy is None
        else ReferenceHandle(name=args.taxonomy[0], version=args.taxonomy[1])
    )
    parameters = [_parameter(p) for p in args.parameter or ()]
    if args.sylph_reference_idx is not None:
        if args.method != SYLPH_PROFILE_ACTION_ID:
            raise ValueError(
                f"--sylph-reference-idx is for --method {SYLPH_PROFILE_ACTION_ID},"
                f" not {args.method}"
            )
        parameters.append((SYLPH_REFERENCE_IDX_BINDING, args.sylph_reference_idx))
    repeated = sorted(k for k, n in Counter(k for k, _ in parameters).items() if n > 1)
    if repeated:
        raise ValueError(f"--parameter names {', '.join(repeated)} more than once")
    return FeatureTableRequest(
        method=args.method,
        parameters=dict(parameters),
        value=args.value,
        taxonomy=taxonomy,
        **cohort,
    )


def _carries_sequences(method: str) -> bool:
    """Whether `method`'s answer carries each feature's sequence, and so the bundle a
    sequences companion."""
    return SOURCES[method].sequences_table is not None


def _decoded(table):
    """`table` with its dictionary columns decoded to their values."""
    import pyarrow as pa  # noqa: PLC0415

    return pa.table(
        {
            name: (col.cast(col.type.value_type) if pa.types.is_dictionary(col.type) else col)
            for name, col in zip(table.column_names, table.columns, strict=True)
        }
    )


def _build(args: argparse.Namespace, token: str, con) -> tuple[list[Path], dict[str, int]]:
    """Fetch the cohort's table and write the bundle."""
    body, content_type = _common.fetch_binary(
        args.base_url,
        token,
        f"{PATH_FEATURE_TABLE_PREFIX}{PATH_FEATURE_TABLE_ROOT}",
        accept=FEATURE_TABLE_MEDIA_TYPE,
        json=_request(args).model_dump(exclude_none=True, exclude_defaults=True),
    )
    if _common.media_type(content_type) != FEATURE_TABLE_MEDIA_TYPE:
        raise RuntimeError(f"/feature-table answered {content_type!r}, not a feature table")
    columns, rows = read_feature_table(body)
    if columns.method != args.method:
        raise RuntimeError(f"/feature-table answered {columns.method}, not {args.method}")
    taxonomy = columns.taxonomy
    carries_sequences = _carries_sequences(columns.method)
    if carries_sequences != ("sequence" in rows.column_names):
        raise RuntimeError(
            f"/feature-table answered {columns.method} rows"
            f" {'without' if carries_sequences else 'with'} sequences"
        )
    # One row per value, carrying its feature's sequence when the answer carries
    # sequences and, under --taxonomy, its lineage: the table and each companion are
    # read from it.
    with registered(con, "stored_rows", _decoded(rows)):
        con.execute(
            "CREATE TEMP TABLE stored_values AS SELECT sample, feature, value FROM stored_rows"
        )
        if carries_sequences:
            con.execute(
                # A row whose sequence is NULL names an unsequenced feature, refused below.
                "CREATE TEMP TABLE stored_features AS"
                " SELECT DISTINCT feature, sequence, length, md5 FROM stored_rows"
                " WHERE sequence IS NOT NULL"
            )
        if taxonomy is not None:
            con.execute(
                "CREATE TEMP TABLE stored_taxonomy AS"
                f" SELECT DISTINCT feature, {', '.join(QUOTED_RANK_COLUMNS)} FROM stored_rows"
            )

    # When the answer carries sequences, every feature the table counts needs one,
    # checked before --classified-only narrows, so an unsequenced feature is refused even
    # when the narrowing would drop it.
    if carries_sequences:
        ft.run_diagnostics(
            con,
            ft.sequences_diagnostics_sql("stored_values", "feature", "stored_features", "feature"),
            ft.check_sequences_diagnostics,
        )
    clearances: dict[str, Any] = {}
    dropped = None
    values_from, features_from = "stored_values", "stored_features"
    if args.classified_only:
        # Narrowed here, so the table, its sequences and its lineage lose the same
        # features; `docs/architecture/flight.md` says why the narrowing is the client's.
        con.execute(
            "CREATE TEMP TABLE classified AS SELECT feature FROM stored_taxonomy"
            f" WHERE coalesce({rank_columns_sql()}) IS NOT NULL"
        )
        values_from, features_from = (
            f"{relation} SEMI JOIN classified USING (feature)"
            for relation in (values_from, features_from)
        )
    con.execute(
        f"CREATE TEMP TABLE {ft.LABELED_RELATION} AS"
        " SELECT feature AS feature_id, sample AS sample_id, value"
        f" FROM {values_from}"
    )
    if carries_sequences:
        con.execute(
            f"CREATE TEMP TABLE {ft.FEATURE_SEQUENCE_TABLE} AS SELECT * FROM {features_from}"
        )
    if args.classified_only:
        # fetchall, not fetchone: a pending result would block the next `register`.
        [(asked, kept)] = con.execute(
            "SELECT (SELECT count(DISTINCT feature) FROM stored_values),"
            f" (SELECT count(DISTINCT feature_id) FROM {ft.LABELED_RELATION})"
        ).fetchall()
        # A reference that classifies none of the table's features would empty it
        # without a word, so that is refused rather than written.
        if asked and not kept:
            raise ValueError(
                f"--classified-only would keep nothing: reference ({taxonomy.name!r},"
                f" {taxonomy.version!r}) classifies none of this table's {asked} feature(s)"
            )
        dropped = asked - kept
    if taxonomy is not None:
        # The table's features only, so equal counts below mean equal sets.
        con.execute(
            f"CREATE TEMP TABLE {ft.TAXONOMY_SIDECAR_RELATION} AS"
            " SELECT t.feature AS feature_id, t.* EXCLUDE (feature) FROM stored_taxonomy t"
            f" SEMI JOIN {ft.LABELED_RELATION} l ON l.feature_id = t.feature"
        )
        # The server built this lineage one row per feature and checked it, so this
        # cannot refuse a well-formed answer; it runs because the bundle writer takes
        # only a cleared sidecar.
        clearances["taxonomy"] = ft.run_diagnostics(
            con,
            ft.taxonomy_diagnostics_sql(
                published=f"(SELECT DISTINCT feature_id FROM {ft.LABELED_RELATION})",
                repeated="SELECT count(*) - count(DISTINCT feature) FROM stored_taxonomy",
            ),
            ft.check_taxonomy_diagnostics,
        )
    if carries_sequences:
        clearances["sequences"] = ft.run_diagnostics(
            con, ft.sequences_diagnostics_sql(), ft.check_sequences_diagnostics
        )
    sizes = dict(
        zip(
            ("observations", "samples", "features"),
            con.execute(
                "SELECT count(*), count(DISTINCT sample_id), count(DISTINCT feature_id)"
                f" FROM {ft.LABELED_RELATION}"
            ).fetchone(),
            strict=True,
        )
    )

    identifiers = [s.model_dump() for s in columns.samples]

    def manifest(targets: list[Path]) -> dict[str, Any]:
        return {
            "note": MANIFEST_NOTE,
            "kind": columns.method,
            "value_kind": columns.value_kind,
            # A reference parameter is its public handle, written as JSON.
            "parameters": columns.model_dump(mode="json")["parameters"],
            # The reference that classified the lineage beside the table, when one did:
            # the same features classify differently under another reference, so this is
            # what makes the lineage reproducible.
            "taxonomy": None if columns.taxonomy is None else columns.taxonomy.model_dump(),
            # How many features --classified-only dropped, when it was asked.
            "classified_only": None if dropped is None else {"dropped_features": dropped},
            "feature_id": SOURCES[columns.method].feature_id_note,
            # Each column's QM, not the request's idxs: a published manifest carries
            # only handles a reader can resolve. Sorted so the record does not depend
            # on the order the samples came back in.
            "cohort": sorted(s["export_id"] for s in identifiers),
            **sizes,
            "files": [p.name for p in targets],
            "versions": _tool_versions(con),
        }

    written = _write_bundle(
        con,
        table_path=args.output,
        fmt=args.format,
        identifiers=identifiers,
        manifest=manifest,
        clearances=clearances,
        map_note=MAP_NOTE,
    )
    return written, sizes


def _handle_feature_table_select(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Entry point for `qiita feature-table select`. Fails loudly (exit 1) on the
    first refusal; a failure part-way leaves no bundle file behind."""
    import duckdb  # noqa: PLC0415
    from pydantic import ValidationError  # noqa: PLC0415

    from ...miint import connect_with_miint  # noqa: PLC0415

    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    try:
        # The refusals that need only the flags, before a connection or a read; the
        # write checks the whole bundle again.
        _request(args)
        if args.classified_only and args.taxonomy is None:
            raise ValueError(
                "--classified-only needs --taxonomy NAME VERSION: it keeps the features"
                " that reference classifies"
            )
        companions = (
            *(("sequences",) if _carries_sequences(args.method) else ()),
            *(("taxonomy",) if args.taxonomy else ()),
        )
        _bundle_targets(args.output, args.format, companions=_companions(*companions))
        with contextlib.closing(connect_with_miint()) as con:
            written, sizes = _build(args, token, con)
    except ValidationError as exc:
        _common.print_validation_error(exc)
        return 1
    except _common.httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except _common.httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    except duckdb.Error as exc:
        print(f"error: building the table failed on this machine: {exc}", file=sys.stderr)
        return 1
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    table_path, map_path, manifest_path, *companions = written
    print(
        f"wrote {sizes['samples']} column(s) x {sizes['features']} feature(s),"
        f" {sizes['observations']} observation(s), to {table_path} ({args.format})"
    )
    print(f"and the map needed to read it: {map_path}")
    print(f"and the record of what produced it: {manifest_path}")
    for path in companions:
        name = next(c.name for c in _companions(*_CARRIES) if path.name.endswith(c.suffix))
        print(f"and each feature's {_CARRIES[name]}: {path}")
    return 0
