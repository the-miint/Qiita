"""qiita CLI — `mask export`.

The roster route selects the prep_samples that the caller names by public handles (a
study's `QS`, biosamples' `QB`, a run's `instrument_run_id`) and may read, and resolves
each across the named mask's similarity group. A `processed` one is exported from the
mask named in its resolution, and the others are listed and skipped. Each file is named
by public identifiers only (`_export_stem`). The output directory carries a manifest
(`MANIFEST_NAME`) naming, per exported file, the prep_sample's and the mask's public
handles.
"""

import argparse
import base64
import contextlib
import fcntl
import itertools
import json
import math
import os
import re
import sys
import tempfile
import time
from pathlib import Path

import httpx
from pydantic import TypeAdapter, ValidationError
from qiita_common.api_paths import (
    PATH_READ_MASKED_EXPORT,
    PATH_READ_MASKED_EXPORT_TICKET,
    PATH_READ_MASKED_PREFIX,
)
from qiita_common.data_plane_errors import is_data_plane_transient
from qiita_common.flight_constants import ipc_compression_headers
from qiita_common.flight_stream import StreamRowCountMismatch, count_doget, counted_stream
from qiita_common.models import (
    BIOSAMPLE_EXPORT_PREFIX,
    EXPORT_ID_PREFIX,
    STUDY_EXPORT_PREFIX,
    BiosampleExportEntityId,
    MaskedReadExportLeftOut,
    MaskedReadExportRoster,
    MaskedReadExportRosterSample,
    PublicSampleResolution,
    StudyExportEntityId,
    handle_pattern,
)
from qiita_common.parquet import PARQUET_COMPRESSION, RowGroupBuffer
from qiita_common.sql import sql_string_literal

from qiita_control_plane.miint import connect_with_miint

from .. import _common

# Conservative accession charset: the accession is the leading filename
# component AND (via the output path) is interpolated into the DuckDB COPY SQL,
# so reject anything outside [A-Za-z0-9._-] — that excludes '/' (path traversal)
# and "'" (SQL-string break). ENA/NCBI accessions are alphanumeric in practice.
_SAFE_ACCESSION = re.compile(r"^[A-Za-z0-9._-]+$")


# The read_masked macro's columns, in the verbatim order the miint FORMAT FASTQ
# writer requires (read_id, sequence1, qual1, sequence2, qual2). Projected by the
# fastq COPY; aliasing any of these away raises a BinderException (pinned by the
# orchestrator's masked-export fastq contract test).
_READ_MASKED_COLUMNS = "read_id, sequence1, qual1, sequence2, qual2"


# How long a prep_sample's export is retried after the data plane or the control
# plane became unreachable. A data plane draining for a restart refuses new requests
# for as long as its in-flight ones run, up to the unit's TimeoutStopSec
# (deploy/systemd/qiita-data-plane@.service), so the default matches that bound.
DEFAULT_EXPORT_RETRY_SECONDS = 3900.0


def _retry_seconds_arg(value: str) -> float:
    """argparse `type=` for --retry-seconds: a finite number of seconds, 0 or more."""
    try:
        seconds = float(value)
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds) or seconds < 0:
        raise argparse.ArgumentTypeError(f"must be a finite number >= 0, got {value!r}")
    return seconds


# The longest wait between two attempts of one prep_sample.
_EXPORT_RETRY_MAX_DELAY_S = 30.0

# A control-plane answer that means a proxy found nothing behind it, as during a
# control-plane restart.
_TRANSIENT_HTTP_STATUSES = frozenset({502, 503, 504})


def _export_failure_is_transient(exc: BaseException) -> bool:
    """True if a prep_sample's export failed because a service was unreachable rather
    than because of the request or the output.

    A data plane that goes away mid-stream reaches here as whatever was reading the
    stream raised: a Flight error, an `OSError` from the parquet path's reader, or a
    `duckdb.Error` from the fastq COPY over it, each carrying the gRPC message the
    data-plane classifier matches. Gated on those types, as the runner gates on the
    pyarrow ones, so a bug's message cannot match by text."""
    import duckdb  # noqa: PLC0415
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.flight as flight  # noqa: PLC0415

    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in _TRANSIENT_HTTP_STATUSES
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, (flight.FlightError, OSError, duckdb.Error, pa.ArrowException)):
        return is_data_plane_transient(exc)
    return False


def _with_retry(export_one, name: str, retry_seconds: float):
    """Run `export_one()`, retrying on a transient failure until `retry_seconds` have
    passed since the first one. Each attempt starts the prep_sample (`name`, as
    `_sample_name` gives it) over: its files are committed all-or-nothing
    (`_commit_partials`), so a failed attempt leaves none."""
    deadline = None
    attempt = 0
    while True:
        try:
            return export_one()
        except Exception as exc:
            if not _export_failure_is_transient(exc):
                raise
            now = time.monotonic()
            if deadline is None:
                deadline = now + retry_seconds
            if now >= deadline:
                raise
            delay = min(_EXPORT_RETRY_MAX_DELAY_S, 2.0**attempt, deadline - now)
            print(
                f"{name}: {type(exc).__name__}: {str(exc)[:200]}; retrying in {delay:.0f}s",
                file=sys.stderr,
            )
            time.sleep(delay)
            attempt += 1


def _commit_partials(copy_fn, pairs: list[tuple[Path, Path]]) -> None:
    """`_common.commit_partials` at mode 0600: these reads are privacy-masked sequence
    data, so each partial is chmod'd *before* its rename and the file is never visible
    at its final name under a looser umask, even for an instant. The all-or-nothing
    commit itself is shared — see there."""
    _common.commit_partials(copy_fn, pairs, mode=0o600)


def _peek_paired(reader):
    """Decide single-end vs paired from the Arrow `reader` WITHOUT draining it.

    A prep_sample is uniformly single- or paired-end — the mask filter drops
    reads but never changes R1/R2 layout — so the first non-empty batch is
    representative. Read leading batches until one carries rows, read pairing off
    that batch's `sequence2` null-ness, then return `(paired, stream)` where
    `stream` re-prepends the peeked batches in front of the still-unconsumed tail.
    This lets the fastq COPY stream straight through (bounded to one batch) rather
    than materializing the whole sample just to choose its output target. An empty
    stream (no rows at all) reports single-end."""
    import pyarrow as pa  # noqa: PLC0415

    schema = reader.schema
    sequence2_idx = schema.get_field_index("sequence2")
    peeked: list = []
    paired = False
    for batch in reader:
        peeked.append(batch)
        if batch.num_rows:
            paired = batch.column(sequence2_idx).null_count < batch.num_rows
            break
    stream = pa.RecordBatchReader.from_batches(schema, itertools.chain(peeked, reader))
    return paired, stream


def _write_masked_sample(
    reader, stem: str, output_dir: Path, fmt: str, con, verify=None
) -> list[str]:
    """Write one sample's streamed masked reads under output_dir, atomically (via
    a `.partial` sibling renamed into place) and chmod 0600, and return the names
    of the files committed. Both formats stream the Arrow `reader` (bounded memory,
    no full materialization):

      parquet — stream straight to a `pyarrow.parquet.ParquetWriter` (zstd) into
                one `<stem>.parquet`. No DuckDB hop, so the bulk read bytes are
                never materialized into DuckDB vectors and the scan never touches
                Acero (which is why the parquet path needs no buffer realignment —
                see `_handle_mask_export`). `con` is unused (pass None). The
                writer is opened from `reader.schema`, so a zero-row stream still
                produces a valid empty `<stem>.parquet`.
      fastq   — stream through the caller's shared miint DuckDB `con` (the FORMAT
                FASTQ writer lives in DuckDB+miint; `con` is reused across all
                samples). Output is gzip-compressed (`<stem>.fastq.gz`). The
                manifest carries no paired flag, so pairing is read from the data
                (`sequence2` null-ness) by peeking the first batch (`_peek_paired`),
                without draining the single-pass reader. A single-end sample → one
                `<stem>.fastq.gz`; a paired sample → `<stem>.R1.fastq.gz` +
                `<stem>.R2.fastq.gz` via miint's `{ORIENTATION}` placeholder
                (paired rows into a single path are a hard error in the writer;
                should the per-sample SE/PE uniformity ever break, a misdetected
                single-end COPY hits that error and fails loudly).

    `verify`, when given, runs after the write and before the `.partial` files are
    renamed into place: a stream whose row count check fails leaves no file."""

    def _then_verify(write) -> None:
        write()
        if verify is not None:
            verify()

    if fmt == "parquet":
        import pyarrow.parquet as pq  # noqa: PLC0415

        partial = output_dir / f"{stem}.parquet.partial"

        def _write_parquet() -> None:
            writer = pq.ParquetWriter(partial, reader.schema, compression=PARQUET_COMPRESSION)
            try:
                buffer = RowGroupBuffer(writer)
                for batch in reader:
                    buffer.add(batch)
                buffer.flush()
            finally:
                writer.close()

        _commit_partials(
            lambda: _then_verify(_write_parquet), [(partial, output_dir / f"{stem}.parquet")]
        )
        return [f"{stem}.parquet"]
    if fmt == "fastq":
        paired, stream = _peek_paired(reader)
        con.register("masked", stream)
        pairs = [
            (output_dir / f"{name}.partial", output_dir / name)
            for name in _fastq_names(stem, paired=paired)
        ]
        if paired:
            # `{ORIENTATION}` expands to R1/R2, so the one COPY emits both
            # `<stem>.R1.fastq.gz.partial` and `<stem>.R2.fastq.gz.partial`.
            target = output_dir / f"{stem}.{{ORIENTATION}}.fastq.gz.partial"
        else:
            target = pairs[0][0]
        _commit_partials(
            lambda: _then_verify(
                lambda: con.execute(
                    f"COPY (SELECT {_READ_MASKED_COLUMNS} FROM masked) "
                    f"TO {sql_string_literal(target)} (FORMAT FASTQ, COMPRESSION 'gzip')"
                )
            ),
            pairs,
        )
        return [final.name for _, final in pairs]
    raise ValueError(f"unsupported export format: {fmt!r}")


def _fastq_names(stem: str, *, paired: bool) -> list[str]:
    """The fastq files one prep_sample's export commits: `<stem>.fastq.gz`, or
    `<stem>.R1.fastq.gz` and `<stem>.R2.fastq.gz` when paired. The writer
    commits these and the never-overwrite pre-scan looks for them, so a rename
    cannot leave the pre-scan checking names the writer no longer uses."""
    if paired:
        return [f"{stem}.R1.fastq.gz", f"{stem}.R2.fastq.gz"]
    return [f"{stem}.fastq.gz"]


def _export_stem(biosample_accession: str, export_id: str) -> str:
    """Per-sample output filename stem, single-sourced so the export loop and the
    pre-scans can't drift: ``<biosample_accession>.<export_id>``, where `export_id` is
    the prep_sample's handle under the mask it is exported from, as the roster names
    it. Both are public; no `_idx` is in the name."""
    return f"{biosample_accession}.{export_id}"


# The data files that this command writes, by name: `_export_stem` followed by a
# suffix that `_candidate_names` produces. A name not matching it is not an export
# data file, and is never counted or rewritten.
_DATA_SUFFIX = r"\.(?:parquet|fastq\.gz|R[12]\.fastq\.gz)$"
_EXPORT_NAME = re.compile(r"^[A-Za-z0-9._-]+\." + handle_pattern(EXPORT_ID_PREFIX) + _DATA_SUFFIX)


def _unrecorded_files(output_dir: Path, recorded: dict[str, dict]) -> list[str]:
    """The export data files in `output_dir` (named by `_EXPORT_NAME`) that its
    manifest does not record, sorted."""
    return sorted(
        entry.name
        for entry in output_dir.iterdir()
        if entry.is_file() and _EXPORT_NAME.match(entry.name) and entry.name not in recorded
    )


def _parquet_row_count(path: Path) -> int:
    """Record count of an existing parquet export, read from the footer metadata
    only — no row data is scanned. The export writes one row per masked-read record
    (a pair counts once), so this lines up with the data plane's read_masked row
    count directly."""
    import pyarrow.parquet as pq  # noqa: PLC0415

    return pq.ParquetFile(path).metadata.num_rows


# The output directory's record of which prep_sample and which mask each exported file
# holds, by public handle: `{"files": {<file name>: {"export_id": "QM…",
# "biosample_accession": …, "export_processing_id": "QP…", "decisions": {…}}}}`, where
# `decisions` is the roster's `DecisionProvenance` (the output-equivalence verdicts the run grouped
# the masks under), plus `"deprecated": true`
# on a file exported from a deprecated mask under --include-deprecated. Each prep_sample's entries
# are merged in after its files are committed, or after its parquet is found up to date,
# under a lock (`_record_in_export_manifest`). The overwrite check reads it: a file it names under
# another mask's handle is never overwritten.
MANIFEST_NAME = "masked-read-export.manifest.json"


def _read_export_manifest(output_dir: Path) -> dict[str, dict]:
    """The `files` map of `output_dir`'s manifest, or `{}` when there is none.
    Raises ValueError when the file is not a manifest this command wrote."""
    path = output_dir / MANIFEST_NAME
    try:
        text = path.read_text()
    except FileNotFoundError:
        return {}
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{path} is not valid JSON: {exc}") from exc
    files = document.get("files") if isinstance(document, dict) else None
    if not isinstance(files, dict) or not all(
        isinstance(entry, dict) and isinstance(entry.get("export_processing_id"), str)
        for entry in files.values()
    ):
        raise ValueError(
            f"{path} is not a masked-read-export manifest (expected"
            ' {"files": {<name>: {"export_processing_id": ...}}})'
        )
    return files


def _write_export_manifest(output_dir: Path, files: dict[str, dict]) -> None:
    """Replace `output_dir`'s manifest with `files`: written to a temporary file of its
    own in the same directory, flushed to disk, then renamed over the manifest, so a
    reader sees the old manifest or the new one and never part of one."""
    path = output_dir / MANIFEST_NAME
    fd, partial = tempfile.mkstemp(dir=output_dir, prefix=f".{MANIFEST_NAME}.", suffix=".partial")
    try:
        with os.fdopen(fd, "w") as handle:
            json.dump({"files": dict(sorted(files.items()))}, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(partial, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(partial)
        raise


def _record_in_export_manifest(
    output_dir: Path, entries: dict[str, dict], *, drop: list[str] = ()
) -> None:
    """Merge `entries` into `output_dir`'s manifest and drop the entries named in
    `drop`. Under an exclusive `flock` on the directory itself, the manifest is re-read,
    so the entries another run recorded since this one read it are kept, and then
    replaced (`_write_export_manifest`). The manifest cannot carry the lock: each write
    replaces it with a new file."""
    fd = os.open(output_dir, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        files = _read_export_manifest(output_dir)
        for name in drop:
            files.pop(name, None)
        files.update(entries)
        _write_export_manifest(output_dir, files)
    finally:
        os.close(fd)


def _candidate_names(stem: str, fmt: str) -> list[str]:
    """Every file name a prep_sample's export may commit in `fmt`."""
    if fmt == "parquet":
        return [f"{stem}.parquet"]
    return [name for paired in (False, True) for name in _fastq_names(stem, paired=paired)]


def _sample_name(
    sample: MaskedReadExportRosterSample | MaskedReadExportLeftOut, *, with_accession: bool = True
) -> str:
    """A prep_sample as the run's messages name it: its `QL`, then its biosample's
    `QB` and, when it has one and `with_accession`, the biosample accession."""
    ql, qb = sample.prep_sample_export_id, sample.biosample_export_entity_id
    if not with_accession or sample.biosample_accession is None:
        return f"{ql} ({qb})"
    return f"{ql} ({qb}, {sample.biosample_accession})"


def _left_out_line(sample: MaskedReadExportLeftOut) -> str:
    """One line for a roster prep_sample that is not exported, and why."""
    return f"{_sample_name(sample)}: {sample.state.value} ({sample.reason.value})"


def _refusal_line(name: str, response: httpx.Response) -> str:
    """One line for a prep_sample (`name`, as `_sample_name` gives it) whose export
    ticket was refused (409) partway through the run: the resolution and refusal code
    when the route names them, else the gate state, else the route's detail."""
    try:
        detail = response.json().get("detail")
    except ValueError:
        detail = response.text
    if isinstance(detail, dict) and isinstance(detail.get("resolution"), dict):
        try:
            resolution = PublicSampleResolution.model_validate(detail["resolution"])
        except ValidationError:
            pass
        else:
            return f"{resolution.describe(name)}; refused: {detail.get('reason')}"
    if isinstance(detail, dict) and "mask_state" in detail:
        mask_idx, state = detail.get("mask_idx"), detail["mask_state"]
        if state is None:
            return f"{name}: refused, no masked reads under mask {mask_idx}"
        return f"{name}: refused, not masked-complete under mask {mask_idx} ({state})"
    return f"{name}: refused: {str(detail)[:200]}"


def _few(names: list[str], limit: int = 5) -> str:
    shown = ", ".join(names[:limit])
    return shown if len(names) <= limit else f"{shown}, …"


_STUDY_HANDLE = TypeAdapter(StudyExportEntityId)
_BIOSAMPLE_HANDLE = TypeAdapter(BiosampleExportEntityId)


def handle_metavar(prefix: str) -> str:
    """How a usage line spells a public handle with `prefix`."""
    return f"{prefix}<n>"


def _handle_arg(adapter: TypeAdapter, prefix: str):
    """argparse `type=` for a public handle: `<prefix><digits>`, checked against the
    handle's model type so the CLI and the route accept the same spellings."""

    def parse(value: str) -> str:
        try:
            return adapter.validate_python(value)
        except ValidationError:
            raise argparse.ArgumentTypeError(f"expected {prefix}<digits>, got {value!r}") from None

    return parse


_study_handle_arg = _handle_arg(_STUDY_HANDLE, STUDY_EXPORT_PREFIX)
_biosample_handle_arg = _handle_arg(_BIOSAMPLE_HANDLE, BIOSAMPLE_EXPORT_PREFIX)


def _roster_params(args: argparse.Namespace) -> dict:
    """The roster GET's query: the mask, each name given, and the optional flags."""
    params: dict = {"mask_idx": args.mask_idx}
    if args.study is not None:
        params["study"] = args.study
    if args.biosample:
        params["biosample"] = args.biosample
    if args.run is not None:
        params["instrument_run_id"] = args.run
    params.update(
        _common.optional_query_params(
            include_deprecated=args.include_deprecated, as_of_event=args.as_of_event
        )
    )
    return params


def _handle_mask_export(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Export the masked reads of every (non-retired) prep_sample that the names select
    (`--study`, `--biosample`, `--run`; they intersect) and the caller may read, and
    that is processed in `--mask-idx`'s similarity group, each from the mask it
    resolved to, to per-sample files named `<biosample_accession>.<export_id>`
    (`_export_stem`).

    GETs the roster, which resolves each prep_sample across the group (409 when
    `--mask-idx` is deprecated, unless `--include-deprecated`: then each prep_sample is
    resolved to that mask alone, a stderr line says so, and each manifest entry
    records `"deprecated": true`) and names each by public handles only. A prep_sample
    that is `incomplete` or `not_processed` is not exported, and neither is one whose
    export ticket is refused (409) partway through the run because its resolution
    changed since the roster was read; the run lists them, by biosample handle and
    accession, with the reason, on stderr after the summary. For each processed
    prep_sample it mints a just-in-time DoGet ticket by its `QM` and streams its
    read_masked rows from the data plane straight to disk (parquet via a pyarrow
    ParquetWriter; fastq.gz via one shared miint DuckDB connection reused across every
    prep_sample), so a large selection never buffers in memory or on an intermediate
    disk hop. Per-sample writes are atomic and 0600.

    **Exit status.** 0 when every roster prep_sample was exported or found up to
    date. 1 when any was left out, unless `--allow-partial`; 1 when none was exported
    or up to date, with or without `--allow-partial`. The files written are kept and
    recorded either way.

    Fails loudly (exit 1), in this order, before any ticket or download when:
      - a name selects nothing the caller may read (the roster's `missing`; an unknown
        name and an unreadable one are reported alike);
      - a processed prep_sample lacks a usable biosample_accession (missing — not yet
        NCBI-submitted — or outside the safe charset), since the filename needs it;
      - no roster prep_sample is processed;
      - the output directory holds an export data file that its manifest does not
        record (`_unrecorded_files`), unless `--adopt-unrecorded`;
      - fastq output: a target file that the manifest records already exists;
      - an existing output file is recorded in the manifest under a different mask's
        handle: re-exporting it would replace one mask's reads with another's under
        the same name.

    A recorded parquet file under the same mask is re-exported idempotently: skipped
    when its record count matches the data plane's, overwritten when the counts differ.
    fastq has no cheap on-disk count, so an existing recorded fastq target is refused.

    **`--adopt-unrecorded`.** An unrecorded file that this run writes is rewritten from
    the current resolution (never skipped as up to date) and recorded. An unrecorded
    file that this run does not write (another selection's, another format's, or a
    prep_sample left out) is left in place and listed.

    After each prep_sample's files are committed, or its parquet is found up to date,
    it records them in the output directory's manifest (`MANIFEST_NAME`): file name →
    prep_sample handle, biosample accession, mask handle.

    A prep_sample whose export fails because the data plane or the control plane is
    unreachable is exported again from the start, for up to `--retry-seconds`
    (`_with_retry`).

    The output directory is created if missing (parents included).
    """
    import duckdb  # noqa: PLC0415
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.flight as flight  # noqa: PLC0415
    import pyarrow.ipc as ipc  # noqa: PLC0415

    if args.study is None and not args.biosample and args.run is None:
        parser.error("name at least one of --study, --biosample, --run")

    output_dir: Path = args.output_dir
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"error: could not create output directory {output_dir}: {exc}", file=sys.stderr)
        return 2

    try:
        token = _common.read_token()
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    roster_path = f"{PATH_READ_MASKED_PREFIX}{PATH_READ_MASKED_EXPORT}"
    ticket_path = f"{PATH_READ_MASKED_PREFIX}{PATH_READ_MASKED_EXPORT_TICKET}"
    try:
        body = _common.call("GET", args.base_url, token, roster_path, params=_roster_params(args))
    except httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1

    try:
        roster = MaskedReadExportRoster.model_validate(body)
    except ValidationError as exc:
        _common.print_validation_error(exc)
        return 1
    if roster.missing:
        print(
            f"error: not found: {', '.join(roster.missing)}. A name that selects nothing"
            " you may read is reported the same way; nothing was exported.",
            file=sys.stderr,
        )
        return 1
    if roster.decisions is None:
        print("error: the server's reply carries no `decisions`", file=sys.stderr)
        return 1
    decisions = roster.decisions.model_dump(mode="json")
    deprecated = roster.deprecated
    if deprecated:
        _common.print_deprecated_read("mask", args.mask_idx, roster.deprecation_reason)
    if not roster.samples and not roster.left_out:
        print(
            f"error: the names select no prep_sample for mask_idx {args.mask_idx};"
            " nothing to export",
            file=sys.stderr,
        )
        return 1
    processed = roster.samples
    left_out_lines = [_left_out_line(s) for s in roster.left_out]

    def print_left_out() -> None:
        if not left_out_lines:
            return
        scope = "" if deprecated else "'s group"
        print(
            f"not exported: {len(left_out_lines)} prep_sample(s) are not processed in"
            f" mask_idx {args.mask_idx}{scope}, or were refused:",
            file=sys.stderr,
        )
        for line in left_out_lines:
            print(f"  {line}", file=sys.stderr)

    # Validate every exported prep_sample's accession up front so an unsubmitted/odd
    # prep_sample fails the whole export before any download — never a partial output set.
    # The line leaves the accession out: it is missing or not fit to print.
    bad = sorted(
        _sample_name(s, with_accession=False)
        for s in processed
        if not s.biosample_accession or not _SAFE_ACCESSION.match(s.biosample_accession)
    )
    if bad:
        print(
            f"error: {len(bad)} prep_sample(s) have no usable biosample_accession (missing"
            f" or outside [A-Za-z0-9._-]): {', '.join(bad)}. The export filename"
            " requires the accession — submit/repair these biosamples first.",
            file=sys.stderr,
        )
        return 1
    if not processed:
        print(f"error: exported 0 prep_sample(s) to {output_dir}", file=sys.stderr)
        print_left_out()
        return 1

    try:
        recorded = _read_export_manifest(output_dir)
        unrecorded = _unrecorded_files(output_dir, recorded)
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if unrecorded and not args.adopt_unrecorded:
        print(
            f"error: {output_dir} holds {len(unrecorded)} export file(s) that"
            f" {MANIFEST_NAME} does not record ({_few(unrecorded)}). Re-run with"
            " --adopt-unrecorded to rewrite this run's from the current resolution and"
            " record them.",
            file=sys.stderr,
        )
        return 1

    stems = {s.export_id: _export_stem(s.biosample_accession, s.export_id) for s in processed}
    targets = {qm: _candidate_names(stem, args.format) for qm, stem in stems.items()}
    adopted = {name for names in targets.values() for name in names if name in unrecorded}
    left_in_place = sorted(set(unrecorded) - adopted)

    # fastq output is never overwritten: a gzipped fastq has no cheap footer to
    # count (unlike parquet), and a paired sample's two files make a count-vs-disk
    # compare ambiguous. So for fastq, refuse up front if any recorded target name
    # already exists — fail loudly before streaming rather than clobber a prior export.
    # (parquet re-export is decided per-sample by the count probe in the loop.)
    if args.format == "fastq":
        existing = sorted(
            str(output_dir / name)
            for names in targets.values()
            for name in names
            if name not in adopted and (output_dir / name).exists()
        )
        if existing:
            print(
                f"error: refusing to overwrite {len(existing)} existing fastq file(s) in "
                f"{output_dir}: {existing}. Delete them to re-export "
                "(fastq export has no incremental/count-based skip).",
                file=sys.stderr,
            )
            return 1

    # A file the manifest records under another mask's handle holds that mask's
    # reads; refuse the whole export before any download rather than replace them.
    conflicts = sorted(
        f"{name} (recorded under {recorded[name]['export_processing_id']},"
        f" now {s.export_processing_id})"
        for s in processed
        for name in targets[s.export_id]
        if name in recorded
        and (output_dir / name).exists()
        and recorded[name]["export_processing_id"] != s.export_processing_id
    )
    if conflicts:
        print(
            f"error: refusing to overwrite {len(conflicts)} file(s) in {output_dir} exported"
            f" from a different mask: {conflicts}. Export to another --output-dir, or move"
            " them aside first.",
            file=sys.stderr,
        )
        return 1

    # Only the fastq path feeds Flight batches into DuckDB (the miint FORMAT FASTQ
    # writer), which routes a registered pyarrow reader through pyarrow.dataset →
    # Acero. Flight hands us each RecordBatch by zero-copying the gRPC message
    # body, whose absolute base address carries no element-alignment guarantee, so
    # a uint64/int32 column buffer routinely lands off its natural alignment even
    # though the data plane writes 64-byte-aligned IPC (arrow-rs default), and
    # Acero then logs a "poorly aligned input buffer" warning per misaligned column
    # per batch (apache/arrow#37195). Ask the Flight reader to realign each buffer
    # to its type's required alignment on receive (DataTypeSpecific copies only the
    # small offset/validity/fixed-width buffers, leaving the bulk sequence/quality
    # byte buffers zero-copy). The parquet path streams straight to a ParquetWriter
    # (no Acero), so it needs no realignment and keeps those bulk buffers zero-copy.
    #
    # Built unconditionally so the two independent knobs — realignment (fastq
    # only) and compression (`--compress`) — cannot drop each other. The earlier
    # form returned `None` for parquet, which left no place to put a header.
    # Empty headers plus `read_options=None` is equivalent to passing no options.
    read_opts = flight.FlightCallOptions(
        headers=ipc_compression_headers(args.compress),
        read_options=(
            ipc.IpcReadOptions(ensure_alignment=ipc.Alignment.DataTypeSpecific)
            if args.format == "fastq"
            else None
        ),
    )
    con = None
    flight_client = None
    exported = 0
    skipped = 0
    try:
        # The fastq writer needs a miint DuckDB connection; open it once and reuse
        # it across all samples (each sample re-registers the `masked` view) rather
        # than paying a fresh connect + extension LOAD per sample. Parquet needs no
        # DuckDB.
        con = connect_with_miint() if args.format == "fastq" else None
        flight_client = flight.FlightClient(args.data_plane_url)
        for s in processed:
            stem = stems[s.export_id]
            name = _sample_name(s)
            rewrite = any(target in adopted for target in targets[s.export_id])

            def export_one(
                export_id=s.export_id, stem=stem, rewrite=rewrite
            ) -> tuple[list[str], bool]:
                """Export one prep_sample. Returns its file names and whether they were
                written (False when its parquet was already up to date)."""
                # A fresh ticket per attempt: one minted before a long outage may
                # have expired by the time the data plane is back.
                ticket_resp = _common.call(
                    "POST",
                    args.base_url,
                    token,
                    ticket_path,
                    json={
                        "export_id": export_id,
                        **_common.optional_body_fields(
                            include_deprecated=deprecated, as_of_event=args.as_of_event
                        ),
                    },
                )
                ticket_bytes = base64.b64decode(ticket_resp["ticket"])
                # Idempotent parquet re-export: skip a recorded output file whose row
                # count matches (nothing changed), and fall through to overwrite on a
                # mismatch. An adopted file is always rewritten, and fastq took the
                # all-or-nothing existence check above, so both export.
                # The data plane's count of the ticket's rows, taken once: it is what an
                # existing file is compared with, and what the stream is checked against.
                expected_rows = count_doget(flight_client, ticket_bytes)
                if args.format == "parquet" and not rewrite:
                    target = output_dir / f"{stem}.parquet"
                    if target.exists() and _parquet_row_count(target) == expected_rows:
                        return [target.name], False
                stream = flight_client.do_get(flight.Ticket(ticket_bytes), read_opts)
                with counted_stream(
                    stream.to_reader(), expected_rows=expected_rows, name=stem
                ) as counted:
                    written = _write_masked_sample(
                        counted.reader, stem, output_dir, args.format, con, verify=counted.verify
                    )
                return written, True

            try:
                names, written = _with_retry(export_one, name, args.retry_seconds)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 409:
                    raise
                left_out_lines.append(_refusal_line(name, exc.response))
                left_in_place.extend(t for t in targets[s.export_id] if t in adopted)
                continue
            if written:
                exported += 1
            else:
                skipped += 1
            entry = {
                "export_id": s.export_id,
                "biosample_accession": s.biosample_accession,
                "export_processing_id": s.export_processing_id,
                **({"deprecated": True} if deprecated else {}),
                "decisions": decisions,
            }
            _record_in_export_manifest(output_dir, {n: entry for n in names})
    except httpx.HTTPStatusError as exc:
        _common.print_http_status_error(exc.response)
        return 1
    except httpx.RequestError as exc:
        _common.print_request_error(exc)
        return 1
    except flight.FlightError as exc:
        print(f"flight error: {exc}", file=sys.stderr)
        return 1
    except (
        duckdb.Error,
        OSError,
        pa.ArrowInvalid,
        pa.ArrowKeyError,
        StreamRowCountMismatch,
    ) as exc:
        # The types the environment raises at these sites; a plain ValueError or
        # RuntimeError from a bug still ends in a traceback. A data plane failure
        # after the first batch lands here rather than above: the parquet path's
        # reader raises OSError, the fastq path's COPY over it a duckdb.Error.
        # ArrowInvalid and ArrowKeyError are pyarrow refusing an input, among
        # them --data-plane-url (unparseable, or a scheme with no Flight
        # transport, such as http) and an existing parquet target it cannot read.
        # StreamRowCountMismatch is a stream that delivered a different number of
        # rows than the data plane counted for its ticket.
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        if flight_client is not None:
            flight_client.close()
        if con is not None:
            con.close()

    summary = f"exported {exported} prep_sample(s)"
    if skipped:
        summary += f" (skipped {skipped} already up to date)"
    print(f"{summary} to {output_dir}")
    left_in_place.sort()
    if left_in_place:
        print(
            f"note: left {len(left_in_place)} unrecorded export file(s) in place that this"
            f" run does not write ({_few(left_in_place)}); export the selection, format or"
            " prep_sample they belong to with --adopt-unrecorded",
            file=sys.stderr,
        )
    print_left_out()
    if exported + skipped == 0:
        print("error: no prep_sample was exported", file=sys.stderr)
        return 1
    if left_out_lines and not args.allow_partial:
        print(
            f"error: {len(left_out_lines)} prep_sample(s) were not exported; the files"
            " written are kept and recorded. Pass --allow-partial to accept a partial"
            " export.",
            file=sys.stderr,
        )
        return 1
    return 0
