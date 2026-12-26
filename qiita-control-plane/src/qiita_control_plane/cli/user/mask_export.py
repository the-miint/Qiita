"""qiita CLI — `mask export`.

The roster route selects the prep_samples that the caller names by public handles (a
study's `QS`, biosamples' `QB`, a run's `instrument_run_id`) and may read, and resolves
each across the named mask's similarity group. Each prep_sample in the roster's
`samples` is exported from the mask named in its resolution, and those in `left_out`
are listed and skipped. Each file is named
by public identifiers only (`_export_stem`). The output directory carries a manifest
(`MANIFEST_NAME`) naming, per exported file, the prep_sample's and the mask's public
handles, and the notice for data users (`NOTICE_TXT`).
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
from pydantic import ValidationError
from qiita_common.api_paths import (
    PATH_READ_MASKED_EXPORT,
    PATH_READ_MASKED_EXPORT_TICKET,
    PATH_READ_MASKED_PREFIX,
)
from qiita_common.data_plane_errors import is_data_plane_transient
from qiita_common.flight_constants import ipc_compression_headers
from qiita_common.flight_stream import StreamRowCountMismatch, count_doget, counted_stream
from qiita_common.models import (
    EXPORT_ACCESSION_PATTERN,
    EXPORT_ID_PREFIX,
    MASKED_READ_EXPORT_COLUMNS,
    MaskedReadExportLeftOut,
    MaskedReadExportRoster,
    MaskedReadExportRosterSample,
    PublicSampleResolution,
    handle_pattern,
)
from qiita_common.parquet import PARQUET_COMPRESSION, RowGroupBuffer
from qiita_common.sql import sql_string_literal

from qiita_control_plane.miint import connect_with_miint

from .. import _common, _terms

# The columns the fastq COPY passes to miint's FORMAT FASTQ writer, which reads them
# by name (docs/duckdb-miint.md, "FORMAT FASTQ writer"). Listed rather than `*`, so
# the COPY states its input instead of relying on the ticket's projection.
_FASTQ_COLUMNS = ", ".join(MASKED_READ_EXPORT_COLUMNS)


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
    than materializing the whole prep_sample just to choose its output target. An empty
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
    """Write one prep_sample's streamed masked reads under output_dir, atomically (via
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
                prep_samples). Output is gzip-compressed (`<stem>.fastq.gz`). The
                roster carries no paired flag, so pairing is read from the data
                (`sequence2` null-ness) by peeking the first batch (`_peek_paired`),
                without draining the single-pass reader. A single-end prep_sample →
                one `<stem>.fastq.gz`; a paired one → `<stem>.R1.fastq.gz` +
                `<stem>.R2.fastq.gz` via miint's `{ORIENTATION}` placeholder
                (paired rows into a single path are a hard error in the writer;
                should the per-prep_sample SE/PE uniformity ever break, a misdetected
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
                    f"COPY (SELECT {_FASTQ_COLUMNS} FROM masked) "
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
    """Per-prep_sample output filename stem, single-sourced so the export loop and the
    pre-scans can't drift: ``<biosample_accession>.<export_id>``, where `export_id` is
    the prep_sample's handle under the mask it is exported from, as the roster names
    it. Both are public; no `_idx` is in the name."""
    return f"{biosample_accession}.{export_id}"


# The data files that this command writes, by name: `_export_stem` followed by a
# suffix that `_candidate_names` produces. A name not matching it is not an export
# data file, and is never counted or rewritten.
_DATA_SUFFIX = r"\.(?:parquet|fastq\.gz|R[12]\.fastq\.gz)$"
_EXPORT_ACCESSION = re.compile(EXPORT_ACCESSION_PATTERN)
_EXPORT_NAME = re.compile(
    rf"^{EXPORT_ACCESSION_PATTERN}\." + handle_pattern(EXPORT_ID_PREFIX) + _DATA_SUFFIX
)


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
# "export_prep_sample_id": "QL…", "biosample_accession": …, "export_processing_id": "QP…",
# "decisions": {…}}}}`, where `decisions` is the roster's `DecisionProvenance` (the
# output-equivalence verdicts that the export grouped the masks under), plus
# `"deprecated": true` on a file exported from a deprecated mask under --include-deprecated.
# Each prep_sample's entries are merged in after its files are committed, or after its
# parquet is found up to date, under a lock (`_record_in_export_manifest`). The overwrite
# check reads it: an export that would write a file that the manifest records under
# another mask's handle is refused.
MANIFEST_NAME = "masked-read-export.manifest.json"

# The notice for data users from Qiita's terms of use (`GET /terms`), in the output
# directory beside the files.
NOTICE_TXT = "notice.txt"


def _write_notice(output_dir: Path, notice: str) -> Path:
    """Write `notice` to `output_dir / NOTICE_TXT` through a `.partial` sibling, which a
    failure removes (`_common.commit_partials`). It replaces the notice an earlier
    export into the same directory wrote, so the file carries the terms current when
    the latest files were written."""
    final = output_dir / NOTICE_TXT
    partial = final.with_name(final.name + ".partial")
    _common.commit_partials(
        lambda: partial.write_text(notice, encoding="utf-8"), [(partial, final)]
    )
    return final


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
    so the entries another export recorded since this one read it are kept, and then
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


def _sample_name(sample: MaskedReadExportRosterSample | MaskedReadExportLeftOut) -> str:
    """A prep_sample as the export's messages name it: its `QL`, then its biosample's
    `QB` and the biosample accession, when that can name a file
    (`EXPORT_ACCESSION_PATTERN`). An accession that cannot is not printed."""
    ql, qb = sample.export_prep_sample_id, sample.biosample_export_entity_id
    accession = sample.biosample_accession
    if accession is None or not _EXPORT_ACCESSION.fullmatch(accession):
        return f"{ql} ({qb})"
    return f"{ql} ({qb}, {accession})"


def _left_out_line(sample: MaskedReadExportLeftOut) -> str:
    """One line for a roster prep_sample that is not exported, and why."""
    return f"{_sample_name(sample)}: {sample.state.value} ({sample.reason.value})"


def _refusal_line(name: str, response: httpx.Response) -> str:
    """One line for a prep_sample (`name`, as `_sample_name` gives it) whose export
    ticket was refused (409) partway through the export: the resolution and refusal
    code when the route names them, else the route's reason for the gate state, else
    the route's detail."""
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
        return f"{name}: refused: {detail.get('reason')}"
    return f"{name}: refused: {str(detail)[:200]}"


def _few(names: list[str], limit: int = 5) -> str:
    shown = ", ".join(names[:limit])
    return shown if len(names) <= limit else f"{shown}, …"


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
    that the roster lists for export (processed in `--mask-idx`'s similarity group,
    with an accession that can name a file), each from the mask it resolved to, to
    per-prep_sample files named `<biosample_accession>.<export_id>` (`_export_stem`).

    GETs the roster, which resolves each prep_sample across the group (409 when
    `--mask-idx` is deprecated, unless `--include-deprecated`: then each prep_sample is
    resolved to that mask alone, a stderr line says so, and each manifest entry
    records `"deprecated": true`) and names each by public handles only. A prep_sample
    that is `incomplete` or `not_processed` is not exported (the roster counts a
    processed one whose biosample's accession cannot name its files as `not_processed`,
    `no_usable_accession`), and neither is one whose export ticket is refused (409)
    partway through the export because its resolution changed since the roster was
    read; the export lists them as `QL<n> (QB<n>, <accession>)` (the accession omitted
    when it cannot name a file), with the reason, on stderr after the summary. For each
    prep_sample in the roster's `samples` it mints a just-in-time DoGet ticket by its
    `QM` and streams its read_masked rows from the data plane straight to disk
    (parquet via a pyarrow ParquetWriter; fastq.gz via one shared miint DuckDB
    connection reused across every prep_sample), so a large selection never buffers in
    memory or on an intermediate disk hop. Per-prep_sample writes are atomic and 0600.

    **Exit status.** 0 when every roster prep_sample was exported or found up to
    date. 1 when any was left out, unless `--allow-partial`; 1 when none was exported
    or up to date, with or without `--allow-partial`. The files written are kept and
    recorded either way.

    Fails loudly (exit 1), in this order, before any ticket or download when:
      - the output directory holds an export data file that its manifest does not
        record (`_unrecorded_files`), unless `--adopt-unrecorded`; checked before the
        roster is read, so nothing is minted;
      - a name is unknown, the caller cannot read it, or it is a run with no
        prep_sample that they may read other than retired or ENA-flagged ones (the
        roster's `missing`; reported alike);
      - the roster lists no prep_sample for export;
      - fastq output: a target file that the manifest records already exists;
      - an existing output file is recorded in the manifest under a different mask's
        handle: re-exporting it would replace one mask's reads with another's under
        the same name.

    A recorded parquet file under the same mask is re-exported idempotently: skipped
    when its record count matches the data plane's, overwritten when the counts differ.
    fastq has no cheap on-disk count, so an existing recorded fastq target is refused.

    **`--adopt-unrecorded`.** An unrecorded file that this export writes is rewritten
    from the current resolution (never skipped as up to date) and recorded. An
    unrecorded file that this export does not write (another selection's, another format's, or a
    prep_sample left out) is left in place and listed.

    After each prep_sample's files are committed, or its parquet is found up to date,
    it records them in the output directory's manifest (`MANIFEST_NAME`): file name →
    the prep_sample's `QM` and `QL`, biosample accession, mask handle.

    The notice for data users from `GET /terms`, read before the roster (a failed read
    exits 1, exporting nothing), is written to `NOTICE_TXT` in the output directory
    before the first prep_sample is recorded, replacing an earlier export's; an export
    that records no prep_sample does not write it.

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

    # Refusals that read only the output directory come before the roster read,
    # which mints handles
    try:
        recorded = _read_export_manifest(output_dir)
        unrecorded = _unrecorded_files(output_dir, recorded)
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if unrecorded and not args.adopt_unrecorded:
        print(
            f"error: {output_dir} holds {len(unrecorded)} export file(s) that"
            f" {MANIFEST_NAME} does not record ({_few(unrecorded)}). Export again with"
            " --adopt-unrecorded to rewrite the ones that this export writes from the"
            " current resolution and record them.",
            file=sys.stderr,
        )
        return 1

    notice = _common.report_call_errors(
        lambda: _terms.data_user_notice_text(_terms.fetch_terms(args.base_url))
    )
    if notice is _common.CALL_FAILED:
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
            f"error: not found: {', '.join(roster.missing)}. A name that you may not"
            " read, or a run with no prep_sample that you may read other than retired"
            " or ENA-flagged ones, is reported the same way; nothing was exported.",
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
    listed = roster.samples
    left_out_lines = [_left_out_line(s) for s in roster.left_out]

    def print_left_out() -> None:
        if not left_out_lines:
            return
        scope = "" if deprecated else "'s group"
        print(
            f"not exported: {len(left_out_lines)} prep_sample(s), left out by the roster"
            f" under mask_idx {args.mask_idx}{scope}, or refused:",
            file=sys.stderr,
        )
        for line in left_out_lines:
            print(f"  {line}", file=sys.stderr)

    if not listed:
        print(f"error: exported 0 prep_sample(s) to {output_dir}", file=sys.stderr)
        print_left_out()
        return 1

    stems = {s.export_id: _export_stem(s.biosample_accession, s.export_id) for s in listed}
    targets = {qm: _candidate_names(stem, args.format) for qm, stem in stems.items()}
    adopted = {name for names in targets.values() for name in names if name in unrecorded}
    left_in_place = sorted(set(unrecorded) - adopted)

    # fastq output is never overwritten: a gzipped fastq has no cheap footer to
    # count (unlike parquet), and a paired prep_sample's two files make a count-vs-disk
    # compare ambiguous. So for fastq, refuse up front if any recorded target name
    # already exists — fail loudly before streaming rather than clobber a prior export.
    # (parquet re-export is decided per prep_sample by the count probe in the loop.)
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
        for s in listed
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
    # only) and compression (`--compress`) — cannot drop each other: a parquet
    # export still needs somewhere to carry the compression header.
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
    notice_path: Path | None = None
    try:
        # The fastq writer needs a miint DuckDB connection; open it once and reuse
        # it across all prep_samples (each re-registers the `masked` view) rather
        # than paying a fresh connect + extension LOAD per prep_sample. Parquet needs no
        # DuckDB.
        con = connect_with_miint() if args.format == "fastq" else None
        flight_client = flight.FlightClient(args.data_plane_url)
        for s in listed:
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
                if args.format == "parquet" and not rewrite:
                    target = output_dir / f"{stem}.parquet"
                    if target.exists() and _parquet_row_count(target) == count_doget(
                        flight_client, ticket_bytes
                    ):
                        return [target.name], False
                stream = flight_client.do_get(flight.Ticket(ticket_bytes), read_opts)
                with counted_stream(stream, name=stem) as counted:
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
            if notice_path is None:
                notice_path = _write_notice(output_dir, notice)
            if written:
                exported += 1
            else:
                skipped += 1
            entry = {
                "export_id": s.export_id,
                "export_prep_sample_id": s.export_prep_sample_id,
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
        # rows than the row count it ended with, or that ended without one.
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
    if notice_path is not None:
        print(f"notice for data users: {notice_path}")
    left_in_place.sort()
    if left_in_place:
        print(
            f"note: left {len(left_in_place)} unrecorded export file(s) in place that this"
            f" export does not write ({_few(left_in_place)}); export the selection, format or"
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
